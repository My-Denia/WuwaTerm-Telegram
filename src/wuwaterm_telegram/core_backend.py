"""HTTP client for WuwaTerm Core."""

from __future__ import annotations

import asyncio
import json
from contextlib import contextmanager
from dataclasses import dataclass, field
import logging
import re
import time
from typing import Any, Awaitable, Callable, Iterator, Literal, Mapping, TypeVar
from urllib.parse import urlparse

import httpx
from cachetools import TTLCache
from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt, ValidationError
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_fixed

from .document import Document
from .limits import OperationExecutionBudget, current_execution_budget
from .outcome import (
    BUDGET_EXHAUSTED_NOTICE,
    KIND_ERROR,
    LLMTranslationError,
    TRANSLATION_ERROR_CODES,
    TRANSLATION_UNAVAILABLE_NOTICE,
    TranslationOutcome,
)
from .review_backend import (
    CODE_INTERNAL,
    CODE_UNAVAILABLE,
    ReviewBackendError,
    TermReview,
    plan_pairs,
)
from .review_model import PairInfo, Span, TermFinding, VERDICT_VERIFIED


LOGGER = logging.getLogger(__name__)

# Capability tokens follow kebab-case + version suffix (^[a-z0-9][a-z0-9.-]{0,63}$).
CAPABILITY_TOKEN_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{0,63}\Z")

CAP_DOCUMENT = "document-translation-v1"
CAP_SEMANTIC_REVIEW = "semantic-review-v1"
CAP_DICTIONARY_IDENTITY = "dictionary-identity-v1"
CAP_AMBIGUOUS_MENTION = "ambiguous-mention-v1"
# Opt-in Core HTTP capabilities negotiated via GET /v1/capabilities.
CAP_DICTIONARY_FALLBACK = "dictionary-fallback-v1"
CAP_KNOWLEDGE_RETRIEVAL = "knowledge-retrieval-v1"
CAP_KNOWLEDGE_INSPECT = "knowledge-inspect-v1"

DEFAULT_CAPABILITY_CACHE_TTL_SECONDS = 60.0
DEFAULT_CAPABILITY_RETRY_COOLDOWN_SECONDS = 15.0
DEFAULT_CORE_HTTP_TIMEOUT_SECONDS = 45.0
DEFAULT_CORE_HEALTH_TIMEOUT_SECONDS = 5.0
HTTP_TERM_QUERY_MAX_CHARS = 200
# The two error codes a term query treats as "nothing usable to look up".
_TERM_QUERY_ERROR_CODES = frozenset({"invalid_request", "input_too_long"})
# Same ceiling as Core's TERM_MATCH_LIMIT for /v1/terms and /v1/terms/localized.
HTTP_TERM_MATCH_LIMIT = 5
# Same ceilings as Core's knowledge query body.
HTTP_KNOWLEDGE_QUERY_MAX_CHARS = 500
HTTP_KNOWLEDGE_MAX_TOP_K = 10
# Same ceilings as Core's knowledge inspect body (surface, examples).
HTTP_KNOWLEDGE_INSPECT_MAX_EXAMPLES = 5
HTTP_KNOWLEDGE_INSPECT_DEFAULT_EXAMPLES = 2

CoreModeSetting = Literal["auto", "http"]
DEFAULT_CORE_MODE: CoreModeSetting = "auto"
VALID_CORE_MODES: frozenset[str] = frozenset({"auto", "http"})


def redact_core_endpoint(url: str) -> str:
    """Return a sanitized ``scheme://host[:port]`` label (no credentials/path/query)."""
    parsed = urlparse(url.strip())
    host = parsed.hostname or ""
    if ":" in host and not host.startswith("["):
        host = f"[{host}]"
    try:
        port = parsed.port
    except ValueError:
        port = None
    if not parsed.scheme or not host:
        return "<invalid-endpoint>"
    return f"{parsed.scheme}://{host}:{port}" if port is not None else f"{parsed.scheme}://{host}"


def resolve_core_mode(
    mode: str | None,
    api_url: str | None,
) -> tuple[CoreModeSetting, str]:
    """Validate and resolve ``WUWATERM_CORE_MODE`` + ``WUWATERM_CORE_API_URL`` fail-closed."""
    raw_mode = (mode or "").strip().lower() or DEFAULT_CORE_MODE
    if raw_mode not in VALID_CORE_MODES:
        raise ValueError(
            "Set WUWATERM_CORE_MODE=http and WUWATERM_CORE_API_URL to the Core endpoint"
        )
    normalized_mode: CoreModeSetting = raw_mode  # type: ignore[assignment]

    normalized_url = (api_url or "").strip() or None
    if normalized_url is not None:
        parsed = urlparse(normalized_url)
        try:
            _ = parsed.port
        except ValueError:
            raise ValueError(
                "WUWATERM_CORE_API_URL must be an absolute HTTP(S) URL"
            ) from None
        if parsed.scheme not in {"http", "https"} or not parsed.netloc or not parsed.hostname:
            raise ValueError(
                "WUWATERM_CORE_API_URL must be an absolute HTTP(S) URL"
            )

    if normalized_url is None:
        raise ValueError("Set WUWATERM_CORE_API_URL to the Core HTTP endpoint")
    return normalized_mode, normalized_url


class CoreBackendError(RuntimeError):
    """Sanitized Core service error carrying a fixed error code (never user text)."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(message or code)
        self.code = code


def probe_http_core_health(
    base_url: str,
    *,
    api_token: str | None = None,
    timeout_seconds: float = DEFAULT_CORE_HEALTH_TIMEOUT_SECONDS,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, object]:
    """Check Core metadata and the capabilities endpoint."""
    _, normalized_url = resolve_core_mode("http", base_url)
    normalized = normalized_url.rstrip("/")
    token = (api_token or "").strip() or None
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"

    with httpx.Client(
        base_url=normalized,
        headers=headers,
        timeout=timeout_seconds,
        transport=transport,
    ) as client:
        try:
            meta_resp = client.get("/v1/meta")
        except httpx.HTTPError as exc:
            raise CoreBackendError(
                "llm_unavailable", "core http health probe failed: request_error"
            ) from exc
        if meta_resp.status_code != 200:
            code = _extract_error_code(meta_resp)
            raise CoreBackendError(code, f"core http health probe failed: {code}")
        meta_body = _decode(meta_resp, _Meta)
        try:
            caps_resp = client.get("/v1/capabilities")
        except httpx.HTTPError:
            caps_resp = None
        caps = _capabilities(caps_resp) or frozenset()
        dictionary_revision: str | None = None
        if CAP_DICTIONARY_IDENTITY in caps:
            try:
                dict_resp = client.get("/v1/dictionary")
                if dict_resp.status_code == 200:
                    dictionary_revision = _Identity.model_validate_json(dict_resp.content).revision
            except (httpx.HTTPError, ValidationError):
                pass

    return {
        "status": "ready",
        "core_mode": "http",
        "core_endpoint": redact_core_endpoint(normalized),
        "service_version": meta_body.service_version,
        "api_version": meta_body.api_version,
        "term_count": meta_body.term_count,
        "llm_configured": meta_body.llm_configured,
        "capabilities": sorted(caps),
        "dictionary_revision": dictionary_revision,
    }


@dataclass(frozen=True)
class CoreMeta:
    """Service metadata and negotiated capabilities."""

    backend_kind: Literal["http"]
    service_version: str
    api_version: str
    schema_version: str | None = None
    source_profile: str | None = None
    source_commit: str | None = None
    source_game_version: str | None = None
    term_count: int = 0
    llm_configured: bool = False
    dictionary_revision: str | None = None
    capabilities: frozenset[str] = field(default_factory=frozenset)


class _Response(BaseModel):
    """Core v1 responses. Never coerce malformed evidence or include it in errors."""

    model_config = ConfigDict(strict=True, frozen=True, extra="forbid", allow_inf_nan=False,
                              validate_by_name=True, hide_input_in_errors=True)


class _Meta(_Response):
    service_version: str
    api_version: str
    llm_configured: bool
    term_count: NonNegativeInt = 0
    schema_version: str | None = None
    source_profile: str | None = None
    source_commit: str | None = None
    source_game_version: str | None = None
    source_resource_version: str | None = None
    source_changelist: str | None = None
    request_id: str = ""


class _Capabilities(_Response):
    capabilities: list[str]
    api_version: str = "v1"
    request_id: str = ""


class _Identity(_Response):
    revision: str
    schema_version: str | None = None
    source_commit: str | None = None
    source_game_version: str | None = None
    term_count: NonNegativeInt = 0
    request_id: str = ""


def _capabilities(response: httpx.Response | None) -> frozenset[str] | None:
    if response is None:
        return None
    if response.status_code in (404, 405):
        raise CoreBackendError("invalid_response", "Core must provide /v1/capabilities")
    if response.status_code != 200:
        LOGGER.warning("core capabilities probe returned status=%s", response.status_code)
        return None
    try:
        body = _Capabilities.model_validate_json(response.content)
    except ValidationError:
        LOGGER.warning("invalid core capabilities response")
        return None
    return frozenset(item for item in body.capabilities if CAPABILITY_TOKEN_RE.fullmatch(item))


class CoreTermMatch(_Response):
    zh: str
    en: str
    score: float = 0.0
    reason: str = ""
    category: str = ""


class CoreLocalizedTerm(_Response):
    """One cross-language dictionary entry with every official surface it has.

    ``ja``/``ko`` are None when the source does not localize that term.
    ``match_kind`` is ``exact``, ``prefix`` or ``contains``.
    """

    zh: str
    en: str
    ja: str | None = None
    ko: str | None = None
    category: str = ""
    match_kind: Literal["exact", "prefix", "contains"] = "exact"


class _Terms(_Response):
    matches: list[CoreTermMatch]
    query: str = ""
    request_id: str = ""


class _Localized(_Response):
    matches: list[CoreLocalizedTerm]
    source_lang: str
    query: str
    request_id: str


class _Dictionary(_Response):
    revision: str
    schema_version: str | None
    source_commit: str | None
    source_game_version: str | None


class _Official(CoreLocalizedTerm):
    dictionary: _Dictionary | None = None


class CoreKnowledgeContext(_Response):
    """One bounded bilingual context excerpt attached to a knowledge hit."""

    kind: str = Field(validation_alias="context_kind")
    zh: str = Field(validation_alias="zh_text")
    en: str = Field(validation_alias="en_text")
    source_file: str = ""
    text_key: str = ""
    truncated: bool = False


class CoreKnowledgeRelation(_Response):
    """One directed 1-hop relation attached to a knowledge hit."""

    relation_type: str
    direction: Literal["outgoing", "incoming"]
    zh: str = Field(validation_alias="related_zh")
    en: str = Field(validation_alias="related_en")
    source_file: str = ""
    related_entity_id: str = ""
    evidence_key: str = ""


class _Span(_Response):
    start: int
    end: int


class _MatchReason(_Response):
    primary_channel: str
    channels: tuple[str, ...]
    evidence_kind: Literal["surface", "gloss"]
    matched_spans: tuple[_Span, ...]
    graph_boosted: bool
    anchor_entity_ids: tuple[str, ...]


class CoreKnowledgeHit(_Response):
    """Read-only domain knowledge evidence; never a mandatory term lock."""

    zh: str
    en: str
    entity_type: str
    trust_tier: str
    context_gloss: str
    source_file: str
    entity_id: str = ""
    source_id: str = ""
    source_surface: str = ""
    retrieval_channel: str = ""
    lock_eligible: Literal[False] = False
    score: float = 0
    match_reason: _MatchReason | None = None
    contexts: tuple[CoreKnowledgeContext, ...] = ()
    relations: tuple[CoreKnowledgeRelation, ...] = ()


class _Provenance(_Response):
    source_profile: str | None
    source_commit: str | None
    source_game_version: str | None
    source_resource_version: str | None
    source_changelist: str | None
    terms_db_revision: str


class _Knowledge(_Response):
    hits: tuple[CoreKnowledgeHit, ...]
    abstained: bool
    request_id: str
    knowledge_revision: str
    mode_used: Literal["lexical"]
    decision_reason: str
    source_provenance: _Provenance


class CoreKnowledgeResult(_Response):
    """Domain knowledge retrieval answer.

    ``available`` is False when the companion database is unavailable. An unavailable
    knowledge base is never reported as "nothing found".
    """

    available: bool
    hits: tuple[CoreKnowledgeHit, ...] = ()
    abstained: bool = False


class CoreInspectDossierRelation(_Response):
    """One typed relation stored on one dossier card."""

    relation_type: str
    target: str
    label_zh: str
    label_en: str


class CoreInspectDossier(_Response):
    """One bounded entity dossier card from the companion knowledge base."""

    entity_type: str
    field_role: str
    zh: str
    en: str
    card_id: str = ""
    entity_id: str = ""
    zh_hant: str = ""
    pronoun: str = ""
    summary: str
    relations: tuple[CoreInspectDossierRelation, ...] = ()


class CoreInspectSense(_Response):
    """One disambiguation sense of the inspected surface."""

    surface: str
    en_norm: str
    field_role: str
    key_family: str = ""
    occurrence_count: NonNegativeInt = 0
    is_multi_translation: bool = False
    is_multi_role: bool = False


class CoreInspectPhrase(_Response):
    """One verified compound phrase pair."""

    phrase_zh: str
    phrase_en: str
    pmi: float = 0
    dice: float = 0
    support: NonNegativeInt = 0


class CoreInspectRelation(_Response):
    """One directed 1-hop relation of the inspected entity."""

    relation_type: str
    direction: str
    related_entity_id: str = ""
    source_file: str = ""
    related_zh: str
    related_en: str


class _Dialogue(_Response):
    state_key: str
    speaker_zh: str | None = None
    speaker_en: str | None = None
    previous_zh: str | None = None
    previous_en: str | None = None
    following_zh: str | None = None
    following_en: str | None = None


class CoreInspectExample(_Response):
    """One official bilingual example sentence."""

    zh: str
    en: str
    text_key: str = ""
    match_kind: Literal["exact", "linked", "fts"] = "exact"
    dialogue: _Dialogue | None = None


class CoreKnowledgeInspect(_Response):
    """Zero-LLM contextual inspection answer for one surface.

    ``provenance`` is ``official_confirmed``, ``retrieval_candidate`` or
    ``unrecorded_model``, or None when no official match exists and the
    companion knowledge base is unavailable. ``knowledge_status`` says
    whether that base is ``available``, ``corpus_free`` or ``unavailable``;
    an unavailable base is never rendered as "not recorded".
    """

    provenance: Literal["official_confirmed", "retrieval_candidate", "unrecorded_model"] | None
    knowledge_status: Literal["available", "corpus_free", "unavailable"]
    official: CoreLocalizedTerm | None = None
    dossiers: tuple[CoreInspectDossier, ...] = ()
    senses: tuple[CoreInspectSense, ...] = ()
    phrases: tuple[CoreInspectPhrase, ...] = ()
    relations: tuple[CoreInspectRelation, ...] = ()
    examples: tuple[CoreInspectExample, ...] = ()
    examples_available: bool = False
    truncated: bool = False


class _Inspect(CoreKnowledgeInspect):
    official: _Official | None
    dossiers: tuple[CoreInspectDossier, ...]
    senses: tuple[CoreInspectSense, ...]
    phrases: tuple[CoreInspectPhrase, ...]
    relations: tuple[CoreInspectRelation, ...]
    examples: tuple[CoreInspectExample, ...]
    examples_available: bool
    request_id: str = ""
    surface: str = ""
    provenance_reason: str = ""
    knowledge_revision: str | None = None
    truncated_reason: Literal["byte_limit"] | None = None


class _Translation(_Response):
    text: str
    direction: Literal["en", "zh"]
    kind: Literal["noop", "exact", "fuzzy", "llm", "dictionary_fallback"]
    dictionary_miss: bool = False
    request_id: str = ""
    translated_segments: list[str] | None = None
    protected_used: bool | None = None
    prompt_references: None = None


# Allowlist of upstream Core API error codes safe to propagate and log.
# Reuses Core's published contract codes as the single source of truth, plus
# fixed standard HTTP/service codes that proxies or newer Core builds may emit.
_ALLOWED_UPSTREAM_ERROR_CODES = TRANSLATION_ERROR_CODES | frozenset(
    {
        "not_found",
        "method_not_allowed",
        "conflict",
        "upstream_rate_limited",
        "dictionary_unavailable",
        "service_unavailable",
        "timeout",
    }
)


async def _document_frames(response: httpx.Response):
    """Ignore keepalives and incomplete events at EOF."""
    event = ""
    data = []
    async for line in response.aiter_lines():
        if line.startswith("event:"):
            event = line[6:].strip()
        elif line.startswith("data:"):
            data.append(line[5:])
        elif not line:
            if data:
                yield event, json.loads("\n".join(data))
            event = ""
            data.clear()


def _extract_error_code(response: httpx.Response) -> str:
    raw_code: object = None
    try:
        data = response.json()
        if isinstance(data, dict):
            err = data.get("error")
            if isinstance(err, dict) and "code" in err:
                raw_code = err.get("code")
            else:
                raw_code = data.get("code")
    except ValueError:
        pass
    if isinstance(raw_code, str) and raw_code in _ALLOWED_UPSTREAM_ERROR_CODES:
        return raw_code
    if response.status_code == 401:
        return "unauthorized"
    if response.status_code == 403:
        return "forbidden"
    if response.status_code == 429:
        return "rate_limited"
    if response.status_code == 422:
        return "input_too_long"
    if response.status_code >= 500:
        return "llm_unavailable"
    return "invalid_request"


_Model = TypeVar("_Model", bound=_Response)


def _decode(response: httpx.Response, model: type[_Model]) -> _Model:
    try:
        return model.model_validate_json(response.content, by_alias=True, by_name=False)
    except ValidationError:
        raise CoreBackendError("invalid_response") from None


_T = TypeVar("_T")


def _resolve_execution_budget(
    execution_budget: OperationExecutionBudget | None,
) -> OperationExecutionBudget | None:
    if execution_budget is not None:
        return execution_budget
    return current_execution_budget()


def _check_probe_budget(budget: OperationExecutionBudget | None) -> None:
    if budget is not None:
        try:
            budget.check_not_stopped()
        except LLMTranslationError as exc:
            raise CoreBackendError(exc.reason) from exc


def _check_budget_before_call(
    budget: OperationExecutionBudget | None,
    *,
    consume_slot: bool = True,
) -> None:
    if budget is None:
        return
    if not consume_slot or budget.in_attempt:
        budget.check_not_stopped()
        return
    budget.check_can_continue()


@contextmanager
def _budget_call_attempt(
    budget: OperationExecutionBudget | None,
) -> Iterator[None]:
    if budget is None:
        yield
        return
    if budget.in_attempt:
        _check_budget_before_call(budget, consume_slot=False)
        yield
        return
    with budget.call_attempt():
        yield


def _review_code_for_budget_reason(reason: str | None) -> str:
    if reason == "cancelled":
        return "aborted"
    if reason in {"budget", "operation_budget"}:
        return "llm_budget_exhausted"
    if reason == "timeout":
        return "timeout"
    return CODE_UNAVAILABLE


class HttpCoreBackend:
    """Service-consumption backend talking to WuwaTerm Core HTTP API (v1).

    Negotiates optional capabilities via GET /v1/capabilities.
    Long and formatted translations require the document protocol.
    """

    def __init__(
        self,
        base_url: str,
        *,
        api_token: str | None = None,
        timeout_seconds: float = DEFAULT_CORE_HTTP_TIMEOUT_SECONDS,
        capability_ttl_seconds: float = DEFAULT_CAPABILITY_CACHE_TTL_SECONDS,
        capability_retry_cooldown_seconds: float = DEFAULT_CAPABILITY_RETRY_COOLDOWN_SECONDS,
        transport: httpx.AsyncBaseTransport | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        normalized = base_url.strip().rstrip("/")
        if not normalized.startswith(("http://", "https://")):
            raise ValueError("Core HTTP API base_url must start with http:// or https://")
        self._base_url = normalized
        self._api_token = (api_token or "").strip() or None
        self._timeout_seconds = timeout_seconds
        self._capability_ttl_seconds = capability_ttl_seconds
        self._capability_retry_cooldown_seconds = max(
            0.0, float(capability_retry_cooldown_seconds)
        )
        self._clock = clock
        self._retry_not_before = 0.0
        headers = {"Accept": "application/json"}
        if self._api_token:
            headers["Authorization"] = f"Bearer {self._api_token}"
        self._client = httpx.AsyncClient(
            base_url=self._base_url,
            headers=headers,
            timeout=timeout_seconds,
            transport=transport,
            event_hooks={"response": [self._note_retry_after]},
        )
        self._cached_meta: CoreMeta | None = None
        self._fresh: TTLCache[str, CoreMeta] = TTLCache(1, capability_ttl_seconds, timer=lambda: self._clock())
        self._last_probe_attempt_at: float | None = None
        self._last_probe_failed = False
        self._inflight_probe: asyncio.Task[CoreMeta] | None = None
        self._inflight_probe_waiters: dict[asyncio.Task[CoreMeta], set[object]] = {}
        self._probe_generation = 0

    async def _note_retry_after(self, response: httpx.Response) -> None:
        value = response.headers.get("Retry-After", "")
        if response.status_code == 429 and value.isdecimal():
            # Concurrent responses can arrive out of order. Match the document
            # stream: only a later deadline can extend the shared queue wait.
            self._retry_not_before = max(self._retry_not_before, self._clock() + int(value))

    def retry_after_seconds(self) -> float:
        """Seconds left until the latest outstanding Core retry deadline."""
        return max(0.0, self._retry_not_before - self._clock())

    @property
    def backend_kind(self) -> Literal["http"]:
        return "http"

    @property
    def timeout_seconds(self) -> float:
        return self._timeout_seconds

    @property
    def cached_meta(self) -> CoreMeta | None:
        return self._cached_meta

    @property
    def last_probe_failed(self) -> bool:
        return self._last_probe_failed

    async def _run_owned_request_with_budget(
        self,
        coro_factory: Callable[[float], Awaitable[_T]],
        *,
        budget: OperationExecutionBudget | None,
    ) -> _T:
        if budget is None:
            return await coro_factory(self._timeout_seconds)
        _check_budget_before_call(budget, consume_slot=False)
        remaining = budget.remaining_seconds()
        if remaining is not None and remaining <= 0.0:
            raise LLMTranslationError(
                TRANSLATION_UNAVAILABLE_NOTICE, reason="timeout"
            )
        req_timeout = (
            min(self._timeout_seconds, remaining)
            if remaining is not None
            else self._timeout_seconds
        )
        return await budget.run(coro_factory(req_timeout))

    async def _cancel_and_drain_probe(
        self, task: asyncio.Task[CoreMeta]
    ) -> None:
        if self._inflight_probe is task:
            self._inflight_probe = None
        self._inflight_probe_waiters.pop(task, None)
        if not task.done():
            task.cancel()
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    if not task.done():
                        task.cancel()
                except BaseException:
                    break
        if task.done() and not task.cancelled():
            task.exception()

    async def _await_shared_probe_with_budget(
        self,
        shared_task: asyncio.Task[CoreMeta],
        *,
        budget: OperationExecutionBudget | None,
    ) -> CoreMeta:
        waiter_token = object()
        self._inflight_probe_waiters.setdefault(shared_task, set()).add(
            waiter_token
        )

        async def wait_for_probe() -> CoreMeta:
            return await asyncio.shield(shared_task)

        try:
            if budget is None:
                return await wait_for_probe()
            return await budget.run(wait_for_probe())
        except LLMTranslationError as exc:
            raise CoreBackendError(exc.reason) from exc
        finally:
            waiters = self._inflight_probe_waiters.get(shared_task)
            if waiters is not None:
                waiters.discard(waiter_token)
                if not waiters:
                    self._inflight_probe_waiters.pop(shared_task, None)
                    if not shared_task.done():
                        await self._cancel_and_drain_probe(shared_task)

    @retry(
        retry=retry_if_exception_type((httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadTimeout)),
        stop=stop_after_attempt(2), wait=wait_fixed(0.1), reraise=True,
    )
    async def _probe_get(self, path: str) -> httpx.Response:
        # Only idempotent GETs inside the shared probe's outer time budget.
        return await self._client.get(path, timeout=self._timeout_seconds)

    async def _run_probe_once(self, *, generation: int | None = None) -> CoreMeta:
        if generation is None:
            self._probe_generation += 1
            my_gen = self._probe_generation
        else:
            my_gen = generation
        prev_attempt_at = self._last_probe_attempt_at
        now = self._clock()
        self._last_probe_attempt_at = now
        try:
            return await asyncio.wait_for(
                self._run_probe_once_body(),
                timeout=self._timeout_seconds,
            )
        except asyncio.CancelledError:
            if self._probe_generation == my_gen:
                self._last_probe_attempt_at = prev_attempt_at
            raise
        except asyncio.TimeoutError:
            self._last_probe_failed = True
            raise CoreBackendError("timeout") from None

    async def _run_probe_once_body(self) -> CoreMeta:
        try:
            meta_resp = await self._probe_get("/v1/meta")
        except httpx.TimeoutException as exc:
            self._last_probe_failed = True
            raise CoreBackendError("timeout") from exc
        except httpx.HTTPError as exc:
            self._last_probe_failed = True
            raise CoreBackendError("llm_unavailable") from exc
        if meta_resp.status_code != 200:
            self._last_probe_failed = True
            raise CoreBackendError(_extract_error_code(meta_resp))
        try:
            meta_body = _decode(meta_resp, _Meta)
            try:
                response = await self._probe_get("/v1/capabilities")
            except httpx.HTTPError:
                response = None
            caps = _capabilities(response)
        except CoreBackendError:
            self._last_probe_failed = True
            raise
        caps_probe_ok = caps is not None
        if caps is None:
            caps = self._cached_meta.capabilities if self._cached_meta else frozenset()

        dictionary_revision: str | None = None
        if CAP_DICTIONARY_IDENTITY in caps:
            try:
                dict_resp = await self._probe_get("/v1/dictionary")
                if dict_resp.status_code == 200:
                    dictionary_revision = _Identity.model_validate_json(dict_resp.content).revision
            except (httpx.HTTPError, ValidationError):
                pass

        meta = CoreMeta(
            backend_kind="http",
            service_version=meta_body.service_version,
            api_version=meta_body.api_version,
            schema_version=meta_body.schema_version,
            source_profile=meta_body.source_profile,
            source_commit=meta_body.source_commit,
            source_game_version=meta_body.source_game_version,
            term_count=meta_body.term_count,
            llm_configured=meta_body.llm_configured,
            dictionary_revision=dictionary_revision,
            capabilities=caps,
        )
        self._cached_meta = meta
        ttl = self._capability_ttl_seconds
        if not caps_probe_ok or not caps:
            ttl = min(ttl, self._capability_retry_cooldown_seconds)
        if self._fresh.ttl != ttl:
            self._fresh = TTLCache(1, ttl, timer=lambda: self._clock())
        self._fresh["meta"] = meta
        self._last_probe_failed = False
        return meta

    async def probe_capabilities(
        self,
        *,
        force: bool = False,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> CoreMeta:
        budget = _resolve_execution_budget(execution_budget)
        _check_probe_budget(budget)
        if not force and (fresh := self._fresh.get("meta")) is not None:
            return fresh

        inflight = self._inflight_probe
        if inflight is not None and not inflight.done():
            return await self._await_shared_probe_with_budget(
                inflight, budget=budget
            )

        self._probe_generation += 1
        generation = self._probe_generation
        task = asyncio.create_task(self._run_probe_once(generation=generation))
        self._inflight_probe = task

        def _cleanup(done_task: asyncio.Task[CoreMeta]) -> None:
            if self._inflight_probe is done_task:
                self._inflight_probe = None
            self._inflight_probe_waiters.pop(done_task, None)
            if not done_task.cancelled():
                done_task.exception()

        task.add_done_callback(_cleanup)
        return await self._await_shared_probe_with_budget(task, budget=budget)

    async def ensure_capabilities_fresh(
        self,
        *,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> CoreMeta | None:
        """Refresh cached metadata/capabilities with cooldown & single-flight dedup."""
        budget = _resolve_execution_budget(execution_budget)
        _check_probe_budget(budget)
        now = self._clock()
        inflight = self._inflight_probe
        if (
            (inflight is None or inflight.done())
            and self._last_probe_attempt_at is not None
            and (now - self._last_probe_attempt_at)
            < self._capability_retry_cooldown_seconds
        ):
            return self._cached_meta
        try:
            return await self.probe_capabilities(
                execution_budget=budget
            )
        except CoreBackendError as exc:
            if budget is not None and exc.code in {"cancelled", "timeout"}:
                raise
            return self._cached_meta

    async def has_capability(self, capability: str) -> bool:
        meta = await self.probe_capabilities()
        return capability in meta.capabilities

    async def _lookup_terms(
        self,
        query: str,
        *,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> list[CoreTermMatch]:
        budget = _resolve_execution_budget(execution_budget)
        try:
            resp = await self._run_owned_request_with_budget(
                lambda req_timeout: self._client.get(
                    "/v1/terms", params={"q": query}, timeout=req_timeout
                ),
                budget=budget,
            )
        except LLMTranslationError as exc:
            raise CoreBackendError(exc.reason) from exc
        except httpx.TimeoutException as exc:
            raise CoreBackendError("timeout") from exc
        except httpx.HTTPError as exc:
            raise CoreBackendError("llm_unavailable") from exc
        if resp.status_code != 200:
            raise CoreBackendError(_extract_error_code(resp))
        return _decode(resp, _Terms).matches

    async def lookup_exact(
        self,
        query: str,
        *,
        to_chinese: bool = False,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> str | None:
        # Wrapper cleanup can leave surrounding blank lines: strip the query
        # copy before the multiline and length checks.
        query = query.strip()
        if (
            not query
            or len(query) > HTTP_TERM_QUERY_MAX_CHARS
            or "\n" in query
            or "\r" in query
        ):
            return None
        try:
            matches = await self._lookup_terms(
                query, execution_budget=execution_budget
            )
        except CoreBackendError as exc:
            if exc.code in _TERM_QUERY_ERROR_CODES:
                return None
            raise
        for item in matches:
            if item.reason == "exact":
                official = item.zh if to_chinese else item.en
                if official:
                    return official
        return None

    async def lookup_terms(self, query: str) -> list[CoreTermMatch]:
        query = query.strip()
        if not query or len(query) > HTTP_TERM_QUERY_MAX_CHARS:
            return []
        try:
            return await self._lookup_terms(query)
        except CoreBackendError as exc:
            if exc.code in _TERM_QUERY_ERROR_CODES:
                return []
            raise

    async def lookup_localized_terms(
        self,
        query: str,
        *,
        source_lang: str,
        match: str = "candidates",
        limit: int = HTTP_TERM_MATCH_LIMIT,
    ) -> list[CoreLocalizedTerm]:
        query = query.strip()
        if not query or len(query) > HTTP_TERM_QUERY_MAX_CHARS:
            return []
        params: dict[str, str | int] = {
            "q": query,
            "source_lang": source_lang,
            "limit": max(1, min(int(limit), HTTP_TERM_MATCH_LIMIT)),
            "match": "candidates" if match == "candidates" else "exact",
        }
        try:
            resp = await self._client.get(
                "/v1/terms/localized", params=params, timeout=self._timeout_seconds
            )
        except httpx.TimeoutException as exc:
            raise CoreBackendError("timeout") from exc
        except httpx.HTTPError as exc:
            raise CoreBackendError("llm_unavailable") from exc
        if resp.status_code != 200:
            code = _extract_error_code(resp)
            if code in {
                "localized_terms_unavailable",
                "invalid_request",
                "input_too_long",
            }:
                return []
            raise CoreBackendError(code)
        return _decode(resp, _Localized).matches

    async def query_knowledge(
        self, query: str, *, top_k: int = 3
    ) -> CoreKnowledgeResult:
        query = query.strip()
        if not query:
            return CoreKnowledgeResult(available=True, abstained=True)
        body = {
            "query": query,
            "top_k": max(1, min(int(top_k), HTTP_KNOWLEDGE_MAX_TOP_K)),
            "mode": "lexical",
        }
        try:
            resp = await self._client.post(
                "/v1/knowledge/query", json=body, timeout=self._timeout_seconds
            )
        except httpx.TimeoutException as exc:
            raise CoreBackendError("timeout") from exc
        except httpx.HTTPError as exc:
            raise CoreBackendError("llm_unavailable") from exc
        if resp.status_code != 200:
            code = _extract_error_code(resp)
            if code == "knowledge_unavailable":
                return CoreKnowledgeResult(available=False)
            raise CoreBackendError(code)
        result = _decode(resp, _Knowledge)
        return CoreKnowledgeResult(available=True, hits=result.hits, abstained=result.abstained)

    async def inspect_knowledge(
        self,
        query: str,
        *,
        direction: str | None = None,
        context_excerpt: str | None = None,
        include_examples: bool = True,
        limit: int = HTTP_KNOWLEDGE_INSPECT_DEFAULT_EXAMPLES,
    ) -> CoreKnowledgeInspect | None:
        """Zero-LLM inspection via ``knowledge-inspect-v1``, or None to fall back.

        None means Core cannot answer the question (missing capability or
        rejected input). The caller keeps the dictionary
        lookup unchanged. A knowledge base that is merely unavailable still
        answers 200 with ``knowledge_status="unavailable"``, which is kept
        and never rendered as "not recorded".
        """
        query = query.strip()
        if not query or len(query) > HTTP_TERM_QUERY_MAX_CHARS:
            return None
        try:
            meta = await self.probe_capabilities()
        except CoreBackendError:
            return None
        if CAP_KNOWLEDGE_INSPECT not in meta.capabilities:
            return None
        body: dict[str, Any] = {
            "surface": query,
            "include_examples": bool(include_examples),
            "limit": max(1, min(int(limit), HTTP_KNOWLEDGE_INSPECT_MAX_EXAMPLES)),
        }
        if direction in {"en", "zh"}:
            body["direction"] = direction
        if context_excerpt:
            body["context_excerpt"] = context_excerpt[:400]
        try:
            resp = await self._client.post(
                "/v1/knowledge/inspect", json=body, timeout=self._timeout_seconds
            )
        except httpx.TimeoutException as exc:
            raise CoreBackendError("timeout") from exc
        except httpx.HTTPError as exc:
            raise CoreBackendError("llm_unavailable") from exc
        if resp.status_code != 200:
            code = _extract_error_code(resp)
            if code in {"invalid_request", "input_too_long", "knowledge_unavailable"}:
                return None
            raise CoreBackendError(code)
        return _decode(resp, _Inspect)

    async def llm_available(
        self,
        *,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> bool:
        meta = await self.probe_capabilities(execution_budget=execution_budget)
        return meta.llm_configured

    async def _translate_single_text(
        self,
        text: str,
        *,
        meta: CoreMeta,
        to_chinese: bool | None = None,
        allow_dictionary_fallback: bool = False,
        before_llm_call=None,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> TranslationOutcome:
        budget = _resolve_execution_budget(execution_budget)
        try:
            _check_budget_before_call(budget, consume_slot=True)
        except LLMTranslationError as exc:
            return TranslationOutcome(
                kind=KIND_ERROR,
                text=TRANSLATION_UNAVAILABLE_NOTICE,
                to_chinese=bool(to_chinese),
                error_code=exc.reason,
            )

        if before_llm_call is not None:
            result = before_llm_call()
            if asyncio.iscoroutine(result):
                await result

        body: dict[str, Any] = {"text": text}
        if to_chinese is not None:
            body["to"] = "zh" if to_chinese else "en"
        if allow_dictionary_fallback and CAP_DICTIONARY_FALLBACK in meta.capabilities:
            body["fallback"] = "dictionary"

        try:
            with _budget_call_attempt(budget):
                resp = await self._run_owned_request_with_budget(
                    lambda req_timeout: self._client.post(
                        "/v1/translations", json=body, timeout=req_timeout
                    ),
                    budget=budget,
                )
        except LLMTranslationError as exc:
            return TranslationOutcome(
                kind=KIND_ERROR,
                text=TRANSLATION_UNAVAILABLE_NOTICE,
                to_chinese=bool(to_chinese),
                error_code=exc.reason,
            )
        except httpx.TimeoutException:
            return TranslationOutcome(
                kind=KIND_ERROR,
                text=TRANSLATION_UNAVAILABLE_NOTICE,
                to_chinese=bool(to_chinese),
                error_code="timeout",
            )
        except httpx.ConnectError:
            return TranslationOutcome(
                kind=KIND_ERROR,
                text=TRANSLATION_UNAVAILABLE_NOTICE,
                to_chinese=bool(to_chinese),
                error_code="connect",
            )
        except httpx.HTTPError:
            return TranslationOutcome(
                kind=KIND_ERROR,
                text=TRANSLATION_UNAVAILABLE_NOTICE,
                to_chinese=bool(to_chinese),
                error_code="request",
            )
        if resp.status_code != 200:
            code = _extract_error_code(resp)
            if resp.status_code >= 500 and not (allow_dictionary_fallback and code == "llm_budget_exhausted"):
                code = "upstream"
            return TranslationOutcome(
                kind=KIND_ERROR,
                text=(BUDGET_EXHAUSTED_NOTICE if code == "llm_budget_exhausted"
                      else TRANSLATION_UNAVAILABLE_NOTICE),
                to_chinese=bool(to_chinese),
                error_code=code,
            )
        try:
            result = _decode(resp, _Translation)
        except CoreBackendError:
            result = None
        if (result is None or (text.strip() and not result.text.strip())
                or body.get("to", result.direction) != result.direction):
            return TranslationOutcome(
                kind=KIND_ERROR,
                text=TRANSLATION_UNAVAILABLE_NOTICE,
                to_chinese=bool(to_chinese),
                error_code="invalid_response",
            )
        return TranslationOutcome(
            kind=result.kind,
            text=result.text,
            to_chinese=(result.direction == "zh"),
            dictionary_miss=result.dictionary_miss,
            markup_used=False,
        )

    async def translate_text(
        self,
        text: str,
        *,
        to_chinese: bool | None = None,
        allow_dictionary_fallback: bool = False,
        html: str | None = None,
        progress=None,
        before_llm_call=None,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> TranslationOutcome:
        budget = _resolve_execution_budget(execution_budget)
        try:
            meta = await self.probe_capabilities(execution_budget=budget)
        except CoreBackendError as exc:
            return TranslationOutcome(
                kind=KIND_ERROR,
                text=TRANSLATION_UNAVAILABLE_NOTICE,
                to_chinese=bool(to_chinese),
                error_code=exc.code,
            )
        doc = Document(text, html if meta.llm_configured else None, to_chinese)
        if doc.required_calls == 1:
            return await self._translate_single_text(
                text,
                meta=meta,
                to_chinese=to_chinese,
                allow_dictionary_fallback=allow_dictionary_fallback,
                before_llm_call=before_llm_call,
                execution_budget=budget,
            )
        try:
            while True:
                outcome = await self.translate_document(
                    doc,
                    budget=budget,
                    progress=progress,
                    dictionary=allow_dictionary_fallback,
                )
                if outcome is not None:
                    return outcome
        except (CoreBackendError, LLMTranslationError) as exc:
            return TranslationOutcome(
                KIND_ERROR,
                TRANSLATION_UNAVAILABLE_NOTICE,
                error_code=exc.code
                if isinstance(exc, CoreBackendError)
                else exc.reason,
            )

    async def translate_document(
        self,
        doc: Document,
        *,
        budget=None,
        progress=None,
        dictionary=False,
        before_request=None,
    ) -> TranslationOutcome | None:
        """Run one stream. Only a productive Core limit permits immediate continuation."""
        meta = await self.probe_capabilities(execution_budget=budget)
        if CAP_DOCUMENT not in meta.capabilities:
            raise CoreBackendError("document_unavailable")
        if not doc.source:
            return doc.finish()
        body = doc.request(dictionary)
        previous = len(doc.segments)

        async def stream(timeout):
            if before_request:
                before_request()
            doc.used = doc.limit  # No terminal frame means no refund.
            headers = {"Accept": "text/event-stream"}
            if previous and not doc.markup:
                headers["Prefer"] = "resume"
            async with self._client.stream(
                "POST",
                "/v1/documents/translations",
                json=body,
                timeout=timeout,
                headers=headers,
            ) as response:
                if response.status_code in (404, 405):
                    raise CoreBackendError("document_unavailable")
                if response.status_code != 200:
                    await response.aread()
                    raise CoreBackendError(
                        "upstream"
                        if response.status_code >= 500
                        else _extract_error_code(response)
                    )
                started = False
                unit = None
                async for event, frame in _document_frames(response):
                    if event == "start":
                        if (started or frame["direction"] not in ("en", "zh")
                                or doc.direction not in (None, frame["direction"])):
                            raise ValueError("unexpected start")
                        started = True
                        doc.direction = frame["direction"]
                        if progress:
                            progress.expect(frame["units"])
                    elif event == "unit":
                        if not started or unit is not None:
                            raise ValueError("unexpected announcement")
                        unit = frame
                        if before_request:
                            before_request()
                        if progress:
                            await progress.before_llm_call()
                    elif event == "segment":
                        if unit is None:
                            raise ValueError("unannounced segment")
                        doc.append(frame, unit)
                        unit = None
                    elif event in ("complete", "error"):
                        calls = frame["usage"]["model_calls"]
                        if type(calls) is not int or not 0 <= calls <= doc.limit:
                            raise ValueError("invalid usage")
                        doc.used = calls
                        if event == "error":
                            code = frame["code"]
                            raise CoreBackendError(
                                code
                                if code in _ALLOWED_UPSTREAM_ERROR_CODES
                                else "upstream"
                            )
                        if not started or frame["status"] not in ("done", "partial"):
                            raise ValueError("unexpected completion")
                        if frame["status"] == "done":
                            if unit is not None:
                                raise ValueError("unanswered unit")
                            return doc.finish()
                        if frame["reason"] == "rate_limited":
                            self._retry_not_before = max(
                                self._retry_not_before,
                                self._clock() + frame.get("retry_after", 0),
                            )
                            raise CoreBackendError("rate_limited")
                        if (
                            frame["reason"]
                            in ("unit_limit", "call_limit", "time_limit")
                            and len(doc.segments) > previous
                        ):
                            return None
                        # Out of time with nothing new is a slow call, not a bad answer.
                        raise CoreBackendError(
                            "timeout" if frame["reason"] == "time_limit" else "invalid_response"
                        )
                raise CoreBackendError("request")

        try:
            return await self._run_owned_request_with_budget(stream, budget=budget)
        except httpx.TimeoutException as exc:
            raise CoreBackendError("timeout") from exc
        except httpx.HTTPError as exc:
            raise CoreBackendError("request") from exc
        except (ValueError, TypeError, IndexError, KeyError, AttributeError) as exc:
            raise CoreBackendError("invalid_response") from exc

    async def term_review(
        self, source: str, target: str, direction: str
    ) -> TermReview:
        payload = {
            "review_version": "review-v2",
            "source": source,
            "target": target,
            "direction": direction,
        }
        try:
            resp = await self._client.post(
                "/v1/reviews",
                json=payload,
                headers={"X-WuwaTerm-Review-Features": "reason-v1"},
            )
        except httpx.HTTPError as exc:
            raise ReviewBackendError(CODE_UNAVAILABLE) from exc
        if resp.status_code != 200:
            raise ReviewBackendError(_extract_error_code(resp))
        data = resp.json()
        findings: list[TermFinding] = []
        verified = 0
        for item in data.get("findings", []):
            verdict = item.get("verdict")
            if verdict == VERDICT_VERIFIED:
                verified += 1
                continue
            src = item.get("source_span")
            if not isinstance(src, Mapping):
                continue
            tgt = item.get("target_span")
            findings.append(
                TermFinding(
                    verdict=str(verdict),
                    source_span=Span(int(src["start"]), int(src["end"]), str(src["text"])),
                    target_span=(
                        Span(int(tgt["start"]), int(tgt["end"]), str(tgt["text"]))
                        if isinstance(tgt, Mapping)
                        else None
                    ),
                    candidates=tuple(
                        (str(c["zh"]), str(c["en"]))
                        for c in (item.get("candidates") or [])[:2]
                        if isinstance(c, Mapping)
                    ),
                    reason=item.get("reason"),
                )
            )
        return TermReview(
            findings=tuple(findings),
            verified=verified,
            truncated=bool(data.get("truncated", False)),
        )

    async def semantic_review(
        self,
        source: str,
        target: str,
        *,
        direction: str,
        explain_language: str,
        context_before: tuple[str, str] | None,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> Mapping[str, Any]:
        budget = _resolve_execution_budget(execution_budget)
        try:
            _check_budget_before_call(budget, consume_slot=True)
        except LLMTranslationError as exc:
            raise ReviewBackendError(
                _review_code_for_budget_reason(exc.reason)
            ) from exc
        try:
            meta = await self.ensure_capabilities_fresh(execution_budget=budget)
        except CoreBackendError as exc:
            raise ReviewBackendError(
                _review_code_for_budget_reason(exc.code)
            ) from exc
        if (
            meta is None
            or self._last_probe_failed
            or not meta.llm_configured
            or CAP_SEMANTIC_REVIEW not in meta.capabilities
        ):
            raise ReviewBackendError(CODE_UNAVAILABLE)
        payload: dict[str, Any] = {
            "source": source,
            "target": target,
            "direction": direction,
            "review_version": "semantic-review-v1",
            "explain_language": explain_language,
            "precedents": [],
        }
        if context_before is not None:
            payload["context"] = {
                "before": {
                    "source": context_before[0],
                    "target": context_before[1],
                }
            }
        try:
            with _budget_call_attempt(budget):
                resp = await self._run_owned_request_with_budget(
                    lambda req_timeout: self._client.post(
                        "/v1/semantic-reviews",
                        json=payload,
                        timeout=req_timeout,
                    ),
                    budget=budget,
                )
        except LLMTranslationError as exc:
            raise ReviewBackendError(
                _review_code_for_budget_reason(exc.reason)
            ) from exc
        except httpx.TimeoutException as exc:
            raise ReviewBackendError("timeout") from exc
        except httpx.HTTPError as exc:
            raise ReviewBackendError(CODE_UNAVAILABLE) from exc
        if resp.status_code != 200:
            raise ReviewBackendError(_extract_error_code(resp))
        data = resp.json()
        if not isinstance(data, Mapping):
            raise ReviewBackendError(CODE_INTERNAL)
        return data

    async def aclose(self) -> None:
        probes: list[asyncio.Task[CoreMeta]] = []
        if self._inflight_probe is not None:
            probes.append(self._inflight_probe)
        for task in list(self._inflight_probe_waiters):
            if task not in probes:
                probes.append(task)
        self._inflight_probe = None
        self._inflight_probe_waiters.clear()
        for task in probes:
            await self._cancel_and_drain_probe(task)
        await self._client.aclose()


class HttpReviewBackend:
    """Adapter exposing ``HttpCoreBackend`` through the ``ReviewBackend`` protocol."""

    def __init__(self, backend: HttpCoreBackend) -> None:
        self._backend = backend

    def semantic_available(self) -> bool:
        meta = self._backend.cached_meta
        return bool(
            meta is not None
            and not self._backend.last_probe_failed
            and meta.llm_configured
            and CAP_SEMANTIC_REVIEW in meta.capabilities
        )

    async def refresh_capabilities(self) -> bool:
        """Retry Core capability probing with cooldown when unavailable or empty."""
        await self._backend.ensure_capabilities_fresh()
        return self.semantic_available()

    def plan_pairs(self, source: str, target: str) -> list[PairInfo]:
        return plan_pairs(source, target)

    async def term_review(
        self, source: str, target: str, direction: str
    ) -> TermReview:
        result = await self._backend.term_review(source, target, direction)
        if not self.semantic_available():
            await self.refresh_capabilities()
        return result

    async def semantic_review(
        self,
        source: str,
        target: str,
        *,
        direction: str,
        explain_language: str,
        context_before: tuple[str, str] | None,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> Mapping[str, Any]:
        return await self._backend.semantic_review(
            source,
            target,
            direction=direction,
            explain_language=explain_language,
            context_before=context_before,
            execution_budget=execution_budget,
        )
