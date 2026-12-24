"""HTTP client for WuwaTerm Core."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from dataclasses import dataclass, field
import logging
import re
import time
from typing import Any, Awaitable, Callable, Iterator, Literal, Mapping, Sequence, TypeVar
from urllib.parse import urlparse

import httpx

from wuwaterm import llm_transport
from wuwaterm.application import (
    ContextBefore,
    KIND_ERROR,
    KIND_LLM,
    LLM_INPUT_CHAR_LIMIT,
    LLMTranslationError,
    OperationExecutionBudget,
    TRANSLATION_ERROR_CODES,
    TRANSLATION_UNAVAILABLE_NOTICE,
    TranslationContext,
    TranslationOutcome,
)
from wuwaterm.normalize import normalize_prose_text
from wuwaterm.segmentation import (
    SEGMENT_LIMIT,
    WHITESPACE as _SEGMENT_WHITESPACE,
    pair_segments,
    segment_text,
)
from wuwaterm.sentence import BUDGET_EXHAUSTED_NOTICE
from wuwaterm.structural_checks import check_segment_structure

from .core_compat import (
    source_to_chinese,
)
from .review_backend import (
    CODE_INTERNAL,
    CODE_UNAVAILABLE,
    ReviewBackendError,
    TermReview,
    enforce_pair_limits,
)
from .review_model import PairInfo, Span, TermFinding, VERDICT_VERIFIED
from .telegram_html import (
    normalize_telegram_html,
    protect_telegram_html,
    strip_telegram_html,
    restore_telegram_html,
    TelegramHTMLIntegrityError,
)


LOGGER = logging.getLogger(__name__)

# Capability tokens follow kebab-case + version suffix (^[a-z0-9][a-z0-9.-]{0,63}$).
CAPABILITY_TOKEN_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{0,63}\Z")

CAP_TRANSLATION_CONTEXT = "translation-context-v1"
CAP_STRUCTURE_CHECK = "structure-check-v1"
CAP_SEMANTIC_REVIEW = "semantic-review-v1"
CAP_DICTIONARY_IDENTITY = "dictionary-identity-v1"
CAP_AMBIGUOUS_MENTION = "ambiguous-mention-v1"
# Opt-in Core HTTP capabilities negotiated via GET /v1/capabilities.
CAP_PROTECTED_TRANSLATION = "protected-translation-v1"
CAP_DICTIONARY_FALLBACK = "dictionary-fallback-v1"
CAP_KNOWLEDGE_RETRIEVAL = "knowledge-retrieval-v1"
CAP_HYBRID_RAG = "hybrid-rag-v1"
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
        try:
            meta_body = meta_resp.json()
        except ValueError as exc:
            raise CoreBackendError(
                "invalid_response", "core http health probe returned invalid metadata"
            ) from exc
        if not isinstance(meta_body, Mapping):
            raise CoreBackendError(
                "invalid_response", "core http health probe returned invalid metadata"
            )

        caps: set[str] = set()
        try:
            caps_resp = client.get("/v1/capabilities")
        except httpx.HTTPError:
            caps_resp = None
        if caps_resp is not None and caps_resp.status_code in (404, 405):
            raise CoreBackendError("invalid_response", "Core must provide /v1/capabilities")
        if caps_resp is not None and caps_resp.status_code == 200:
            try:
                caps_body = caps_resp.json()
            except ValueError:
                caps_body = None
            if isinstance(caps_body, Mapping):
                raw_caps = caps_body.get("capabilities")
                if isinstance(raw_caps, list):
                    caps.update(
                        item
                        for item in raw_caps
                        if isinstance(item, str) and CAPABILITY_TOKEN_RE.fullmatch(item)
                    )

        dictionary_revision: str | None = None
        if CAP_DICTIONARY_IDENTITY in caps:
            try:
                dict_resp = client.get("/v1/dictionary")
                if dict_resp.status_code == 200:
                    dict_body = dict_resp.json()
                    if isinstance(dict_body, Mapping):
                        rev = dict_body.get("revision")
                        if isinstance(rev, str):
                            dictionary_revision = rev
            except (httpx.HTTPError, ValueError):
                pass

    return {
        "status": "ready",
        "core_mode": "http",
        "core_endpoint": redact_core_endpoint(normalized),
        "service_version": str(meta_body.get("service_version", "unknown")),
        "api_version": str(meta_body.get("api_version", "v1")),
        "term_count": int(meta_body.get("term_count") or 0),
        "llm_configured": bool(meta_body.get("llm_configured", False)),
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


@dataclass(frozen=True)
class CoreTermMatch:
    zh: str
    en: str
    reason: str = ""
    category: str = ""


@dataclass(frozen=True)
class CoreLocalizedTerm:
    """One cross-language dictionary entry with every official surface it has.

    ``ja``/``ko`` are None when the source does not localize that term.
    ``match_kind`` is ``exact``, ``prefix`` or ``contains``.
    """

    zh: str
    en: str
    ja: str | None = None
    ko: str | None = None
    category: str = ""
    match_kind: str = "exact"


@dataclass(frozen=True)
class CoreKnowledgeContext:
    """One bounded bilingual context excerpt attached to a knowledge hit."""

    kind: str
    zh: str
    en: str
    truncated: bool = False


@dataclass(frozen=True)
class CoreKnowledgeRelation:
    """One directed 1-hop relation attached to a knowledge hit."""

    relation_type: str
    direction: str
    zh: str
    en: str


@dataclass(frozen=True)
class CoreKnowledgeHit:
    """Read-only domain knowledge evidence; never a mandatory term lock."""

    zh: str
    en: str
    entity_type: str
    trust_tier: str
    context_gloss: str
    source_file: str
    contexts: tuple[CoreKnowledgeContext, ...] = ()
    relations: tuple[CoreKnowledgeRelation, ...] = ()


@dataclass(frozen=True)
class CoreKnowledgeResult:
    """Domain knowledge retrieval answer.

    ``available`` is False when the companion database is unavailable. An unavailable
    knowledge base is never reported as "nothing found".
    """

    available: bool
    hits: tuple[CoreKnowledgeHit, ...] = ()
    abstained: bool = False


@dataclass(frozen=True)
class CoreInspectDossierRelation:
    """One typed relation stored on one dossier card."""

    relation_type: str
    target: str
    label_zh: str
    label_en: str


@dataclass(frozen=True)
class CoreInspectDossier:
    """One bounded entity dossier card from the companion knowledge base."""

    entity_type: str
    field_role: str
    zh: str
    en: str
    summary: str
    relations: tuple[CoreInspectDossierRelation, ...] = ()


@dataclass(frozen=True)
class CoreInspectSense:
    """One disambiguation sense of the inspected surface."""

    surface: str
    en_norm: str
    field_role: str
    occurrence_count: int = 0
    is_multi_translation: bool = False
    is_multi_role: bool = False


@dataclass(frozen=True)
class CoreInspectPhrase:
    """One verified compound phrase pair."""

    phrase_zh: str
    phrase_en: str
    support: int = 0


@dataclass(frozen=True)
class CoreInspectRelation:
    """One directed 1-hop relation of the inspected entity."""

    relation_type: str
    direction: str
    related_zh: str
    related_en: str


@dataclass(frozen=True)
class CoreInspectExample:
    """One official bilingual example sentence."""

    zh: str
    en: str


@dataclass(frozen=True)
class CoreKnowledgeInspect:
    """Zero-LLM contextual inspection answer for one surface.

    ``provenance`` is ``official_confirmed``, ``retrieval_candidate`` or
    ``unrecorded_model``, or None when no official match exists and the
    companion knowledge base is unavailable. ``knowledge_status`` says
    whether that base is ``available``, ``corpus_free`` or ``unavailable``;
    an unavailable base is never rendered as "not recorded".
    """

    provenance: str | None
    knowledge_status: str
    official: CoreLocalizedTerm | None = None
    dossiers: tuple[CoreInspectDossier, ...] = ()
    senses: tuple[CoreInspectSense, ...] = ()
    phrases: tuple[CoreInspectPhrase, ...] = ()
    relations: tuple[CoreInspectRelation, ...] = ()
    examples: tuple[CoreInspectExample, ...] = ()
    examples_available: bool = False
    truncated: bool = False


@dataclass(frozen=True)
class CoreStructureSegmentResult:
    index: int
    rule_ids: tuple[str, ...]
    source_paragraphs: int
    target_paragraphs: int
    source_lines: int
    target_lines: int


def _serialize_translation_context(
    context: TranslationContext | None,
) -> dict[str, Any] | None:
    if context is None:
        return None
    payload: dict[str, Any] = {}
    if context.before is not None:
        payload["before"] = {
            "source": context.before.source,
            "target": context.before.target,
        }
    if context.precedents:
        payload["precedents"] = [
            {
                "surface": item.surface,
                "choice": item.choice,
                "rendering": item.rendering,
                "snippet": item.snippet,
                "anchor": {
                    "segment_index": item.segment_index,
                    "source_start": item.source_start,
                    "source_end": item.source_end,
                },
                "scope": "occurrence",
            }
            for item in context.precedents
        ]
    return payload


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


def _optional_surface(value: object) -> str | None:
    """A localized surface, kept None when the source does not localize it."""
    if not isinstance(value, str):
        return None
    return value or None


def _knowledge_hit_from_wire(item: Mapping[str, Any]) -> CoreKnowledgeHit:
    """Map one ``/v1/knowledge/query`` hit from its published JSON shape."""
    contexts = tuple(
        CoreKnowledgeContext(
            kind=str(entry.get("context_kind", "")),
            zh=str(entry.get("zh_text", "")),
            en=str(entry.get("en_text", "")),
            truncated=bool(entry.get("truncated", False)),
        )
        for entry in item.get("contexts") or ()
        if isinstance(entry, Mapping)
    )
    relations = tuple(
        CoreKnowledgeRelation(
            relation_type=str(entry.get("relation_type", "")),
            direction=str(entry.get("direction", "")),
            zh=str(entry.get("related_zh", "")),
            en=str(entry.get("related_en", "")),
        )
        for entry in item.get("relations") or ()
        if isinstance(entry, Mapping)
    )
    return CoreKnowledgeHit(
        zh=str(item.get("zh", "")),
        en=str(item.get("en", "")),
        entity_type=str(item.get("entity_type", "")),
        trust_tier=str(item.get("trust_tier", "")),
        context_gloss=str(item.get("context_gloss", "")),
        source_file=str(item.get("source_file", "")),
        contexts=contexts,
        relations=relations,
    )


class _WireInspectFields:
    """Published JSON shape, with every field type checked explicitly.

    A wrong type is a malformed response (``invalid_response``), never a
    silently coerced string, number or flag: ``str({})`` or ``bool("false")``
    would turn a broken server answer into a plausible-looking reply.
    """

    def __init__(self, data: Mapping[str, Any]) -> None:
        self._data = data

    def text(self, name: str, default: str = "") -> str:
        value = self._data.get(name)
        if value is None:
            return default
        if not isinstance(value, str):
            raise CoreBackendError("invalid_response")
        return value

    def optional_text(self, name: str) -> str | None:
        return _optional_surface(self.text(name))

    def count(self, name: str) -> int:
        value = self._data.get(name)
        if value is None:
            return 0
        if isinstance(value, bool) or not isinstance(value, int):
            raise CoreBackendError("invalid_response")
        return value

    def flag(self, name: str) -> bool:
        value = self._data.get(name)
        if value is None:
            return False
        if not isinstance(value, bool):
            raise CoreBackendError("invalid_response")
        return value

    def nested(self, name: str) -> "_WireInspectFields | None":
        value = self._data.get(name)
        if value is None:
            return None
        if not isinstance(value, Mapping):
            raise CoreBackendError("invalid_response")
        return _WireInspectFields(value)

    def items(self, name: str) -> tuple["_WireInspectFields", ...]:
        value = self._data.get(name)
        if value is None:
            return ()
        if not isinstance(value, list):
            raise CoreBackendError("invalid_response")
        entries: list[_WireInspectFields] = []
        for item in value:
            if not isinstance(item, Mapping):
                raise CoreBackendError("invalid_response")
            entries.append(_WireInspectFields(item))
        return tuple(entries)


def _inspect_official(fields: _WireInspectFields) -> CoreLocalizedTerm | None:
    zh = fields.text("zh")
    en = fields.text("en")
    if not (zh or en):
        return None
    return CoreLocalizedTerm(
        zh=zh,
        en=en,
        ja=fields.optional_text("ja"),
        ko=fields.optional_text("ko"),
        category=fields.text("category"),
    )


def _inspect_from_wire(data: Mapping[str, Any]) -> CoreKnowledgeInspect:
    """Map the published inspect response to Telegram display fields."""
    source = _WireInspectFields(data)
    official = source.nested("official")
    return CoreKnowledgeInspect(
        provenance=source.optional_text("provenance"),
        knowledge_status=source.text("knowledge_status", "unavailable"),
        official=_inspect_official(official) if official is not None else None,
        dossiers=tuple(
            CoreInspectDossier(
                entity_type=entry.text("entity_type"),
                field_role=entry.text("field_role"),
                zh=entry.text("zh"),
                en=entry.text("en"),
                summary=entry.text("summary"),
                relations=tuple(
                    CoreInspectDossierRelation(
                        relation_type=rel.text("relation_type"),
                        target=rel.text("target"),
                        label_zh=rel.text("label_zh"),
                        label_en=rel.text("label_en"),
                    )
                    for rel in entry.items("relations")
                ),
            )
            for entry in source.items("dossiers")
        ),
        senses=tuple(
            CoreInspectSense(
                surface=entry.text("surface"),
                en_norm=entry.text("en_norm"),
                field_role=entry.text("field_role"),
                occurrence_count=entry.count("occurrence_count"),
                is_multi_translation=entry.flag("is_multi_translation"),
                is_multi_role=entry.flag("is_multi_role"),
            )
            for entry in source.items("senses")
        ),
        phrases=tuple(
            CoreInspectPhrase(
                phrase_zh=entry.text("phrase_zh"),
                phrase_en=entry.text("phrase_en"),
                support=entry.count("support"),
            )
            for entry in source.items("phrases")
        ),
        relations=tuple(
            CoreInspectRelation(
                relation_type=entry.text("relation_type"),
                direction=entry.text("direction"),
                related_zh=entry.text("related_zh"),
                related_en=entry.text("related_en"),
            )
            for entry in source.items("relations")
        ),
        examples=tuple(
            CoreInspectExample(zh=entry.text("zh"), en=entry.text("en"))
            for entry in source.items("examples")
        ),
        examples_available=source.flag("examples_available"),
        truncated=source.flag("truncated"),
    )


_T = TypeVar("_T")


def _resolve_execution_budget(
    execution_budget: OperationExecutionBudget | None,
) -> OperationExecutionBudget | None:
    if execution_budget is not None:
        return execution_budget
    active = llm_transport.current_execution_budget()
    return active if isinstance(active, OperationExecutionBudget) else None


def _check_budget_before_call(
    budget: OperationExecutionBudget | None,
    *,
    consume_slot: bool = True,
) -> None:
    if budget is None:
        return
    if not consume_slot or getattr(budget, "_in_attempt_depth", 0) > 0:
        if budget.is_cancelled:
            raise LLMTranslationError(
                TRANSLATION_UNAVAILABLE_NOTICE, reason="cancelled"
            )
        if budget.deadline_expired():
            raise LLMTranslationError(
                TRANSLATION_UNAVAILABLE_NOTICE, reason="timeout"
            )
        return
    budget.check_can_continue()


@contextmanager
def _budget_call_attempt(
    budget: OperationExecutionBudget | None,
) -> Iterator[None]:
    if budget is None:
        yield
        return
    if getattr(budget, "_in_attempt_depth", 0) > 0:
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
    Opt-in extension fields on ``POST /v1/translations`` such as ``context``
    (``translation-context-v1``) and ``protected``
    (``protected-translation-v1``) are sent only when negotiated, and degrade
    cleanly otherwise.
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
        self._cached_at: float | None = None
        self._last_probe_attempt_at: float | None = None
        self._capabilities_probe_ok = False
        self._last_probe_failed = False
        self._inflight_probe: asyncio.Task[CoreMeta] | None = None
        self._inflight_probe_waiters: dict[asyncio.Task[CoreMeta], set[object]] = {}
        self._probe_generation = 0

    async def _note_retry_after(self, response: httpx.Response) -> None:
        value = response.headers.get("Retry-After", "")
        if response.status_code == 429 and value.isdecimal():
            self._retry_not_before = self._clock() + int(value)

    def retry_after_seconds(self) -> float:
        """Seconds left of the wait Core last asked for with a 429."""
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
        remaining: float | None = None
        if budget is not None:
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
        task: asyncio.Task[_T] = asyncio.create_task(coro_factory(req_timeout))
        cancelled_by_budget = False
        timed_out_by_budget = False
        remove_cb: Callable[[], None] | None = None
        timer: asyncio.TimerHandle | None = None
        outer_task = asyncio.current_task()
        initial_cancelling = (
            outer_task.cancelling() if outer_task is not None else 0
        )

        if budget is not None:
            def _on_budget_cancel() -> None:
                nonlocal cancelled_by_budget
                cancelled_by_budget = True
                if not task.done():
                    task.cancel()

            remove_cb = budget.add_cancel_callback(_on_budget_cancel)

        if remaining is not None:
            loop = asyncio.get_running_loop()

            def _on_deadline() -> None:
                nonlocal timed_out_by_budget
                timed_out_by_budget = True
                if not task.done():
                    task.cancel()

            timer = loop.call_later(remaining, _on_deadline)

        try:
            try:
                return await task
            except asyncio.CancelledError:
                outer_cancelled = (
                    outer_task is not None
                    and outer_task.cancelling() > initial_cancelling
                )
                if not task.done():
                    task.cancel()
                while not task.done():
                    try:
                        await asyncio.shield(task)
                    except asyncio.CancelledError:
                        outer_cancelled = True
                        if not task.done():
                            task.cancel()
                    except BaseException:
                        break
                else:
                    if not task.cancelled():
                        task.exception()
                if outer_cancelled:
                    raise
                if cancelled_by_budget or (
                    budget is not None and budget.is_cancelled
                ):
                    raise LLMTranslationError(
                        TRANSLATION_UNAVAILABLE_NOTICE,
                        reason="cancelled",
                    ) from None
                if timed_out_by_budget or (
                    budget is not None and budget.deadline_expired()
                ):
                    raise LLMTranslationError(
                        TRANSLATION_UNAVAILABLE_NOTICE,
                        reason="timeout",
                    ) from None
                raise
        finally:
            if timer is not None:
                timer.cancel()
            if remove_cb is not None:
                remove_cb()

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
        remove_cb: Callable[[], None] | None = None
        timer: asyncio.TimerHandle | None = None
        on_shared_done: Callable[[asyncio.Task[CoreMeta]], None] | None = None

        try:
            remaining: float | None = None
            if budget is not None:
                if budget.is_cancelled:
                    raise CoreBackendError("cancelled")
                if budget.deadline_expired():
                    raise CoreBackendError("timeout")
                remaining = budget.remaining_seconds()
                if remaining is not None and remaining <= 0.0:
                    raise CoreBackendError("timeout")
            if shared_task.done():
                return await asyncio.shield(shared_task)

            loop = asyncio.get_running_loop()
            waiter: asyncio.Future[CoreMeta] = loop.create_future()

            def _on_shared_done(done_task: asyncio.Task[CoreMeta]) -> None:
                if waiter.done():
                    return
                if done_task.cancelled():
                    waiter.cancel()
                    return
                exc = done_task.exception()
                if exc is not None:
                    waiter.set_exception(exc)
                else:
                    waiter.set_result(done_task.result())

            on_shared_done = _on_shared_done
            shared_task.add_done_callback(_on_shared_done)
            cancelled_by_budget = False
            timed_out_by_budget = False

            if budget is not None:
                def _on_budget_cancel() -> None:
                    nonlocal cancelled_by_budget
                    cancelled_by_budget = True
                    if not waiter.done():
                        waiter.cancel()

                remove_cb = budget.add_cancel_callback(_on_budget_cancel)

            if remaining is not None:
                def _on_deadline() -> None:
                    nonlocal timed_out_by_budget
                    timed_out_by_budget = True
                    if not waiter.done():
                        waiter.cancel()

                timer = loop.call_later(remaining, _on_deadline)

            outer_task = asyncio.current_task()
            initial_cancelling = (
                outer_task.cancelling() if outer_task is not None else 0
            )
            try:
                return await waiter
            except asyncio.CancelledError:
                outer_cancelled = (
                    outer_task is not None
                    and outer_task.cancelling() > initial_cancelling
                )
                if outer_cancelled:
                    raise
                if budget is not None and (
                    cancelled_by_budget or budget.is_cancelled
                ):
                    raise CoreBackendError("cancelled") from None
                if budget is not None and (
                    timed_out_by_budget or budget.deadline_expired()
                ):
                    raise CoreBackendError("timeout") from None
                raise
        finally:
            if timer is not None:
                timer.cancel()
            if remove_cb is not None:
                remove_cb()
            if on_shared_done is not None:
                shared_task.remove_done_callback(on_shared_done)
            waiters = self._inflight_probe_waiters.get(shared_task)
            if waiters is not None:
                waiters.discard(waiter_token)
                if not waiters:
                    self._inflight_probe_waiters.pop(shared_task, None)
                    if not shared_task.done():
                        await self._cancel_and_drain_probe(shared_task)

    def _effective_cache_ttl(self) -> float:
        if (
            self._cached_meta is not None
            and self._capabilities_probe_ok
            and bool(self._cached_meta.capabilities)
        ):
            return self._capability_ttl_seconds
        return min(self._capability_ttl_seconds, self._capability_retry_cooldown_seconds)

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
                self._run_probe_once_body(now),
                timeout=self._timeout_seconds,
            )
        except asyncio.CancelledError:
            if self._probe_generation == my_gen:
                self._last_probe_attempt_at = prev_attempt_at
            raise
        except asyncio.TimeoutError:
            self._last_probe_failed = True
            raise CoreBackendError("timeout") from None

    async def _run_probe_once_body(self, now: float) -> CoreMeta:
        try:
            meta_resp = await self._client.get(
                "/v1/meta", timeout=self._timeout_seconds
            )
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
            meta_body = meta_resp.json()
        except ValueError as exc:
            self._last_probe_failed = True
            raise CoreBackendError("llm_unavailable") from exc
        if not isinstance(meta_body, Mapping):
            self._last_probe_failed = True
            raise CoreBackendError("llm_unavailable")

        caps: set[str] = set()
        caps_probe_ok = False
        # Primary capability channel: GET /v1/capabilities.
        # GET /v1/meta keeps its published exact-key contract for Web/Windows clients.
        try:
            caps_resp = await self._client.get(
                "/v1/capabilities", timeout=self._timeout_seconds
            )
        except httpx.HTTPError:
            caps_resp = None
        if caps_resp is not None and caps_resp.status_code in (404, 405):
            self._last_probe_failed = True
            raise CoreBackendError("invalid_response", "Core must provide /v1/capabilities")
        if caps_resp is not None and caps_resp.status_code == 200:
            try:
                caps_body = caps_resp.json()
            except ValueError:
                LOGGER.warning("core capabilities probe returned non-JSON 200; degrading safely")
                caps_body = None
            if isinstance(caps_body, Mapping):
                raw_caps = caps_body.get("capabilities")
                if isinstance(raw_caps, list):
                    caps_probe_ok = True
                    caps.update(
                        item
                        for item in raw_caps
                        if isinstance(item, str) and CAPABILITY_TOKEN_RE.fullmatch(item)
                    )
        elif caps_resp is not None:
            LOGGER.warning(
                "core capabilities probe returned status=%s", caps_resp.status_code
            )

        if not caps_probe_ok and self._cached_meta is not None:
            caps.update(self._cached_meta.capabilities)

        dictionary_revision: str | None = None
        if CAP_DICTIONARY_IDENTITY in caps:
            try:
                dict_resp = await self._client.get(
                    "/v1/dictionary", timeout=self._timeout_seconds
                )
                if dict_resp.status_code == 200:
                    dict_body = dict_resp.json()
                    if isinstance(dict_body, Mapping):
                        rev = dict_body.get("revision")
                        if isinstance(rev, str):
                            dictionary_revision = rev
            except (httpx.HTTPError, ValueError):
                pass

        meta = CoreMeta(
            backend_kind="http",
            service_version=str(meta_body.get("service_version", "unknown")),
            api_version=str(meta_body.get("api_version", "v1")),
            schema_version=meta_body.get("schema_version"),
            source_profile=meta_body.get("source_profile"),
            source_commit=meta_body.get("source_commit"),
            source_game_version=meta_body.get("source_game_version"),
            term_count=int(meta_body.get("term_count") or 0),
            llm_configured=bool(meta_body.get("llm_configured", False)),
            dictionary_revision=dictionary_revision,
            capabilities=frozenset(caps),
        )
        self._cached_meta = meta
        self._cached_at = now
        self._capabilities_probe_ok = caps_probe_ok
        self._last_probe_failed = False
        return meta

    async def probe_capabilities(
        self,
        *,
        force: bool = False,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> CoreMeta:
        budget = _resolve_execution_budget(execution_budget)
        if budget is not None:
            if budget.is_cancelled:
                raise CoreBackendError("cancelled")
            if budget.deadline_expired():
                raise CoreBackendError("timeout")
            remaining = budget.remaining_seconds()
            if remaining is not None and remaining <= 0.0:
                raise CoreBackendError("timeout")

        now = self._clock()
        if (
            not force
            and self._cached_meta is not None
            and self._cached_at is not None
            and (now - self._cached_at) < self._effective_cache_ttl()
        ):
            return self._cached_meta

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
        if budget is not None:
            if budget.is_cancelled:
                raise CoreBackendError("cancelled")
            if budget.deadline_expired():
                raise CoreBackendError("timeout")
            remaining = budget.remaining_seconds()
            if remaining is not None and remaining <= 0.0:
                raise CoreBackendError("timeout")

        now = self._clock()
        if self._cached_meta is not None and self._cached_at is not None:
            if (now - self._cached_at) < self._effective_cache_ttl():
                return self._cached_meta
        inflight = self._inflight_probe
        if inflight is not None and not inflight.done():
            try:
                return await self._await_shared_probe_with_budget(
                    inflight, budget=budget
                )
            except CoreBackendError as exc:
                if budget is not None and exc.code in {"cancelled", "timeout"}:
                    raise
                return self._cached_meta
        if (
            self._last_probe_attempt_at is not None
            and (now - self._last_probe_attempt_at)
            < self._capability_retry_cooldown_seconds
        ):
            return self._cached_meta
        try:
            return await self.probe_capabilities(
                force=True, execution_budget=budget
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
        body = resp.json()
        matches = body.get("matches") or []
        return [
            CoreTermMatch(
                zh=str(item.get("zh", "")),
                en=str(item.get("en", "")),
                reason=str(item.get("reason", "")),
                category=str(item.get("category", "")),
            )
            for item in matches
            if isinstance(item, Mapping)
        ]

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
        params = {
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
        try:
            body = resp.json()
        except ValueError as exc:
            raise CoreBackendError("invalid_response") from exc
        raw_matches = body.get("matches") if isinstance(body, Mapping) else None
        if not isinstance(raw_matches, list):
            raise CoreBackendError("invalid_response")
        terms: list[CoreLocalizedTerm] = []
        for item in raw_matches:
            if not isinstance(item, Mapping):
                continue
            terms.append(
                CoreLocalizedTerm(
                    zh=str(item.get("zh", "")),
                    en=str(item.get("en", "")),
                    ja=_optional_surface(item.get("ja")),
                    ko=_optional_surface(item.get("ko")),
                    category=str(item.get("category", "")),
                    match_kind=str(item.get("match_kind", "exact")),
                )
            )
        return terms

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
        try:
            data = resp.json()
        except ValueError as exc:
            raise CoreBackendError("invalid_response") from exc
        if not isinstance(data, Mapping):
            raise CoreBackendError("invalid_response")
        raw_hits = data.get("hits")
        hits = (
            tuple(
                _knowledge_hit_from_wire(item)
                for item in raw_hits
                if isinstance(item, Mapping)
            )
            if isinstance(raw_hits, list)
            else ()
        )
        return CoreKnowledgeResult(
            available=True,
            hits=hits,
            abstained=bool(data.get("abstained", False)),
        )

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
        try:
            data = resp.json()
        except ValueError as exc:
            raise CoreBackendError("invalid_response") from exc
        if not isinstance(data, Mapping):
            raise CoreBackendError("invalid_response")
        return _inspect_from_wire(data)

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
        context: TranslationContext | None = None,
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
        if context is not None and CAP_TRANSLATION_CONTEXT in meta.capabilities:
            serialized = _serialize_translation_context(context)
            if serialized is not None:
                body["context"] = serialized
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
            data = resp.json()
        except ValueError:
            return TranslationOutcome(
                kind=KIND_ERROR,
                text=TRANSLATION_UNAVAILABLE_NOTICE,
                to_chinese=bool(to_chinese),
                error_code="invalid_response",
            )
        if not isinstance(data, Mapping):
            return TranslationOutcome(
                kind=KIND_ERROR,
                text=TRANSLATION_UNAVAILABLE_NOTICE,
                to_chinese=bool(to_chinese),
                error_code="invalid_response",
            )
        direction = data.get("direction", "zh" if to_chinese else "en")
        return TranslationOutcome(
            kind=data.get("kind", KIND_LLM),
            text=str(data.get("text", "")),
            to_chinese=(direction == "zh"),
            dictionary_miss=bool(data.get("dictionary_miss", False)),
            markup_used=False,
        )

    async def translate_text(
        self,
        text: str,
        *,
        to_chinese: bool | None = None,
        context: TranslationContext | None = None,
        allow_dictionary_fallback: bool = False,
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
        if len(text) <= LLM_INPUT_CHAR_LIMIT:
            # Short text: no whole-text pre-judgment. The single call resolves
            # direction (when None) from Core's normalized prose view.
            return await self._translate_single_text(
                text,
                meta=meta,
                to_chinese=to_chinese,
                context=context,
                allow_dictionary_fallback=allow_dictionary_fallback,
                before_llm_call=before_llm_call,
                execution_budget=budget,
            )
        segments = segment_text(text, limit=SEGMENT_LIMIT)
        pieces: list[str] = []
        before = context.before if context is not None else None
        # Resolve once on the whole text (Core's shared rule, on the same
        # normalized prose view the dictionary stage uses), then force that
        # direction on every segment: a segment on its own could legitimately
        # flip the ratio.
        resolved_to_chinese = (
            source_to_chinese(normalize_prose_text(text))
            if to_chinese is None
            else to_chinese
        )
        for seg in segments:
            core = text[seg.core_start : seg.core_end]
            if not core:
                pieces.append(text[seg.start : seg.end])
                continue
            seg_ctx = TranslationContext(before=before) if before is not None or context is not None else None
            outcome = await self._translate_single_text(
                core,
                meta=meta,
                to_chinese=resolved_to_chinese,
                context=seg_ctx,
                allow_dictionary_fallback=allow_dictionary_fallback,
                before_llm_call=before_llm_call,
                execution_budget=budget,
            )
            if outcome.failed:
                return outcome
            translated = outcome.text
            start, end = 0, len(translated)
            while start < end and translated[start] in _SEGMENT_WHITESPACE:
                start += 1
            while end > start and translated[end - 1] in _SEGMENT_WHITESPACE:
                end -= 1
            translated = translated[start:end]
            pieces.append(
                text[seg.start : seg.core_start]
                + translated
                + text[seg.core_end : seg.end]
            )
            before = ContextBefore(source=core[-400:], target=translated[-400:])
        return TranslationOutcome(
            kind=KIND_LLM,
            text="".join(pieces),
            to_chinese=bool(resolved_to_chinese),
        )

    async def translate_protected_html(
        self,
        html_text: str,
        *,
        to_chinese: bool = False,
        context: TranslationContext | None = None,
        before_llm_call=None,
        execution_budget: OperationExecutionBudget | None = None,
        fallback_text: str | None = None,
    ) -> TranslationOutcome:
        """Translate Telegram HTML using negotiated Core HTTP capabilities.

        When the Core server advertises ``protected-translation-v1`` via
        ``GET /v1/capabilities``, sends the opt-in ``protected`` payload
        (plus ``context`` when ``translation-context-v1`` is also advertised)
        and restores/validates the returned segments. When absent, degrades
        safely to plain text via ``POST /v1/translations`` and reports
        ``markup_used=False``.
        """
        budget = _resolve_execution_budget(execution_budget)
        try:
            meta = await self.probe_capabilities(execution_budget=budget)
        except CoreBackendError as exc:
            raise LLMTranslationError(
                TRANSLATION_UNAVAILABLE_NOTICE, reason=exc.code
            ) from exc
        normalized_html = normalize_telegram_html(html_text)
        if CAP_PROTECTED_TRANSLATION in meta.capabilities and meta.llm_configured:
            protected = protect_telegram_html(normalized_html)
            _check_budget_before_call(budget, consume_slot=True)
            if before_llm_call is not None:
                result = before_llm_call()
                if asyncio.iscoroutine(result):
                    await result
            body: dict[str, Any] = {
                "text": fallback_text or strip_telegram_html(normalized_html),
                "to": "zh" if to_chinese else "en",
                "protected": {
                    "fallback_to_plain": fallback_text is not None,
                    "visible_segments": list(protected.visible_segments),
                    "structures": [
                        {"visible_context": s.visible_context}
                        for s in protected.structures
                    ],
                },
            }
            if context is not None and CAP_TRANSLATION_CONTEXT in meta.capabilities:
                serialized = _serialize_translation_context(context)
                if serialized is not None:
                    body["context"] = serialized
            try:
                with _budget_call_attempt(budget):
                    resp = await self._run_owned_request_with_budget(
                        lambda req_timeout: self._client.post(
                            "/v1/translations", json=body, timeout=req_timeout
                        ),
                        budget=budget,
                    )
            except httpx.TimeoutException as exc:
                raise LLMTranslationError(
                    TRANSLATION_UNAVAILABLE_NOTICE, reason="timeout"
                ) from exc
            except httpx.ConnectError as exc:
                raise LLMTranslationError(
                    TRANSLATION_UNAVAILABLE_NOTICE, reason="connect"
                ) from exc
            except httpx.HTTPError as exc:
                raise LLMTranslationError(
                    TRANSLATION_UNAVAILABLE_NOTICE, reason="request"
                ) from exc
            if resp.status_code == 200:
                try:
                    data = resp.json()
                except ValueError as exc:
                    raise LLMTranslationError(
                        TRANSLATION_UNAVAILABLE_NOTICE, reason="invalid_response"
                    ) from exc
                returned_segments = data.get("translated_segments") if isinstance(data, Mapping) else None
                if (
                    isinstance(returned_segments, list)
                    and len(returned_segments) == len(protected.visible_segments)
                    and all(isinstance(seg, str) for seg in returned_segments)
                ):
                    try:
                        return TranslationOutcome(
                            kind=KIND_LLM, text=restore_telegram_html(returned_segments, protected),
                            to_chinese=to_chinese, markup_used=True,
                            dictionary_miss=data.get("dictionary_miss") is True,
                        )
                    except TelegramHTMLIntegrityError as exc:
                        raise LLMTranslationError(
                            TRANSLATION_UNAVAILABLE_NOTICE, reason="html_integrity"
                        ) from exc
                plain_text = data.get("text") if isinstance(data, Mapping) else None
                if isinstance(plain_text, str) and plain_text.strip():
                    return TranslationOutcome(
                        kind=data.get("kind", KIND_LLM), text=strip_telegram_html(plain_text),
                        to_chinese=to_chinese, dictionary_miss=data.get("dictionary_miss") is True,
                    )
                raise LLMTranslationError(
                    TRANSLATION_UNAVAILABLE_NOTICE, reason="html_integrity"
                )
            code = _extract_error_code(resp)
            if fallback_text is not None and code == "llm_budget_exhausted":
                raise LLMTranslationError(BUDGET_EXHAUSTED_NOTICE, reason=code)
            if resp.status_code >= 500:
                code = "upstream"
            if code != "invalid_request":
                raise LLMTranslationError(
                    TRANSLATION_UNAVAILABLE_NOTICE, reason=code
                )

        plain_source = fallback_text or strip_telegram_html(normalized_html)
        outcome = await self.translate_text(
            plain_source,
            allow_dictionary_fallback=fallback_text is not None,
            to_chinese=to_chinese,
            context=context,
            before_llm_call=before_llm_call,
            execution_budget=budget,
        )
        if outcome.failed:
            raise LLMTranslationError(
                outcome.text or TRANSLATION_UNAVAILABLE_NOTICE,
                reason=outcome.error_code or "upstream",
            )
        return outcome

    async def check_structure(
        self, segments: Sequence[tuple[str, str]]
    ) -> list[CoreStructureSegmentResult]:
        if not segments:
            return []
        meta = await self.probe_capabilities()
        if CAP_STRUCTURE_CHECK in meta.capabilities:
            payload = {
                "check_version": "structure-check-v1",
                "segments": [
                    {"source": source, "target": target}
                    for source, target in segments
                ],
            }
            try:
                resp = await self._client.post("/v1/structure-checks", json=payload)
                if resp.status_code == 200:
                    data = resp.json()
                    out: list[CoreStructureSegmentResult] = []
                    for item in data.get("segments", []):
                        layout = item.get("layout", {})
                        out.append(
                            CoreStructureSegmentResult(
                                index=int(item.get("index", len(out))),
                                rule_ids=tuple(
                                    str(f["rule_id"])
                                    for f in item.get("findings", [])
                                    if isinstance(f, Mapping) and "rule_id" in f
                                ),
                                source_paragraphs=int(layout.get("source_paragraphs", 0)),
                                target_paragraphs=int(layout.get("target_paragraphs", 0)),
                                source_lines=int(layout.get("source_lines", 0)),
                                target_lines=int(layout.get("target_lines", 0)),
                            )
                        )
                    return out
            except (httpx.HTTPError, ValueError, KeyError):
                LOGGER.warning("core HTTP structure-checks failed; falling back locally")

        # Fallback: zero-cost local deterministic structure checks.
        results: list[CoreStructureSegmentResult] = []
        for idx, (source, target) in enumerate(segments):
            report = check_segment_structure(source, target)
            results.append(
                CoreStructureSegmentResult(
                    index=idx,
                    rule_ids=tuple(f.rule_id for f in report.findings),
                    source_paragraphs=report.layout.source_paragraphs,
                    target_paragraphs=report.layout.target_paragraphs,
                    source_lines=report.layout.source_lines,
                    target_lines=report.layout.target_lines,
                )
            )
        return results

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
        pairs = [
            PairInfo(
                index=item.index,
                status=item.status,
                hard_cut=bool(item.hard_cut),
                source_start=item.source.start,
                source_end=item.source.end,
                source_core_start=item.source.core_start,
                source_core_end=item.source.core_end,
                target_start=item.target.start,
                target_end=item.target.end,
                target_core_start=item.target.core_start,
                target_core_end=item.target.core_end,
                limit=SEGMENT_LIMIT,
            )
            for item in pair_segments(source, target, SEGMENT_LIMIT)
        ]
        return enforce_pair_limits(pairs)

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
