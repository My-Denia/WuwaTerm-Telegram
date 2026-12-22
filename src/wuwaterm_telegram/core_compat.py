"""Fail before polling when the installed Core or database is incompatible."""

from __future__ import annotations

from contextlib import closing
from importlib import import_module, metadata
from inspect import signature
from pathlib import Path
import re
import sqlite3


# The accepted Core range lives only in pyproject.toml; `core_version_spec`
# reads it back from the installed metadata. The locked/reviewed release
# lives only in core-lock.json (read by scripts/core_lock.py from a checkout,
# before any install); at runtime the installed Core version comes from
# package metadata (`installed_core_version`), never a second constant.
# Schema written by the pinned Core release; Core still serves the legacy
# schema for Chinese/English lookups.
DATABASE_SCHEMA_VERSION = "3"
LEGACY_DATABASE_SCHEMA_VERSIONS = ("2",)
SUPPORTED_DATABASE_SCHEMA_VERSIONS = (
    *LEGACY_DATABASE_SCHEMA_VERSIONS,
    DATABASE_SCHEMA_VERSION,
)

_PEP440_FINAL_RE = re.compile(
    r"^(?:(?P<epoch>\d+)!)?(?P<release>\d+(?:\.\d+)*)"
    r"(?:\.post(?P<post>\d+))?"
    r"(?:\+(?P<local>[A-Za-z0-9]+(?:[._-][A-Za-z0-9]+)*))?\Z"
)

class CoreCompatibilityError(RuntimeError):
    """The installed Core does not support this adapter."""


def installed_core_version() -> str:
    """Version of the installed `wuwaterm` distribution."""
    try:
        return metadata.version("wuwaterm")
    except metadata.PackageNotFoundError as exc:
        raise CoreCompatibilityError("WuwaTerm Core is not installed") from exc


def core_version_spec() -> str:
    """The `wuwaterm` requirement this distribution declares, lower bound first."""
    try:
        requirements = metadata.requires("wuwaterm-telegram") or ()
    except metadata.PackageNotFoundError as exc:
        raise CoreCompatibilityError("wuwaterm-telegram is not installed") from exc
    for requirement in requirements:
        match = re.match(r"wuwaterm(?![-\w])\s*([<>=!~][^;]*)", requirement)
        if match is None:
            continue
        clauses = [c.strip() for c in match.group(1).split(",") if c.strip()]
        # The build backend normalizes the requirement; render the lower bound
        # first so the range reads as it does in pyproject.toml.
        return ",".join(sorted(clauses, key=lambda clause: clause.startswith("<")))
    raise CoreCompatibilityError("wuwaterm-telegram metadata lacks a Core requirement")


def _stdlib_final_version_key(version: str) -> tuple[int, tuple[int, ...], int]:
    match = _PEP440_FINAL_RE.fullmatch(version.strip())
    if match is None:
        raise ValueError(f"unsupported or pre-release version: {version!r}")
    epoch = int(match.group("epoch") or 0)
    parts = [int(p) for p in match.group("release").split(".")]
    while len(parts) < 3:
        parts.append(0)
    post = int(match.group("post")) if match.group("post") is not None else -1
    return (epoch, tuple(parts), post)


def is_compatible_core_version(
    version: str,
    *,
    spec: str,
) -> bool:
    """True when ``version`` satisfies the PEP 440 Core version specifier.

    Standard-library evaluation only: this is the production path (the
    `packaging` library is not in requirements.lock) and the one scripts
    import from a bare checkout.
    """
    try:
        parsed_key = _stdlib_final_version_key(version)
    except ValueError:
        return False
    for clause in (part.strip() for part in spec.split(",") if part.strip()):
        for op in ("==", ">=", "<=", ">", "<"):
            if clause.startswith(op):
                target_key = _stdlib_final_version_key(clause[len(op) :])
                if op == "==" and not (parsed_key == target_key):
                    return False
                if op == ">=" and not (parsed_key >= target_key):
                    return False
                if op == "<=" and not (parsed_key <= target_key):
                    return False
                if op == ">" and not (parsed_key > target_key):
                    return False
                if op == "<" and not (parsed_key < target_key):
                    return False
                break
        else:
            return False
    return True


def wrapper_strip_is_native() -> bool:
    """True when Core ships `strip_telegram_wrapper_noise`."""
    try:
        normalize = import_module("wuwaterm.normalize")
    except ImportError:
        return False
    return hasattr(normalize, "strip_telegram_wrapper_noise")


def _core_wrapper_strip():
    """The installed Core's wrapper cleanup, or a clear compatibility error."""
    try:
        normalize = import_module("wuwaterm.normalize")
    except ImportError as exc:  # pragma: no cover - Core is a hard dependency
        raise CoreCompatibilityError(
            "installed WuwaTerm Core lacks Telegram wrapper cleanup"
        ) from exc
    strip = getattr(normalize, "strip_telegram_wrapper_noise", None)
    if strip is None:
        raise CoreCompatibilityError(
            "installed WuwaTerm Core lacks wuwaterm.normalize.strip_telegram_wrapper_noise"
        )
    return strip


def strip_telegram_wrapper_noise(value: str, *, preserve_source: bool = False) -> str:
    """Strip Telegram screenshot/wrapper markers using Core's native helper.

    Telegram-facing text only: version tags (`[Wuthering Waves 3.7]`), spoiler
    labels (`[spoiler]`), and quote bars are screenshot furniture, not content.
    The declared Core range always provides
    `wuwaterm.normalize.strip_telegram_wrapper_noise`, which always keeps
    paragraph blank lines.

    ``preserve_source=True`` forwards to Core's fidelity view, which cleans
    marker spans and their adjoining whitespace while keeping source spelling.
    ``verify_core_compatibility`` checks for this option at startup.
    """
    strip = _core_wrapper_strip()
    if preserve_source:
        return strip(value, preserve_source=True)
    return strip(value)


def source_to_chinese(text: str) -> bool:
    """Auto direction for source text, decided by Core's shared rule.

    Delegates to the resolver Core's own pipeline uses when no direction is
    forced. The adapter must not copy that rule: if Core tunes it, every
    path here should move with it at once instead of drifting apart.
    """
    try:
        application = import_module("wuwaterm.application")
    except ImportError as exc:  # pragma: no cover - Core is a hard dependency
        raise CoreCompatibilityError(
            "installed WuwaTerm Core lacks the shared direction rule"
        ) from exc
    resolve = getattr(application, "_resolve_to_chinese", None)
    if resolve is None:
        raise CoreCompatibilityError(
            "installed WuwaTerm Core lacks wuwaterm.application._resolve_to_chinese"
        )
    return bool(resolve(text, None))


# What `/review` needs from the Core runtime (semantic-review-v1, segmentation-v1).
# `verify_core_compatibility` probes all of them at start-up.
REVIEW_CORE_SYMBOLS: dict[str, tuple[str, ...]] = {
    "wuwaterm.application": (
        "ContextBefore",
        "SemanticReviewJob",
        "TranslationContext",
        "semantic_review_async",
        "semantic_review_enabled",
    ),
    "wuwaterm.segmentation": ("SEGMENT_LIMIT", "pair_segments", "segment_text"),
}


def missing_review_symbols() -> tuple[str, ...]:
    """Names from `REVIEW_CORE_SYMBOLS` the installed Core does not provide."""
    missing: list[str] = []
    for module_name, names in REVIEW_CORE_SYMBOLS.items():
        try:
            module = import_module(module_name)
        except ImportError:
            missing.extend(f"{module_name}.{name}" for name in names)
            continue
        missing.extend(
            f"{module_name}.{name}" for name in names if not hasattr(module, name)
        )
    return tuple(missing)


def probe_local_core_capabilities() -> frozenset[str]:
    """Probe optional runtime capabilities exposed by an installed local Core."""
    caps: set[str] = set()
    try:
        app = import_module("wuwaterm.application")
    except ImportError:
        return frozenset()
    service_caps = getattr(app, "service_capabilities", None)
    if callable(service_caps):
        try:
            caps.update(str(item) for item in service_caps())
        except Exception:  # noqa: BLE001 - capability probe must stay safe
            pass
    if hasattr(app, "TranslationContext") and hasattr(app, "ContextBefore"):
        caps.add("translation-context-v1")
    try:
        structural = import_module("wuwaterm.structural_checks")
        if hasattr(structural, "check_segment_structure"):
            caps.add("structure-check-v1")
    except ImportError:
        pass
    try:
        protected_sig = signature(app.SentenceTranslator.translate_protected_async)
        if "context" in protected_sig.parameters:
            caps.add("protected-text-context-v1")
    except (AttributeError, TypeError, ValueError):
        pass
    try:
        inspect_module = import_module("wuwaterm.knowledge_inspect")
        if hasattr(inspect_module, "inspect_knowledge"):
            caps.add("knowledge-inspect-v1")
    except ImportError:
        pass
    return frozenset(caps)


def verify_core_compatibility() -> None:
    """Validate installed Core semver range and runtime capabilities."""
    version = installed_core_version()
    spec = core_version_spec()
    if not is_compatible_core_version(version, spec=spec):
        raise CoreCompatibilityError(
            f"WuwaTerm Core {spec} is required; found {version}"
        )
    try:
        app = import_module("wuwaterm.application")
        required = (
            "ContextBefore",
            "DEFAULT_LLM_MAX_CONCURRENCY",
            "DEFAULT_LLM_TIMEOUT_SECONDS",
            "LLM_INPUT_CHAR_LIMIT",
            "LLMTranslationError",
            "MarkupTranslation",
            "OperationExecutionBudget",
            "ProtectedStructure",
            "ProtectedText",
            "SentenceTranslator",
            "SlidingWindowRateLimiter",
            "TermService",
            "TranslationContext",
            "TranslationJob",
            "TranslationOutcome",
            "TRANSLATION_UNAVAILABLE_NOTICE",
            "build_term_service",
            "build_translator",
            "count_cjk",
            "count_latin",
            "_resolve_to_chinese",
            "error_code_for_llm_reason",
            "llm_configured",
            "translate_request_async",
            # /kb term and knowledge lookup (read-only, no model call).
            "KnowledgeRuntime",
            "KnowledgeUnavailableError",
            "LocalizedTermsUnavailableError",
            "build_knowledge_runtime",
            "lookup_localized_term_candidates",
            "lookup_localized_terms",
            "lookup_terms",
            "query_domain_knowledge",
        )
        for name in required:
            getattr(app, name)
        protected_async = app.SentenceTranslator.translate_protected_async
        if "before_llm_call" not in signature(protected_async).parameters:
            raise AttributeError("protected translation guard")
        if "execution_budget" not in signature(protected_async).parameters:
            raise AttributeError("protected execution budget")
        translate_async_params = signature(app.SentenceTranslator.translate_async).parameters
        if "execution_budget" not in translate_async_params:
            raise AttributeError("sentence execution budget")
        if "context" not in translate_async_params:
            raise AttributeError("sentence translation context")
        if "before_llm_call" not in signature(app.translate_request_async).parameters:
            raise AttributeError("application translation guard")
        if "execution_budget" not in signature(app.translate_request_async).parameters:
            raise AttributeError("application execution budget")
        missing = missing_review_symbols()
        if missing:
            raise AttributeError("review symbols: " + ", ".join(missing))
        if not wrapper_strip_is_native():
            raise AttributeError(
                "wuwaterm.normalize.strip_telegram_wrapper_noise"
            )
        wrapper_strip = import_module(
            "wuwaterm.normalize"
        ).strip_telegram_wrapper_noise
        if "preserve_source" not in signature(wrapper_strip).parameters:
            raise AttributeError("wrapper strip preserve_source")
        if "execution_budget" not in signature(app.semantic_review_async).parameters:
            raise AttributeError("review execution budget")
        structural = import_module("wuwaterm.structural_checks")
        getattr(structural, "check_segment_structure")
        llm_transport = import_module("wuwaterm.llm_transport")
        getattr(llm_transport, "current_execution_budget")
    except (ImportError, AttributeError, TypeError, ValueError) as exc:
        raise CoreCompatibilityError(
            "installed WuwaTerm Core lacks the required Telegram adapter capabilities"
        ) from exc


def verify_dictionary(db_path: str | Path) -> None:
    """Inspect schema and terms read-only without creating a missing database."""
    try:
        uri = Path(db_path).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as connection:
            connection.execute("PRAGMA query_only=ON")
            row = connection.execute(
                "SELECT value FROM metadata WHERE key = 'schema_version'"
            ).fetchone()
            if row is None or row[0] not in SUPPORTED_DATABASE_SCHEMA_VERSIONS:
                supported = " or ".join(SUPPORTED_DATABASE_SCHEMA_VERSIONS)
                raise CoreCompatibilityError(
                    f"terms database schema {supported} is required"
                )
            connection.execute("SELECT 1 FROM terms LIMIT 1").fetchone()
    except (OSError, sqlite3.Error, ValueError) as exc:
        raise CoreCompatibilityError("terms database could not be read") from exc
