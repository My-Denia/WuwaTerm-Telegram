"""Fail before polling when the installed Core is incompatible."""

from __future__ import annotations

from importlib import import_module, metadata
from inspect import signature
import re


# The accepted Core range lives only in pyproject.toml; `core_version_spec`
# reads it back from the installed metadata. The locked/reviewed release
# lives only in core-lock.json (read by scripts/core_lock.py from a checkout,
# before any install); at runtime the installed Core version comes from
# package metadata (`installed_core_version`), never a second constant.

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
            "LLM_INPUT_CHAR_LIMIT",
            "LLMTranslationError",
            "OperationExecutionBudget",
            "ProtectedStructure",
            "ProtectedText",
            "SlidingWindowRateLimiter",
            "TranslationContext",
            "TranslationOutcome",
            "TRANSLATION_UNAVAILABLE_NOTICE",
            "count_cjk",
            "count_latin",
            "_resolve_to_chinese",
            "error_code_for_llm_reason",
        )
        for name in required:
            getattr(app, name)
        if not wrapper_strip_is_native():
            raise AttributeError(
                "wuwaterm.normalize.strip_telegram_wrapper_noise"
            )
        wrapper_strip = import_module(
            "wuwaterm.normalize"
        ).strip_telegram_wrapper_noise
        if "preserve_source" not in signature(wrapper_strip).parameters:
            raise AttributeError("wrapper strip preserve_source")
        structural = import_module("wuwaterm.structural_checks")
        getattr(structural, "check_segment_structure")
        llm_transport = import_module("wuwaterm.llm_transport")
        getattr(llm_transport, "current_execution_budget")
    except (ImportError, AttributeError, TypeError, ValueError) as exc:
        raise CoreCompatibilityError(
            "installed WuwaTerm Core lacks the required Telegram adapter capabilities"
        ) from exc
