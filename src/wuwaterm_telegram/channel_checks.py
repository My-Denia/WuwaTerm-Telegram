"""Zero-cost checks on a translated post before it is published.

Only what must never reach a channel blocks: an empty result and leaked internal
placeholders. An extreme truncation is logged.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
import re
from typing import Literal

from .telegram_html import strip_telegram_html


OutputCheckSeverity = Literal["ok", "warning", "critical"]
OutputCheckAction = Literal["deliver", "deliver_with_warning", "block"]

_LEAKED_INTERNAL_PLACEHOLDER_RE = re.compile(
    r"__WUWA_(?:TERM|HTML)_[0-9a-f]{16}_[0-9]{4,}__"
)

# Minimum non-whitespace source scalars before extreme-truncation heuristics apply.
_TRUNCATION_MIN_SOURCE_SCALARS = 80
_TRUNCATION_RATIO_TO_EN = 0.25
_TRUNCATION_RATIO_TO_ZH = 0.12


@dataclass(frozen=True)
class OutputCheckResult:
    """Sanitized deterministic check verdict (never carries user text)."""

    passed: bool
    severity: OutputCheckSeverity
    action: OutputCheckAction
    rule_counts: dict[str, int]
    findings_count: int

    def rule_summary(self) -> str:
        if not self.rule_counts:
            return "none"
        return ",".join(
            f"{rule}:{count}" for rule, count in sorted(self.rule_counts.items())
        )


def _visible_scalar_count(text: str) -> int:
    return sum(1 for ch in text if not ch.isspace())


def check_channel_translation(
    source_plain: str,
    translated_text: str,
    *,
    parse_mode: str | None = None,
    to_chinese: bool = False,
) -> OutputCheckResult:
    """Block artefacts that must never be published; flag an extreme truncation."""
    target_plain = (
        strip_telegram_html(translated_text)
        if parse_mode == "HTML"
        else translated_text
    )
    counts: Counter[str] = Counter()
    if source_plain.strip() and not target_plain.strip():
        counts["empty_target"] += 1

    # Raw output too, so a placeholder inside an HTML attribute is found.
    leaked = _LEAKED_INTERNAL_PLACEHOLDER_RE.findall(translated_text)
    if leaked:
        counts["leaked_internal_placeholder"] += len(leaked)

    source_scalars = _visible_scalar_count(source_plain)
    if (
        "empty_target" not in counts
        and source_scalars >= _TRUNCATION_MIN_SOURCE_SCALARS
    ):
        threshold = (
            _TRUNCATION_RATIO_TO_ZH if to_chinese else _TRUNCATION_RATIO_TO_EN
        )
        if _visible_scalar_count(target_plain) < source_scalars * threshold:
            counts["severe_truncation"] += 1

    severity: Literal["ok", "warning", "critical"]
    action: Literal["deliver", "deliver_with_warning", "block"]
    if "empty_target" in counts or "leaked_internal_placeholder" in counts:
        severity, action = "critical", "block"
    elif counts:
        severity, action = "warning", "deliver_with_warning"
    else:
        severity, action = "ok", "deliver"
    return OutputCheckResult(
        passed=action != "block",
        severity=severity,
        action=action,
        rule_counts=dict(sorted(counts.items())),
        findings_count=sum(counts.values()),
    )
