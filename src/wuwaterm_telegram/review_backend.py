"""Review contracts and shared pair limits."""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any, Mapping, Protocol

from .limits import OperationExecutionBudget
from .prose import count_cjk
from .review_model import (
    PAIR_NEEDS_MANUAL_SPLIT,
    PAIR_READY,
    PAIR_UNPAIRED_TARGET,
    PAIR_UNTRANSLATED,
    PairInfo,
    TermFinding,
)


# Characters per side of one reviewed pair, below Core's 2,000 per request.
PAIR_LIMIT = 1800
# A run of lines with no blank line between them, without surrounding space.
_PARAGRAPH_RE = re.compile(
    r"\S(?:.*\S)?(?:[^\S\n]*\n[^\S\n]*\S(?:.*\S)?)*"
)
# One non-empty line, without surrounding space.
_LINE_RE = re.compile(r"\S(?:.*\S)?")
# Error codes from Core that end the whole review rather than one segment.
STOP_CODES = frozenset({"rate_limited", "llm_budget_exhausted"})
CODE_UNAVAILABLE = "llm_unavailable"
CODE_INTERNAL = "internal"


class ReviewBackendError(Exception):
    """A Core failure, reduced to a stable code. Never carries user text."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class TermReview:
    """Deterministic findings for one pair, in that pair's own coordinates."""

    findings: tuple[TermFinding, ...] = ()
    verified: int = 0
    truncated: bool = False


class ReviewBackend(Protocol):
    def semantic_available(self) -> bool: ...

    def plan_pairs(self, source: str, target: str) -> list[PairInfo]: ...

    async def term_review(self, source: str, target: str, direction: str) -> TermReview: ...

    async def semantic_review(
        self,
        source: str,
        target: str,
        *,
        direction: str,
        explain_language: str,
        context_before: tuple[str, str] | None,
        execution_budget: OperationExecutionBudget | None = None,
    ) -> Mapping[str, Any]: ...


def infer_direction(target: str) -> str:
    """Target language of a translation: `zh` when it is mostly CJK, else `en`."""
    letters = sum(1 for ch in target if ch.isalpha())
    if letters == 0:
        return "en"
    return "zh" if count_cjk(target) * 2 >= letters else "en"


def plan_pairs(source: str, target: str) -> list[PairInfo]:
    """Pair two texts by paragraph, grouped up to ``PAIR_LIMIT`` characters a side.

    Offsets cover the written text without the blank space around it. A
    paragraph over the limit is paired line by line when both sides have the same
    number of lines and each fits. Otherwise it is left for the user to split, as
    are long texts whose paragraphs do not match.
    """
    left = [match.span() for match in _PARAGRAPH_RE.finditer(source)]
    right = [match.span() for match in _PARAGRAPH_RE.finditer(target)]
    if not left and not right:
        return []
    if not right:
        return [PairInfo(0, PAIR_UNTRANSLATED, left[0][0], left[-1][1], 0, 0)]
    if not left:
        return [PairInfo(0, PAIR_UNPAIRED_TARGET, 0, 0, right[0][0], right[-1][1])]

    def fits(a: int, b: int, c: int, d: int) -> bool:
        return b - a <= PAIR_LIMIT and d - c <= PAIR_LIMIT

    whole = (left[0][0], left[-1][1], right[0][0], right[-1][1])
    if fits(*whole):
        return [PairInfo(0, PAIR_READY, *whole)]
    if len(left) != len(right):
        return [PairInfo(0, PAIR_NEEDS_MANUAL_SPLIT, *whole)]
    units: list[tuple[int, int, int, int]] = []
    for (a, b), (c, d) in zip(left, right):
        if not fits(a, b, c, d):
            source_lines = [line.span() for line in _LINE_RE.finditer(source, a, b)]
            target_lines = [line.span() for line in _LINE_RE.finditer(target, c, d)]
            if len(source_lines) == len(target_lines):
                lines = [(*s, *t) for s, t in zip(source_lines, target_lines)]
                if all(fits(*line) for line in lines):
                    units.extend(lines)
                    continue
        units.append((a, b, c, d))
    groups: list[tuple[int, int, int, int]] = []
    for a, b, c, d in units:
        if groups and fits(groups[-1][0], b, groups[-1][2], d):
            groups[-1] = (groups[-1][0], b, groups[-1][2], d)
        else:
            groups.append((a, b, c, d))
    return [
        PairInfo(i, PAIR_READY if fits(*group) else PAIR_NEEDS_MANUAL_SPLIT, *group)
        for i, group in enumerate(groups)
    ]
