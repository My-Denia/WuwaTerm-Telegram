"""Review contracts and shared pair limits."""

from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Mapping, Protocol, Sequence

from wuwaterm.application import (
    OperationExecutionBudget,
    count_cjk,
)

from .review_model import (
    PAIR_NEEDS_MANUAL_SPLIT,
    PAIR_READY,
    PairInfo,
    TermFinding,
)


# The request limit of one model call, in Unicode scalars per side.
REQUEST_SIDE_LIMIT = 2000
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


def enforce_pair_limits(pairs: Sequence[PairInfo]) -> list[PairInfo]:
    """Last check before sending: a ready pair over its limit is never sent."""
    checked: list[PairInfo] = []
    for pair in pairs:
        if pair.status == PAIR_READY and (
            pair.source_len > pair.limit
            or pair.target_len > pair.limit
            or pair.source_len > REQUEST_SIDE_LIMIT
            or pair.target_len > REQUEST_SIDE_LIMIT
            or pair.source_len <= 0
            or pair.target_len <= 0
        ):
            pair = replace(pair, status=PAIR_NEEDS_MANUAL_SPLIT)
        checked.append(pair)
    return checked
