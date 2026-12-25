"""The per-chat command window and the call and time budget of one operation."""

from __future__ import annotations

from collections import defaultdict, deque
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import logging
import threading
import time
from typing import Callable, Hashable, Iterator

from .outcome import TRANSLATION_UNAVAILABLE_NOTICE, LLMTranslationError


LOGGER = logging.getLogger(__name__)


class SlidingWindowRateLimiter:
    """At most ``limit`` admissions per key in any ``window_seconds``."""

    def __init__(self, limit: int = 10, window_seconds: float = 60.0):
        self.limit = limit
        self.window_seconds = window_seconds
        self._events: dict[Hashable, deque[float]] = defaultdict(deque)

    def allow(self, key: Hashable, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        events = self._events[key]
        while events and events[0] <= now - self.window_seconds:
            events.popleft()
        if len(events) >= self.limit:
            return False
        events.append(now)
        return True

    def retry_after(self, key: Hashable, now: float | None = None) -> float:
        """Seconds until ``key`` is admitted again, without spending a slot."""
        now = time.monotonic() if now is None else now
        live = [at for at in self._events.get(key, ()) if at > now - self.window_seconds]
        if len(live) < self.limit:
            return 0.0
        return max(0.0, live[len(live) - self.limit] + self.window_seconds - now)


@dataclass
class OperationExecutionBudget:
    """Model calls and wall-clock time one post or review may still spend."""

    max_total_calls: int | None = None
    timeout_seconds: float | None = None
    clock: Callable[[], float] = field(default=time.monotonic, repr=False, compare=False)
    calls_used: int = 0
    is_cancelled: bool = field(default=False, init=False)
    cancel_reason: str | None = field(default=None, init=False)
    _deadline_at: float | None = field(default=None, init=False, repr=False, compare=False)
    _attempt_depth: int = field(default=0, init=False, repr=False, compare=False)
    _lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False
    )
    _cancel_callbacks: list[Callable[[], None]] = field(
        default_factory=list, init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if self.timeout_seconds is not None:
            self._deadline_at = self.clock() + float(self.timeout_seconds)

    def cancel(self, reason: str | None = None) -> None:
        """Cancel once and tell every registered listener."""
        with self._lock:
            if self.is_cancelled:
                return
            self.is_cancelled = True
            self.cancel_reason = reason
            callbacks = tuple(self._cancel_callbacks)
        for callback in callbacks:
            try:
                callback()
            except Exception:
                LOGGER.debug("cancel listener raised", exc_info=True)

    def add_cancel_callback(self, callback: Callable[[], None]) -> Callable[[], None]:
        """Call ``callback`` on cancellation; returns a remover."""
        with self._lock:
            cancelled = self.is_cancelled
            if not cancelled:
                self._cancel_callbacks.append(callback)
        if cancelled:
            callback()

        def remove() -> None:
            with self._lock:
                if callback in self._cancel_callbacks:
                    self._cancel_callbacks.remove(callback)

        return remove

    @property
    def cancel_callback_count(self) -> int:
        return len(self._cancel_callbacks)

    def remaining_seconds(self) -> float | None:
        if self._deadline_at is None:
            return None
        return max(0.0, self._deadline_at - self.clock())

    def deadline_expired(self) -> bool:
        return self._deadline_at is not None and self.clock() >= self._deadline_at

    @property
    def in_attempt(self) -> bool:
        return self._attempt_depth > 0

    def check_not_stopped(self) -> None:
        """Raise if cancelled or past the deadline."""
        if self.is_cancelled:
            raise LLMTranslationError(TRANSLATION_UNAVAILABLE_NOTICE, reason="cancelled")
        if self.deadline_expired():
            raise LLMTranslationError(TRANSLATION_UNAVAILABLE_NOTICE, reason="timeout")

    def check_can_continue(self) -> None:
        """Raise if cancelled, past the deadline, or out of calls."""
        self.check_not_stopped()
        if self.max_total_calls is not None and self.calls_used >= self.max_total_calls:
            raise LLMTranslationError(
                TRANSLATION_UNAVAILABLE_NOTICE, reason="operation_budget"
            )

    @contextmanager
    def call_attempt(self) -> Iterator[None]:
        """Spend one model call."""
        self.check_can_continue()
        self.calls_used += 1
        self._attempt_depth += 1
        try:
            yield
        finally:
            self._attempt_depth -= 1

    @contextmanager
    def activate(self) -> Iterator[OperationExecutionBudget]:
        """Make this the budget of requests started in the current async context."""
        token = _ACTIVE_BUDGET.set(self)
        try:
            yield self
        finally:
            _ACTIVE_BUDGET.reset(token)


_ACTIVE_BUDGET: ContextVar[OperationExecutionBudget | None] = ContextVar(
    "wuwaterm_operation_budget", default=None
)


def current_execution_budget() -> OperationExecutionBudget | None:
    return _ACTIVE_BUDGET.get()
