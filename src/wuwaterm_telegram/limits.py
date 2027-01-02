"""The per-chat command window and the call and time budget of one operation."""

from __future__ import annotations

import asyncio
from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import logging
import threading
import time
from typing import Awaitable, Callable, Hashable, Iterator, TypeVar

from .outcome import TRANSLATION_UNAVAILABLE_NOTICE, LLMTranslationError


LOGGER = logging.getLogger(__name__)
_T = TypeVar("_T")


DEFAULT_RATE_LIMITER_MAX_KEYS = 4096


class SlidingWindowRateLimiter:
    """At most ``limit`` admissions per key in any ``window_seconds``."""

    def __init__(
        self,
        limit: int = 10,
        window_seconds: float = 60.0,
        *,
        max_keys: int = DEFAULT_RATE_LIMITER_MAX_KEYS,
    ):
        if max_keys < 1:
            raise ValueError("max_keys must be at least 1")
        self.limit = limit
        self.window_seconds = window_seconds
        self.max_keys = max_keys
        self._events: dict[Hashable, deque[float]] = {}
        self._last_sweep: float | None = None

    def _sweep(self, now: float) -> None:
        cutoff = now - self.window_seconds
        stale = [k for k, ev in self._events.items() if not ev or ev[-1] <= cutoff]
        for k in stale:
            del self._events[k]
        self._last_sweep = now

    def allow(self, key: Hashable, now: float | None = None) -> bool:
        now = time.monotonic() if now is None else now
        cutoff = now - self.window_seconds
        if self._events and (
            self._last_sweep is None
            or abs(now - self._last_sweep) >= self.window_seconds
            or (key not in self._events and len(self._events) >= self.max_keys)
        ):
            self._sweep(now)
        events = self._events.get(key)
        if events is not None:
            while events and events[0] <= cutoff:
                events.popleft()
            if not events:
                del self._events[key]
                events = None
        if events is not None and len(events) >= self.limit:
            return False
        if self.limit <= 0:
            return False
        if events is None:
            while len(self._events) >= self.max_keys:
                oldest_key = min(self._events, key=lambda k: self._events[k][-1])
                del self._events[oldest_key]
            events = deque()
            self._events[key] = events
        events.append(now)
        return True

    def retry_after(self, key: Hashable, now: float | None = None) -> float:
        """Seconds until ``key`` is admitted again, without spending a slot."""
        now = time.monotonic() if now is None else now
        cutoff = now - self.window_seconds
        events = self._events.get(key)
        if not events:
            return 0.0
        if events[-1] <= cutoff:
            del self._events[key]
            return 0.0
        live = [at for at in events if at > cutoff]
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

    async def run(self, coro: Awaitable[_T]) -> _T:
        """Await ``coro`` with immediate budget-cancel and total-deadline interrupts.

        Distinguishes cooperative budget cancellation from external task
        cancellation; when both occur concurrently, external ``CancelledError``
        takes precedence.
        """
        try:
            self.check_not_stopped()
            remaining = self.remaining_seconds()
            if remaining is not None and remaining <= 0.0:
                raise LLMTranslationError(TRANSLATION_UNAVAILABLE_NOTICE, reason="timeout")
        except Exception:
            if hasattr(coro, "close"):
                coro.close()  # type: ignore[union-attr]
            raise

        task: asyncio.Task[_T] = asyncio.create_task(coro)  # type: ignore[arg-type]
        cancelled_by_budget = False
        timed_out_by_budget = False
        outer_task = asyncio.current_task()
        initial_cancelling = (
            outer_task.cancelling() if outer_task is not None else 0
        )

        def _on_budget_cancel() -> None:
            nonlocal cancelled_by_budget
            cancelled_by_budget = True
            if not task.done():
                task.cancel()

        remove_cb = self.add_cancel_callback(_on_budget_cancel)
        timer: asyncio.TimerHandle | None = None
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
                if cancelled_by_budget or self.is_cancelled:
                    raise LLMTranslationError(
                        TRANSLATION_UNAVAILABLE_NOTICE, reason="cancelled"
                    ) from None
                if timed_out_by_budget or self.deadline_expired():
                    raise LLMTranslationError(
                        TRANSLATION_UNAVAILABLE_NOTICE, reason="timeout"
                    ) from None
                raise
        finally:
            if timer is not None:
                timer.cancel()
            remove_cb()


_ACTIVE_BUDGET: ContextVar[OperationExecutionBudget | None] = ContextVar(
    "wuwaterm_operation_budget", default=None
)


def current_execution_budget() -> OperationExecutionBudget | None:
    return _ACTIVE_BUDGET.get()
