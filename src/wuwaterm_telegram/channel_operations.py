"""In-memory per-post operation registry and cancel-observable execution budget.

All operation metadata (``operation_id`` and ``content_key``) stays strictly in
process memory: it is never sent to WuwaTerm Core and never persisted to disk.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import hashlib
import json
import logging
import secrets
import time
from typing import Callable, Literal

from wuwaterm.application import OperationExecutionBudget


LOGGER = logging.getLogger(__name__)
CHANNEL_OPERATIONS_KEY = "wuwaterm_channel_operations"

ChannelOperationKind = Literal["original", "edit", "resume"]
ChannelOperationPhase = Literal["translating", "delivering"]


def new_operation_id() -> str:
    """Return a random process-local operation identifier for logs/cancellation."""
    return secrets.token_hex(12)


def compute_content_key(plain: str, html_text: str | None) -> str:
    """Return an in-memory SHA-256 digest covering both plain text and HTML."""
    encoded = json.dumps(
        [plain, html_text],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


_BASE_HAS_CANCEL_CALLBACKS = callable(
    getattr(OperationExecutionBudget, "add_cancel_callback", None)
)


@dataclass
class ChannelOperationBudget(OperationExecutionBudget):
    """``OperationExecutionBudget`` subclass with synchronous cancel callbacks.

    Delegates to ``OperationExecutionBudget``'s native callback list on Core
    versions that provide ``add_cancel_callback`` (avoiding duplicate
    invocation), and maintains a separate fallback list on Core 0.16.x.
    """

    _tg_cancel_callbacks: list[Callable[[], None]] = field(
        default_factory=list, init=False, repr=False, compare=False
    )

    @property
    def cancel_callback_count(self) -> int:
        if _BASE_HAS_CANCEL_CALLBACKS:
            return len(getattr(self, "_cancel_callbacks", ()))
        return len(self._tg_cancel_callbacks)

    def add_cancel_callback(
        self, callback: Callable[[], None]
    ) -> Callable[[], None]:
        if self.is_cancelled:
            _invoke_cancel_callback(callback)
            return _noop_unsubscribe
        if _BASE_HAS_CANCEL_CALLBACKS:
            return super().add_cancel_callback(callback)  # type: ignore[misc]
        self._tg_cancel_callbacks.append(callback)

        def _unsubscribe() -> None:
            self.remove_cancel_callback(callback)

        return _unsubscribe

    def remove_cancel_callback(self, callback: Callable[[], None]) -> None:
        if _BASE_HAS_CANCEL_CALLBACKS:
            callbacks = getattr(self, "_cancel_callbacks", None)
            if isinstance(callbacks, list):
                try:
                    callbacks.remove(callback)
                except ValueError:
                    pass
            return
        try:
            self._tg_cancel_callbacks.remove(callback)
        except ValueError:
            pass

    def cancel(self, reason: str | None = None) -> None:
        was_cancelled = self.is_cancelled
        if _BASE_HAS_CANCEL_CALLBACKS:
            if was_cancelled:
                return
            super().cancel(reason)
            return
        super().cancel(reason)
        if was_cancelled:
            return
        for callback in list(self._tg_cancel_callbacks):
            _invoke_cancel_callback(callback)


def _noop_unsubscribe() -> None:
    return None


def _invoke_cancel_callback(callback: Callable[[], None]) -> None:
    try:
        callback()
    except Exception:  # noqa: BLE001 - never let one callback break cancellation
        LOGGER.debug("execution budget cancel callback raised", exc_info=True)


def add_budget_cancel_callback(
    budget: OperationExecutionBudget,
    callback: Callable[[], None],
) -> Callable[[], None]:
    """Subscribe to cooperative cancellation on any ``OperationExecutionBudget``.

    Works natively with ``ChannelOperationBudget`` and also supports plain
    Core ``OperationExecutionBudget`` instances passed directly to backends.
    """
    add_fn = getattr(budget, "add_cancel_callback", None)
    if callable(add_fn):
        return add_fn(callback)
    if budget.is_cancelled:
        _invoke_cancel_callback(callback)
        return _noop_unsubscribe

    callbacks: list[Callable[[], None]] | None = getattr(
        budget, "_tg_cancel_callbacks", None
    )
    if callbacks is None:
        callbacks = []
        setattr(budget, "_tg_cancel_callbacks", callbacks)
        orig_cancel = budget.cancel

        def _wrapped_cancel(reason: str | None = None) -> None:
            was_cancelled = budget.is_cancelled
            orig_cancel(reason)
            if was_cancelled:
                return
            for cb in list(callbacks):
                _invoke_cancel_callback(cb)

        setattr(budget, "cancel", _wrapped_cancel)

    callbacks.append(callback)

    def _unsubscribe() -> None:
        try:
            callbacks.remove(callback)
        except ValueError:
            pass

    return _unsubscribe


@dataclass
class ChannelOperation:
    operation_id: str
    post_key: tuple[int, int]
    update_id: int | None
    kind: ChannelOperationKind
    content_key: str
    budget: OperationExecutionBudget
    phase: ChannelOperationPhase = "translating"


class ChannelOperationRegistry:
    """Track active per-post channel operations for safe phase transition and abort."""

    def __init__(self, *, clock: Callable[[], float] = time.monotonic) -> None:
        self._clock = clock
        self._ops: dict[tuple[int, int], list[ChannelOperation]] = {}
        self._release_events: dict[str, asyncio.Event] = {}

    @property
    def clock(self) -> Callable[[], float]:
        return self._clock

    def register(self, operation: ChannelOperation) -> None:
        bucket = self._ops.setdefault(operation.post_key, [])
        if any(existing is operation for existing in bucket):
            return
        bucket.append(operation)
        self._release_events[operation.operation_id] = asyncio.Event()

    def release(self, operation: ChannelOperation) -> bool:
        """Remove ``operation`` only by object identity so old tasks never drop new ones."""
        bucket = self._ops.get(operation.post_key)
        removed = False
        if bucket is not None:
            for index, existing in enumerate(bucket):
                if existing is operation:
                    del bucket[index]
                    removed = True
                    break
            if not bucket:
                self._ops.pop(operation.post_key, None)
        event = self._release_events.pop(operation.operation_id, None)
        if event is not None:
            event.set()
        return removed

    def enter_delivering(self, operation: ChannelOperation) -> bool:
        """Atomically verify non-cancellation and switch phase to ``delivering``.

        No ``await`` occurs between the cancellation check and phase switch, so
        an edit arriving afterwards cannot abort an operation that has started
        delivery.
        """
        if operation.budget.is_cancelled:
            return False
        bucket = self._ops.get(operation.post_key)
        if bucket is None or not any(existing is operation for existing in bucket):
            return False
        operation.phase = "delivering"
        return True

    def abort_superseded(
        self,
        post_key: tuple[int, int],
        *,
        new_update_id: int | None,
        new_content_key: str,
        reason: str = "superseded_by_edit",
        allowed_kinds: frozenset[ChannelOperationKind] | None = None,
    ) -> list[ChannelOperation]:
        """Abort translating operations for ``post_key`` superseded by a newer edit."""
        if new_update_id is None or not new_content_key:
            return []
        bucket = self._ops.get(post_key)
        if not bucket:
            return []
        aborted: list[ChannelOperation] = []
        for op in list(bucket):
            if op.phase != "translating":
                continue
            if op.kind == "resume":
                continue
            if allowed_kinds is not None and op.kind not in allowed_kinds:
                continue
            if op.update_id is None or new_update_id <= op.update_id:
                continue
            if op.content_key == new_content_key:
                continue
            if op.budget.is_cancelled:
                continue
            op.budget.cancel(reason)
            aborted.append(op)
        return aborted

    async def wait_released(
        self, operation: ChannelOperation, *, timeout: float | None = None
    ) -> bool:
        event = self._release_events.get(operation.operation_id)
        if event is None:
            return True
        if timeout is None:
            await event.wait()
            return True
        try:
            await asyncio.wait_for(event.wait(), timeout=timeout)
            return True
        except asyncio.TimeoutError:
            return False

    def is_delivering(self, operation: ChannelOperation) -> bool:
        """True when ``operation`` is still registered and in ``delivering`` phase."""
        if operation.phase != "delivering":
            return False
        bucket = self._ops.get(operation.post_key)
        return bucket is not None and any(existing is operation for existing in bucket)

    def abort_translating(
        self, *, reason: str = "shutdown"
    ) -> list[ChannelOperation]:
        """Cancel all active operations still in ``translating`` phase."""
        aborted: list[ChannelOperation] = []
        for bucket in list(self._ops.values()):
            for op in list(bucket):
                if op.phase != "translating":
                    continue
                if op.budget.is_cancelled:
                    continue
                op.budget.cancel(reason)
                aborted.append(op)
        return aborted

    def get_delivering(self) -> list[ChannelOperation]:
        """Return all active operations currently in ``delivering`` phase."""
        delivering: list[ChannelOperation] = []
        for bucket in self._ops.values():
            for op in bucket:
                if op.phase == "delivering":
                    delivering.append(op)
        return delivering

    def get_active(self, post_key: tuple[int, int]) -> list[ChannelOperation]:
        return list(self._ops.get(post_key, ()))

    def active_count(self) -> int:
        return sum(len(bucket) for bucket in self._ops.values())
