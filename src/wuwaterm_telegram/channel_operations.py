"""In-memory per-post operation registry and cancel-observable execution budget.

All operation metadata stays strictly in process memory: never sent to Core or
persisted to disk.
"""

from __future__ import annotations

import asyncio
from contextlib import suppress
from dataclasses import dataclass
import hashlib
import json
import secrets
import time
from typing import Callable, Literal

from .limits import OperationExecutionBudget

CHANNEL_OPERATIONS_KEY = "wuwaterm_channel_operations"
ChannelOperationKind = Literal["original", "edit", "resume"]
ChannelOperationPhase = Literal["translating", "delivering"]


def new_operation_id() -> str:
    return secrets.token_hex(12)


def compute_content_key(plain: str, html_text: str | None) -> str:
    encoded = json.dumps([plain, html_text], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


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

    def _has(self, operation: ChannelOperation) -> bool:
        return any(existing is operation for existing in self._ops.get(operation.post_key, ()))

    def register(self, operation: ChannelOperation) -> None:
        bucket = self._ops.setdefault(operation.post_key, [])
        if not any(existing is operation for existing in bucket):
            bucket.append(operation)
            self._release_events[operation.operation_id] = asyncio.Event()

    def release(self, operation: ChannelOperation) -> bool:
        bucket = self._ops.get(operation.post_key)
        removed = False
        if bucket is not None:
            for idx, existing in enumerate(bucket):
                if existing is operation:
                    del bucket[idx]
                    removed = True
                    break
            if not bucket:
                self._ops.pop(operation.post_key, None)
        if (event := self._release_events.pop(operation.operation_id, None)) is not None:
            event.set()
        return removed

    def enter_delivering(self, operation: ChannelOperation) -> bool:
        if operation.budget.is_cancelled or not self._has(operation):
            return False
        operation.phase = "delivering"
        return True

    def abort_superseded(
        self, post_key: tuple[int, int], *, new_update_id: int | None, new_content_key: str,
        reason: str = "superseded_by_edit", allowed_kinds: frozenset[ChannelOperationKind] | None = None,
    ) -> list[ChannelOperation]:
        if new_update_id is None or not new_content_key:
            return []
        aborted = [
            op for op in list(self._ops.get(post_key, ()))
            if op.phase == "translating" and op.kind != "resume" and not op.budget.is_cancelled
            and (allowed_kinds is None or op.kind in allowed_kinds)
            and op.update_id is not None and new_update_id > op.update_id
            and op.content_key != new_content_key
        ]
        for op in aborted:
            op.budget.cancel(reason)
        return aborted

    async def wait_released(self, operation: ChannelOperation, *, timeout: float | None = None) -> bool:
        if (event := self._release_events.get(operation.operation_id)) is None:
            return True
        if timeout is None:
            await event.wait()
            return True
        with suppress(asyncio.TimeoutError):
            await asyncio.wait_for(event.wait(), timeout=timeout)
            return True
        return False

    def is_delivering(self, operation: ChannelOperation) -> bool:
        return operation.phase == "delivering" and self._has(operation)

    def abort_translating(self, *, reason: str = "shutdown") -> list[ChannelOperation]:
        aborted = [op for b in list(self._ops.values()) for op in list(b) if op.phase == "translating" and not op.budget.is_cancelled]
        for op in aborted:
            op.budget.cancel(reason)
        return aborted

    def get_delivering(self) -> list[ChannelOperation]:
        return [op for b in self._ops.values() for op in b if op.phase == "delivering"]

    def get_active(self, post_key: tuple[int, int]) -> list[ChannelOperation]:
        return list(self._ops.get(post_key, ()))

    def active_count(self) -> int:
        return sum(len(b) for b in self._ops.values())
