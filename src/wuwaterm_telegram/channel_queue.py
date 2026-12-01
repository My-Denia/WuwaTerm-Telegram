"""Bounded, recoverable channel translation retry queue with five-stage delivery tracking.

Explicit single-enum task/delivery state machine:
    pending -> translating -> delivering -> completed
                                         -> delivery_unknown (never auto-resent)
                           -> pending    (cancel during translating, or backoff retry)
            -> failed / expired          (terminal task states)
    delivering -> pending                (explicit 429 RetryAfter when no prior chunk is unknown)

Write-ahead delivery durability & crash recovery:
- When disk persistence is enabled, ``_persist()`` returns ``bool`` and
  ``DELIVERING`` must be persisted BEFORE the first Bot API call; if saving
  fails, nothing is sent.
- Disk schema stays at ``QUEUE_SCHEMA_VERSION = 1``:
  - ``tasks`` stores only ``pending`` and ``translating`` tasks.
  - ``deliveries`` stores ``delivering`` and ``delivery_unknown`` records
    without message text (chat/message metadata, reason, expiry).
  - ``supersede`` keeps newer edits arriving while a post is active; on
    recovery, unknown delivery records are checked before promoting edits.
  - Legacy ``in_flight`` entries without proof of full delivery in reply index
    transition to ``delivery_unknown`` on load.

Privacy & self-hosting invariants:
- Pure in-memory bounded queue by default (``storage_path=None``).
- Optional disk persistence requires explicit opt-in, writes atomically with
  ``0o600`` permissions, enforces ``ttl_seconds``, ``max_size``, and a separate
  ``unknown_max_size`` cap (never evicting valid unknown records), and wipes
  message text immediately on completion, failure, unknown transition, or
  expiration.
- Message text is NEVER stored in unknown records or written to logs / ``/status``.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass
from enum import Enum
import json
import logging
import math
import os
from pathlib import Path
import tempfile
import time
from typing import TYPE_CHECKING, Awaitable, Callable

from wuwaterm.logging_utils import redact_id, safe_error_type

if TYPE_CHECKING:
    from .channel_reply_index import ChannelReplyIndex


LOGGER = logging.getLogger(__name__)
QUEUE_SCHEMA_VERSION = 1
DEFAULT_QUEUE_MAX_SIZE = 128
DEFAULT_QUEUE_TTL_SECONDS = 3600.0
DEFAULT_QUEUE_MAX_ATTEMPTS = 5
DEFAULT_QUEUE_BASE_BACKOFF_SECONDS = 5.0
DEFAULT_QUEUE_MAX_BACKOFF_SECONDS = 120.0
DEFAULT_QUEUE_POLL_INTERVAL_SECONDS = 1.0
DEFAULT_DELIVERY_UNKNOWN_MAX_SIZE = 256
# Must stay strictly shorter than Docker's default 10s stop grace period.
DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS = 5.0


class ChannelTaskState(str, Enum):
    PENDING = "pending"
    TRANSLATING = "translating"
    DELIVERING = "delivering"
    COMPLETED = "completed"
    DELIVERY_UNKNOWN = "delivery_unknown"
    FAILED = "failed"
    EXPIRED = "expired"


_VALID_PERSISTED_TASK_STATES = frozenset(
    {
        ChannelTaskState.PENDING.value,
        ChannelTaskState.TRANSLATING.value,
    }
)
_VALID_PERSISTED_SUPERSEDE_STATES = frozenset(
    {
        ChannelTaskState.PENDING.value,
    }
)
_VALID_PERSISTED_DELIVERY_STATES = frozenset(
    {
        ChannelTaskState.DELIVERING.value,
        ChannelTaskState.DELIVERY_UNKNOWN.value,
    }
)


def _require_strict_int(item: dict, key: str) -> int:
    value = item[key]
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{key} must be int")
    return value


def _optional_strict_int(
    item: dict,
    key: str,
    *,
    default: int | None = None,
    minimum: int | None = None,
    allow_none: bool = False,
) -> int | None:
    if key not in item:
        return default
    value = item[key]
    if value is None:
        if allow_none:
            return default
        raise TypeError(f"{key} must not be null")
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{key} must be int")
    if minimum is not None and value < minimum:
        raise ValueError(f"{key} must be >= {minimum}")
    return value


def _require_finite_float(item: dict, key: str) -> float:
    value = item[key]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{key} must be number")
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{key} must be finite")
    return result


def _optional_finite_float(
    item: dict,
    key: str,
    *,
    default: float | None = None,
    allow_none: bool = False,
) -> float | None:
    if key not in item:
        return default
    value = item[key]
    if value is None:
        if allow_none:
            return default
        raise TypeError(f"{key} must not be null")
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{key} must be number")
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{key} must be finite")
    return result


def _require_str(item: dict, key: str, *, non_empty: bool = False) -> str:
    value = item[key]
    if not isinstance(value, str):
        raise TypeError(f"{key} must be str")
    if non_empty and not value:
        raise ValueError(f"{key} must be non-empty")
    return value


def _optional_str(
    item: dict,
    key: str,
    *,
    default: str | None = None,
    allow_none: bool = False,
) -> str | None:
    if key not in item:
        return default
    value = item[key]
    if value is None:
        if allow_none:
            return default
        raise TypeError(f"{key} must not be null")
    if not isinstance(value, str):
        raise TypeError(f"{key} must be str")
    return value


def _optional_bool(item: dict, key: str, *, default: bool = False) -> bool:
    if key not in item:
        return default
    value = item[key]
    if not isinstance(value, bool):
        raise TypeError(f"{key} must be bool")
    return value


@dataclass
class ChannelTask:
    """One queued channel translation task."""

    task_id: str
    chat_id: int
    message_id: int
    chat_type: str
    plain: str
    html: str | None
    is_edit: bool
    update_id: int | None
    message_date_ts: float | None
    length_limit: int
    state: ChannelTaskState
    attempts: int
    created_at: float
    updated_at: float
    next_attempt_at: float
    expires_at: float
    last_reason: str = ""
    lease_id: int | None = None

    @property
    def post_key(self) -> tuple[int, int]:
        return (self.chat_id, self.message_id)


@dataclass
class DeliveryRecord:
    """Body-free write-ahead delivery / unknown-outcome record."""

    chat_id: int
    message_id: int
    state: ChannelTaskState  # DELIVERING or DELIVERY_UNKNOWN
    is_edit: bool
    update_id: int | None
    message_date_ts: float | None
    recorded_at: float
    updated_at: float
    expires_at: float
    reason: str = ""
    expected_chunks: int | None = None
    lease_id: int | None = None
    source: str = "queue"  # "queue" | "direct" | "legacy_in_flight"
    chat_type: str = "supergroup"
    length_limit: int = 4096

    @property
    def post_key(self) -> tuple[int, int]:
        return (self.chat_id, self.message_id)


@dataclass(frozen=True)
class DeliveryStartResult:
    """Outcome of the write-ahead ``begin_delivery`` gate."""

    ok: bool
    reason: str = ""
    record: DeliveryRecord | None = None


@dataclass(frozen=True)
class ChannelQueueStats:
    """Privacy-safe aggregate counters for /status."""

    pending: int
    in_flight: int
    completed: int
    failed: int
    expired: int
    superseded: int
    dropped_overflow: int
    persistence_enabled: bool
    translating: int = 0
    delivering: int = 0
    delivery_unknown: int = 0
    unknown_cap: int = DEFAULT_DELIVERY_UNKNOWN_MAX_SIZE
    unknown_full: bool = False
    unknown_reasons: tuple[tuple[str, int], ...] = ()
    dropped_unknown_cap: int = 0
    persist_failures: int = 0
    last_persist_ok: bool | None = None
    persistence_corrupt: bool = False
    persistence_error: str = ""
    dropped_persistence_locked: int = 0


@dataclass(frozen=True)
class TaskExecutionOutcome:
    """Result returned by a queue consumer callback."""

    status: str  # "completed" | "retry" | "delivery_unknown" | "failed" | "expired"
    reason: str = ""


TaskExecutor = Callable[[ChannelTask], Awaitable[TaskExecutionOutcome]]


def _is_older_or_same_version(
    incoming_update_id: int | None, existing_update_id: int | None
) -> bool:
    if incoming_update_id is None or existing_update_id is None:
        return False
    return incoming_update_id <= existing_update_id


def _wipe_task(task: ChannelTask, terminal_state: ChannelTaskState) -> None:
    task.state = terminal_state
    task.plain = ""
    task.html = None


class ChannelTaskQueue:
    """Bounded, deduplicating, version-ordered, crash-safe channel queue."""

    def __init__(
        self,
        *,
        max_size: int = DEFAULT_QUEUE_MAX_SIZE,
        ttl_seconds: float = DEFAULT_QUEUE_TTL_SECONDS,
        post_max_age_seconds: float | None = None,
        max_attempts: int = DEFAULT_QUEUE_MAX_ATTEMPTS,
        base_backoff_seconds: float = DEFAULT_QUEUE_BASE_BACKOFF_SECONDS,
        max_backoff_seconds: float = DEFAULT_QUEUE_MAX_BACKOFF_SECONDS,
        unknown_max_size: int = DEFAULT_DELIVERY_UNKNOWN_MAX_SIZE,
        shutdown_delivery_grace_seconds: float = DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS,
        storage_path: str | Path | None = None,
        reply_index: ChannelReplyIndex | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        if max_size < 1:
            raise ValueError("max_size must be at least 1")
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        if post_max_age_seconds is not None and post_max_age_seconds <= 0:
            raise ValueError("post_max_age_seconds must be positive")
        if max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if base_backoff_seconds < 0:
            raise ValueError("base_backoff_seconds must be non-negative")
        if max_backoff_seconds < base_backoff_seconds:
            raise ValueError("max_backoff_seconds must be >= base_backoff_seconds")
        if unknown_max_size < 1:
            raise ValueError("unknown_max_size must be at least 1")
        if shutdown_delivery_grace_seconds <= 0:
            raise ValueError("shutdown_delivery_grace_seconds must be positive")

        self.max_size = max_size
        self.ttl_seconds = float(ttl_seconds)
        self.post_max_age_seconds = (
            float(post_max_age_seconds) if post_max_age_seconds is not None else None
        )
        self.max_attempts = max_attempts
        self.base_backoff_seconds = float(base_backoff_seconds)
        self.max_backoff_seconds = float(max_backoff_seconds)
        self.unknown_max_size = unknown_max_size
        self.shutdown_delivery_grace_seconds = float(shutdown_delivery_grace_seconds)
        self.storage_path = Path(storage_path) if storage_path is not None else None
        self._reply_index = reply_index
        self._clock = clock

        self._tasks: dict[tuple[int, int], ChannelTask] = {}
        # Newer edits arriving while a post is active wait here until the
        # active execution settles, then promote immediately to PENDING unless
        # blocked by a DELIVERY_UNKNOWN record.
        self._pending_supersede: dict[tuple[int, int], ChannelTask] = {}
        # Body-free records for active DELIVERING and retained DELIVERY_UNKNOWN posts.
        self._deliveries: dict[tuple[int, int], DeliveryRecord] = {}
        self._counts: Counter[str] = Counter()
        self._persist_failures = 0
        self._last_persist_ok: bool | None = None
        self._load_error: str | None = None
        self._next_lease_id = 0
        self._wakeup = asyncio.Event()
        self._expiry_wakeup = asyncio.Event()
        self._worker_task: asyncio.Task | None = None
        self._sweeper_task: asyncio.Task | None = None
        self._active_exec_task: asyncio.Task[TaskExecutionOutcome] | None = None
        self._active_exec_item: tuple[ChannelTask, int | None] | None = None
        self._stop_requested = False
        self._stopped = False
        self._stop_lock = asyncio.Lock()

        if self.storage_path is not None:
            self._load()

    def persistence_enabled(self) -> bool:
        return self.storage_path is not None

    def is_persistence_corrupt(self) -> bool:
        """True when an existing queue file failed to load and delivery is fail-closed."""
        return self._load_error is not None

    def persistence_error(self) -> str | None:
        return self._load_error

    def reset_corrupt_persistence(self, *, backup: bool = True) -> tuple[bool, str]:
        """Owner-explicit recovery from corrupt persistence: preserve backup, then reset."""
        if self._load_error is None:
            return False, "not_corrupt"
        if self.storage_path is None:
            self._load_error = None
            return True, "reset"
        prev_error = self._load_error
        backup_path: Path | None = None
        try:
            if backup and self.storage_path.exists():
                stamp = int(self._clock())
                backup_path = self.storage_path.with_name(
                    f"{self.storage_path.name}.corrupt.{stamp}.bak"
                )
                suffix = 1
                while backup_path.exists():
                    backup_path = self.storage_path.with_name(
                        f"{self.storage_path.name}.corrupt.{stamp}.{suffix}.bak"
                    )
                    suffix += 1
                os.replace(self.storage_path, backup_path)
            elif self.storage_path.exists():
                self.storage_path.unlink()
        except OSError as exc:
            LOGGER.error(
                "channel_queue failed to archive corrupt persistence file error_type=%s",
                safe_error_type(exc),
            )
            return False, "backup_failed"

        self._load_error = None
        if not self._persist():
            # Restore original corrupt file if clean write fails so evidence is kept.
            if backup_path is not None and backup_path.exists():
                try:
                    os.replace(backup_path, self.storage_path)
                except OSError:
                    pass
            self._load_error = prev_error
            return False, "persist_failed"
        LOGGER.warning("channel_queue corrupt persistence archived and reset by owner")
        return True, "reset"

    def backoff_delay(self, attempts: int) -> float:
        exponent = max(0, attempts - 1)
        return min(
            self.max_backoff_seconds,
            self.base_backoff_seconds * (2**exponent),
        )

    def _post_horizon_seconds(self) -> float:
        return (
            self.post_max_age_seconds
            if self.post_max_age_seconds is not None
            else self.ttl_seconds
        )

    def _compute_deadline(
        self, now: float, message_date_ts: float | None
    ) -> float | None:
        """Compute queue deadline separating queue TTL from post age horizon."""
        deadline = now + self.ttl_seconds
        if message_date_ts is not None and self.post_max_age_seconds is not None:
            post_deadline = message_date_ts + self.post_max_age_seconds
            if post_deadline <= now:
                return None
            deadline = min(deadline, post_deadline)
        return deadline

    def _compute_delivery_expiry(
        self, now: float, message_date_ts: float | None
    ) -> float:
        """Compute unknown-record retention horizon (post validity window)."""
        horizon = self._post_horizon_seconds()
        if message_date_ts is not None:
            return message_date_ts + horizon
        return now + horizon

    def _reply_index_proves_complete(
        self,
        reply_index: ChannelReplyIndex | None,
        *,
        chat_id: int,
        message_id: int,
        is_edit: bool,
        expected_chunks: int | None,
        now: float,
    ) -> bool:
        """True iff ``reply_index`` conclusively proves all chunks were delivered.

        An existing reply ID NEVER proves that a subsequent edit succeeded.
        Partial chunks never prove the next chunk was not sent.
        """
        if is_edit or reply_index is None:
            return False
        reply_ids = reply_index.get_many(chat_id, message_id, now=now)
        if not reply_ids:
            return False
        if reply_index.is_partial_delivery(chat_id, message_id, now=now):
            return False
        if expected_chunks is not None and len(reply_ids) < expected_chunks:
            return False
        return True

    def reconcile_with_reply_index(
        self,
        reply_index: ChannelReplyIndex,
        *,
        now: float | None = None,
    ) -> bool:
        """Reconcile recovered delivery records against ``reply_index``."""
        self._reply_index = reply_index
        now = self._clock() if now is None else now
        changed = False
        for key, rec in list(self._deliveries.items()):
            if rec.expires_at <= now:
                self._deliveries.pop(key, None)
                changed = True
                continue
            if self._reply_index_proves_complete(
                reply_index,
                chat_id=rec.chat_id,
                message_id=rec.message_id,
                is_edit=rec.is_edit,
                expected_chunks=rec.expected_chunks,
                now=now,
            ):
                self._deliveries.pop(key, None)
                self._counts["completed"] += 1
                changed = True
                LOGGER.info(
                    "channel_queue action=reconciled_completed chat=%s message=%s",
                    redact_id(rec.chat_id),
                    redact_id(rec.message_id),
                )
        if changed:
            self._persist(now=now)
        return changed

    def is_unknown_cap_reached(
        self,
        *,
        chat_id: int | None = None,
        message_id: int | None = None,
        now: float | None = None,
    ) -> bool:
        """True when unknown/delivering slots are full and cannot accept a new post."""
        now = self._clock() if now is None else now
        self.prune_expired(now=now)
        if chat_id is not None and message_id is not None:
            if (chat_id, message_id) in self._deliveries:
                return False
        return len(self._deliveries) >= self.unknown_max_size

    def has_delivery_unknown(
        self, chat_id: int, message_id: int, *, now: float | None = None
    ) -> bool:
        return self.get_delivery_unknown(chat_id, message_id, now=now) is not None

    def get_delivery_unknown(
        self, chat_id: int, message_id: int, *, now: float | None = None
    ) -> DeliveryRecord | None:
        now = self._clock() if now is None else now
        key = (chat_id, message_id)
        rec = self._deliveries.get(key)
        if rec is None:
            return None
        if rec.state != ChannelTaskState.DELIVERY_UNKNOWN:
            return None
        if rec.expires_at <= now:
            self._deliveries.pop(key, None)
            self._persist(now=now)
            return None
        return rec

    def get_delivery_record(
        self, chat_id: int, message_id: int, *, now: float | None = None
    ) -> DeliveryRecord | None:
        now = self._clock() if now is None else now
        key = (chat_id, message_id)
        rec = self._deliveries.get(key)
        if rec is None:
            return None
        if rec.state != ChannelTaskState.DELIVERING and rec.expires_at <= now:
            self._deliveries.pop(key, None)
            self._persist(now=now)
            return None
        return rec

    def list_delivery_unknown(
        self, *, chat_id: int | None = None, now: float | None = None
    ) -> list[DeliveryRecord]:
        """Return active body-free DELIVERY_UNKNOWN records for admin inspection."""
        now = self._clock() if now is None else now
        self.prune_expired(now=now)
        records = [
            rec
            for rec in self._deliveries.values()
            if rec.state == ChannelTaskState.DELIVERY_UNKNOWN
            and (chat_id is None or rec.chat_id == chat_id)
        ]
        records.sort(key=lambda r: (r.recorded_at, r.chat_id, r.message_id))
        return records

    def discard_delivery_unknown(
        self, chat_id: int, message_id: int, *, now: float | None = None
    ) -> tuple[bool, str]:
        """Admin-explicit discard of one DELIVERY_UNKNOWN record (fail-closed)."""
        if self._load_error is not None:
            return False, "persistence_corrupt"
        now = self._clock() if now is None else now
        self.prune_expired(now=now)
        key = (chat_id, message_id)
        rec = self._deliveries.get(key)
        if rec is None or rec.state != ChannelTaskState.DELIVERY_UNKNOWN:
            return False, "not_found"
        self._deliveries.pop(key, None)
        if not self._persist(now=now):
            self._deliveries[key] = rec
            return False, "persist_failed"
        LOGGER.info(
            "channel_queue action=admin_discard_unknown chat=%s message=%s",
            redact_id(chat_id),
            redact_id(message_id),
        )
        return True, "discarded"

    def is_delivery_lease_valid(
        self,
        chat_id: int,
        message_id: int,
        *,
        lease_id: int | None,
        now: float | None = None,
    ) -> bool:
        """Verify that a queued task still holds its active lease before sending."""
        if lease_id is None:
            return True
        now = self._clock() if now is None else now
        task = self._matches_lease((chat_id, message_id), lease_id=lease_id)
        if task is None:
            return False
        if task.expires_at <= now:
            return False
        return task.state in {
            ChannelTaskState.TRANSLATING,
            ChannelTaskState.DELIVERING,
        }

    def begin_delivery(
        self,
        *,
        chat_id: int,
        message_id: int,
        is_edit: bool,
        update_id: int | None,
        message_date_ts: float | None,
        expected_chunks: int | None = None,
        lease_id: int | None = None,
        source: str = "direct",
        chat_type: str = "supergroup",
        length_limit: int = 4096,
        allow_known_edit: bool = False,
        allow_explicit_resend: bool = False,
        now: float | None = None,
    ) -> DeliveryStartResult:
        """Write-ahead transition to ``DELIVERING`` before the first Bot API call.

        Persists ``DELIVERING`` (without post body) when persistence is enabled.
        If persistence fails, rolls back in-memory state and refuses sending.
        """
        now = self._clock() if now is None else now
        if self._load_error is not None:
            self._counts["dropped_persistence_locked"] += 1
            LOGGER.error(
                "channel_queue action=rejected_persistence_corrupt chat=%s message=%s "
                "source=%s error=%s",
                redact_id(chat_id),
                redact_id(message_id),
                source,
                self._load_error,
            )
            return DeliveryStartResult(False, "persistence_corrupt")
        self.prune_expired(now=now)
        key = (chat_id, message_id)

        task: ChannelTask | None = None
        if lease_id is not None:
            task = self._matches_lease(key, lease_id=lease_id)
            if (
                task is None
                or task.expires_at <= now
                or task.state
                not in {ChannelTaskState.TRANSLATING, ChannelTaskState.DELIVERING}
            ):
                return DeliveryStartResult(False, "lease_invalid")

        existing_rec = self._deliveries.get(key)
        if (
            existing_rec is not None
            and existing_rec.state == ChannelTaskState.DELIVERY_UNKNOWN
            and not allow_known_edit
            and not allow_explicit_resend
        ):
            return DeliveryStartResult(False, "delivery_unknown_blocked")

        if existing_rec is None and len(self._deliveries) >= self.unknown_max_size:
            self._counts["dropped_unknown_cap"] += 1
            LOGGER.warning(
                "channel_queue action=rejected_unknown_cap chat=%s message=%s "
                "source=%s deliveries=%s cap=%s",
                redact_id(chat_id),
                redact_id(message_id),
                source,
                len(self._deliveries),
                self.unknown_max_size,
            )
            return DeliveryStartResult(False, "unknown_cap_reached")

        expires_at = self._compute_delivery_expiry(now, message_date_ts)
        if expires_at <= now:
            return DeliveryStartResult(False, "expired")

        prev_rec = existing_rec
        prev_task_state = task.state if task is not None else None
        prev_task_updated = task.updated_at if task is not None else None

        new_rec = DeliveryRecord(
            chat_id=chat_id,
            message_id=message_id,
            state=ChannelTaskState.DELIVERING,
            is_edit=is_edit,
            update_id=update_id,
            message_date_ts=message_date_ts,
            recorded_at=prev_rec.recorded_at if prev_rec is not None else now,
            updated_at=now,
            expires_at=expires_at,
            reason="delivering",
            expected_chunks=expected_chunks,
            lease_id=lease_id,
            source=source,
            chat_type=chat_type,
            length_limit=length_limit,
        )
        self._deliveries[key] = new_rec
        if task is not None:
            task.state = ChannelTaskState.DELIVERING
            task.updated_at = now

        if not self._persist(now=now):
            if prev_rec is None:
                self._deliveries.pop(key, None)
            else:
                self._deliveries[key] = prev_rec
            if task is not None and prev_task_state is not None:
                task.state = prev_task_state
                assert prev_task_updated is not None
                task.updated_at = prev_task_updated
            LOGGER.warning(
                "channel_queue action=delivering_persist_failed chat=%s message=%s source=%s",
                redact_id(chat_id),
                redact_id(message_id),
                source,
            )
            return DeliveryStartResult(False, "persist_failed")

        LOGGER.info(
            "channel_queue action=delivering chat=%s message=%s edit=%s source=%s chunks=%s",
            redact_id(chat_id),
            redact_id(message_id),
            is_edit,
            source,
            expected_chunks,
        )
        return DeliveryStartResult(True, "ok", new_rec)

    def update_delivery_expected_chunks(
        self,
        chat_id: int,
        message_id: int,
        expected_chunks: int,
        *,
        lease_id: int | None = None,
        now: float | None = None,
    ) -> bool:
        """Persist updated chunk count (e.g. after HTML->plain fallback) before sending."""
        now = self._clock() if now is None else now
        key = (chat_id, message_id)
        rec = self._deliveries.get(key)
        if rec is None or rec.state != ChannelTaskState.DELIVERING:
            return False
        if lease_id is not None and rec.lease_id != lease_id:
            return False
        if rec.expected_chunks == expected_chunks:
            return True
        prev_chunks = rec.expected_chunks
        prev_updated = rec.updated_at
        rec.expected_chunks = expected_chunks
        rec.updated_at = now
        if not self._persist(now=now):
            rec.expected_chunks = prev_chunks
            rec.updated_at = prev_updated
            return False
        return True

    def mark_delivery_unknown(
        self,
        chat_id: int,
        message_id: int,
        *,
        reason: str,
        is_edit: bool = False,
        update_id: int | None = None,
        message_date_ts: float | None = None,
        expected_chunks: int | None = None,
        lease_id: int | None = None,
        source: str = "direct",
        chat_type: str = "supergroup",
        length_limit: int = 4096,
        now: float | None = None,
    ) -> bool:
        """Persist a body-free ``DELIVERY_UNKNOWN`` tombstone; never auto-resent."""
        now = self._clock() if now is None else now
        key = (chat_id, message_id)
        existing_rec = self._deliveries.get(key)
        task = (
            self._matches_lease(key, lease_id=lease_id)
            if lease_id is not None
            else self._tasks.get(key)
        )
        effective_date_ts = message_date_ts
        if effective_date_ts is None and existing_rec is not None:
            effective_date_ts = existing_rec.message_date_ts
        if effective_date_ts is None and task is not None:
            effective_date_ts = task.message_date_ts
        effective_is_edit = (
            existing_rec.is_edit
            if existing_rec is not None
            else (task.is_edit if task is not None else is_edit)
        )
        effective_update_id = (
            update_id
            if update_id is not None
            else (
                existing_rec.update_id
                if existing_rec is not None
                else (task.update_id if task is not None else None)
            )
        )
        effective_chunks = (
            expected_chunks
            if expected_chunks is not None
            else (existing_rec.expected_chunks if existing_rec is not None else None)
        )

        if task is not None:
            self._wipe_and_remove(key, ChannelTaskState.DELIVERY_UNKNOWN, count_key=None)

        # Buffered edits cannot auto-promote past an unknown delivery record.
        buffered = self._pending_supersede.pop(key, None)
        if buffered is not None:
            _wipe_task(buffered, ChannelTaskState.DELIVERY_UNKNOWN)
            LOGGER.warning(
                "channel_queue action=supersede_blocked_by_unknown chat=%s message=%s reason=%s",
                redact_id(chat_id),
                redact_id(message_id),
                reason,
            )

        expires_at = self._compute_delivery_expiry(now, effective_date_ts)
        if expires_at <= now:
            self._deliveries.pop(key, None)
            self._counts["expired"] += 1
            return self._persist(now=now)

        was_unknown = (
            existing_rec is not None
            and existing_rec.state == ChannelTaskState.DELIVERY_UNKNOWN
        )
        self._deliveries[key] = DeliveryRecord(
            chat_id=chat_id,
            message_id=message_id,
            state=ChannelTaskState.DELIVERY_UNKNOWN,
            is_edit=effective_is_edit,
            update_id=effective_update_id,
            message_date_ts=effective_date_ts,
            recorded_at=existing_rec.recorded_at if existing_rec is not None else now,
            updated_at=now,
            expires_at=expires_at,
            reason=reason or "delivery_unknown",
            expected_chunks=effective_chunks,
            lease_id=None,
            source=existing_rec.source if existing_rec is not None else source,
            chat_type=existing_rec.chat_type if existing_rec is not None else chat_type,
            length_limit=(
                existing_rec.length_limit
                if existing_rec is not None
                else length_limit
            ),
        )
        if not was_unknown:
            self._counts["delivery_unknown_recorded"] += 1
        persisted = self._persist(now=now)
        LOGGER.warning(
            "channel_queue action=delivery_unknown chat=%s message=%s edit=%s "
            "reason=%s persisted=%s active_unknown=%s",
            redact_id(chat_id),
            redact_id(message_id),
            effective_is_edit,
            reason,
            persisted,
            self._delivery_unknown_count(),
        )
        return persisted

    def finish_direct_delivery(
        self,
        chat_id: int,
        message_id: int,
        *,
        clear_unknown: bool = False,
        now: float | None = None,
    ) -> None:
        """Clear a direct-path ``DELIVERING`` marker after confirmed outcome."""
        now = self._clock() if now is None else now
        key = (chat_id, message_id)
        rec = self._deliveries.get(key)
        if rec is None:
            return
        if rec.state == ChannelTaskState.DELIVERY_UNKNOWN and not clear_unknown:
            return
        if rec.lease_id is not None:
            return
        self._deliveries.pop(key, None)
        self._persist(now=now)

    def enqueue(
        self,
        *,
        chat_id: int,
        message_id: int,
        chat_type: str,
        plain: str,
        html: str | None,
        is_edit: bool,
        update_id: int | None,
        message_date_ts: float | None,
        length_limit: int,
        reason: str,
        initial_delay_seconds: float | None = None,
    ) -> ChannelTask | None:
        """Enqueue a channel post or merge a newer version for the same post."""
        now = self._clock()
        if self._load_error is not None:
            self._counts["dropped_persistence_locked"] += 1
            LOGGER.error(
                "channel_queue action=rejected_enqueue_persistence_corrupt chat=%s message=%s error=%s",
                redact_id(chat_id),
                redact_id(message_id),
                self._load_error,
            )
            return None
        self.prune_expired(now=now)
        key = (chat_id, message_id)
        if self.has_delivery_unknown(chat_id, message_id, now=now):
            LOGGER.warning(
                "channel_queue action=rejected_delivery_unknown chat=%s message=%s reason=%s",
                redact_id(chat_id),
                redact_id(message_id),
                reason,
            )
            return None
        delay = (
            self.base_backoff_seconds
            if initial_delay_seconds is None
            else max(0.0, float(initial_delay_seconds))
        )
        expires_at = self._compute_deadline(now, message_date_ts)
        if expires_at is None or expires_at <= now:
            self._counts["expired"] += 1
            LOGGER.info(
                "channel_queue action=expired_on_enqueue chat=%s message=%s reason=%s",
                redact_id(chat_id),
                redact_id(message_id),
                reason,
            )
            return None

        existing = self._tasks.get(key)
        if existing is not None:
            if existing.state == ChannelTaskState.PENDING:
                if _is_older_or_same_version(update_id, existing.update_id):
                    LOGGER.info(
                        "channel_queue action=ignored_stale_version chat=%s message=%s",
                        redact_id(chat_id),
                        redact_id(message_id),
                    )
                    return existing
                existing.plain = plain
                existing.html = html
                existing.is_edit = existing.is_edit or is_edit
                if update_id is not None:
                    existing.update_id = update_id
                existing.message_date_ts = message_date_ts
                existing.length_limit = length_limit
                existing.updated_at = now
                existing.next_attempt_at = min(existing.next_attempt_at, now + delay)
                existing.expires_at = expires_at
                existing.last_reason = reason
                self._counts["superseded"] += 1
                self._persist(now=now)
                self._signal_wakeup()
                LOGGER.info(
                    "channel_queue action=superseded chat=%s message=%s reason=%s pending=%s",
                    redact_id(chat_id),
                    redact_id(message_id),
                    reason,
                    self._pending_count(),
                )
                return existing

            # Existing task is TRANSLATING or DELIVERING: retain any strictly
            # newer update so it settles safely after the active execution.
            buffered = self._pending_supersede.get(key)
            latest_known_id = (
                buffered.update_id
                if buffered is not None and buffered.update_id is not None
                else existing.update_id
            )
            if _is_older_or_same_version(update_id, latest_known_id):
                LOGGER.info(
                    "channel_queue action=ignored_stale_inflight_version chat=%s message=%s",
                    redact_id(chat_id),
                    redact_id(message_id),
                )
                return buffered or existing
            replacement = ChannelTask(
                task_id=f"{chat_id}:{message_id}:{int(now * 1000)}",
                chat_id=chat_id,
                message_id=message_id,
                chat_type=chat_type,
                plain=plain,
                html=html,
                is_edit=True if (existing.is_edit or is_edit) else False,
                update_id=update_id,
                message_date_ts=message_date_ts,
                length_limit=length_limit,
                state=ChannelTaskState.PENDING,
                attempts=0,
                created_at=now,
                updated_at=now,
                next_attempt_at=now + delay,
                expires_at=expires_at,
                last_reason=reason,
            )
            if buffered is not None:
                _wipe_task(buffered, ChannelTaskState.COMPLETED)
            self._pending_supersede[key] = replacement
            self._counts["superseded"] += 1
            self._persist(now=now)
            LOGGER.info(
                "channel_queue action=buffered_during_inflight chat=%s message=%s reason=%s",
                redact_id(chat_id),
                redact_id(message_id),
                reason,
            )
            return replacement

        if self.is_unknown_cap_reached(chat_id=chat_id, message_id=message_id, now=now):
            self._counts["dropped_unknown_cap"] += 1
            LOGGER.warning(
                "channel_queue action=dropped_unknown_cap chat=%s message=%s reason=%s "
                "deliveries=%s cap=%s",
                redact_id(chat_id),
                redact_id(message_id),
                reason,
                len(self._deliveries),
                self.unknown_max_size,
            )
            return None

        if len(self._tasks) >= self.max_size:
            self._counts["dropped_overflow"] += 1
            LOGGER.warning(
                "channel_queue action=dropped_overflow chat=%s message=%s reason=%s size=%s",
                redact_id(chat_id),
                redact_id(message_id),
                reason,
                len(self._tasks),
            )
            return None

        task = ChannelTask(
            task_id=f"{chat_id}:{message_id}:{int(now * 1000)}",
            chat_id=chat_id,
            message_id=message_id,
            chat_type=chat_type,
            plain=plain,
            html=html,
            is_edit=is_edit,
            update_id=update_id,
            message_date_ts=message_date_ts,
            length_limit=length_limit,
            state=ChannelTaskState.PENDING,
            attempts=0,
            created_at=now,
            updated_at=now,
            next_attempt_at=now + delay,
            expires_at=expires_at,
            last_reason=reason,
        )
        self._tasks[key] = task
        self._persist(now=now)
        self._signal_wakeup()
        LOGGER.info(
            "channel_queue action=enqueued chat=%s message=%s edit=%s reason=%s pending=%s",
            redact_id(chat_id),
            redact_id(message_id),
            is_edit,
            reason,
            self._pending_count(),
        )
        return task

    def cancel_pending(
        self, chat_id: int, message_id: int, *, update_id: int | None = None
    ) -> bool:
        """Remove a pending (or buffered) task when the post was delivered directly."""
        key = (chat_id, message_id)
        removed = False
        buffered = self._pending_supersede.get(key)
        if buffered is not None and not (
            update_id is not None
            and buffered.update_id is not None
            and buffered.update_id > update_id
        ):
            self._pending_supersede.pop(key, None)
            _wipe_task(buffered, ChannelTaskState.COMPLETED)
            removed = True
        task = self._tasks.get(key)
        if task is not None and task.state == ChannelTaskState.PENDING:
            if not (
                update_id is not None
                and task.update_id is not None
                and task.update_id > update_id
            ):
                self._wipe_and_remove(key, ChannelTaskState.COMPLETED, count_key=None)
                removed = True
        if removed:
            self._persist()
        return removed

    def get(self, chat_id: int, message_id: int) -> ChannelTask | None:
        return self._tasks.get((chat_id, message_id))

    def get_buffered_supersede(self, chat_id: int, message_id: int) -> ChannelTask | None:
        return self._pending_supersede.get((chat_id, message_id))

    def prune_expired(self, *, now: float | None = None) -> int:
        """Expire PENDING/TRANSLATING tasks, buffered supersedes, and expired unknown records.

        Never drops an active ``DELIVERING`` record or promotes a ``supersede``
        while ``DELIVERING`` or non-expired ``DELIVERY_UNKNOWN`` exists for the
        same post key.
        """
        now = self._clock() if now is None else now
        expired_count = 0
        expired_deliveries = [
            key
            for key, rec in self._deliveries.items()
            if rec.state != ChannelTaskState.DELIVERING and rec.expires_at <= now
        ]
        for key in expired_deliveries:
            self._deliveries.pop(key, None)
            expired_count += 1

        expired_keys = [
            key
            for key, task in self._tasks.items()
            if task.expires_at <= now
        ]
        for key in expired_keys:
            task = self._tasks[key]
            active_rec = self._deliveries.get(key)
            if task.state == ChannelTaskState.DELIVERING or (
                active_rec is not None
                and active_rec.state == ChannelTaskState.DELIVERING
            ):
                # Never evict an active DELIVERING task before its Bot API call
                # settles; wipe its in-memory body for privacy while keeping the
                # slot and DELIVERING record intact.
                if task.plain or task.html is not None:
                    task.plain = ""
                    task.html = None
                continue
            self._wipe_and_remove(key, ChannelTaskState.EXPIRED, count_key="expired")
            expired_count += 1

        expired_supersede = [
            key
            for key, task in self._pending_supersede.items()
            if task.expires_at <= now
        ]
        for key in expired_supersede:
            buffered = self._pending_supersede.pop(key)
            _wipe_task(buffered, ChannelTaskState.EXPIRED)
            self._counts["expired"] += 1
            expired_count += 1

        # Promote buffered supersedes only when no active task AND no active
        # DELIVERING / valid DELIVERY_UNKNOWN record exists for the same key.
        for key in list(self._pending_supersede):
            if key not in self._tasks:
                self._promote_supersede(key, now=now)

        if expired_count:
            self._persist(now=now)
            LOGGER.info("channel_queue action=expired count=%s", expired_count)
        return expired_count

    def _promote_supersede(self, key: tuple[int, int], *, now: float) -> bool:
        existing_rec = self._deliveries.get(key)
        if existing_rec is not None:
            if existing_rec.state == ChannelTaskState.DELIVERING:
                LOGGER.info(
                    "channel_queue action=supersede_deferred_while_delivering "
                    "chat=%s message=%s",
                    redact_id(key[0]),
                    redact_id(key[1]),
                )
                return False
            if existing_rec.state == ChannelTaskState.DELIVERY_UNKNOWN:
                if existing_rec.expires_at > now:
                    buffered = self._pending_supersede.pop(key, None)
                    if buffered is not None:
                        _wipe_task(buffered, ChannelTaskState.DELIVERY_UNKNOWN)
                        LOGGER.warning(
                            "channel_queue action=supersede_blocked_by_unknown "
                            "chat=%s message=%s",
                            redact_id(key[0]),
                            redact_id(key[1]),
                        )
                    return False
                self._deliveries.pop(key, None)
        buffered = self._pending_supersede.pop(key, None)
        if buffered is None:
            return False
        if buffered.expires_at <= now:
            _wipe_task(buffered, ChannelTaskState.EXPIRED)
            self._counts["expired"] += 1
            return False
        buffered.state = ChannelTaskState.PENDING
        buffered.updated_at = now
        buffered.next_attempt_at = now
        self._tasks[key] = buffered
        self._signal_wakeup()
        LOGGER.info(
            "channel_queue action=promoted_supersede chat=%s message=%s",
            redact_id(key[0]),
            redact_id(key[1]),
        )
        return True

    def _matches_lease(
        self, key: tuple[int, int], *, lease_id: int | None
    ) -> ChannelTask | None:
        task = self._tasks.get(key)
        if task is None:
            return None
        if lease_id is not None and task.lease_id != lease_id:
            return None
        return task

    def lease_due(self, *, now: float | None = None) -> ChannelTask | None:
        """Transition the earliest due pending task to TRANSLATING with a unique lease_id."""
        if self._stop_requested or self._load_error is not None:
            return None
        now = self._clock() if now is None else now
        self.prune_expired(now=now)
        due = [
            task
            for task in self._tasks.values()
            if task.state == ChannelTaskState.PENDING
            and task.next_attempt_at <= now
            and task.post_key not in self._deliveries
        ]
        if not due:
            return None
        due.sort(key=lambda item: (item.next_attempt_at, item.created_at))
        chosen = due[0]
        self._next_lease_id += 1
        chosen.lease_id = self._next_lease_id
        chosen.state = ChannelTaskState.TRANSLATING
        chosen.attempts += 1
        chosen.updated_at = now
        self._persist(now=now)
        return chosen

    def complete(
        self,
        chat_id: int,
        message_id: int,
        *,
        now: float | None = None,
        lease_id: int | None = None,
    ) -> None:
        now = self._clock() if now is None else now
        key = (chat_id, message_id)
        if lease_id is not None:
            task = self._matches_lease(key, lease_id=lease_id)
            if task is None:
                return
        else:
            task = self._tasks.get(key)
        rec = self._deliveries.get(key)
        if rec is not None and (lease_id is None or rec.lease_id in {None, lease_id}):
            self._deliveries.pop(key, None)
        if task is not None:
            self._wipe_and_remove(key, ChannelTaskState.COMPLETED, count_key="completed")
            LOGGER.info(
                "channel_queue action=completed chat=%s message=%s attempts=%s",
                redact_id(chat_id),
                redact_id(message_id),
                task.attempts,
            )
        self._promote_supersede(key, now=now)
        self._persist(now=now)

    def expire(
        self,
        chat_id: int,
        message_id: int,
        *,
        reason: str = "expired",
        now: float | None = None,
        lease_id: int | None = None,
    ) -> None:
        now = self._clock() if now is None else now
        key = (chat_id, message_id)
        if lease_id is not None:
            task = self._matches_lease(key, lease_id=lease_id)
            if task is None:
                return
        else:
            task = self._tasks.get(key)
        rec = self._deliveries.get(key)
        if (
            rec is not None
            and rec.state == ChannelTaskState.DELIVERING
            and (lease_id is None or rec.lease_id in {None, lease_id})
        ):
            self._deliveries.pop(key, None)
        if task is not None:
            task.last_reason = reason
            self._wipe_and_remove(key, ChannelTaskState.EXPIRED, count_key="expired")
            LOGGER.info(
                "channel_queue action=expired chat=%s message=%s reason=%s",
                redact_id(chat_id),
                redact_id(message_id),
                reason,
            )
        self._promote_supersede(key, now=now)
        self._persist(now=now)

    def fail_or_requeue(
        self,
        chat_id: int,
        message_id: int,
        *,
        reason: str,
        retryable: bool = True,
        now: float | None = None,
        lease_id: int | None = None,
    ) -> ChannelTaskState:
        """Retry with exponential backoff or move to terminal failed/expired/unknown state."""
        now = self._clock() if now is None else now
        key = (chat_id, message_id)
        existing_rec = self._deliveries.get(key)
        if (
            existing_rec is not None
            and existing_rec.state == ChannelTaskState.DELIVERY_UNKNOWN
        ):
            # A prior chunk already became unknown: never roll back to PENDING.
            task_to_wipe = (
                self._matches_lease(key, lease_id=lease_id)
                if lease_id is not None
                else self._tasks.get(key)
            )
            if task_to_wipe is not None:
                self._wipe_and_remove(key, ChannelTaskState.DELIVERY_UNKNOWN, count_key=None)
            self._persist(now=now)
            return ChannelTaskState.DELIVERY_UNKNOWN

        if lease_id is not None:
            task = self._matches_lease(key, lease_id=lease_id)
            if task is None:
                return ChannelTaskState.FAILED
        else:
            task = self._tasks.get(key)
        if (
            existing_rec is not None
            and existing_rec.state == ChannelTaskState.DELIVERING
            and (lease_id is None or existing_rec.lease_id in {None, lease_id})
        ):
            self._deliveries.pop(key, None)
        if task is None:
            if self._promote_supersede(key, now=now):
                self._persist(now=now)
                return ChannelTaskState.PENDING
            return ChannelTaskState.FAILED
        # If a newer edit arrived while this attempt was active, drop the
        # outdated version immediately and promote the newer edit.
        if key in self._pending_supersede:
            self._wipe_and_remove(key, ChannelTaskState.COMPLETED, count_key=None)
            promoted = self._promote_supersede(key, now=now)
            self._persist(now=now)
            return ChannelTaskState.PENDING if promoted else ChannelTaskState.EXPIRED

        task.last_reason = reason
        task.updated_at = now
        if now >= task.expires_at:
            self._wipe_and_remove(key, ChannelTaskState.EXPIRED, count_key="expired")
            self._persist(now=now)
            return ChannelTaskState.EXPIRED
        if retryable and task.attempts < self.max_attempts:
            delay = self.backoff_delay(task.attempts)
            if now + delay >= task.expires_at:
                self._wipe_and_remove(key, ChannelTaskState.EXPIRED, count_key="expired")
                self._persist(now=now)
                return ChannelTaskState.EXPIRED
            task.state = ChannelTaskState.PENDING
            task.lease_id = None
            task.next_attempt_at = now + delay
            self._persist(now=now)
            self._signal_wakeup()
            LOGGER.info(
                "channel_queue action=requeued chat=%s message=%s attempts=%s "
                "delay=%.1fs reason=%s",
                redact_id(chat_id),
                redact_id(message_id),
                task.attempts,
                delay,
                reason,
            )
            return ChannelTaskState.PENDING
        self._wipe_and_remove(key, ChannelTaskState.FAILED, count_key="failed")
        self._persist(now=now)
        LOGGER.warning(
            "channel_queue action=failed chat=%s message=%s attempts=%s reason=%s",
            redact_id(chat_id),
            redact_id(message_id),
            task.attempts,
            reason,
        )
        return ChannelTaskState.FAILED

    async def process_once(
        self, executor: TaskExecutor, *, now: float | None = None
    ) -> bool:
        """Process at most one due task; returns True if a task was executed."""
        if self._stop_requested:
            return False
        task = self.lease_due(now=now)
        if task is None:
            return False
        lease_id = task.lease_id
        exec_task = asyncio.create_task(executor(task))
        self._active_exec_task = exec_task
        self._active_exec_item = (task, lease_id)
        try:
            outcome = await exec_task
        except asyncio.CancelledError:
            current_now = self._clock() if now is None else now
            if not exec_task.done():
                exec_task.cancel()
                try:
                    await exec_task
                except BaseException:
                    pass
            existing_rec = self._deliveries.get(task.post_key)
            in_delivering = (
                task.state == ChannelTaskState.DELIVERING
                or (
                    existing_rec is not None
                    and existing_rec.lease_id == lease_id
                    and existing_rec.state
                    in {ChannelTaskState.DELIVERING, ChannelTaskState.DELIVERY_UNKNOWN}
                )
            )
            if in_delivering:
                self.mark_delivery_unknown(
                    task.chat_id,
                    task.message_id,
                    reason=(
                        existing_rec.reason
                        if existing_rec is not None
                        and existing_rec.state == ChannelTaskState.DELIVERY_UNKNOWN
                        else "cancelled_during_delivery"
                    ),
                    is_edit=task.is_edit,
                    update_id=task.update_id,
                    message_date_ts=task.message_date_ts,
                    lease_id=lease_id,
                    source="queue",
                    chat_type=task.chat_type,
                    length_limit=task.length_limit,
                    now=current_now,
                )
            elif (
                self._tasks.get(task.post_key) is task
                and task.lease_id == lease_id
            ):
                if task.expires_at <= current_now:
                    self.expire(
                        task.chat_id,
                        task.message_id,
                        reason="expired_on_cancel",
                        now=current_now,
                        lease_id=lease_id,
                    )
                else:
                    task.state = ChannelTaskState.PENDING
                    task.lease_id = None
                    task.attempts = max(0, task.attempts - 1)
                    self._persist(now=current_now)
            raise
        except Exception as exc:  # noqa: BLE001 - worker must never crash loop
            current_now = self._clock() if now is None else now
            existing_rec = self._deliveries.get(task.post_key)
            in_delivering = (
                task.state == ChannelTaskState.DELIVERING
                or (
                    existing_rec is not None
                    and existing_rec.lease_id == lease_id
                    and existing_rec.state
                    in {ChannelTaskState.DELIVERING, ChannelTaskState.DELIVERY_UNKNOWN}
                )
            )
            if in_delivering:
                self.mark_delivery_unknown(
                    task.chat_id,
                    task.message_id,
                    reason=safe_error_type(exc),
                    is_edit=task.is_edit,
                    update_id=task.update_id,
                    message_date_ts=task.message_date_ts,
                    lease_id=lease_id,
                    source="queue",
                    chat_type=task.chat_type,
                    length_limit=task.length_limit,
                    now=current_now,
                )
            elif (
                self._tasks.get(task.post_key) is task
                and task.lease_id == lease_id
            ):
                self.fail_or_requeue(
                    task.chat_id,
                    task.message_id,
                    reason=safe_error_type(exc),
                    retryable=True,
                    now=now,
                    lease_id=lease_id,
                )
            return True
        finally:
            if self._active_exec_task is exec_task:
                self._active_exec_task = None
                self._active_exec_item = None

        # Check whether the task was already marked DELIVERY_UNKNOWN or expired/replaced.
        existing_rec = self._deliveries.get(task.post_key)
        if outcome.status == "delivery_unknown" or (
            existing_rec is not None
            and existing_rec.state == ChannelTaskState.DELIVERY_UNKNOWN
        ):
            self.mark_delivery_unknown(
                task.chat_id,
                task.message_id,
                reason=outcome.reason
                or (
                    existing_rec.reason
                    if existing_rec is not None
                    else "delivery_unknown"
                ),
                is_edit=task.is_edit,
                update_id=task.update_id,
                message_date_ts=task.message_date_ts,
                lease_id=lease_id,
                source="queue",
                chat_type=task.chat_type,
                length_limit=task.length_limit,
                now=now,
            )
            return True

        if self._tasks.get(task.post_key) is not task or task.lease_id != lease_id:
            if task.post_key not in self._tasks:
                current_now = self._clock() if now is None else now
                if self._promote_supersede(task.post_key, now=current_now):
                    self._persist(now=current_now)
            return True

        if outcome.status == "completed":
            self.complete(task.chat_id, task.message_id, now=now, lease_id=lease_id)
        elif outcome.status == "expired":
            self.expire(
                task.chat_id,
                task.message_id,
                reason=outcome.reason or "expired",
                now=now,
                lease_id=lease_id,
            )
        elif outcome.status == "retry":
            self.fail_or_requeue(
                task.chat_id,
                task.message_id,
                reason=outcome.reason or "retry",
                retryable=True,
                now=now,
                lease_id=lease_id,
            )
        else:
            self.fail_or_requeue(
                task.chat_id,
                task.message_id,
                reason=outcome.reason or "failed",
                retryable=False,
                now=now,
                lease_id=lease_id,
            )
        return True

    def start(
        self,
        executor: TaskExecutor,
        *,
        poll_interval_seconds: float = DEFAULT_QUEUE_POLL_INTERVAL_SECONDS,
    ) -> None:
        """Start the background consumer and independent TTL expiry sweeper."""
        self._stop_requested = False
        self._stopped = False
        loop = asyncio.get_running_loop()
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = loop.create_task(
                self._run_worker(
                    executor, poll_interval_seconds=poll_interval_seconds
                ),
                name="wuwaterm-channel-queue-worker",
            )
        if self._sweeper_task is None or self._sweeper_task.done():
            self._sweeper_task = loop.create_task(
                self._run_expiry_sweeper(
                    poll_interval_seconds=poll_interval_seconds
                ),
                name="wuwaterm-channel-queue-sweeper",
            )

    async def stop(self) -> None:
        """Stop claiming tasks, cancel TRANSLATING immediately, grace-wait DELIVERING."""
        async with self._stop_lock:
            if (
                self._stopped
                and self._worker_task is None
                and self._sweeper_task is None
            ):
                return
            self._stop_requested = True
            self._signal_wakeup()
            worker_task = self._worker_task
            sweeper_task = self._sweeper_task
            self._worker_task = None
            self._sweeper_task = None

            if sweeper_task is not None and not sweeper_task.done():
                sweeper_task.cancel()
                try:
                    await sweeper_task
                except asyncio.CancelledError:
                    pass

            if worker_task is not None and not worker_task.done():
                exec_task = self._active_exec_task
                exec_item = self._active_exec_item
                if exec_task is not None and not exec_task.done() and exec_item is not None:
                    active_task, active_lease = exec_item
                    active_rec = self._deliveries.get(active_task.post_key)
                    is_delivering = (
                        active_task.state == ChannelTaskState.DELIVERING
                        or (
                            active_rec is not None
                            and active_rec.lease_id == active_lease
                            and active_rec.state == ChannelTaskState.DELIVERING
                        )
                    )
                    if is_delivering:
                        try:
                            await asyncio.wait_for(
                                asyncio.shield(worker_task),
                                timeout=self.shutdown_delivery_grace_seconds,
                            )
                        except asyncio.TimeoutError:
                            self.mark_delivery_unknown(
                                active_task.chat_id,
                                active_task.message_id,
                                reason="shutdown_timeout",
                                is_edit=active_task.is_edit,
                                update_id=active_task.update_id,
                                message_date_ts=active_task.message_date_ts,
                                lease_id=active_lease,
                                source="queue",
                                chat_type=active_task.chat_type,
                                length_limit=active_task.length_limit,
                            )
                            if not exec_task.done():
                                exec_task.cancel()
                            if not worker_task.done():
                                worker_task.cancel()
                            try:
                                await worker_task
                            except asyncio.CancelledError:
                                pass
                    else:
                        # Still TRANSLATING: cancel immediately and return to PENDING.
                        exec_task.cancel()
                        worker_task.cancel()
                        try:
                            await worker_task
                        except asyncio.CancelledError:
                            pass
                else:
                    worker_task.cancel()
                    try:
                        await worker_task
                    except asyncio.CancelledError:
                        pass

            if self._load_error is None:
                self.prune_expired()
                self._persist()
            self._stopped = True

    async def _run_expiry_sweeper(self, *, poll_interval_seconds: float) -> None:
        """Independently prune and wipe expired tasks even while executor is busy."""
        while not self._stop_requested:
            try:
                self.prune_expired()
                wait_seconds = self._next_expiry_wait_seconds(poll_interval_seconds)
                if wait_seconds <= 0:
                    await asyncio.sleep(0)
                    continue
                self._expiry_wakeup.clear()
                try:
                    await asyncio.wait_for(
                        self._expiry_wakeup.wait(), timeout=wait_seconds
                    )
                except asyncio.TimeoutError:
                    self.prune_expired()
            except asyncio.CancelledError:
                return
            except Exception as exc:  # noqa: BLE001 - keep sweeper alive
                LOGGER.warning(
                    "channel_queue sweeper iteration error error_type=%s",
                    safe_error_type(exc),
                )
                await asyncio.sleep(min(0.5, max(0.01, poll_interval_seconds)))

    def _next_expiry_wait_seconds(self, default_interval: float) -> float:
        now = self._clock()
        deadlines = [task.expires_at for task in self._tasks.values()]
        deadlines.extend(
            task.expires_at for task in self._pending_supersede.values()
        )
        deadlines.extend(rec.expires_at for rec in self._deliveries.values())
        if not deadlines:
            return default_interval
        soonest = min(deadlines) - now
        if soonest <= 0:
            return 0.0
        return max(0.01, min(default_interval, soonest))

    async def _run_worker(
        self, executor: TaskExecutor, *, poll_interval_seconds: float
    ) -> None:
        while not self._stop_requested:
            try:
                processed = await self.process_once(executor)
            except asyncio.CancelledError:
                return
            except Exception as exc:  # noqa: BLE001 - keep worker alive
                LOGGER.warning(
                    "channel_queue worker iteration error error_type=%s",
                    safe_error_type(exc),
                )
                processed = False
            if self._stop_requested:
                return
            if processed:
                await asyncio.sleep(0)
                continue
            self.prune_expired()
            wait_seconds = self._next_wait_seconds(poll_interval_seconds)
            if wait_seconds <= 0:
                self.prune_expired()
                await asyncio.sleep(0)
                continue
            self._wakeup.clear()
            try:
                await asyncio.wait_for(self._wakeup.wait(), timeout=wait_seconds)
            except asyncio.TimeoutError:
                self.prune_expired()

    def _next_wait_seconds(self, default_interval: float) -> float:
        now = self._clock()
        candidates = [
            task.next_attempt_at
            for task in self._tasks.values()
            if task.state == ChannelTaskState.PENDING
        ]
        candidates.extend(task.expires_at for task in self._tasks.values())
        candidates.extend(task.expires_at for task in self._pending_supersede.values())
        candidates.extend(rec.expires_at for rec in self._deliveries.values())
        if not candidates:
            return default_interval
        soonest = min(candidates) - now
        if soonest <= 0:
            return 0.0
        return max(0.01, min(default_interval, soonest))

    def _pending_count(self) -> int:
        return sum(
            1 for task in self._tasks.values() if task.state == ChannelTaskState.PENDING
        ) + len(self._pending_supersede)

    def _translating_count(self) -> int:
        return sum(
            1
            for task in self._tasks.values()
            if task.state == ChannelTaskState.TRANSLATING
        )

    def _delivering_count(self) -> int:
        return sum(
            1
            for rec in self._deliveries.values()
            if rec.state == ChannelTaskState.DELIVERING
        )

    def _delivery_unknown_count(self) -> int:
        return sum(
            1
            for rec in self._deliveries.values()
            if rec.state == ChannelTaskState.DELIVERY_UNKNOWN
        )

    def _unknown_reason_counts(self) -> tuple[tuple[str, int], ...]:
        counts: Counter[str] = Counter()
        for rec in self._deliveries.values():
            if rec.state == ChannelTaskState.DELIVERY_UNKNOWN:
                counts[rec.reason or "unknown"] += 1
        return tuple(sorted(counts.items()))

    def stats(self) -> ChannelQueueStats:
        self.prune_expired()
        translating = self._translating_count()
        delivering = self._delivering_count()
        delivery_unknown = self._delivery_unknown_count()
        return ChannelQueueStats(
            pending=self._pending_count(),
            in_flight=translating + delivering,
            completed=self._counts["completed"],
            failed=self._counts["failed"],
            expired=self._counts["expired"],
            superseded=self._counts["superseded"],
            dropped_overflow=self._counts["dropped_overflow"],
            persistence_enabled=self.persistence_enabled(),
            translating=translating,
            delivering=delivering,
            delivery_unknown=delivery_unknown,
            unknown_cap=self.unknown_max_size,
            unknown_full=len(self._deliveries) >= self.unknown_max_size,
            unknown_reasons=self._unknown_reason_counts(),
            dropped_unknown_cap=self._counts["dropped_unknown_cap"],
            persist_failures=self._persist_failures,
            last_persist_ok=self._last_persist_ok,
            persistence_corrupt=self._load_error is not None,
            persistence_error=self._load_error or "",
            dropped_persistence_locked=self._counts["dropped_persistence_locked"],
        )

    def _wipe_and_remove(
        self,
        key: tuple[int, int],
        terminal_state: ChannelTaskState,
        *,
        count_key: str | None,
    ) -> None:
        task = self._tasks.pop(key, None)
        if task is not None:
            _wipe_task(task, terminal_state)
        if count_key is not None:
            self._counts[count_key] += 1

    def _signal_wakeup(self) -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        self._wakeup.set()
        self._expiry_wakeup.set()

    def _serialize_task(self, task: ChannelTask) -> dict:
        return {
            "task_id": task.task_id,
            "chat_id": task.chat_id,
            "message_id": task.message_id,
            "chat_type": task.chat_type,
            "plain": task.plain,
            "html": task.html,
            "is_edit": task.is_edit,
            "update_id": task.update_id,
            "message_date_ts": task.message_date_ts,
            "length_limit": task.length_limit,
            "state": task.state.value,
            "attempts": task.attempts,
            "created_at": task.created_at,
            "updated_at": task.updated_at,
            "next_attempt_at": task.next_attempt_at,
            "expires_at": task.expires_at,
            "last_reason": task.last_reason,
        }

    def _serialize_delivery(self, rec: DeliveryRecord) -> dict:
        return {
            "chat_id": rec.chat_id,
            "message_id": rec.message_id,
            "state": rec.state.value,
            "is_edit": rec.is_edit,
            "update_id": rec.update_id,
            "message_date_ts": rec.message_date_ts,
            "recorded_at": rec.recorded_at,
            "updated_at": rec.updated_at,
            "expires_at": rec.expires_at,
            "reason": rec.reason,
            "expected_chunks": rec.expected_chunks,
            "source": rec.source,
            "chat_type": rec.chat_type,
            "length_limit": rec.length_limit,
        }

    def _deserialize_task(
        self,
        item: dict,
        *,
        now: float,
        allowed_states: frozenset[str] = _VALID_PERSISTED_TASK_STATES,
    ) -> ChannelTask | None:
        raw_state = _require_str(item, "state", non_empty=True)
        if raw_state not in allowed_states:
            raise ValueError(f"invalid task state: {raw_state}")
        task_id = _require_str(item, "task_id", non_empty=True)
        chat_id = _require_strict_int(item, "chat_id")
        message_id = _require_strict_int(item, "message_id")
        plain = _require_str(item, "plain")
        expires_at = _require_finite_float(item, "expires_at")
        chat_type = _optional_str(item, "chat_type", default="supergroup")
        assert chat_type is not None
        html = _optional_str(item, "html", default=None, allow_none=True)
        is_edit = _optional_bool(item, "is_edit", default=False)
        update_id = _optional_strict_int(
            item, "update_id", default=None, allow_none=True
        )
        message_date_ts = _optional_finite_float(
            item, "message_date_ts", default=None, allow_none=True
        )
        length_limit = _optional_strict_int(
            item, "length_limit", default=4096, minimum=1
        )
        assert length_limit is not None
        attempts = _optional_strict_int(item, "attempts", default=0, minimum=0)
        assert attempts is not None
        created_at = _optional_finite_float(item, "created_at", default=now)
        assert created_at is not None
        _optional_finite_float(item, "updated_at", default=now, allow_none=True)
        next_attempt_at = _optional_finite_float(
            item, "next_attempt_at", default=now
        )
        assert next_attempt_at is not None
        last_reason = _optional_str(item, "last_reason", default="")
        assert last_reason is not None

        if self.post_max_age_seconds is not None and message_date_ts is not None:
            expires_at = min(expires_at, message_date_ts + self.post_max_age_seconds)
        if expires_at <= now:
            return None
        return ChannelTask(
            task_id=task_id,
            chat_id=chat_id,
            message_id=message_id,
            chat_type=chat_type,
            plain=plain,
            html=html,
            is_edit=is_edit,
            update_id=update_id,
            message_date_ts=message_date_ts,
            length_limit=length_limit,
            # Both pending and translating never touched Telegram Bot API, so
            # resuming them as PENDING on restart is safe.
            state=ChannelTaskState.PENDING,
            attempts=attempts,
            created_at=created_at,
            updated_at=now,
            next_attempt_at=max(now, next_attempt_at),
            expires_at=min(expires_at, now + self.ttl_seconds),
            last_reason=last_reason,
        )

    def _deserialize_delivery(
        self, item: dict, *, now: float
    ) -> tuple[DeliveryRecord | None, bool]:
        """Return ``(record, was_mutated_during_recovery)``."""
        chat_id = _require_strict_int(item, "chat_id")
        message_id = _require_strict_int(item, "message_id")
        raw_state = _require_str(item, "state", non_empty=True)
        if raw_state not in _VALID_PERSISTED_DELIVERY_STATES:
            raise ValueError(f"invalid delivery state: {raw_state}")
        is_edit = _optional_bool(item, "is_edit", default=False)
        message_date_ts = _optional_finite_float(
            item, "message_date_ts", default=None, allow_none=True
        )
        recorded_at = _optional_finite_float(item, "recorded_at", default=now)
        assert recorded_at is not None
        updated_at = _optional_finite_float(item, "updated_at", default=now)
        assert updated_at is not None
        raw_expires_at = _optional_finite_float(
            item, "expires_at", default=None, allow_none=True
        )
        if raw_expires_at is not None:
            expires_at = raw_expires_at
        else:
            expires_at = self._compute_delivery_expiry(recorded_at, message_date_ts)
        expected_chunks = _optional_strict_int(
            item, "expected_chunks", default=None, minimum=1, allow_none=True
        )
        update_id = _optional_strict_int(
            item, "update_id", default=None, allow_none=True
        )
        reason = _optional_str(item, "reason", default="")
        assert reason is not None
        source = _optional_str(item, "source", default="queue")
        assert source is not None
        chat_type = _optional_str(item, "chat_type", default="supergroup")
        assert chat_type is not None
        length_limit = _optional_strict_int(
            item, "length_limit", default=4096, minimum=1
        )
        assert length_limit is not None

        if message_date_ts is not None and self.post_max_age_seconds is not None:
            expires_at = min(expires_at, message_date_ts + self.post_max_age_seconds)
        if expires_at <= now:
            return None, True
        mutated = False
        if self._reply_index_proves_complete(
            self._reply_index,
            chat_id=chat_id,
            message_id=message_id,
            is_edit=is_edit,
            expected_chunks=expected_chunks,
            now=now,
        ):
            self._counts["completed"] += 1
            return None, True

        if raw_state == ChannelTaskState.DELIVERING.value:
            resolved_state = ChannelTaskState.DELIVERY_UNKNOWN
            if not reason or reason == "delivering":
                reason = "crash_during_delivery"
            mutated = True
        else:
            resolved_state = ChannelTaskState.DELIVERY_UNKNOWN
            if not reason:
                reason = "delivery_unknown"

        return (
            DeliveryRecord(
                chat_id=chat_id,
                message_id=message_id,
                state=resolved_state,
                is_edit=is_edit,
                update_id=update_id,
                message_date_ts=message_date_ts,
                recorded_at=recorded_at,
                updated_at=now if mutated else updated_at,
                expires_at=expires_at,
                reason=reason,
                expected_chunks=expected_chunks,
                lease_id=None,
                source=source,
                chat_type=chat_type,
                length_limit=length_limit,
            ),
            mutated,
        )

    def _record_legacy_uncertain_task(self, item: dict, *, now: float) -> bool:
        """Convert legacy v0.7.0 ``in_flight`` entry without complete reply to DELIVERY_UNKNOWN."""
        _require_str(item, "task_id", non_empty=True)
        chat_id = _require_strict_int(item, "chat_id")
        message_id = _require_strict_int(item, "message_id")
        _require_str(item, "plain")
        _require_finite_float(item, "expires_at")
        is_edit = _optional_bool(item, "is_edit", default=False)
        update_id = _optional_strict_int(
            item, "update_id", default=None, allow_none=True
        )
        message_date_ts = _optional_finite_float(
            item, "message_date_ts", default=None, allow_none=True
        )
        chat_type = _optional_str(item, "chat_type", default="supergroup")
        assert chat_type is not None
        _optional_str(item, "html", default=None, allow_none=True)
        length_limit = _optional_strict_int(
            item, "length_limit", default=4096, minimum=1
        )
        assert length_limit is not None
        _optional_strict_int(item, "attempts", default=0, minimum=0)
        _optional_finite_float(item, "created_at", default=now)
        _optional_finite_float(item, "updated_at", default=now, allow_none=True)
        _optional_finite_float(item, "next_attempt_at", default=now)
        _optional_str(item, "last_reason", default="")

        expires_at = self._compute_delivery_expiry(now, message_date_ts)
        if expires_at <= now:
            self._counts["expired"] += 1
            return True
        if self._reply_index_proves_complete(
            self._reply_index,
            chat_id=chat_id,
            message_id=message_id,
            is_edit=is_edit,
            expected_chunks=None,
            now=now,
        ):
            self._counts["completed"] += 1
            return True
        key = (chat_id, message_id)
        if key not in self._deliveries:
            self._deliveries[key] = DeliveryRecord(
                chat_id=chat_id,
                message_id=message_id,
                state=ChannelTaskState.DELIVERY_UNKNOWN,
                is_edit=is_edit,
                update_id=update_id,
                message_date_ts=message_date_ts,
                recorded_at=now,
                updated_at=now,
                expires_at=expires_at,
                reason="legacy_in_flight_recovery",
                expected_chunks=None,
                lease_id=None,
                source="legacy_in_flight",
                chat_type=chat_type,
                length_limit=length_limit,
            )
            self._counts["delivery_unknown_recorded"] += 1
        return True

    def _lock_corrupt_persistence(self, error_code: str, message: str) -> None:
        self._tasks.clear()
        self._pending_supersede.clear()
        self._deliveries.clear()
        self._counts.clear()
        self._load_error = error_code
        LOGGER.error(
            "channel_queue persistence fail-closed lock error=%s detail=%s",
            error_code,
            message,
        )

    def _load(self) -> None:
        if self.storage_path is None:
            return
        try:
            exists = self.storage_path.exists()
        except OSError as exc:
            self._lock_corrupt_persistence(
                "persistence_unreadable", safe_error_type(exc)
            )
            return
        if not exists:
            return
        try:
            raw = json.loads(self.storage_path.read_text(encoding="utf-8"))
        except OSError as exc:
            self._lock_corrupt_persistence(
                "persistence_unreadable", safe_error_type(exc)
            )
            return
        except (UnicodeError, json.JSONDecodeError) as exc:
            self._lock_corrupt_persistence(
                "persistence_corrupt_json", safe_error_type(exc)
            )
            return
        raw_version = raw.get("version") if isinstance(raw, dict) else None
        if (
            not isinstance(raw, dict)
            or isinstance(raw_version, bool)
            or raw_version != QUEUE_SCHEMA_VERSION
        ):
            self._lock_corrupt_persistence(
                "persistence_invalid_schema", "unsupported_or_invalid_version"
            )
            return
        entries = raw.get("tasks")
        if not isinstance(entries, list):
            self._lock_corrupt_persistence(
                "persistence_invalid_tasks", "tasks_not_a_list"
            )
            return
        delivery_entries = raw.get("deliveries")
        if delivery_entries is not None and not isinstance(delivery_entries, list):
            self._lock_corrupt_persistence(
                "persistence_invalid_deliveries", "deliveries_not_a_list"
            )
            return
        supersede_entries = raw.get("supersede")
        if supersede_entries is not None and not isinstance(supersede_entries, list):
            self._lock_corrupt_persistence(
                "persistence_invalid_schema", "supersede_not_a_list"
            )
            return
        delivery_supersede_entries = raw.get("delivery_supersede")
        if delivery_supersede_entries is not None and not isinstance(
            delivery_supersede_entries, list
        ):
            self._lock_corrupt_persistence(
                "persistence_invalid_schema", "delivery_supersede_not_a_list"
            )
            return

        now = self._clock()
        changed = False

        # 1. Load & reconcile body-free delivery / unknown records first.
        # Corrupt delivery rows fail closed because they could hide DELIVERY_UNKNOWN.
        if isinstance(delivery_entries, list):
            for item in delivery_entries:
                if not isinstance(item, dict):
                    self._lock_corrupt_persistence(
                        "persistence_invalid_deliveries", "delivery_entry_not_dict"
                    )
                    return
                try:
                    rec, mutated = self._deserialize_delivery(item, now=now)
                except (KeyError, TypeError, ValueError) as exc:
                    self._lock_corrupt_persistence(
                        "persistence_invalid_deliveries", safe_error_type(exc)
                    )
                    return
                if mutated:
                    changed = True
                if rec is None:
                    continue
                # Never evict valid unknown records on load.
                self._deliveries[rec.post_key] = rec

        # 2. Load tasks: strictly validate every row (fail closed on corrupt/unknown
        #    or terminal states; convert valid legacy v0.7.0 `in_flight` to DELIVERY_UNKNOWN).
        for item in entries:
            if not isinstance(item, dict):
                self._lock_corrupt_persistence(
                    "persistence_invalid_tasks", "task_entry_not_dict"
                )
                return
            try:
                raw_state = _require_str(item, "state", non_empty=True)
            except (KeyError, TypeError, ValueError) as exc:
                self._lock_corrupt_persistence(
                    "persistence_invalid_tasks", f"invalid_task_state:{safe_error_type(exc)}"
                )
                return
            if raw_state == "in_flight":
                try:
                    self._record_legacy_uncertain_task(item, now=now)
                except (KeyError, TypeError, ValueError) as exc:
                    self._lock_corrupt_persistence(
                        "persistence_invalid_tasks",
                        f"invalid_legacy_in_flight:{safe_error_type(exc)}",
                    )
                    return
                changed = True
                continue
            if raw_state not in _VALID_PERSISTED_TASK_STATES:
                self._lock_corrupt_persistence(
                    "persistence_invalid_tasks", "invalid_task_state"
                )
                return
            try:
                task = self._deserialize_task(
                    item, now=now, allowed_states=_VALID_PERSISTED_TASK_STATES
                )
            except (KeyError, TypeError, ValueError) as exc:
                self._lock_corrupt_persistence(
                    "persistence_invalid_tasks", safe_error_type(exc)
                )
                return
            if task is None:
                self._counts["expired"] += 1
                changed = True
                continue
            key = task.post_key
            if key in self._deliveries:
                # Unknown delivery record takes precedence: never auto-replay.
                changed = True
                continue
            existing = self._tasks.get(key)
            if existing is not None:
                if not _is_older_or_same_version(task.update_id, existing.update_id):
                    _wipe_task(existing, ChannelTaskState.COMPLETED)
                    self._tasks[key] = task
                changed = True
                continue
            if len(self._tasks) >= self.max_size:
                self._counts["dropped_overflow"] += 1
                changed = True
                continue
            self._tasks[key] = task

        # 3. Load buffered supersede edits (both regular `supersede` and
        #    delivery-isolated `delivery_supersede`): fail closed on any malformed
        #    row or non-pending state; check unknown records before promoting.
        supersede_sections: list[tuple[str, list[object], str]] = []
        if isinstance(supersede_entries, list):
            supersede_sections.append(
                ("supersede", supersede_entries, "persistence_invalid_supersede")
            )
        if isinstance(delivery_supersede_entries, list):
            supersede_sections.append(
                (
                    "delivery_supersede",
                    delivery_supersede_entries,
                    "persistence_invalid_delivery_supersede",
                )
            )
        for section_name, section_items, error_code in supersede_sections:
            for item in section_items:
                if not isinstance(item, dict):
                    self._lock_corrupt_persistence(
                        error_code, f"{section_name}_entry_not_dict"
                    )
                    return
                try:
                    task = self._deserialize_task(
                        item,
                        now=now,
                        allowed_states=_VALID_PERSISTED_SUPERSEDE_STATES,
                    )
                except (KeyError, TypeError, ValueError) as exc:
                    self._lock_corrupt_persistence(
                        error_code, safe_error_type(exc)
                    )
                    return
                if task is None:
                    self._counts["expired"] += 1
                    changed = True
                    continue
                key = task.post_key
                if key in self._deliveries:
                    # Unknown record exists: never auto-send buffered edit on recovery.
                    _wipe_task(task, ChannelTaskState.DELIVERY_UNKNOWN)
                    LOGGER.warning(
                        "channel_queue action=recovery_supersede_blocked_by_unknown "
                        "chat=%s message=%s",
                        redact_id(task.chat_id),
                        redact_id(task.message_id),
                    )
                    changed = True
                    continue
                existing = self._tasks.get(key)
                if existing is not None:
                    if not _is_older_or_same_version(task.update_id, existing.update_id):
                        _wipe_task(existing, ChannelTaskState.COMPLETED)
                        self._tasks[key] = task
                    changed = True
                    continue
                if len(self._tasks) >= self.max_size:
                    self._counts["dropped_overflow"] += 1
                    changed = True
                    continue
                self._tasks[key] = task
                changed = True

        if changed:
            self._persist(now=now)

    def _persist(self, *, now: float | None = None) -> bool:
        if self.storage_path is None:
            return True
        if self._load_error is not None:
            # Fail-closed: preserve corrupt file intact instead of overwriting it.
            self._persist_failures += 1
            self._last_persist_ok = False
            return False
        now = self._clock() if now is None else now
        persisted_deliveries = [
            rec
            for rec in self._deliveries.values()
            if (
                rec.state == ChannelTaskState.DELIVERING
                or (
                    rec.state == ChannelTaskState.DELIVERY_UNKNOWN
                    and rec.expires_at > now
                )
            )
        ]
        active_delivery_keys = {rec.post_key for rec in persisted_deliveries}
        # Keys present in `deliveries` MUST NEVER appear in top-level `supersede`
        # because v0.7.0 ignores `deliveries` and replays top-level `supersede`.
        regular_supersede = [
            self._serialize_task(task)
            for task in self._pending_supersede.values()
            if task.expires_at > now and task.post_key not in active_delivery_keys
        ]
        delivery_supersede = [
            self._serialize_task(task)
            for task in self._pending_supersede.values()
            if task.expires_at > now and task.post_key in active_delivery_keys
        ]
        payload: dict[str, object] = {
            "version": QUEUE_SCHEMA_VERSION,
            "tasks": [
                self._serialize_task(task)
                for task in self._tasks.values()
                if task.state in {ChannelTaskState.PENDING, ChannelTaskState.TRANSLATING}
                and task.expires_at > now
                and task.post_key not in active_delivery_keys
            ],
            "supersede": regular_supersede,
            "deliveries": [
                self._serialize_delivery(rec) for rec in persisted_deliveries
            ],
        }
        if delivery_supersede:
            payload["delivery_supersede"] = delivery_supersede
        try:
            self.storage_path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp = tempfile.mkstemp(
                prefix=f".{self.storage_path.name}.", dir=self.storage_path.parent
            )
            try:
                if os.name != "nt":
                    os.fchmod(fd, 0o600)
                with os.fdopen(fd, "w", encoding="utf-8") as handle:
                    json.dump(payload, handle, ensure_ascii=False, separators=(",", ":"))
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp, self.storage_path)
                if os.name != "nt":
                    os.chmod(self.storage_path, 0o600)
                    dir_fd = os.open(
                        self.storage_path.parent,
                        os.O_RDONLY | getattr(os, "O_DIRECTORY", 0),
                    )
                    try:
                        os.fsync(dir_fd)
                    finally:
                        os.close(dir_fd)
            except Exception:
                try:
                    os.unlink(tmp)
                except OSError:
                    pass
                raise
        except OSError as exc:
            self._persist_failures += 1
            self._last_persist_ok = False
            LOGGER.warning(
                "channel_queue persistence write failed error_type=%s",
                safe_error_type(exc),
            )
            return False
        self._last_persist_ok = True
        return True
