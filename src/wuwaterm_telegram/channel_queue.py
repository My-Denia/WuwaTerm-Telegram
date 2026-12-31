"""Bounded, recoverable channel translation retry queue backed by SQLite WAL.

Explicit single-enum task/delivery state machine:
    pending -> translating -> delivering -> completed
                                         -> delivery_unknown (never auto-resent)
                           -> pending    (cancel during translating, or backoff retry)
            -> failed / expired          (terminal task states)
    delivering -> pending                (429 RetryAfter, or a connection that never opened,
                                          when no prior chunk is unknown)

Both pure in-memory (``storage_path=None`` -> ``:memory:``) and disk persistence
(``channel_queue.db`` in WAL mode with ``PRAGMA secure_delete=ON``) execute the
exact same SQLite schema, indexes, and ``BEGIN IMMEDIATE`` transactions.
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
import sqlite3
import stat
import struct
import sys
import time
from typing import TYPE_CHECKING, Awaitable, Callable, TypeVar

from .redaction import redact_id, safe_error_type
from .state_files import staged_text, sync_parent

if TYPE_CHECKING:
    from .channel_reply_index import ChannelReplyIndex
    from .document import Document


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

_T = TypeVar("_T")


class ChannelTaskState(str, Enum):
    PENDING = "pending"
    TRANSLATING = "translating"
    DELIVERING = "delivering"
    COMPLETED = "completed"
    DELIVERY_UNKNOWN = "delivery_unknown"
    FAILED = "failed"
    EXPIRED = "expired"


_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS queue_tasks (
    chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    slot TEXT NOT NULL CHECK (slot IN ('active', 'supersede')),
    task_id TEXT NOT NULL,
    chat_type TEXT NOT NULL,
    plain TEXT NOT NULL,
    html TEXT,
    is_edit INTEGER NOT NULL CHECK (is_edit IN (0, 1)),
    update_id INTEGER,
    message_date_ts REAL,
    length_limit INTEGER NOT NULL CHECK (length_limit >= 1),
    state TEXT NOT NULL CHECK (
        (slot = 'active' AND state IN ('pending', 'translating', 'delivering'))
        OR (slot = 'supersede' AND state = 'pending')
    ),
    attempts INTEGER NOT NULL CHECK (attempts >= 0),
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    next_attempt_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    last_reason TEXT NOT NULL,
    lease_id INTEGER,
    PRIMARY KEY (chat_id, message_id, slot)
) STRICT;
CREATE INDEX IF NOT EXISTS idx_queue_tasks_due
    ON queue_tasks (slot, state, next_attempt_at, created_at);
CREATE INDEX IF NOT EXISTS idx_queue_tasks_expires
    ON queue_tasks (expires_at);
CREATE TABLE IF NOT EXISTS delivery_records (
    chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('delivering', 'delivery_unknown')),
    is_edit INTEGER NOT NULL CHECK (is_edit IN (0, 1)),
    update_id INTEGER,
    message_date_ts REAL,
    recorded_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    reason TEXT NOT NULL,
    expected_chunks INTEGER CHECK (expected_chunks IS NULL OR expected_chunks >= 1),
    lease_id INTEGER,
    source TEXT NOT NULL,
    chat_type TEXT NOT NULL,
    length_limit INTEGER NOT NULL CHECK (length_limit >= 1),
    PRIMARY KEY (chat_id, message_id)
) STRICT;
CREATE INDEX IF NOT EXISTS idx_delivery_records_state_expires
    ON delivery_records (state, expires_at);
CREATE TABLE IF NOT EXISTS queue_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) STRICT;
"""

_EXPECTED_TABLES = {
    "queue_tasks": frozenset(
        {
            "chat_id", "message_id", "slot", "task_id", "chat_type", "plain", "html",
            "is_edit", "update_id", "message_date_ts", "length_limit", "state",
            "attempts", "created_at", "updated_at", "next_attempt_at", "expires_at",
            "last_reason", "lease_id",
        }
    ),
    "delivery_records": frozenset(
        {
            "chat_id", "message_id", "state", "is_edit", "update_id", "message_date_ts",
            "recorded_at", "updated_at", "expires_at", "reason", "expected_chunks",
            "lease_id", "source", "chat_type", "length_limit",
        }
    ),
    "queue_meta": frozenset({"key", "value"}),
}
_SQLITE_INT64_MIN = -(1 << 63)
_SQLITE_INT64_MAX = (1 << 63) - 1
_LEGACY_MIGRATED_META_KEY = "legacy_json_migrated"
_TASK_SELECT = (
    "SELECT rowid, task_id, chat_id, message_id, chat_type, plain, html, "
    "is_edit, update_id, message_date_ts, length_limit, state, attempts, "
    "created_at, updated_at, next_attempt_at, expires_at, last_reason, lease_id "
    "FROM queue_tasks"
)
_DELIVERY_SELECT = (
    "SELECT chat_id, message_id, state, is_edit, update_id, message_date_ts, "
    "recorded_at, updated_at, expires_at, reason, expected_chunks, lease_id, "
    "source, chat_type, length_limit FROM delivery_records"
)
_INSERT_TASK_SQL = (
    "INSERT OR REPLACE INTO queue_tasks VALUES "
    "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)
_UPSERT_DELIVERY_SQL = (
    "INSERT OR REPLACE INTO delivery_records VALUES "
    "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)

_LEGACY_TASK_SPEC = (
    ("task_id", "ne_str"), ("chat_id", "int"), ("message_id", "int"),
    ("chat_type", "str"), ("plain", "str"), ("html", "opt_str"),
    ("is_edit", "bool"), ("update_id", "opt_int"), ("message_date_ts", "opt_float"),
    ("length_limit", "pos_int"), ("state", "ne_str"), ("attempts", "nn_int"),
    ("created_at", "float"), ("updated_at", "float"), ("next_attempt_at", "float"),
    ("expires_at", "float"), ("last_reason", "str"),
)
_LEGACY_DELIVERY_SPEC = (
    ("chat_id", "int"), ("message_id", "int"), ("state", "ne_str"),
    ("is_edit", "bool"), ("update_id", "opt_int"), ("message_date_ts", "opt_float"),
    ("recorded_at", "float"), ("updated_at", "float"), ("expires_at", "float"),
    ("reason", "str"), ("expected_chunks", "opt_pos_int"), ("source", "str"),
    ("chat_type", "str"), ("length_limit", "pos_int"),
)


def _parse_legacy_row(item: object, spec: tuple[tuple[str, str], ...]) -> dict[str, object]:
    if not isinstance(item, dict):
        raise TypeError("entry must be dict")
    out: dict[str, object] = {}
    for key, kind in spec:
        val = item[key]
        if val is None:
            if not kind.startswith("opt_"):
                raise TypeError(f"{key} required")
            out[key] = None
            continue
        base = kind.removeprefix("opt_")
        if base in {"int", "pos_int", "nn_int"}:
            if type(val) is not int:
                raise TypeError(key)
            if val < _SQLITE_INT64_MIN or val > _SQLITE_INT64_MAX:
                raise OverflowError(f"{key} out of int64 range")
            if base == "pos_int" and val < 1:
                raise ValueError(key)
            if base == "nn_int" and val < 0:
                raise ValueError(key)
        if base == "float":
            if isinstance(val, bool) or not isinstance(val, (int, float)):
                raise TypeError(key)
            val = float(val)
            if not math.isfinite(val):
                raise ValueError(key)
        if base == "bool" and not isinstance(val, bool):
            raise TypeError(key)
        if base == "str" and not isinstance(val, str):
            raise TypeError(key)
        if base == "ne_str" and (not isinstance(val, str) or not val):
            raise ValueError(key)
        out[key] = val
    return out


def _wal_checksum(data: bytes, s0: int, s1: int, big_endian: bool) -> tuple[int, int]:
    for x0, x1 in struct.iter_unpack(">II" if big_endian else "<II", data):
        s0 = (s0 + x0 + s1) & 0xFFFFFFFF
        s1 = (s1 + x1 + s0) & 0xFFFFFFFF
    return s0, s1


def _verify_wal_integrity(wal_path: Path) -> tuple[bool, str]:
    """Fail-closed WAL header and active-frame checksum check before SQLite opens."""
    try:
        data = wal_path.read_bytes()
    except OSError as exc:
        return False, safe_error_type(exc)
    if not data:
        return True, "empty"
    if len(data) < 32:
        return False, "truncated_wal_header"
    magic, fmt_ver, page_size, _ckpt, salt1, salt2, c0, c1 = struct.unpack(">IIIIIIII", data[:32])
    if magic not in (0x377F0682, 0x377F0683) or fmt_ver != 3007000:
        return False, "invalid_wal_header"
    if page_size < 512 or page_size > 65536 or (page_size & (page_size - 1)) != 0:
        return False, "invalid_wal_page_size"
    big_endian = magic == 0x377F0683
    s0, s1 = _wal_checksum(data[:24], 0, 0, big_endian)
    if (s0, s1) != (c0, c1):
        return False, "invalid_wal_header_checksum"
    frame_size = 24 + page_size
    if (len(data) - 32) % frame_size != 0:
        return False, "truncated_wal_frame"
    saw_mismatch = False
    for offset in range(32, len(data), frame_size):
        frame = data[offset : offset + frame_size]
        _pg, _sz, fs1, fs2, fc0, fc1 = struct.unpack(">IIIIII", frame[:24])
        if (fs1, fs2) != (salt1, salt2):
            if not saw_mismatch:
                # If the frame's checksum still continues the current generation's
                # running checksum, its salt bytes were corrupted (e.g. final commit frame).
                cand_s0, cand_s1 = _wal_checksum(frame[:8], s0, s1, big_endian)
                cand_s0, cand_s1 = _wal_checksum(frame[24:], cand_s0, cand_s1, big_endian)
                if (cand_s0, cand_s1) == (fc0, fc1):
                    return False, "invalid_wal_frame_salt"
            saw_mismatch = True
            continue
        if saw_mismatch:
            return False, "invalid_wal_salt_sequence"
        s0, s1 = _wal_checksum(frame[:8], s0, s1, big_endian)
        s0, s1 = _wal_checksum(frame[24:], s0, s1, big_endian)
        if (s0, s1) != (fc0, fc1):
            return False, "invalid_wal_frame_checksum"
    return True, "ok"


def _db_sidecars(db_path: Path) -> tuple[Path, Path, Path]:
    return (db_path, Path(f"{db_path}-wal"), Path(f"{db_path}-shm"))


def _enforce_mode_0600(path: Path) -> None:
    if os.name != "posix":
        return
    os.chmod(path, 0o600)
    actual_mode = stat.S_IMODE(path.stat().st_mode)
    if actual_mode != 0o600:
        raise PermissionError(f"expected 0600 mode, got {oct(actual_mode)}")


def _chmod_db_files(db_path: Path, *, strict: bool = False) -> None:
    if os.name != "posix":
        return
    for path in _db_sidecars(db_path):
        if not path.exists():
            continue
        try:
            _enforce_mode_0600(path)
        except OSError:
            if strict:
                raise


def _unique_backup_paths(targets: list[Path], tag: str, stamp: int) -> list[tuple[Path, Path]]:
    suffix = 0
    while True:
        extra = "" if suffix == 0 else f".{suffix}"
        pairs = [(p, p.with_name(f"{p.name}.{tag}.{stamp}{extra}.bak")) for p in targets]
        if not any(dst.exists() for _, dst in pairs):
            return pairs
        suffix += 1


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
    document: Document | None = None  # Process-local only; never persisted.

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
    source: str = "queue"  # "queue" | "direct"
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
    retry_after_seconds: float = 0.0  # least wait before a retry


TaskExecutor = Callable[[ChannelTask], Awaitable[TaskExecutionOutcome]]


def _is_older_or_same_version(incoming: int | None, existing: int | None) -> bool:
    return incoming is not None and existing is not None and incoming <= existing


def _wipe_task(task: ChannelTask, terminal_state: ChannelTaskState) -> None:
    task.state = terminal_state
    task.plain = ""
    task.html = None
    task.document = None


def _row_to_delivery(r: tuple) -> DeliveryRecord:
    return DeliveryRecord(
        r[0], r[1], ChannelTaskState(r[2]), bool(r[3]), r[4], r[5],
        r[6], r[7], r[8], r[9], r[10], r[11], r[12], r[13], r[14],
    )


def _upsert_delivery(conn: sqlite3.Connection, rec: DeliveryRecord) -> None:
    conn.execute(
        _UPSERT_DELIVERY_SQL,
        (
            rec.chat_id, rec.message_id, rec.state.value, int(rec.is_edit),
            rec.update_id, rec.message_date_ts, rec.recorded_at, rec.updated_at,
            rec.expires_at, rec.reason, rec.expected_chunks, rec.lease_id,
            rec.source, rec.chat_type, rec.length_limit,
        ),
    )


def _fetch_delivery(conn: sqlite3.Connection, chat_id: int, message_id: int) -> DeliveryRecord | None:
    row = conn.execute(
        f"{_DELIVERY_SELECT} WHERE chat_id=? AND message_id=?", (chat_id, message_id)
    ).fetchone()
    return _row_to_delivery(row) if row is not None else None


def _fetch_task_row(
    conn: sqlite3.Connection,
    chat_id: int,
    message_id: int,
    *,
    slot: str = "active",
    lease_id: int | None = None,
) -> tuple | None:
    if lease_id is None:
        return conn.execute(
            f"{_TASK_SELECT} WHERE chat_id=? AND message_id=? AND slot=?",
            (chat_id, message_id, slot),
        ).fetchone()
    return conn.execute(
        f"{_TASK_SELECT} WHERE chat_id=? AND message_id=? AND slot=? AND lease_id=?",
        (chat_id, message_id, slot, lease_id),
    ).fetchone()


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

        self._legacy_json_path: Path | None = None
        if storage_path is None:
            self.storage_path: Path | None = None
        else:
            raw_path = Path(storage_path)
            if raw_path.suffix.lower() == ".json":
                self._legacy_json_path = raw_path
                self.storage_path = raw_path.with_suffix(".db")
            else:
                self.storage_path = raw_path
                self._legacy_json_path = raw_path.with_suffix(".json")

        self._reply_index = reply_index
        self._clock = clock
        self._conn: sqlite3.Connection | None = None
        self._live_tasks: dict[int, ChannelTask] = {}
        # Body-free in-memory fallback when mark_delivery_unknown cannot write to DB.
        self._unpersisted_unknowns: dict[tuple[int, int], DeliveryRecord] = {}
        self._wal_scrub_pending = False
        self._wal_scrub_retry_at: float | None = None
        self._counts: Counter[str] = Counter()
        self._persist_failures = 0
        self._last_persist_ok: bool | None = None
        self._load_error: str | None = None
        self._corrupt_source: str | None = None  # "db" | "legacy_json"
        self._next_lease_id = 0
        self._next_task_seq = 0
        self._chmod_done = False
        self._wakeup = asyncio.Event()
        self._expiry_wakeup = asyncio.Event()
        self._worker_task: asyncio.Task | None = None
        self._sweeper_task: asyncio.Task | None = None
        self._active_exec_task: asyncio.Task[TaskExecutionOutcome] | None = None
        self._active_exec_item: tuple[ChannelTask, int | None] | None = None
        self._stop_requested = False
        self._stopped = False
        self._stop_lock = asyncio.Lock()

        self._open_and_recover()

    # ------------------------------------------------------------------
    # Lifecycle, SQLite setup, WAL verification & legacy JSON migration
    # ------------------------------------------------------------------

    def persistence_enabled(self) -> bool:
        return self.storage_path is not None

    def is_persistence_corrupt(self) -> bool:
        return self._load_error is not None

    def persistence_error(self) -> str | None:
        return self._load_error

    def checkpoint(self, *, now: float | None = None) -> bool:
        """Flush WAL frames into the main DB and truncate ``-wal``."""
        if self.storage_path is None or self._conn is None or self._load_error is not None:
            return self._load_error is None
        conn = self._conn
        try:
            # Never stall the asyncio loop for busy_timeout on a concurrent reader;
            # return immediately with busy!=0 and retry after _wal_scrub_retry_at.
            conn.execute("PRAGMA busy_timeout=0")
            try:
                row = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            finally:
                try:
                    conn.execute("PRAGMA busy_timeout=5000")
                except sqlite3.Error:
                    pass
            _chmod_db_files(self.storage_path)
            if row is not None and row[0] != 0:
                was_pending = self._wal_scrub_pending
                self._wal_scrub_pending = True
                retry_base = self._clock() if now is None else now
                self._wal_scrub_retry_at = retry_base + self._retry_wakeup_interval()
                if not was_pending:
                    self._signal_expiry_wakeup()
                LOGGER.warning(
                    "channel_queue checkpoint incomplete busy=%s log=%s checkpointed=%s",
                    row[0], row[1], row[2],
                )
                return False
            self._wal_scrub_pending = False
            self._wal_scrub_retry_at = None
            return True
        except sqlite3.Error as exc:
            was_pending = self._wal_scrub_pending
            self._wal_scrub_pending = True
            retry_base = self._clock() if now is None else now
            self._wal_scrub_retry_at = retry_base + self._retry_wakeup_interval()
            if not was_pending:
                self._signal_expiry_wakeup()
            LOGGER.warning("channel_queue checkpoint failed error_type=%s", safe_error_type(exc))
            return False

    def close(self) -> None:
        """Checkpoint WAL, release SQLite handle, and wipe in-memory task bodies."""
        if self._conn is not None:
            if self.storage_path is not None and self._load_error is None:
                try:
                    self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
                except sqlite3.Error:
                    pass
            self._close_conn_only()
        for task in self._live_tasks.values():
            _wipe_task(task, task.state)
        self._live_tasks.clear()
        self._unpersisted_unknowns.clear()
        self._wal_scrub_pending = False
        self._wal_scrub_retry_at = None

    def _close_conn_only(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except sqlite3.Error:
                pass
            self._conn = None

    def _lock_corrupt_persistence(self, error_code: str, detail: str, *, source: str) -> None:
        self._close_conn_only()
        for task in self._live_tasks.values():
            _wipe_task(task, ChannelTaskState.FAILED)
        self._live_tasks.clear()
        self._unpersisted_unknowns.clear()
        self._wal_scrub_pending = False
        self._wal_scrub_retry_at = None
        self._counts.clear()
        self._load_error = error_code
        self._corrupt_source = source
        LOGGER.error(
            "channel_queue persistence fail-closed lock error=%s source=%s detail=%s",
            error_code, source, detail,
        )

    def _connect_and_configure(self, target: str | Path, *, is_new: bool) -> sqlite3.Connection:
        if isinstance(target, Path):
            target.parent.mkdir(parents=True, exist_ok=True)
            if is_new and os.name == "posix" and not target.exists():
                os.close(os.open(target, os.O_CREAT | os.O_RDWR, 0o600))
        conn = sqlite3.connect(str(target), isolation_level=None, check_same_thread=False)
        try:
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA secure_delete=ON")
            if isinstance(target, Path):
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA synchronous=FULL")
            if is_new:
                conn.executescript(_SCHEMA_SQL)
                conn.execute(f"PRAGMA user_version = {QUEUE_SCHEMA_VERSION}")
                if isinstance(target, Path):
                    _chmod_db_files(target, strict=True)
            return conn
        except Exception:
            conn.close()
            raise

    def _verify_existing_db(self, conn: sqlite3.Connection) -> tuple[bool, str, str]:
        try:
            if conn.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                return False, "persistence_corrupt_db", "quick_check_failed"
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            if version != QUEUE_SCHEMA_VERSION:
                return False, "persistence_invalid_schema", f"unsupported_user_version_{version}"
            for table, expected_cols in _EXPECTED_TABLES.items():
                cols = {r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
                if cols != expected_cols:
                    return False, "persistence_invalid_schema", f"invalid_table_{table}"
            return True, "", ""
        except sqlite3.Error as exc:
            return False, "persistence_corrupt_db", safe_error_type(exc)

    def _open_and_recover(self) -> None:
        if self.storage_path is None:
            self._conn = self._connect_and_configure(":memory:", is_new=True)
            return

        db_path, wal_path = self.storage_path, Path(f"{self.storage_path}-wal")
        legacy_path = self._legacy_json_path
        try:
            db_exists = db_path.exists()
            wal_exists = wal_path.exists()
            legacy_exists = legacy_path is not None and legacy_path.exists()
        except OSError as exc:
            self._lock_corrupt_persistence("persistence_unreadable", safe_error_type(exc), source="db")
            return

        if not db_exists and wal_exists:
            self._lock_corrupt_persistence("persistence_corrupt_wal", "orphan_wal", source="db")
            return

        if not db_exists and legacy_exists and legacy_path is not None:
            parsed = self._read_and_validate_legacy_json(legacy_path)
            if parsed is None:
                return
            try:
                self._conn = self._connect_and_configure(db_path, is_new=True)
            except (OSError, sqlite3.Error) as exc:
                self._lock_corrupt_persistence("persistence_unreadable", safe_error_type(exc), source="db")
                return
            self._import_legacy_payload(parsed, legacy_path)
            return

        if db_exists:
            try:
                if db_path.stat().st_size == 0:
                    self._lock_corrupt_persistence("persistence_corrupt_db", "empty_db_file", source="db")
                    return
            except OSError as exc:
                self._lock_corrupt_persistence("persistence_unreadable", safe_error_type(exc), source="db")
                return
            if wal_exists:
                ok_wal, detail = _verify_wal_integrity(wal_path)
                if not ok_wal:
                    self._lock_corrupt_persistence("persistence_corrupt_wal", detail, source="db")
                    return
            try:
                conn = sqlite3.connect(str(db_path), isolation_level=None, check_same_thread=False)
            except (OSError, sqlite3.Error) as exc:
                self._lock_corrupt_persistence("persistence_unreadable", safe_error_type(exc), source="db")
                return
            try:
                ok_db, err_code, detail = self._verify_existing_db(conn)
                if not ok_db:
                    conn.close()
                    self._lock_corrupt_persistence(err_code, detail, source="db")
                    return
                conn.execute("PRAGMA busy_timeout=5000")
                conn.execute("PRAGMA secure_delete=ON")
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("PRAGMA synchronous=FULL")
            except (OSError, sqlite3.Error) as exc:
                conn.close()
                self._lock_corrupt_persistence("persistence_corrupt_db", safe_error_type(exc), source="db")
                return

            try:
                _chmod_db_files(db_path, strict=True)
            except OSError as exc:
                conn.close()
                self._lock_corrupt_persistence(
                    "persistence_insecure_permissions", safe_error_type(exc), source="db"
                )
                return
            self._conn = conn
            if legacy_exists and legacy_path is not None:
                migrated_row = conn.execute(
                    "SELECT value FROM queue_meta WHERE key=?",
                    (_LEGACY_MIGRATED_META_KEY,),
                ).fetchone()
                if migrated_row is not None and migrated_row[0] == "1":
                    self._archive_migrated_legacy_json(legacy_path)
                    if self._load_error is not None:
                        return
                else:
                    has_rows = bool(
                        conn.execute("SELECT 1 FROM queue_tasks LIMIT 1").fetchone()
                        or conn.execute("SELECT 1 FROM delivery_records LIMIT 1").fetchone()
                    )
                    if not has_rows:
                        parsed = self._read_and_validate_legacy_json(legacy_path)
                        if parsed is None:
                            return
                        self._import_legacy_payload(parsed, legacy_path)
                        return
            self._recover_open_db()
            return

        try:
            self._conn = self._connect_and_configure(db_path, is_new=True)
        except (OSError, sqlite3.Error) as exc:
            self._lock_corrupt_persistence("persistence_unreadable", safe_error_type(exc), source="db")

    def _read_and_validate_legacy_json(
        self, legacy_path: Path
    ) -> tuple[list[dict], list[dict], list[dict]] | None:
        """Strictly parse legacy v1 channel_queue.json; fail closed on any error."""
        try:
            raw = json.loads(legacy_path.read_text(encoding="utf-8"))
        except OSError as exc:
            self._lock_corrupt_persistence("persistence_unreadable", safe_error_type(exc), source="legacy_json")
            return None
        except (UnicodeError, ValueError, RecursionError) as exc:
            self._lock_corrupt_persistence("persistence_corrupt_json", safe_error_type(exc), source="legacy_json")
            return None

        raw_ver = raw.get("version") if isinstance(raw, dict) else None
        if not isinstance(raw, dict) or type(raw_ver) is not int or raw_ver != QUEUE_SCHEMA_VERSION:
            self._lock_corrupt_persistence("persistence_invalid_schema", "bad_version", source="legacy_json")
            return None
        for key, err, required in (
            ("tasks", "persistence_invalid_tasks", True),
            ("deliveries", "persistence_invalid_deliveries", False),
            ("supersede", "persistence_invalid_schema", False),
            ("delivery_supersede", "persistence_invalid_schema", False),
        ):
            val = raw.get(key)
            if (required and not isinstance(val, list)) or (val is not None and not isinstance(val, list)):
                self._lock_corrupt_persistence(err, f"{key}_not_a_list", source="legacy_json")
                return None

        def _parse_section(
            items: list, spec: tuple[tuple[str, str], ...], allowed_states: set[str], err: str
        ) -> list[dict] | None:
            rows: list[dict] = []
            for item in items:
                try:
                    row = _parse_legacy_row(item, spec)
                    if row["state"] not in allowed_states:
                        raise ValueError("invalid state")
                except (KeyError, TypeError, ValueError, OverflowError) as exc:
                    self._lock_corrupt_persistence(err, safe_error_type(exc), source="legacy_json")
                    return None
                rows.append(row)
            return rows

        deliveries = _parse_section(
            raw.get("deliveries") or [], _LEGACY_DELIVERY_SPEC,
            {"delivering", "delivery_unknown"}, "persistence_invalid_deliveries",
        )
        if deliveries is None:
            return None
        tasks = _parse_section(
            raw["tasks"], _LEGACY_TASK_SPEC, {"pending", "translating"}, "persistence_invalid_tasks",
        )
        if tasks is None:
            return None
        sup_a = _parse_section(
            raw.get("supersede") or [], _LEGACY_TASK_SPEC, {"pending"}, "persistence_invalid_supersede",
        )
        if sup_a is None:
            return None
        sup_b = _parse_section(
            raw.get("delivery_supersede") or [], _LEGACY_TASK_SPEC,
            {"pending"}, "persistence_invalid_delivery_supersede",
        )
        if sup_b is None:
            return None
        return deliveries, tasks, sup_a + sup_b

    def _import_legacy_payload(
        self, parsed: tuple[list[dict], list[dict], list[dict]], legacy_path: Path
    ) -> None:
        deliveries, tasks, supersedes = parsed

        def _tx(conn: sqlite3.Connection) -> None:
            for item in deliveries:
                _upsert_delivery(
                    conn,
                    DeliveryRecord(
                        item["chat_id"], item["message_id"], ChannelTaskState(item["state"]),
                        bool(item["is_edit"]), item["update_id"], item["message_date_ts"],
                        item["recorded_at"], item["updated_at"], item["expires_at"],
                        item["reason"], item["expected_chunks"], None,
                        item["source"], item["chat_type"], item["length_limit"],
                    ),
                )
            for slot, rows in (("active", tasks), ("supersede", supersedes)):
                dedup: dict[tuple[int, int], dict] = {}
                for item in rows:
                    key = (item["chat_id"], item["message_id"])
                    prev = dedup.get(key)
                    if prev is None or not _is_older_or_same_version(item["update_id"], prev["update_id"]):
                        dedup[key] = item
                for item in dedup.values():
                    conn.execute(
                        _INSERT_TASK_SQL,
                        (
                            item["chat_id"], item["message_id"], slot, item["task_id"],
                            item["chat_type"], item["plain"], item["html"], int(item["is_edit"]),
                            item["update_id"], item["message_date_ts"], item["length_limit"],
                            item["state"], item["attempts"], item["created_at"], item["updated_at"],
                            item["next_attempt_at"], item["expires_at"], item["last_reason"], None,
                        ),
                    )
            conn.execute(
                "INSERT OR REPLACE INTO queue_meta (key, value) VALUES (?, '1')",
                (_LEGACY_MIGRATED_META_KEY,),
            )

        ok, _ = self._write_tx(_tx)
        if not ok:
            self._lock_corrupt_persistence("persistence_unreadable", "legacy_import_failed", source="legacy_json")
            return
        self._recover_open_db()
        if self._load_error is not None:
            return
        self.checkpoint()
        self._archive_migrated_legacy_json(legacy_path)

    def _archive_migrated_legacy_json(self, legacy_path: Path) -> None:
        # Enforce 0600 on source BEFORE renaming so a failed chmod never leaves a readable backup.
        try:
            _enforce_mode_0600(legacy_path)
        except OSError as exc:
            self._lock_corrupt_persistence(
                "persistence_insecure_permissions", safe_error_type(exc), source="legacy_json"
            )
            return

        (_, backup_dst) = _unique_backup_paths([legacy_path], "migrated", int(self._clock()))[0]
        try:
            os.replace(legacy_path, backup_dst)
        except OSError as exc:
            LOGGER.warning("channel_queue migrated legacy JSON but archive failed error_type=%s", safe_error_type(exc))
            return

        try:
            _enforce_mode_0600(backup_dst)
            sync_parent(backup_dst)
        except OSError as exc:
            try:
                os.replace(backup_dst, legacy_path)
            except OSError:
                pass
            self._lock_corrupt_persistence(
                "persistence_insecure_permissions", safe_error_type(exc), source="legacy_json"
            )
            return
        LOGGER.info("channel_queue migrated legacy JSON state into SQLite WAL")

    def _recover_open_db(self) -> None:
        """Single crash-recovery path for both existing SQLite DBs and imported legacy JSON."""
        now = self._clock()
        deltas = Counter[str]()
        mutated = False

        def _tx(conn: sqlite3.Connection) -> None:
            nonlocal mutated
            active_deliveries: set[tuple[int, int]] = set()
            for row in conn.execute(_DELIVERY_SELECT).fetchall():
                rec = _row_to_delivery(row)
                eff_exp = rec.expires_at
                if rec.message_date_ts is not None and self.post_max_age_seconds is not None:
                    eff_exp = min(eff_exp, rec.message_date_ts + self.post_max_age_seconds)
                if eff_exp <= now:
                    conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", rec.post_key)
                    mutated = True
                    continue
                if self._reply_index_proves_complete(
                    self._reply_index, chat_id=rec.chat_id, message_id=rec.message_id,
                    is_edit=rec.is_edit, expected_chunks=rec.expected_chunks, now=now,
                ):
                    conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", rec.post_key)
                    deltas["completed"] += 1
                    mutated = True
                    continue
                active_deliveries.add(rec.post_key)
                if rec.state == ChannelTaskState.DELIVERING:
                    reason = "crash_during_delivery" if (not rec.reason or rec.reason == "delivering") else rec.reason
                    conn.execute(
                        "UPDATE delivery_records SET state='delivery_unknown', reason=?, "
                        "lease_id=NULL, updated_at=?, expires_at=? WHERE chat_id=? AND message_id=?",
                        (reason, now, eff_exp, rec.chat_id, rec.message_id),
                    )
                    mutated = True
                elif rec.lease_id is not None or eff_exp != rec.expires_at:
                    conn.execute(
                        "UPDATE delivery_records SET lease_id=NULL, expires_at=? "
                        "WHERE chat_id=? AND message_id=?",
                        (eff_exp, rec.chat_id, rec.message_id),
                    )
                    mutated = True

            rows = conn.execute(
                "SELECT rowid, chat_id, message_id, slot, update_id, message_date_ts, "
                "state, next_attempt_at, expires_at, lease_id FROM queue_tasks "
                "ORDER BY CASE slot WHEN 'active' THEN 0 ELSE 1 END, created_at ASC"
            ).fetchall()
            kept: dict[tuple[int, int], tuple[int, int | None]] = {}
            for rowid, cid, mid, slot, uid, msg_ts, state_val, next_at, exp_at, lid in rows:
                eff_exp = exp_at
                if msg_ts is not None and self.post_max_age_seconds is not None:
                    eff_exp = min(eff_exp, msg_ts + self.post_max_age_seconds)
                if eff_exp <= now:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                    deltas["expired"] += 1
                    mutated = True
                    continue
                key = (cid, mid)
                if key in active_deliveries:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                    if slot == "supersede":
                        LOGGER.warning(
                            "channel_queue action=recovery_supersede_blocked_by_unknown chat=%s message=%s",
                            redact_id(cid), redact_id(mid),
                        )
                    mutated = True
                    continue
                if slot == "active" and state_val == ChannelTaskState.DELIVERING.value:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                    mutated = True
                    continue
                clamped_exp = min(eff_exp, now + self.ttl_seconds)
                clamped_next = max(now, next_at)
                prev = kept.get(key)
                if prev is not None:
                    if not _is_older_or_same_version(uid, prev[1]):
                        conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (prev[0],))
                        conn.execute(
                            "UPDATE queue_tasks SET slot='active', state='pending', lease_id=NULL, "
                            "updated_at=?, next_attempt_at=?, expires_at=? WHERE rowid=?",
                            (now, clamped_next, clamped_exp, rowid),
                        )
                        kept[key] = (rowid, uid)
                    else:
                        conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                    mutated = True
                    continue
                if len(kept) >= self.max_size:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                    deltas["dropped_overflow"] += 1
                    mutated = True
                    continue
                if (
                    slot != "active" or state_val != "pending" or lid is not None
                    or clamped_exp != exp_at or clamped_next != next_at
                ):
                    conn.execute(
                        "UPDATE queue_tasks SET slot='active', state='pending', lease_id=NULL, "
                        "updated_at=?, next_attempt_at=?, expires_at=? WHERE rowid=?",
                        (now, clamped_next, clamped_exp, rowid),
                    )
                    mutated = True
                kept[key] = (rowid, uid)

        ok, _ = self._write_tx(_tx)
        if not ok:
            self._lock_corrupt_persistence("persistence_corrupt_db", "recovery_failed", source="db")
            return
        self._counts.update(deltas)
        if mutated:
            self.checkpoint()

    def reset_corrupt_persistence(self, *, backup: bool = True) -> tuple[bool, str]:
        """Owner-explicit recovery: archive corrupt files (including -wal/-shm), then reset."""
        if self._load_error is None:
            return False, "not_corrupt"
        if self.storage_path is None:
            self._load_error = None
            return True, "reset"

        prev_error, prev_source = self._load_error, self._corrupt_source
        self._close_conn_only()
        candidates = (
            [self._legacy_json_path]
            if prev_source == "legacy_json" and self._legacy_json_path is not None
            else list(_db_sidecars(self.storage_path))
        )
        existing_targets = [p for p in candidates if p.exists()]
        moved: list[tuple[Path, Path]] = []

        def _restore() -> None:
            for src, dst in reversed(moved):
                try:
                    os.replace(dst, src)
                except OSError:
                    pass

        try:
            if backup and existing_targets:
                for src, dst in _unique_backup_paths(existing_targets, "corrupt", int(self._clock())):
                    os.replace(src, dst)
                    moved.append((src, dst))
                    _enforce_mode_0600(dst)
                sync_parent(moved[-1][1])
            else:
                for src in existing_targets:
                    src.unlink()
        except OSError as exc:
            _restore()
            LOGGER.error("channel_queue failed to archive corrupt file error_type=%s", safe_error_type(exc))
            return False, "backup_failed"

        self._load_error = None
        self._corrupt_source = None
        try:
            self._conn = self._connect_and_configure(self.storage_path, is_new=True)
        except (OSError, sqlite3.Error):
            _restore()
            self._load_error, self._corrupt_source = prev_error, prev_source
            return False, "persist_failed"

        self._last_persist_ok = True
        self._chmod_done = False
        LOGGER.warning("channel_queue corrupt persistence archived and reset by owner")
        return True, "reset"

    # ------------------------------------------------------------------
    # Transaction & handle helpers
    # ------------------------------------------------------------------

    def _write_tx(self, fn: Callable[[sqlite3.Connection], _T]) -> tuple[bool, _T | None]:
        if self._load_error is not None or self._conn is None:
            self._persist_failures += 1
            self._last_persist_ok = False
            return False, None
        conn = self._conn
        try:
            conn.execute("BEGIN IMMEDIATE")
            result = fn(conn)
            conn.execute("COMMIT")
        except (sqlite3.Error, OSError, OverflowError) as exc:
            if conn.in_transaction:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            self._persist_failures += 1
            self._last_persist_ok = False
            LOGGER.warning("channel_queue persistence write failed error_type=%s", safe_error_type(exc))
            return False, None
        except BaseException:
            if conn.in_transaction:
                try:
                    conn.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            raise
        if self.storage_path is not None:
            self._last_persist_ok = True
            if not self._chmod_done:
                _chmod_db_files(self.storage_path)
                self._chmod_done = True
        return True, result

    def _hydrate_task(self, r: tuple, *, keep_memory_body: bool = False) -> ChannelTask:
        rowid, state = r[0], ChannelTaskState(r[11])
        task = self._live_tasks.get(rowid)
        if task is None:
            task = ChannelTask(
                r[1], r[2], r[3], r[4], r[5], r[6], bool(r[7]), r[8], r[9],
                r[10], state, r[12], r[13], r[14], r[15], r[16], r[17], r[18],
            )
            self._live_tasks[rowid] = task
            return task
        keep_body = keep_memory_body and state == ChannelTaskState.DELIVERING and r[5] == ""
        task.task_id, task.chat_id, task.message_id, task.chat_type = r[1], r[2], r[3], r[4]
        if not keep_body:
            task.plain, task.html = r[5], r[6]
        task.is_edit, task.update_id, task.message_date_ts = bool(r[7]), r[8], r[9]
        task.length_limit, task.state, task.attempts = r[10], state, r[12]
        task.created_at, task.updated_at, task.next_attempt_at = r[13], r[14], r[15]
        task.expires_at, task.last_reason, task.lease_id = r[16], r[17], r[18]
        return task

    def _wipe_handles(self, wiped: list[tuple[int, ChannelTaskState]]) -> None:
        for rowid, terminal_state in wiped:
            handle = self._live_tasks.pop(rowid, None)
            if handle is not None:
                _wipe_task(handle, terminal_state)

    def _checkpoint_after_body_wipe(self, wiped_body: bool, *, now: float | None = None) -> None:
        """Immediately scrub WAL frames after any task body is deleted or overwritten."""
        if self.storage_path is None or self._conn is None or self._load_error is not None:
            return
        now_ts = self._clock() if now is None else now
        if wiped_body:
            self.checkpoint(now=now_ts)
            return
        if self._wal_scrub_pending and (
            self._wal_scrub_retry_at is None or now_ts >= self._wal_scrub_retry_at
        ):
            self.checkpoint(now=now_ts)

    def _retry_wakeup_interval(self) -> float:
        return min(0.5, max(0.05, self.base_backoff_seconds)) if self.base_backoff_seconds > 0 else 0.25

    def _flush_unpersisted_unknowns_in_tx(
        self, conn: sqlite3.Connection, now: float, wiped: list[tuple[int, ChannelTaskState]]
    ) -> tuple[list[tuple[int, int]], bool]:
        """Persist active or settle expired unpersisted unknowns inside one transaction."""
        flushed: list[tuple[int, int]] = []
        settled_any_delivery = False
        for key, rec in list(self._unpersisted_unknowns.items()):
            for (rowid,) in conn.execute(
                "SELECT rowid FROM queue_tasks WHERE chat_id=? AND message_id=?", key
            ).fetchall():
                conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                wiped.append((rowid, ChannelTaskState.DELIVERY_UNKNOWN))
            if rec.expires_at <= now:
                if conn.execute(
                    "DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", key
                ).rowcount > 0:
                    settled_any_delivery = True
            else:
                _upsert_delivery(conn, rec)
            flushed.append(key)
        return flushed, settled_any_delivery

    def _active_delivery_count(self, conn: sqlite3.Connection, now: float) -> int:
        db_keys = {
            (r[0], r[1])
            for r in conn.execute("SELECT chat_id, message_id FROM delivery_records").fetchall()
        }
        live_mem = {k for k, r in self._unpersisted_unknowns.items() if r.expires_at > now}
        expired_mem = {k for k, r in self._unpersisted_unknowns.items() if r.expires_at <= now}
        return len((db_keys - expired_mem) | live_mem)

    def _next_task_id(self, chat_id: int, message_id: int, now: float) -> str:
        self._next_task_seq += 1
        return f"{chat_id}:{message_id}:{int(now * 1000)}:{self._next_task_seq}"

    # ------------------------------------------------------------------
    # Deadlines & reply-index reconciliation
    # ------------------------------------------------------------------

    def backoff_delay(self, attempts: int) -> float:
        return min(self.max_backoff_seconds, self.base_backoff_seconds * (2 ** max(0, attempts - 1)))

    def _post_horizon_seconds(self) -> float:
        return self.post_max_age_seconds if self.post_max_age_seconds is not None else self.ttl_seconds

    def _compute_deadline(self, now: float, message_date_ts: float | None) -> float | None:
        deadline = now + self.ttl_seconds
        if message_date_ts is not None and self.post_max_age_seconds is not None:
            post_deadline = message_date_ts + self.post_max_age_seconds
            if post_deadline <= now:
                return None
            deadline = min(deadline, post_deadline)
        return deadline

    def _compute_delivery_expiry(self, now: float, message_date_ts: float | None) -> float:
        horizon = self._post_horizon_seconds()
        return (message_date_ts + horizon) if message_date_ts is not None else (now + horizon)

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
        if is_edit or reply_index is None:
            return False
        reply_ids = reply_index.get_many(chat_id, message_id, now=now)
        if not reply_ids or reply_index.is_partial_delivery(chat_id, message_id, now=now):
            return False
        return expected_chunks is None or len(reply_ids) >= expected_chunks

    def reconcile_with_reply_index(
        self, reply_index: ChannelReplyIndex, *, now: float | None = None
    ) -> bool:
        self._reply_index = reply_index
        if self._load_error is not None or self._conn is None:
            return False
        now = self._clock() if now is None else now
        reconciled: list[tuple[int, int]] = []
        wiped: list[tuple[int, ChannelTaskState]] = []
        promoted_any = False

        def _tx(conn: sqlite3.Connection) -> bool:
            nonlocal promoted_any
            changed = False
            for row in conn.execute(_DELIVERY_SELECT).fetchall():
                rec = _row_to_delivery(row)
                if rec.expires_at <= now:
                    conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", rec.post_key)
                    changed = True
                elif self._reply_index_proves_complete(
                    reply_index, chat_id=rec.chat_id, message_id=rec.message_id,
                    is_edit=rec.is_edit, expected_chunks=rec.expected_chunks, now=now,
                ):
                    conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", rec.post_key)
                    reconciled.append(rec.post_key)
                    changed = True
                    if _fetch_task_row(conn, rec.chat_id, rec.message_id) is None:
                        if self._promote_supersede_in_tx(conn, rec.post_key, now=now, wiped=wiped)[0]:
                            promoted_any = True
            return changed

        ok, changed = self._write_tx(_tx)
        if not ok:
            return False
        self._wipe_handles(wiped)
        self._counts["completed"] += len(reconciled)
        for cid, mid in reconciled:
            LOGGER.info("channel_queue action=reconciled_completed chat=%s message=%s", redact_id(cid), redact_id(mid))
        self._checkpoint_after_body_wipe(bool(wiped))
        if promoted_any or changed:
            self._signal_wakeup()
        return bool(changed)

    # ------------------------------------------------------------------
    # Delivery records & write-ahead gate
    # ------------------------------------------------------------------

    def is_unknown_cap_reached(
        self, *, chat_id: int | None = None, message_id: int | None = None, now: float | None = None
    ) -> bool:
        if self._load_error is not None or self._conn is None:
            return False
        now = self._clock() if now is None else now
        self.prune_expired(now=now)
        if chat_id is not None and message_id is not None:
            key = (chat_id, message_id)
            mem_rec = self._unpersisted_unknowns.get(key)
            if (mem_rec is not None and mem_rec.expires_at > now) or (
                mem_rec is None and _fetch_delivery(self._conn, chat_id, message_id)
            ):
                return False
        return self._active_delivery_count(self._conn, now) >= self.unknown_max_size

    def has_delivery_unknown(self, chat_id: int, message_id: int, *, now: float | None = None) -> bool:
        return self.get_delivery_unknown(chat_id, message_id, now=now) is not None

    def get_delivery_unknown(
        self, chat_id: int, message_id: int, *, now: float | None = None
    ) -> DeliveryRecord | None:
        rec = self.get_delivery_record(chat_id, message_id, now=now)
        return rec if (rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN) else None

    def get_delivery_record(
        self, chat_id: int, message_id: int, *, now: float | None = None
    ) -> DeliveryRecord | None:
        if self._load_error is not None or self._conn is None:
            return None
        now = self._clock() if now is None else now
        key = (chat_id, message_id)
        mem_rec = self._unpersisted_unknowns.get(key)
        if mem_rec is not None:
            if mem_rec.expires_at > now:
                return mem_rec
            # Expired unpersisted unknown: settle stale DB row in a tx before dropping.
            self.prune_expired(now=now)
            return None
        rec = _fetch_delivery(self._conn, chat_id, message_id)
        if rec is None:
            return None
        if rec.state != ChannelTaskState.DELIVERING and rec.expires_at <= now:
            ok, deleted = self._write_tx(
                lambda c: c.execute(
                    "DELETE FROM delivery_records WHERE chat_id=? AND message_id=? "
                    "AND state!='delivering' AND expires_at<=?",
                    (chat_id, message_id, now),
                ).rowcount > 0
            )
            if ok and deleted:
                self._signal_wakeup()
            return None
        return rec

    def list_delivery_unknown(
        self, *, chat_id: int | None = None, now: float | None = None
    ) -> list[DeliveryRecord]:
        if self._load_error is not None or self._conn is None:
            return []
        now = self._clock() if now is None else now
        self.prune_expired(now=now)
        where = "WHERE state='delivery_unknown'" + (" AND chat_id=?" if chat_id is not None else "")
        params = (chat_id,) if chat_id is not None else ()
        rows = self._conn.execute(f"{_DELIVERY_SELECT} {where}", params).fetchall()
        merged: dict[tuple[int, int], DeliveryRecord] = {}
        for r in rows:
            rec = _row_to_delivery(r)
            if rec.expires_at > now:
                merged[rec.post_key] = rec
        for key, rec in self._unpersisted_unknowns.items():
            if chat_id is not None and rec.chat_id != chat_id:
                continue
            if rec.expires_at > now:
                merged[key] = rec
            else:
                merged.pop(key, None)
        return sorted(merged.values(), key=lambda r: (r.recorded_at, r.chat_id, r.message_id))

    def discard_delivery_unknown(
        self, chat_id: int, message_id: int, *, now: float | None = None
    ) -> tuple[bool, str]:
        if self._load_error is not None:
            return False, "persistence_corrupt"
        now = self._clock() if now is None else now
        self.prune_expired(now=now)
        key = (chat_id, message_id)
        mem_rec = self._unpersisted_unknowns.get(key)
        in_mem_live = mem_rec is not None and mem_rec.expires_at > now
        ok, deleted = self._write_tx(
            lambda c: c.execute(
                "DELETE FROM delivery_records WHERE chat_id=? AND message_id=? AND state='delivery_unknown'",
                (chat_id, message_id),
            ).rowcount > 0
        )
        if not ok:
            return False, "persist_failed"
        if in_mem_live:
            self._unpersisted_unknowns.pop(key, None)
            deleted = True
        if not deleted:
            return False, "not_found"
        self._signal_wakeup()
        LOGGER.info("channel_queue action=admin_discard_unknown chat=%s message=%s", redact_id(chat_id), redact_id(message_id))
        return True, "discarded"

    def is_delivery_lease_valid(
        self, chat_id: int, message_id: int, *, lease_id: int | None, now: float | None = None
    ) -> bool:
        if lease_id is None:
            return True
        if self._load_error is not None or self._conn is None:
            return False
        now = self._clock() if now is None else now
        row = _fetch_task_row(self._conn, chat_id, message_id, lease_id=lease_id)
        return (
            row is not None
            and row[16] > now
            and row[11] in {ChannelTaskState.TRANSLATING.value, ChannelTaskState.DELIVERING.value}
        )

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
        """Write-ahead transition to ``DELIVERING`` before the first Bot API call."""
        now = self._clock() if now is None else now
        if self._load_error is not None:
            self._counts["dropped_persistence_locked"] += 1
            LOGGER.error(
                "channel_queue action=rejected_persistence_corrupt chat=%s message=%s source=%s error=%s",
                redact_id(chat_id), redact_id(message_id), source, self._load_error,
            )
            return DeliveryStartResult(False, "persistence_corrupt")

        key = (chat_id, message_id)
        mem_unknown = self._unpersisted_unknowns.get(key)
        if (
            mem_unknown is not None
            and mem_unknown.expires_at > now
            and not allow_known_edit
            and not allow_explicit_resend
        ):
            return DeliveryStartResult(False, "delivery_unknown_blocked")

        wiped: list[tuple[int, ChannelTaskState]] = []
        ram_wiped: list[int] = []
        flushed_keys: list[tuple[int, int]] = []
        expired_n, task_rowid, cap_count = 0, None, 0

        def _tx(conn: sqlite3.Connection) -> DeliveryStartResult:
            nonlocal expired_n, task_rowid, cap_count, flushed_keys
            flushed_keys, _ = self._flush_unpersisted_unknowns_in_tx(conn, now, wiped)
            expired_n = self._prune_expired_in_tx(conn, now=now, wiped=wiped, body_wiped_delivering=ram_wiped)
            if lease_id is not None:
                trow = _fetch_task_row(conn, chat_id, message_id, lease_id=lease_id)
                if trow is None or trow[16] <= now or trow[11] not in {"translating", "delivering"}:
                    return DeliveryStartResult(False, "lease_invalid")
                task_rowid = trow[0]

            existing_rec = _fetch_delivery(conn, chat_id, message_id)
            if (
                existing_rec is not None
                and existing_rec.state == ChannelTaskState.DELIVERY_UNKNOWN
                and not allow_known_edit
                and not allow_explicit_resend
            ):
                return DeliveryStartResult(False, "delivery_unknown_blocked")
            if existing_rec is None:
                cap_count = self._active_delivery_count(conn, now)
                if cap_count >= self.unknown_max_size:
                    return DeliveryStartResult(False, "unknown_cap_reached")

            expires_at = self._compute_delivery_expiry(now, message_date_ts)
            if expires_at <= now:
                return DeliveryStartResult(False, "expired")

            new_rec = DeliveryRecord(
                chat_id, message_id, ChannelTaskState.DELIVERING, is_edit, update_id,
                message_date_ts, existing_rec.recorded_at if existing_rec else now,
                now, expires_at, "delivering", expected_chunks, lease_id, source,
                chat_type, length_limit,
            )
            _upsert_delivery(conn, new_rec)
            if task_rowid is not None:
                conn.execute(
                    "UPDATE queue_tasks SET state='delivering', plain='', html=NULL, updated_at=? WHERE rowid=?",
                    (now, task_rowid),
                )
            return DeliveryStartResult(True, "ok", new_rec)

        ok, result = self._write_tx(_tx)
        if not ok or result is None:
            LOGGER.warning(
                "channel_queue action=delivering_persist_failed chat=%s message=%s source=%s",
                redact_id(chat_id), redact_id(message_id), source,
            )
            return DeliveryStartResult(False, "persist_failed")

        for k in flushed_keys:
            self._unpersisted_unknowns.pop(k, None)
        self._apply_prune_side_effects(expired_n, wiped, ram_wiped)
        if not result.ok:
            if result.reason == "unknown_cap_reached":
                self._counts["dropped_unknown_cap"] += 1
                LOGGER.warning(
                    "channel_queue action=rejected_unknown_cap chat=%s message=%s source=%s deliveries=%s cap=%s",
                    redact_id(chat_id), redact_id(message_id), source, cap_count, self.unknown_max_size,
                )
            return result

        if task_rowid is not None:
            if task_rowid in self._live_tasks:
                self._live_tasks[task_rowid].state = ChannelTaskState.DELIVERING
                self._live_tasks[task_rowid].updated_at = now
            self._checkpoint_after_body_wipe(True)
        self._signal_wakeup()
        LOGGER.info(
            "channel_queue action=delivering chat=%s message=%s edit=%s source=%s chunks=%s",
            redact_id(chat_id), redact_id(message_id), is_edit, source, expected_chunks,
        )
        return result

    def update_delivery_expected_chunks(
        self, chat_id: int, message_id: int, expected_chunks: int,
        *, lease_id: int | None = None, now: float | None = None,
    ) -> bool:
        if self._load_error is not None or self._conn is None:
            return False
        now = self._clock() if now is None else now

        def _tx(conn: sqlite3.Connection) -> bool:
            rec = _fetch_delivery(conn, chat_id, message_id)
            if rec is None or rec.state != ChannelTaskState.DELIVERING:
                return False
            if lease_id is not None and rec.lease_id != lease_id:
                return False
            if rec.expected_chunks == expected_chunks:
                return True
            conn.execute(
                "UPDATE delivery_records SET expected_chunks=?, updated_at=? WHERE chat_id=? AND message_id=?",
                (expected_chunks, now, chat_id, message_id),
            )
            return True

        ok, updated = self._write_tx(_tx)
        return bool(ok and updated)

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
        wiped: list[tuple[int, ChannelTaskState]] = []
        flushed_keys: list[tuple[int, int]] = []
        sup_blocked = expired_imm = new_unknown = False
        eff_edit, active_unk = is_edit, 0

        # Snapshot existing metadata (read-only) so even if the DB write fails
        # we still record an accurate body-free in-memory unknown blocker.
        prior_rec = self._unpersisted_unknowns.get(key)
        prior_trow: tuple | None = None
        if self._conn is not None and self._load_error is None:
            try:
                if prior_rec is None:
                    prior_rec = _fetch_delivery(self._conn, chat_id, message_id)
                prior_trow = _fetch_task_row(self._conn, chat_id, message_id, lease_id=lease_id)
            except sqlite3.Error:
                pass

        eff_date_fb = message_date_ts if message_date_ts is not None else (
            prior_rec.message_date_ts if prior_rec else (prior_trow[9] if prior_trow else None)
        )
        eff_edit_fb = prior_rec.is_edit if prior_rec else (bool(prior_trow[7]) if prior_trow else is_edit)
        eff_uid_fb = update_id if update_id is not None else (
            prior_rec.update_id if prior_rec else (prior_trow[8] if prior_trow else None)
        )
        eff_chunks_fb = expected_chunks if expected_chunks is not None else (prior_rec.expected_chunks if prior_rec else None)
        fallback_rec = DeliveryRecord(
            chat_id, message_id, ChannelTaskState.DELIVERY_UNKNOWN, eff_edit_fb, eff_uid_fb,
            eff_date_fb, prior_rec.recorded_at if prior_rec else now, now,
            self._compute_delivery_expiry(now, eff_date_fb),
            reason or "delivery_unknown", eff_chunks_fb, None,
            prior_rec.source if prior_rec else source,
            prior_rec.chat_type if prior_rec else chat_type,
            prior_rec.length_limit if prior_rec else length_limit,
        )

        def _tx(conn: sqlite3.Connection) -> None:
            nonlocal sup_blocked, expired_imm, new_unknown, eff_edit, active_unk, flushed_keys
            flushed_keys, _ = self._flush_unpersisted_unknowns_in_tx(conn, now, wiped)
            rec = _fetch_delivery(conn, chat_id, message_id)
            trow = _fetch_task_row(conn, chat_id, message_id, lease_id=lease_id)

            eff_date = message_date_ts if message_date_ts is not None else (
                rec.message_date_ts if rec else (trow[9] if trow else None)
            )
            eff_edit = rec.is_edit if rec else (bool(trow[7]) if trow else is_edit)
            eff_uid = update_id if update_id is not None else (
                rec.update_id if rec else (trow[8] if trow else None)
            )
            eff_chunks = expected_chunks if expected_chunks is not None else (rec.expected_chunks if rec else None)

            if trow is not None:
                conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (trow[0],))
                wiped.append((trow[0], ChannelTaskState.DELIVERY_UNKNOWN))
            sup = _fetch_task_row(conn, chat_id, message_id, slot="supersede")
            if sup is not None:
                conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (sup[0],))
                wiped.append((sup[0], ChannelTaskState.DELIVERY_UNKNOWN))
                sup_blocked = True

            expires_at = self._compute_delivery_expiry(now, eff_date)
            if expires_at <= now:
                conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", (chat_id, message_id))
                expired_imm = True
                return

            new_unknown = not (rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN)
            _upsert_delivery(
                conn,
                DeliveryRecord(
                    chat_id, message_id, ChannelTaskState.DELIVERY_UNKNOWN, eff_edit, eff_uid,
                    eff_date, rec.recorded_at if rec else now, now, expires_at,
                    reason or "delivery_unknown", eff_chunks, None,
                    rec.source if rec else source, rec.chat_type if rec else chat_type,
                    rec.length_limit if rec else length_limit,
                ),
            )
            active_unk = conn.execute(
                "SELECT COUNT(*) FROM delivery_records WHERE state='delivery_unknown'"
            ).fetchone()[0]

        ok, _ = self._write_tx(_tx)
        if not ok:
            # Persist failed: STILL block resends in memory (and schedule settlement even if expired)!
            for rid, handle in list(self._live_tasks.items()):
                if handle.post_key == key:
                    _wipe_task(handle, ChannelTaskState.DELIVERY_UNKNOWN)
                    self._live_tasks.pop(rid, None)
            if fallback_rec.expires_at > now:
                if key not in self._unpersisted_unknowns:
                    self._counts["delivery_unknown_recorded"] += 1
            self._unpersisted_unknowns[key] = fallback_rec
            LOGGER.warning(
                "channel_queue action=delivery_unknown chat=%s message=%s edit=%s reason=%s persisted=False active_unknown=%s",
                redact_id(chat_id), redact_id(message_id), eff_edit_fb, reason,
                sum(1 for r in self._unpersisted_unknowns.values() if r.expires_at > now),
            )
            self._signal_wakeup()
            return False

        for k in flushed_keys:
            self._unpersisted_unknowns.pop(k, None)
        self._unpersisted_unknowns.pop(key, None)
        self._wipe_handles(wiped)
        if sup_blocked:
            LOGGER.warning(
                "channel_queue action=supersede_blocked_by_unknown chat=%s message=%s reason=%s",
                redact_id(chat_id), redact_id(message_id), reason,
            )
        if expired_imm:
            self._counts["expired"] += 1
        elif new_unknown:
            self._counts["delivery_unknown_recorded"] += 1
        self._checkpoint_after_body_wipe(bool(wiped))
        self._signal_wakeup()
        if not expired_imm:
            LOGGER.warning(
                "channel_queue action=delivery_unknown chat=%s message=%s edit=%s reason=%s persisted=True active_unknown=%s",
                redact_id(chat_id), redact_id(message_id), eff_edit, reason, active_unk,
            )
        return True

    def finish_direct_delivery(
        self, chat_id: int, message_id: int, *, clear_unknown: bool = False, now: float | None = None
    ) -> None:
        if self._load_error is not None or self._conn is None:
            return
        key = (chat_id, message_id)
        if key in self._unpersisted_unknowns and not clear_unknown:
            return
        clause = "" if clear_unknown else " AND state != 'delivery_unknown'"
        ok, deleted = self._write_tx(
            lambda c: c.execute(
                f"DELETE FROM delivery_records WHERE chat_id=? AND message_id=? AND lease_id IS NULL{clause}",
                (chat_id, message_id),
            ).rowcount > 0
        )
        if ok and clear_unknown and key in self._unpersisted_unknowns:
            self._unpersisted_unknowns.pop(key, None)
            deleted = True
        if ok and deleted:
            self._signal_wakeup()

    # ------------------------------------------------------------------
    # Queue operations: enqueue, cancel, get, prune, promote, lease
    # ------------------------------------------------------------------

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
                redact_id(chat_id), redact_id(message_id), self._load_error,
            )
            return None

        delay = self.base_backoff_seconds if initial_delay_seconds is None else max(0.0, float(initial_delay_seconds))
        expires_at = self._compute_deadline(now, message_date_ts)
        mem_unk = self._unpersisted_unknowns.get((chat_id, message_id))
        if mem_unk is not None and mem_unk.expires_at > now:
            LOGGER.warning("channel_queue action=rejected_delivery_unknown chat=%s message=%s reason=%s", redact_id(chat_id), redact_id(message_id), reason)
            return None

        wiped: list[tuple[int, ChannelTaskState]] = []
        ram_wiped: list[int] = []
        flushed_keys: list[tuple[int, int]] = []
        expired_n = 0
        meta: dict[str, object] = {}

        def _tx(conn: sqlite3.Connection) -> tuple | None:
            nonlocal expired_n, flushed_keys
            flushed_keys, _ = self._flush_unpersisted_unknowns_in_tx(conn, now, wiped)
            expired_n = self._prune_expired_in_tx(conn, now=now, wiped=wiped, body_wiped_delivering=ram_wiped)
            rec = _fetch_delivery(conn, chat_id, message_id)
            if rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN and rec.expires_at > now:
                meta["act"] = "rejected_delivery_unknown"
                return None
            if expires_at is None or expires_at <= now:
                meta["act"] = "expired_on_enqueue"
                return None

            existing = _fetch_task_row(conn, chat_id, message_id)
            if existing is not None:
                if existing[11] == ChannelTaskState.PENDING.value:
                    if _is_older_or_same_version(update_id, existing[8]):
                        meta["act"] = "ignored_stale_version"
                        return existing
                    conn.execute(
                        "UPDATE queue_tasks SET plain=?, html=?, is_edit=?, update_id=?, "
                        "message_date_ts=?, length_limit=?, updated_at=?, next_attempt_at=?, "
                        "expires_at=?, last_reason=? WHERE rowid=?",
                        (
                            plain, html, int(bool(existing[7]) or is_edit),
                            update_id if update_id is not None else existing[8],
                            message_date_ts, length_limit, now, max(existing[15], now + delay),
                            expires_at, reason, existing[0],
                        ),
                    )
                    meta["act"], meta["clear_doc"] = "superseded", existing[0]
                    return conn.execute(f"{_TASK_SELECT} WHERE rowid=?", (existing[0],)).fetchone()

                buffered = _fetch_task_row(conn, chat_id, message_id, slot="supersede")
                latest_uid = buffered[8] if (buffered is not None and buffered[8] is not None) else existing[8]
                if _is_older_or_same_version(update_id, latest_uid):
                    meta["act"] = "ignored_stale_inflight_version"
                    return buffered or existing
                new_next = max(now + delay, buffered[15]) if buffered is not None else now + delay
                if buffered is not None:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (buffered[0],))
                    wiped.append((buffered[0], ChannelTaskState.COMPLETED))
                cur = conn.execute(
                    _INSERT_TASK_SQL,
                    (
                        chat_id, message_id, "supersede", self._next_task_id(chat_id, message_id, now),
                        chat_type, plain, html, int(bool(existing[7]) or is_edit), update_id,
                        message_date_ts, length_limit, "pending", 0, now, now, new_next, expires_at,
                        reason, None,
                    ),
                )
                meta["act"] = "buffered_during_inflight"
                return conn.execute(f"{_TASK_SELECT} WHERE rowid=?", (cur.lastrowid,)).fetchone()

            if rec is None:
                del_count = self._active_delivery_count(conn, now)
                if del_count >= self.unknown_max_size:
                    meta["act"], meta["n"] = "dropped_unknown_cap", del_count
                    return None
            active_count = conn.execute("SELECT COUNT(*) FROM queue_tasks WHERE slot='active'").fetchone()[0]
            if active_count >= self.max_size:
                meta["act"], meta["n"] = "dropped_overflow", active_count
                return None

            cur = conn.execute(
                _INSERT_TASK_SQL,
                (
                    chat_id, message_id, "active", self._next_task_id(chat_id, message_id, now),
                    chat_type, plain, html, int(is_edit), update_id, message_date_ts, length_limit,
                    "pending", 0, now, now, now + delay, expires_at, reason, None,
                ),
            )
            meta["act"] = "enqueued"
            return conn.execute(f"{_TASK_SELECT} WHERE rowid=?", (cur.lastrowid,)).fetchone()

        ok, row = self._write_tx(_tx)
        if not ok:
            return None
        for k in flushed_keys:
            self._unpersisted_unknowns.pop(k, None)
        self._apply_prune_side_effects(expired_n, wiped, ram_wiped)
        act = str(meta.get("act", ""))
        if act in {"rejected_delivery_unknown", "expired_on_enqueue", "dropped_unknown_cap", "dropped_overflow"}:
            if act == "expired_on_enqueue":
                self._counts["expired"] += 1
                LOGGER.info("channel_queue action=%s chat=%s message=%s reason=%s", act, redact_id(chat_id), redact_id(message_id), reason)
            else:
                if act in {"dropped_unknown_cap", "dropped_overflow"}:
                    self._counts[act] += 1
                LOGGER.warning("channel_queue action=%s chat=%s message=%s reason=%s", act, redact_id(chat_id), redact_id(message_id), reason)
            return None

        assert row is not None
        if isinstance(meta.get("clear_doc"), int) and meta["clear_doc"] in self._live_tasks:
            self._live_tasks[meta["clear_doc"]].document = None
        task = self._hydrate_task(row, keep_memory_body=True)
        if act in {"superseded", "buffered_during_inflight"}:
            self._counts["superseded"] += 1
            if act == "superseded" or wiped:
                self._checkpoint_after_body_wipe(True)
        if act in {"superseded", "buffered_during_inflight", "enqueued"}:
            self._signal_wakeup()
        LOGGER.info("channel_queue action=%s chat=%s message=%s reason=%s", act, redact_id(chat_id), redact_id(message_id), reason)
        return task

    def cancel_pending(self, chat_id: int, message_id: int, *, update_id: int | None = None) -> bool:
        if self._load_error is not None or self._conn is None:
            return False
        wiped: list[tuple[int, ChannelTaskState]] = []

        def _tx(conn: sqlite3.Connection) -> bool:
            removed = False
            for slot, req_pending in (("supersede", False), ("active", True)):
                row = _fetch_task_row(conn, chat_id, message_id, slot=slot)
                if row is None or (req_pending and row[11] != "pending"):
                    continue
                if update_id is not None and row[8] is not None and row[8] > update_id:
                    continue
                conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (row[0],))
                wiped.append((row[0], ChannelTaskState.COMPLETED))
                removed = True
            return removed

        ok, removed = self._write_tx(_tx)
        if not ok:
            return False
        self._wipe_handles(wiped)
        self._checkpoint_after_body_wipe(bool(wiped))
        return bool(removed)

    def get(self, chat_id: int, message_id: int) -> ChannelTask | None:
        if self._load_error is not None or self._conn is None:
            return None
        row = _fetch_task_row(self._conn, chat_id, message_id)
        return self._hydrate_task(row, keep_memory_body=True) if row is not None else None

    def get_buffered_supersede(self, chat_id: int, message_id: int) -> ChannelTask | None:
        if self._load_error is not None or self._conn is None:
            return None
        row = _fetch_task_row(self._conn, chat_id, message_id, slot="supersede")
        return self._hydrate_task(row) if row is not None else None

    def _prune_expired_in_tx(
        self, conn: sqlite3.Connection, *, now: float,
        wiped: list[tuple[int, ChannelTaskState]], body_wiped_delivering: list[int],
    ) -> int:
        expired_count = conn.execute(
            "DELETE FROM delivery_records WHERE state != 'delivering' AND expires_at <= ?", (now,)
        ).rowcount

        for rowid, state_val, plain, html, del_state in conn.execute(
            "SELECT t.rowid, t.state, t.plain, t.html, d.state FROM queue_tasks t "
            "LEFT JOIN delivery_records d ON d.chat_id=t.chat_id AND d.message_id=t.message_id "
            "WHERE t.slot='active' AND t.expires_at <= ?", (now,),
        ).fetchall():
            if state_val == "delivering" or del_state == "delivering":
                if plain or html is not None:
                    conn.execute("UPDATE queue_tasks SET plain='', html=NULL WHERE rowid=?", (rowid,))
                body_wiped_delivering.append(rowid)
            else:
                conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                wiped.append((rowid, ChannelTaskState.EXPIRED))
                expired_count += 1

        for (rowid,) in conn.execute(
            "SELECT rowid FROM queue_tasks WHERE slot='supersede' AND expires_at <= ?", (now,)
        ).fetchall():
            conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
            wiped.append((rowid, ChannelTaskState.EXPIRED))
            expired_count += 1

        for cid, mid in conn.execute(
            "SELECT s.chat_id, s.message_id FROM queue_tasks s WHERE s.slot='supersede' "
            "AND NOT EXISTS (SELECT 1 FROM queue_tasks a WHERE a.chat_id=s.chat_id "
            "AND a.message_id=s.message_id AND a.slot='active')"
        ).fetchall():
            if self._promote_supersede_in_tx(conn, (cid, mid), now=now, wiped=wiped)[1]:
                expired_count += 1
        return expired_count

    def _apply_prune_side_effects(
        self,
        expired_count: int,
        wiped: list[tuple[int, ChannelTaskState]],
        ram_wiped_ids: list[int],
        *,
        now: float | None = None,
    ) -> None:
        self._counts["expired"] += sum(1 for _, st in wiped if st == ChannelTaskState.EXPIRED)
        self._wipe_handles(wiped)
        ram_wiped = False
        for rowid in ram_wiped_ids:
            handle = self._live_tasks.get(rowid)
            if handle is not None and (handle.plain or handle.html is not None):
                handle.plain, handle.html, handle.document = "", None, None
                ram_wiped = True
        if expired_count:
            LOGGER.info("channel_queue action=expired count=%s", expired_count)
        self._checkpoint_after_body_wipe(bool(expired_count or ram_wiped or wiped), now=now)

    def prune_expired(self, *, now: float | None = None) -> int:
        if self._load_error is not None or self._conn is None:
            return 0
        now = self._clock() if now is None else now
        wiped: list[tuple[int, ChannelTaskState]] = []
        ram_wiped: list[int] = []
        flushed_keys: list[tuple[int, int]] = []
        settled_del = False

        def _tx(conn: sqlite3.Connection) -> int:
            nonlocal flushed_keys, settled_del
            flushed_keys, settled_del = self._flush_unpersisted_unknowns_in_tx(conn, now, wiped)
            return self._prune_expired_in_tx(conn, now=now, wiped=wiped, body_wiped_delivering=ram_wiped)

        ok, expired_n = self._write_tx(_tx)
        if not ok or expired_n is None:
            self._checkpoint_after_body_wipe(False, now=now)
            return 0
        for k in flushed_keys:
            self._unpersisted_unknowns.pop(k, None)
        self._apply_prune_side_effects(expired_n, wiped, ram_wiped, now=now)
        if expired_n > 0 or settled_del:
            self._signal_wakeup()
        return expired_n

    def _promote_supersede_in_tx(
        self, conn: sqlite3.Connection, key: tuple[int, int], *, now: float,
        wiped: list[tuple[int, ChannelTaskState]],
    ) -> tuple[bool, bool]:
        cid, mid = key
        rec = _fetch_delivery(conn, cid, mid)
        if rec is not None:
            if rec.state == ChannelTaskState.DELIVERING:
                LOGGER.info("channel_queue action=supersede_deferred_while_delivering chat=%s message=%s", redact_id(cid), redact_id(mid))
                return False, False
            if rec.expires_at > now:
                sup = _fetch_task_row(conn, cid, mid, slot="supersede")
                if sup is not None:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (sup[0],))
                    wiped.append((sup[0], ChannelTaskState.DELIVERY_UNKNOWN))
                    LOGGER.warning("channel_queue action=supersede_blocked_by_unknown chat=%s message=%s", redact_id(cid), redact_id(mid))
                return False, False
            conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", (cid, mid))

        sup = _fetch_task_row(conn, cid, mid, slot="supersede")
        if sup is None:
            return False, False
        if sup[16] <= now:
            conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (sup[0],))
            wiped.append((sup[0], ChannelTaskState.EXPIRED))
            return False, True
        conn.execute(
            "UPDATE queue_tasks SET slot='active', state='pending', updated_at=? WHERE rowid=?",
            (now, sup[0]),
        )
        LOGGER.info("channel_queue action=promoted_supersede chat=%s message=%s", redact_id(cid), redact_id(mid))
        return True, False

    def _promote_supersede(self, key: tuple[int, int], *, now: float) -> bool:
        if self._load_error is not None or self._conn is None:
            return False
        wiped: list[tuple[int, ChannelTaskState]] = []
        ok, res = self._write_tx(lambda c: self._promote_supersede_in_tx(c, key, now=now, wiped=wiped))
        if not ok or res is None:
            return False
        if res[1]:
            self._counts["expired"] += 1
        self._wipe_handles(wiped)
        if res[0]:
            self._signal_wakeup()
        return res[0]

    def lease_due(self, *, now: float | None = None) -> ChannelTask | None:
        if self._stop_requested or self._load_error is not None or self._conn is None:
            return None
        now = self._clock() if now is None else now
        wiped: list[tuple[int, ChannelTaskState]] = []
        ram_wiped: list[int] = []
        flushed_keys: list[tuple[int, int]] = []
        expired_n = 0

        def _tx(conn: sqlite3.Connection) -> tuple | None:
            nonlocal expired_n, flushed_keys
            flushed_keys, _ = self._flush_unpersisted_unknowns_in_tx(conn, now, wiped)
            expired_n = self._prune_expired_in_tx(conn, now=now, wiped=wiped, body_wiped_delivering=ram_wiped)
            chosen = conn.execute(
                f"{_TASK_SELECT} WHERE slot='active' AND state='pending' AND next_attempt_at <= ? "
                "AND NOT EXISTS (SELECT 1 FROM delivery_records d "
                "WHERE d.chat_id=queue_tasks.chat_id AND d.message_id=queue_tasks.message_id) "
                "ORDER BY next_attempt_at ASC, created_at ASC LIMIT 1",
                (now,),
            ).fetchone()
            if chosen is None:
                return None
            self._next_lease_id += 1
            conn.execute(
                "UPDATE queue_tasks SET state='translating', lease_id=?, attempts=attempts+1, updated_at=? WHERE rowid=?",
                (self._next_lease_id, now, chosen[0]),
            )
            return conn.execute(f"{_TASK_SELECT} WHERE rowid=?", (chosen[0],)).fetchone()

        ok, row = self._write_tx(_tx)
        if not ok:
            return None
        for k in flushed_keys:
            self._unpersisted_unknowns.pop(k, None)
        self._apply_prune_side_effects(expired_n, wiped, ram_wiped)
        return self._hydrate_task(row) if row is not None else None

    def _settle_active(
        self, chat_id: int, message_id: int, *, terminal_state: ChannelTaskState,
        count_key: str, only_delivering_del: bool, reason: str, now: float | None, lease_id: int | None,
    ) -> None:
        if self._load_error is not None or self._conn is None:
            return
        now = self._clock() if now is None else now
        wiped: list[tuple[int, ChannelTaskState]] = []
        active_info: tuple[int, int] | None = None
        promoted_flag = sup_expired = deleted_delivery = False

        def _tx(conn: sqlite3.Connection) -> bool:
            nonlocal active_info, promoted_flag, sup_expired, deleted_delivery
            trow = _fetch_task_row(conn, chat_id, message_id, lease_id=lease_id)
            if lease_id is not None and trow is None:
                return False
            del_sql = "DELETE FROM delivery_records WHERE chat_id=? AND message_id=?"
            params: list[object] = [chat_id, message_id]
            if only_delivering_del:
                del_sql += " AND state='delivering'"
            if lease_id is not None:
                del_sql += " AND (lease_id IS NULL OR lease_id=?)"
                params.append(lease_id)
            deleted_delivery = conn.execute(del_sql, params).rowcount > 0
            if trow is not None:
                conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (trow[0],))
                wiped.append((trow[0], terminal_state))
                active_info = (trow[0], trow[12])
            promoted_flag, sup_expired = self._promote_supersede_in_tx(
                conn, (chat_id, message_id), now=now, wiped=wiped
            )
            return True

        ok, ran = self._write_tx(_tx)
        if not ok or not ran:
            return
        if active_info is not None:
            rid, attempts = active_info
            if reason and rid in self._live_tasks:
                self._live_tasks[rid].last_reason = reason
            self._counts[count_key] += 1
            LOGGER.info(
                "channel_queue action=%s chat=%s message=%s attempts=%s reason=%s",
                count_key, redact_id(chat_id), redact_id(message_id), attempts, reason or "ok",
            )
        self._wipe_handles(wiped)
        if sup_expired:
            self._counts["expired"] += 1
        self._checkpoint_after_body_wipe(bool(wiped))
        if promoted_flag or deleted_delivery:
            self._signal_wakeup()

    def complete(
        self, chat_id: int, message_id: int, *, now: float | None = None, lease_id: int | None = None
    ) -> None:
        self._settle_active(
            chat_id, message_id, terminal_state=ChannelTaskState.COMPLETED,
            count_key="completed", only_delivering_del=False, reason="", now=now, lease_id=lease_id,
        )

    def expire(
        self, chat_id: int, message_id: int, *, reason: str = "expired",
        now: float | None = None, lease_id: int | None = None,
    ) -> None:
        self._settle_active(
            chat_id, message_id, terminal_state=ChannelTaskState.EXPIRED,
            count_key="expired", only_delivering_del=True, reason=reason, now=now, lease_id=lease_id,
        )

    def fail_or_requeue(
        self, chat_id: int, message_id: int, *, reason: str, retryable: bool = True,
        now: float | None = None, lease_id: int | None = None, min_delay_seconds: float = 0.0,
    ) -> ChannelTaskState:
        """Retry with exponential backoff or move to terminal failed/expired/unknown state."""
        if self._load_error is not None or self._conn is None:
            return ChannelTaskState.FAILED
        now = self._clock() if now is None else now
        mem_unk = self._unpersisted_unknowns.get((chat_id, message_id))
        if mem_unk is not None and mem_unk.expires_at > now:
            return ChannelTaskState.DELIVERY_UNKNOWN
        wiped: list[tuple[int, ChannelTaskState]] = []
        info: dict[str, object] = {}

        def _tx(conn: sqlite3.Connection) -> ChannelTaskState:
            rec = _fetch_delivery(conn, chat_id, message_id)
            if rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN:
                trow = _fetch_task_row(conn, chat_id, message_id, lease_id=lease_id)
                if trow is not None:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (trow[0],))
                    wiped.append((trow[0], ChannelTaskState.DELIVERY_UNKNOWN))
                return ChannelTaskState.DELIVERY_UNKNOWN

            trow = _fetch_task_row(conn, chat_id, message_id, lease_id=lease_id)
            if lease_id is not None and trow is None:
                return ChannelTaskState.FAILED
            if (
                rec is not None and rec.state == ChannelTaskState.DELIVERING
                and (lease_id is None or rec.lease_id in {None, lease_id})
            ):
                if conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", (chat_id, message_id)).rowcount > 0:
                    info["deleted_delivery"] = True

            sup = _fetch_task_row(conn, chat_id, message_id, slot="supersede")
            if sup is not None:
                conn.execute(
                    "UPDATE queue_tasks SET next_attempt_at=? WHERE rowid=?",
                    (max(sup[15], now + min_delay_seconds), sup[0]),
                )
                if trow is not None:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (trow[0],))
                    wiped.append((trow[0], ChannelTaskState.COMPLETED))
                promoted, sup_exp = self._promote_supersede_in_tx(conn, (chat_id, message_id), now=now, wiped=wiped)
                info["promoted"], info["sup_expired"] = promoted, sup_exp
                return ChannelTaskState.PENDING if promoted else ChannelTaskState.EXPIRED

            if trow is None:
                return ChannelTaskState.FAILED
            rowid, attempts, expires_at = trow[0], trow[12], trow[16]
            if now >= expires_at:
                conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                wiped.append((rowid, ChannelTaskState.EXPIRED))
                info["expired_rid"] = rowid
                return ChannelTaskState.EXPIRED
            if retryable and attempts < self.max_attempts:
                delay = max(self.backoff_delay(attempts), min_delay_seconds)
                if now + delay >= expires_at:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                    wiped.append((rowid, ChannelTaskState.EXPIRED))
                    info["expired_rid"] = rowid
                    return ChannelTaskState.EXPIRED
                plain_val, html_val = trow[5], trow[6]
                if not plain_val and rowid in self._live_tasks:
                    plain_val, html_val = self._live_tasks[rowid].plain, self._live_tasks[rowid].html
                conn.execute(
                    "UPDATE queue_tasks SET state='pending', lease_id=NULL, plain=?, html=?, "
                    "last_reason=?, updated_at=?, next_attempt_at=? WHERE rowid=?",
                    (plain_val, html_val, reason, now, now + delay, rowid),
                )
                info["requeued"] = (
                    conn.execute(f"{_TASK_SELECT} WHERE rowid=?", (rowid,)).fetchone(),
                    attempts, delay,
                )
                return ChannelTaskState.PENDING

            conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
            wiped.append((rowid, ChannelTaskState.FAILED))
            info["failed"] = (rowid, attempts)
            return ChannelTaskState.FAILED

        ok, result = self._write_tx(_tx)
        if not ok or result is None:
            return ChannelTaskState.FAILED
        if isinstance(info.get("expired_rid"), int):
            if info["expired_rid"] in self._live_tasks:
                self._live_tasks[info["expired_rid"]].last_reason = reason
            self._counts["expired"] += 1
        if info.get("sup_expired"):
            self._counts["expired"] += 1
        if "failed" in info:
            rid, attempts = info["failed"]  # type: ignore[misc]
            if rid in self._live_tasks:
                self._live_tasks[rid].last_reason = reason
            self._counts["failed"] += 1
            LOGGER.warning("channel_queue action=failed chat=%s message=%s attempts=%s reason=%s", redact_id(chat_id), redact_id(message_id), attempts, reason)
        self._wipe_handles(wiped)
        if "requeued" in info:
            row, attempts, delay = info["requeued"]  # type: ignore[misc]
            self._hydrate_task(row)
            self._signal_wakeup()
            LOGGER.info(
                "channel_queue action=requeued chat=%s message=%s attempts=%s delay=%.1fs reason=%s",
                redact_id(chat_id), redact_id(message_id), attempts, delay, reason,
            )
        if info.get("promoted") or info.get("deleted_delivery"):
            self._signal_wakeup()
        self._checkpoint_after_body_wipe(bool(wiped))
        return result

    # ------------------------------------------------------------------
    # Execution, event-driven scheduler & graceful shutdown
    # ------------------------------------------------------------------

    def _task_is_delivering(self, task: ChannelTask, lease_id: int | None) -> tuple[bool, DeliveryRecord | None]:
        rec = self.get_delivery_record(task.chat_id, task.message_id)
        in_del = task.state == ChannelTaskState.DELIVERING or (
            rec is not None
            and rec.lease_id == lease_id
            and rec.state in {ChannelTaskState.DELIVERING, ChannelTaskState.DELIVERY_UNKNOWN}
        )
        return in_del, rec

    def _mark_task_unknown(
        self, task: ChannelTask, *, lease_id: int | None, reason: str, now: float | None = None
    ) -> bool:
        return self.mark_delivery_unknown(
            task.chat_id, task.message_id, reason=reason, is_edit=task.is_edit,
            update_id=task.update_id, message_date_ts=task.message_date_ts,
            lease_id=lease_id, source="queue", chat_type=task.chat_type,
            length_limit=task.length_limit, now=now,
        )

    async def process_once(self, executor: TaskExecutor, *, now: float | None = None) -> bool:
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
            in_del, rec = self._task_is_delivering(task, lease_id)
            if in_del:
                reason = (
                    rec.reason
                    if rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN
                    else "cancelled_during_delivery"
                )
                self._mark_task_unknown(task, lease_id=lease_id, reason=reason, now=current_now)
            elif self._conn is not None:
                row = _fetch_task_row(self._conn, task.chat_id, task.message_id, lease_id=lease_id)
                if row is not None:
                    if row[16] <= current_now:
                        self.expire(task.chat_id, task.message_id, reason="expired_on_cancel", now=current_now, lease_id=lease_id)
                    else:
                        ok, updated = self._write_tx(
                            lambda c: (
                                c.execute(
                                    "UPDATE queue_tasks SET state='pending', lease_id=NULL, "
                                    "attempts=MAX(0, attempts-1), updated_at=? WHERE rowid=?",
                                    (current_now, row[0]),
                                ),
                                c.execute(f"{_TASK_SELECT} WHERE rowid=?", (row[0],)).fetchone(),
                            )[1]
                        )
                        if ok and updated is not None:
                            self._hydrate_task(updated)
                            self._signal_wakeup()
            raise
        except Exception as exc:  # noqa: BLE001 - worker must never crash loop
            current_now = self._clock() if now is None else now
            in_del, _ = self._task_is_delivering(task, lease_id)
            if in_del:
                self._mark_task_unknown(task, lease_id=lease_id, reason=safe_error_type(exc), now=current_now)
            elif self._conn is not None and _fetch_task_row(self._conn, task.chat_id, task.message_id, lease_id=lease_id):
                self.fail_or_requeue(task.chat_id, task.message_id, reason=safe_error_type(exc), retryable=True, now=now, lease_id=lease_id)
            return True
        finally:
            if self._active_exec_task is exec_task:
                self._active_exec_task = None
                self._active_exec_item = None

        rec = self.get_delivery_record(task.chat_id, task.message_id, now=now)
        if outcome.status == "delivery_unknown" or (rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN):
            self._mark_task_unknown(
                task, lease_id=lease_id,
                reason=outcome.reason or (rec.reason if rec is not None else "delivery_unknown"),
                now=now,
            )
            return True

        if self._conn is None or _fetch_task_row(self._conn, task.chat_id, task.message_id, lease_id=lease_id) is None:
            if self.get(task.chat_id, task.message_id) is None:
                self._promote_supersede(task.post_key, now=self._clock() if now is None else now)
            return True

        if outcome.status == "completed":
            self.complete(task.chat_id, task.message_id, now=now, lease_id=lease_id)
        elif outcome.status == "expired":
            self.expire(task.chat_id, task.message_id, reason=outcome.reason or "expired", now=now, lease_id=lease_id)
        elif outcome.status == "retry":
            self.fail_or_requeue(
                task.chat_id, task.message_id, reason=outcome.reason or "retry",
                retryable=True, now=now, lease_id=lease_id, min_delay_seconds=outcome.retry_after_seconds,
            )
        else:
            self.fail_or_requeue(
                task.chat_id, task.message_id, reason=outcome.reason or "failed",
                retryable=False, now=now, lease_id=lease_id,
            )
        return True

    def start(
        self, executor: TaskExecutor, *, poll_interval_seconds: float = DEFAULT_QUEUE_POLL_INTERVAL_SECONDS
    ) -> None:
        self._stop_requested = False
        self._stopped = False
        loop = asyncio.get_running_loop()
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = loop.create_task(
                self._run_worker(executor, poll_interval_seconds=poll_interval_seconds),
                name="wuwaterm-channel-queue-worker",
            )
        if self._sweeper_task is None or self._sweeper_task.done():
            self._sweeper_task = loop.create_task(
                self._run_expiry_sweeper(poll_interval_seconds=poll_interval_seconds),
                name="wuwaterm-channel-queue-sweeper",
            )

    async def stop(self) -> None:
        """Stop claiming tasks, cancel TRANSLATING immediately, grace-wait DELIVERING."""
        async with self._stop_lock:
            if self._stopped and self._worker_task is None and self._sweeper_task is None:
                return
            self._stop_requested = True
            self._signal_wakeup()
            worker_task, sweeper_task = self._worker_task, self._sweeper_task
            self._worker_task = self._sweeper_task = None

            if sweeper_task is not None and not sweeper_task.done():
                sweeper_task.cancel()
                try:
                    await sweeper_task
                except asyncio.CancelledError:
                    pass

            if worker_task is not None and not worker_task.done():
                exec_task, exec_item = self._active_exec_task, self._active_exec_item
                if exec_task is not None and not exec_task.done() and exec_item is not None:
                    active_task, active_lease = exec_item
                    if self._task_is_delivering(active_task, active_lease)[0]:
                        try:
                            await asyncio.wait_for(asyncio.shield(worker_task), timeout=self.shutdown_delivery_grace_seconds)
                        except asyncio.TimeoutError:
                            self._mark_task_unknown(active_task, lease_id=active_lease, reason="shutdown_timeout")
                            if not exec_task.done():
                                exec_task.cancel()
                            worker_task.cancel()
                            try:
                                await worker_task
                            except asyncio.CancelledError:
                                pass
                    else:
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
                self.checkpoint()
            self._stopped = True

    async def _wait_event(self, event: asyncio.Event, wait_seconds: float | None) -> None:
        if wait_seconds is None:
            await event.wait()
        elif wait_seconds <= 0:
            await asyncio.sleep(0)
        else:
            try:
                await asyncio.wait_for(event.wait(), timeout=wait_seconds)
            except asyncio.TimeoutError:
                pass

    async def _run_expiry_sweeper(self, *, poll_interval_seconds: float) -> None:
        while not self._stop_requested:
            try:
                self.prune_expired()
                self._expiry_wakeup.clear()
                await self._wait_event(self._expiry_wakeup, self._next_wait_seconds(None, expiry_only=True))
            except asyncio.CancelledError:
                return
            except Exception as exc:  # noqa: BLE001 - keep sweeper alive
                LOGGER.warning("channel_queue sweeper iteration error error_type=%s", safe_error_type(exc))
                await asyncio.sleep(min(0.5, max(0.01, poll_interval_seconds)))

    async def _run_worker(self, executor: TaskExecutor, *, poll_interval_seconds: float) -> None:
        while not self._stop_requested:
            try:
                processed = await self.process_once(executor)
            except asyncio.CancelledError:
                return
            except Exception as exc:  # noqa: BLE001 - keep worker alive
                LOGGER.warning("channel_queue worker iteration error error_type=%s", safe_error_type(exc))
                processed = False
            if self._stop_requested:
                return
            if processed:
                await asyncio.sleep(0)
                continue
            self._wakeup.clear()
            await self._wait_event(self._wakeup, self._next_wait_seconds(None))

    def _next_deadline(self, *, expiry_only: bool = False) -> float | None:
        if self._load_error is not None or self._conn is None:
            return None
        now = self._clock()
        candidates = [
            live.expires_at
            for live in self._live_tasks.values()
            if live.state == ChannelTaskState.DELIVERING and (live.plain or live.html is not None)
        ]
        # Retry flushing unpersisted unknowns; only the expiry sweeper owns busy WAL scrub retries.
        if self._unpersisted_unknowns:
            candidates.append(now + self._retry_wakeup_interval())
            for rec in self._unpersisted_unknowns.values():
                if rec.expires_at > now:
                    candidates.append(rec.expires_at)
        if expiry_only and self._wal_scrub_pending:
            retry_at = (
                self._wal_scrub_retry_at
                if self._wal_scrub_retry_at is not None
                else now + self._retry_wakeup_interval()
            )
            candidates.append(retry_at)
        queries = [
            "SELECT MIN(expires_at) FROM queue_tasks WHERE state != 'delivering'",
            "SELECT MIN(expires_at) FROM delivery_records WHERE state != 'delivering'",
        ]
        if not expiry_only:
            queries.append(
                "SELECT MIN(t.next_attempt_at) FROM queue_tasks t "
                "WHERE t.slot='active' AND t.state='pending' AND NOT EXISTS ("
                "SELECT 1 FROM delivery_records d WHERE d.chat_id=t.chat_id AND d.message_id=t.message_id)"
            )
        for sql in queries:
            row = self._conn.execute(sql).fetchone()
            if row and row[0] is not None:
                candidates.append(float(row[0]))
        return min(candidates) if candidates else None

    def _next_wait_seconds(
        self, default_interval: float | None = None, *, expiry_only: bool = False
    ) -> float | None:
        soonest = self._next_deadline(expiry_only=expiry_only)
        if soonest is None:
            return default_interval
        now = self._clock()
        if default_interval is not None:
            soonest = min(soonest, now + default_interval)
        return 0.0 if soonest <= now else max(0.01, soonest - now)

    def stats(self) -> ChannelQueueStats:
        if self._load_error is not None or self._conn is None:
            return ChannelQueueStats(
                pending=0, in_flight=0, completed=self._counts["completed"],
                failed=self._counts["failed"], expired=self._counts["expired"],
                superseded=self._counts["superseded"], dropped_overflow=self._counts["dropped_overflow"],
                persistence_enabled=self.persistence_enabled(), unknown_cap=self.unknown_max_size,
                persist_failures=self._persist_failures, last_persist_ok=self._last_persist_ok,
                persistence_corrupt=self._load_error is not None,
                persistence_error=self._load_error or "",
                dropped_persistence_locked=self._counts["dropped_persistence_locked"],
            )
        now = self._clock()
        self.prune_expired(now=now)
        pending = translating = delivering = 0
        for slot, state, count in self._conn.execute(
            "SELECT slot, state, COUNT(*) FROM queue_tasks GROUP BY slot, state"
        ).fetchall():
            if slot == "supersede" or state == "pending":
                pending += count
            elif state == "translating":
                translating += count

        # Merge DB deliveries with any unpersisted in-memory unknowns so /status stays accurate.
        merged_deliveries: dict[tuple[int, int], tuple[str, str]] = {
            (cid, mid): (state, reason)
            for cid, mid, state, reason in self._conn.execute(
                "SELECT chat_id, message_id, state, reason FROM delivery_records"
            ).fetchall()
        }
        for key, rec in self._unpersisted_unknowns.items():
            if rec.expires_at > now:
                merged_deliveries[key] = (ChannelTaskState.DELIVERY_UNKNOWN.value, rec.reason)
            else:
                merged_deliveries.pop(key, None)

        reasons: Counter[str] = Counter()
        for state, reason in merged_deliveries.values():
            if state == "delivering":
                delivering += 1
            elif state == "delivery_unknown":
                reasons[reason or "unknown"] += 1
        total_deliveries = len(merged_deliveries)

        return ChannelQueueStats(
            pending=pending, in_flight=translating + delivering,
            completed=self._counts["completed"], failed=self._counts["failed"],
            expired=self._counts["expired"], superseded=self._counts["superseded"],
            dropped_overflow=self._counts["dropped_overflow"],
            persistence_enabled=self.persistence_enabled(), translating=translating,
            delivering=delivering, delivery_unknown=sum(reasons.values()),
            unknown_cap=self.unknown_max_size, unknown_full=total_deliveries >= self.unknown_max_size,
            unknown_reasons=tuple(sorted(reasons.items())),
            dropped_unknown_cap=self._counts["dropped_unknown_cap"],
            persist_failures=self._persist_failures, last_persist_ok=self._last_persist_ok,
            persistence_corrupt=False, persistence_error="",
            dropped_persistence_locked=self._counts["dropped_persistence_locked"],
        )

    def _signal_expiry_wakeup(self) -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        self._expiry_wakeup.set()

    def _signal_wakeup(self) -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        self._wakeup.set()
        self._expiry_wakeup.set()


def export_queue_to_legacy_json(db_path: str | Path, json_path: str | Path) -> None:
    """Export a SQLite WAL queue DB back to v1 ``channel_queue.json`` for rollback."""
    src, dst = Path(db_path), Path(json_path)
    conn = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
    try:
        deliveries = [
            {
                "chat_id": r[0], "message_id": r[1], "state": r[2], "is_edit": bool(r[3]),
                "update_id": r[4], "message_date_ts": r[5], "recorded_at": r[6],
                "updated_at": r[7], "expires_at": r[8], "reason": r[9],
                "expected_chunks": r[10], "source": r[12], "chat_type": r[13], "length_limit": r[14],
            }
            for r in conn.execute(_DELIVERY_SELECT).fetchall()
        ]
        del_keys = {(d["chat_id"], d["message_id"]) for d in deliveries}

        def _fmt(r: tuple) -> dict[str, object]:
            return {
                "task_id": r[1], "chat_id": r[2], "message_id": r[3], "chat_type": r[4],
                "plain": r[5], "html": r[6], "is_edit": bool(r[7]), "update_id": r[8],
                "message_date_ts": r[9], "length_limit": r[10], "state": r[11],
                "attempts": r[12], "created_at": r[13], "updated_at": r[14],
                "next_attempt_at": r[15], "expires_at": r[16], "last_reason": r[17],
            }

        tasks = [
            _fmt(r)
            for r in conn.execute(f"{_TASK_SELECT} WHERE slot='active' AND state IN ('pending','translating')").fetchall()
            if (r[2], r[3]) not in del_keys
        ]
        supersede = [_fmt(r) for r in conn.execute(f"{_TASK_SELECT} WHERE slot='supersede'").fetchall()]
    finally:
        conn.close()

    dst.parent.mkdir(parents=True, exist_ok=True)
    with staged_text(dst) as handle:
        json.dump(
            {"version": QUEUE_SCHEMA_VERSION, "tasks": tasks, "supersede": supersede, "deliveries": deliveries},
            handle, ensure_ascii=False, separators=(",", ":"),
        )
    if os.name == "posix":
        os.chmod(dst, 0o600)
    sync_parent(dst)


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "export-json":
        export_queue_to_legacy_json(sys.argv[2], sys.argv[3])
    else:
        raise SystemExit("Usage: python -m wuwaterm_telegram.channel_queue export-json <db_path> <json_path>")
