"""Bounded, recoverable channel translation retry queue backed by SQLite.

Explicit single-enum task/delivery state machine:
    pending -> translating -> delivering -> completed
                                         -> delivery_unknown (never auto-resent)
                           -> pending    (cancel during translating, or backoff retry)
            -> failed / expired          (terminal task states)
    delivering -> pending                (429 RetryAfter, or a connection that never opened,
                                          when no prior chunk is unknown)

Both pure in-memory (``storage_path=None`` -> ``:memory:``) and disk persistence
(``channel_queue.db`` in DELETE mode with ``PRAGMA secure_delete=ON``) execute the
exact same SQLite schema, indexes, and ``BEGIN IMMEDIATE`` transactions.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from contextlib import closing, suppress
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
import hashlib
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
from typing import TYPE_CHECKING, Any, Callable, Coroutine, TypeVar, cast

from .state_validation import LegacyReplies, LegacySettings
from .redaction import redact_id, safe_error_type
from .state_files import staged_text, sync_parent

if TYPE_CHECKING:
    from .document import Document


LOGGER = logging.getLogger(__name__)
QUEUE_SCHEMA_VERSION = 2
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


_ORPHAN_SUPERSEDES = (
    "SELECT s.chat_id, s.message_id FROM queue_tasks s WHERE s.slot='supersede' "
    "AND NOT EXISTS (SELECT 1 FROM queue_tasks a WHERE a.chat_id=s.chat_id "
    "AND a.message_id=s.message_id AND a.slot='active')"
)

_TASK_SQL = """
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
"""

_SCHEMA_SQL = _TASK_SQL + """
CREATE TABLE IF NOT EXISTS queue_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) STRICT;
"""

_STATE_SQL = """
CREATE TABLE reply_index (
    chat_id INTEGER NOT NULL,
    message_id INTEGER NOT NULL,
    expires_at REAL NOT NULL,
    reply_ids TEXT,
    expected_chunks INTEGER CHECK(expected_chunks > 0),
    PRIMARY KEY(chat_id, message_id)
) STRICT;
CREATE INDEX reply_expiry ON reply_index(expires_at, chat_id, message_id);
CREATE TABLE chat_settings (
    chat_id INTEGER PRIMARY KEY,
    public INTEGER NOT NULL DEFAULT 0 CHECK(public IN (0,1)),
    allowed INTEGER NOT NULL DEFAULT 0 CHECK(allowed IN (0,1))
) STRICT;
"""

_SQLITE_INT64_MIN = -(1 << 63)
_SQLITE_INT64_MAX = (1 << 63) - 1
_LEGACY_MIGRATED_META_KEY = "legacy_json_migrated"
_TASK_COLUMNS = (
    "task_id, chat_id, message_id, chat_type, plain, html, is_edit, update_id, message_date_ts, "
    "length_limit, state, attempts, created_at, updated_at, next_attempt_at, expires_at, last_reason, lease_id"
)
_TASK_SELECT = f"SELECT rowid, {_TASK_COLUMNS} FROM queue_tasks"
_DELIVERY_SELECT = "SELECT * FROM delivery_records"
_INSERT_TASK_SQL = (
    f"INSERT INTO queue_tasks (slot, {_TASK_COLUMNS}) VALUES "
    "(:slot, :task_id, :chat_id, :message_id, :chat_type, :plain, :html, :is_edit, :update_id, "
    ":message_date_ts, :length_limit, :state, :attempts, :created_at, :updated_at, :next_attempt_at, "
    ":expires_at, :last_reason, :lease_id)"
)
_UPSERT_DELIVERY_SQL = (
    "INSERT OR REPLACE INTO delivery_records VALUES "
    "(:chat_id, :message_id, :state, :is_edit, :update_id, :message_date_ts, :recorded_at, "
    ":updated_at, :expires_at, :reason, :expected_chunks, :lease_id, :source, :chat_type, :length_limit)"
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


# One-way pre-0.20.10 migration only (0.20.10–0.21.x supports 0.20.9 rollback).
# Retire in 0.22.0 once the rollback floor is 0.20.10 and all managed queues use
# DELETE. Block non-empty legacy WALs and require migration via the last 0.21.x.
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


def _db_files(db_path: Path) -> list[Path]:
    return [db_path, *(Path(f"{db_path}{suffix}") for suffix in ("-journal", "-wal", "-shm"))]


def _enforce_mode_0600(path: Path) -> None:
    if os.name != "posix":
        return
    os.chmod(path, 0o600)
    actual_mode = stat.S_IMODE(path.stat().st_mode)
    if actual_mode != 0o600:
        raise PermissionError(f"expected 0600 mode, got {oct(actual_mode)}")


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
    reason: str
    expected_chunks: int | None
    lease_id: int | None
    source: str  # "queue" | "direct"
    chat_type: str
    length_limit: int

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


TaskExecutor = Callable[[ChannelTask], Coroutine[Any, Any, TaskExecutionOutcome]]


def _is_older_or_same_version(incoming: int | None, existing: int | None) -> bool:
    return incoming is not None and existing is not None and incoming <= existing


def _wipe_task(task: ChannelTask, terminal_state: ChannelTaskState) -> None:
    task.state = terminal_state
    task.plain = ""
    task.html = None
    task.document = None


def _row_to_delivery(row: sqlite3.Row) -> DeliveryRecord:
    fields = dict(row)
    fields["state"] = ChannelTaskState(row["state"])
    fields["is_edit"] = bool(row["is_edit"])
    return DeliveryRecord(**fields)


def _upsert_delivery(conn: sqlite3.Connection, rec: DeliveryRecord) -> None:
    # No observed-without-reply sentinel may survive a possible send.
    conn.execute("DELETE FROM reply_index WHERE chat_id=? AND message_id=? AND reply_ids IS NULL",
                 rec.post_key)
    conn.execute(_UPSERT_DELIVERY_SQL, vars(rec))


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
) -> sqlite3.Row | None:
    return conn.execute(
        f"{_TASK_SELECT} WHERE chat_id=? AND message_id=? AND slot=? AND (? IS NULL OR lease_id=?)",
        (chat_id, message_id, slot, lease_id, lease_id),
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
        legacy_replies: Path | None = None,
        legacy_settings: Path | None = None,
        persist_tasks: bool = True,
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

        self._persist_tasks = persist_tasks
        self._legacy_state: dict[str, Path] = {}
        if self.storage_path:
            self._legacy_state = {
                "replies": legacy_replies or self.storage_path.with_name("channel_replies.json"),
                "settings": legacy_settings or self.storage_path.with_name("chat_settings.json"),
            }
        self._clock = clock
        self._conn: sqlite3.Connection | None = None
        self._live_tasks: dict[int, ChannelTask] = {}
        # Body-free in-memory fallback when mark_delivery_unknown cannot write to DB.
        self._unpersisted_unknowns: dict[tuple[int, int], DeliveryRecord] = {}
        self._counts: Counter[str] = Counter()
        self._persist_failures = 0
        self._last_persist_ok: bool | None = None
        self._load_error: str | None = None
        self._corrupt_source: str | None = None
        self._next_lease_id = 0
        self._next_task_seq = 0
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
        return self.storage_path is not None and self._persist_tasks

    def is_persistence_corrupt(self) -> bool:
        return self._load_error is not None

    def persistence_error(self) -> str | None:
        return self._load_error

    def close(self) -> None:
        self._close_conn_only()
        for task in self._live_tasks.values():
            _wipe_task(task, task.state)
        self._live_tasks.clear()
        self._unpersisted_unknowns.clear()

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
                os.close(os.open(target, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600))
            _enforce_mode_0600(target)
        conn = sqlite3.connect(str(target), isolation_level=None, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            if not is_new:
                if [result for result, in conn.execute("PRAGMA integrity_check")] != ["ok"]:
                    raise sqlite3.DatabaseError("integrity_check failed")
                version = conn.execute("PRAGMA user_version").fetchone()[0]
                if version not in (1, QUEUE_SCHEMA_VERSION):
                    raise ValueError("unsupported queue schema version")
                # Check column order and primary keys without duplicating the schema
                # or treating SQL whitespace differences as database corruption.
                with closing(sqlite3.connect(":memory:")) as expected:
                    expected.executescript(_SCHEMA_SQL + (_STATE_SQL if version == QUEUE_SCHEMA_VERSION else ""))
                    tables = {r["name"] for r in conn.execute("PRAGMA main.table_list") if r["strict"]}
                    for name, in expected.execute("SELECT name FROM sqlite_schema WHERE type='table'"):
                        query = f"PRAGMA main.table_xinfo({name})"
                        if name not in tables or list(map(tuple, conn.execute(query))) != expected.execute(query).fetchall():
                            raise ValueError("invalid queue schema")
            conn.execute("PRAGMA secure_delete=ON")
            if isinstance(target, Path):
                conn.execute("PRAGMA synchronous=EXTRA")
                if conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0] != "delete":
                    raise sqlite3.DatabaseError("journal mode change failed")
            if is_new:
                conn.executescript("BEGIN IMMEDIATE;" + _SCHEMA_SQL + "PRAGMA user_version=1; COMMIT;")
                version = 1
            if version == 1 or any(path.exists() for path in self._legacy_state.values()):
                # A malformed input must never make a valid queue eligible for reset.
                self._corrupt_source = "state_import"
                with conn:
                    conn.executescript("BEGIN IMMEDIATE;" + (_STATE_SQL if version == 1 else ""))
                    for kind, path in self._legacy_state.items():
                        if conn.execute("SELECT 1 FROM queue_meta WHERE key=?", (kind,)).fetchone():
                            continue
                        try:
                            source = path.read_bytes()
                        except FileNotFoundError:
                            continue
                        self._import_state(conn, kind, source)
                        conn.execute("INSERT INTO queue_meta VALUES (?, ?)",
                                     (kind, hashlib.sha256(source).hexdigest()))
                    if version == 1:
                        self._finish_legacy_originals(conn)
                        conn.execute(f"PRAGMA user_version={QUEUE_SCHEMA_VERSION}")
                self._corrupt_source = None
            if not self._persist_tasks:
                # Shadow only the two opt-in tables. No post body may spill to disk.
                conn.execute("PRAGMA temp_store=MEMORY")
                conn.executescript(_TASK_SQL.replace("CREATE TABLE", "CREATE TEMP TABLE"))
            return conn
        except Exception:
            conn.close()
            raise

    def _finish_legacy_originals(self, conn: sqlite3.Connection) -> None:
        # Only v1 could commit all original chunks separately from the gate.
        # An old reply never proves an edit, or an unknown delivery, succeeded.
        conn.execute(
            "DELETE FROM delivery_records AS d WHERE state='delivering' AND is_edit=0 "
            "AND EXISTS (SELECT 1 FROM reply_index AS r WHERE r.chat_id=d.chat_id "
            "AND r.message_id=d.message_id AND r.expires_at>? AND r.reply_ids IS NOT NULL "
            "AND r.expected_chunks IS NULL "
            "AND json_array_length(r.reply_ids)>=coalesce(d.expected_chunks, 1))",
            (self._clock(),),
        )

    @staticmethod
    def _import_state(conn: sqlite3.Connection, kind: str, source: bytes) -> None:
        if kind == "settings":
            settings = LegacySettings.model_validate_json(source)
            allowed = set(settings.allowed)
            conn.executemany(
                "INSERT INTO chat_settings VALUES (?, ?, ?)",
                ((cid, settings.public.get(cid, False), cid in allowed)
                 for cid in settings.public.keys() | allowed),
            )
            return
        replies = LegacyReplies.model_validate_json(source)
        conn.executemany(
            "INSERT INTO reply_index VALUES (?, ?, ?, ?, ?)",
            ((r.chat_id, r.message_id, r.expires_at, json.dumps(r.reply_message_ids),
              r.expected_chunks if (r.expected_chunks or 0) > len(r.reply_message_ids) else None)
             for r in replies.entries),
        )
        conn.executemany(
            "INSERT INTO reply_index VALUES (?, ?, ?, NULL, NULL) ON CONFLICT DO NOTHING",
            ((r.chat_id, r.message_id, r.expires_at) for r in replies.observed),
        )
        diagnostics = replies.model_dump(include={"last_channel_update", "missed_posts"})
        conn.execute(
            "INSERT OR IGNORE INTO queue_meta VALUES ('diagnostics', ?)",
            (json.dumps(diagnostics, default=datetime.isoformat),),
        )

    def _archive_state(self, conn: sqlite3.Connection) -> None:
        for kind, path in self._legacy_state.items():
            marker = conn.execute("SELECT value FROM queue_meta WHERE key=?", (kind,)).fetchone()
            if not marker:
                continue
            # The transaction is durable. Retry only the matching source on restart.
            try:
                if path.exists() and hashlib.sha256(path.read_bytes()).hexdigest() == marker[0]:
                    self._archive_json(path)
            except OSError as exc:
                LOGGER.warning("legacy %s archive failed error_type=%s", kind, safe_error_type(exc))

    def _open_and_recover(self) -> None:
        db_path = self.storage_path
        legacy = self._legacy_json_path if self._persist_tasks else None
        if db_path is None:
            self._conn = self._connect_and_configure(":memory:", is_new=True)
            return
        parsed = None
        try:
            exists = db_path.exists()
            if exists and not db_path.stat().st_size:
                raise sqlite3.DatabaseError("empty database")
            if not exists and any(p.exists() for p in _db_files(db_path)[1:]):
                raise sqlite3.DatabaseError("orphan journal")
            # v0.20.9 only. SQLite can silently discard a damaged commit before
            # integrity_check sees it, losing the blocker for a sent post.
            wal = Path(f"{db_path}-wal")
            if wal.exists():
                valid, detail = _verify_wal_integrity(wal)
                if not valid:
                    self._lock_corrupt_persistence("persistence_corrupt_wal", detail, source="db")
                    return
            if legacy is not None and not legacy.exists():
                legacy = None
            if not exists and legacy is not None:
                parsed = self._read_and_validate_legacy_json(legacy)
                if parsed is None:
                    return
            self._conn = conn = self._connect_and_configure(db_path, is_new=not exists)
            self._archive_state(conn)
            if not self._persist_tasks:
                return
            if legacy is not None:
                if conn.execute("SELECT 1 FROM queue_meta WHERE key=? AND value='1'",
                                (_LEGACY_MIGRATED_META_KEY,)).fetchone():
                    self._archive_legacy_queue(legacy)
                    if self._load_error:
                        return
                elif not (conn.execute("SELECT 1 FROM queue_tasks LIMIT 1").fetchone()
                          or conn.execute("SELECT 1 FROM delivery_records LIMIT 1").fetchone()):
                    if parsed is None:
                        parsed = self._read_and_validate_legacy_json(legacy)
                    if parsed is not None:
                        self._import_legacy_payload(parsed, legacy)
                    return
            if exists:
                self._recover_open_db()
        except (OSError, sqlite3.Error, ValueError, OverflowError) as exc:
            code = "persistence_corrupt_db"
            if isinstance(exc, PermissionError):
                code = "persistence_insecure_permissions"
            elif isinstance(exc, OSError):
                code = "persistence_unreadable"
            elif isinstance(exc, ValueError):
                code = "persistence_invalid_schema"
            if self._corrupt_source == "state_import":
                code = "legacy_state_import_failed"
            self._lock_corrupt_persistence(code, safe_error_type(exc), source=self._corrupt_source or "db")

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
        if not isinstance(raw, dict) or type(raw_ver) is not int or raw_ver != 1:
            self._lock_corrupt_persistence("persistence_invalid_schema", "bad_version", source="legacy_json")
            return None
        sections = {}
        for key, spec, states in (
            ("tasks", _LEGACY_TASK_SPEC, {"pending", "translating"}),
            ("deliveries", _LEGACY_DELIVERY_SPEC, {"delivering", "delivery_unknown"}),
            ("supersede", _LEGACY_TASK_SPEC, {"pending"}),
            ("delivery_supersede", _LEGACY_TASK_SPEC, {"pending"}),
        ):
            items = raw.get(key)
            if items is None and key != "tasks":
                items = []
            error = f"persistence_invalid_{key}"
            if not isinstance(items, list):
                if "supersede" in key:
                    error = "persistence_invalid_schema"
                self._lock_corrupt_persistence(error, f"{key}_not_a_list", source="legacy_json")
                return None
            try:
                sections[key] = [_parse_legacy_row(item, spec) for item in items]
                if any(row["state"] not in states for row in sections[key]):
                    raise ValueError("invalid state")
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                self._lock_corrupt_persistence(error, safe_error_type(exc), source="legacy_json")
                return None
        return sections["deliveries"], sections["tasks"], sections["supersede"] + sections["delivery_supersede"]

    def _import_legacy_payload(
        self, parsed: tuple[list[dict], list[dict], list[dict]], legacy_path: Path
    ) -> None:
        deliveries, tasks, supersedes = parsed

        def _tx(conn: sqlite3.Connection) -> None:
            conn.executemany(_UPSERT_DELIVERY_SQL, (item | {"lease_id": None} for item in deliveries))
            self._finish_legacy_originals(conn)
            for slot, rows in (("active", tasks), ("supersede", supersedes)):
                dedup: dict[tuple[int, int], dict] = {}
                for item in rows:
                    key = (item["chat_id"], item["message_id"])
                    prev = dedup.get(key)
                    if prev is None or not _is_older_or_same_version(item["update_id"], prev["update_id"]):
                        dedup[key] = item
                conn.executemany(
                    _INSERT_TASK_SQL, (item | {"slot": slot, "lease_id": None} for item in dedup.values())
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
        self._archive_legacy_queue(legacy_path)

    def _archive_legacy_queue(self, legacy_path: Path) -> None:
        # Unlike settings and reply IDs, a legacy task file contains message bodies.
        try:
            self._archive_json(legacy_path)
        except OSError as exc:
            self._lock_corrupt_persistence(
                "persistence_insecure_permissions", safe_error_type(exc), source="legacy_json"
            )

    def _archive_json(self, legacy_path: Path) -> None:
        # Never publish a backup before restricting its permissions.
        _enforce_mode_0600(legacy_path)
        (_, backup_dst) = _unique_backup_paths([legacy_path], "migrated", int(self._clock()))[0]
        try:
            os.replace(legacy_path, backup_dst)
        except OSError as exc:
            LOGGER.warning("channel_queue migrated legacy JSON but archive failed error_type=%s", safe_error_type(exc))
            return

        try:
            _enforce_mode_0600(backup_dst)
            sync_parent(backup_dst)
        except OSError:
            with suppress(OSError):
                os.replace(backup_dst, legacy_path)
            raise
        LOGGER.info("channel_queue migrated legacy JSON state into SQLite")

    def _recover_open_db(self) -> None:
        """Single crash-recovery path for both existing SQLite DBs and imported legacy JSON."""
        now = self._clock()
        deltas = Counter[str]()

        def _tx(conn: sqlite3.Connection) -> None:
            active_deliveries: set[tuple[int, int]] = set()
            for row in conn.execute(_DELIVERY_SELECT).fetchall():
                rec = _row_to_delivery(row)
                eff_exp = rec.expires_at
                if rec.message_date_ts is not None and self.post_max_age_seconds is not None:
                    eff_exp = min(eff_exp, rec.message_date_ts + self.post_max_age_seconds)
                if eff_exp <= now:
                    conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", rec.post_key)
                    continue
                active_deliveries.add(rec.post_key)
                if rec.state == ChannelTaskState.DELIVERING:
                    reason = "crash_during_delivery" if (not rec.reason or rec.reason == "delivering") else rec.reason
                    conn.execute(
                        "UPDATE delivery_records SET state='delivery_unknown', reason=?, "
                        "lease_id=NULL, updated_at=?, expires_at=? WHERE chat_id=? AND message_id=?",
                        (reason, now, eff_exp, rec.chat_id, rec.message_id),
                    )
                elif rec.lease_id is not None or eff_exp != rec.expires_at:
                    conn.execute(
                        "UPDATE delivery_records SET lease_id=NULL, expires_at=? "
                        "WHERE chat_id=? AND message_id=?",
                        (eff_exp, rec.chat_id, rec.message_id),
                    )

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
                    continue
                key = (cid, mid)
                if key in active_deliveries:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                    if slot == "supersede":
                        LOGGER.warning(
                            "channel_queue action=recovery_supersede_blocked_by_unknown chat=%s message=%s",
                            redact_id(cid), redact_id(mid),
                        )
                    continue
                if slot == "active" and state_val == ChannelTaskState.DELIVERING.value:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                    continue
                clamped_exp = min(eff_exp, now + self.ttl_seconds)
                clamped_next = max(now, next_at)
                prev = kept.get(key)
                if prev is not None:
                    if _is_older_or_same_version(uid, prev[1]):
                        conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                        continue
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (prev[0],))
                elif len(kept) >= self.max_size:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
                    deltas["dropped_overflow"] += 1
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
                kept[key] = (rowid, uid)

        ok, _ = self._write_tx(_tx)
        if not ok:
            self._lock_corrupt_persistence("persistence_corrupt_db", "recovery_failed", source="db")
            return
        self._counts.update(deltas)

    def can_reset_corrupt_persistence(self) -> bool:
        return (self.is_persistence_corrupt() and self.storage_path is not None
                and self._corrupt_source != "state_import")

    def reset_corrupt_persistence(self, *, backup: bool = True) -> tuple[bool, str]:
        """Owner-explicit recovery: archive corrupt files (including -wal/-shm), then reset."""
        if self._load_error is None or self.storage_path is None:
            return False, "not_corrupt"

        if not self.can_reset_corrupt_persistence():
            return False, "repair_legacy_state_and_restart"
        prev_error, prev_source = self._load_error, self._corrupt_source
        self._close_conn_only()
        candidates = (
            [self._legacy_json_path]
            if prev_source == "legacy_json" and self._legacy_json_path is not None
            else _db_files(self.storage_path)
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
            self._conn = self._connect_and_configure(self.storage_path, is_new=not self.storage_path.exists())
        except (OSError, sqlite3.Error, ValueError, OverflowError):
            _restore()
            self._load_error, self._corrupt_source = prev_error, prev_source
            return False, "persist_failed"

        self._last_persist_ok = True
        LOGGER.warning("channel_queue corrupt persistence archived and reset by owner")
        return True, "reset"

    # ------------------------------------------------------------------
    # Transaction & handle helpers
    # ------------------------------------------------------------------

    def _needs_write(self, query: str, params: tuple) -> bool:
        # Even an otherwise empty transaction retries failed unknown records.
        if self._unpersisted_unknowns:
            return True
        assert self._conn is not None
        try:
            return self._conn.execute(query, params).fetchone() is not None
        except (sqlite3.Error, OSError, OverflowError):
            # Let the normal transaction retry and account for persistence errors.
            return True

    def _write_tx(
        self, fn: Callable[[sqlite3.Connection], _T], *, now: float | None = None
    ) -> tuple[bool, _T | None]:
        conn = self._conn
        wiped: list[tuple[int, ChannelTaskState]] = []
        try:
            if self._load_error or conn is None:
                raise sqlite3.DatabaseError("queue unavailable")
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                if self._unpersisted_unknowns:
                    self._flush_unpersisted_unknowns_in_tx(conn, self._clock() if now is None else now, wiped)
                result = fn(conn)
        except (sqlite3.Error, OSError, OverflowError) as exc:
            self._persist_failures += 1
            self._last_persist_ok = False
            LOGGER.warning("channel_queue persistence write failed error_type=%s", safe_error_type(exc))
            return False, None
        if self._unpersisted_unknowns:
            self._unpersisted_unknowns.clear()
            self._wipe_handles(wiped)
            self._signal_wakeup()
        if self.persistence_enabled():
            self._last_persist_ok = True
        return True, result

    def _hydrate_task(self, row: sqlite3.Row, *, keep_memory_body: bool = False) -> ChannelTask:
        fields = dict(row)
        rowid = fields.pop("rowid")
        fields["state"] = ChannelTaskState(fields["state"])
        fields["is_edit"] = bool(fields["is_edit"])
        task = self._live_tasks.get(rowid)
        if task is None:
            task = self._live_tasks[rowid] = ChannelTask(**fields)
        else:
            if keep_memory_body and fields["state"] == ChannelTaskState.DELIVERING and not fields["plain"]:
                del fields["plain"], fields["html"]
            vars(task).update(fields)
        return task

    def _wipe_handles(self, wiped: list[tuple[int, ChannelTaskState]]) -> None:
        for rowid, terminal_state in wiped:
            handle = self._live_tasks.pop(rowid, None)
            if handle is not None:
                _wipe_task(handle, terminal_state)

    def _flush_unpersisted_unknowns_in_tx(
        self, conn: sqlite3.Connection, now: float, wiped: list[tuple[int, ChannelTaskState]]
    ) -> None:
        for key, rec in self._unpersisted_unknowns.items():
            for rowid, in conn.execute(
                "DELETE FROM queue_tasks WHERE chat_id=? AND message_id=? RETURNING rowid", key
            ):
                wiped.append((rowid, ChannelTaskState.DELIVERY_UNKNOWN))
            if rec.expires_at <= now:
                conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", key)
            else:
                _upsert_delivery(conn, rec)

    def _effective_deliveries(self, now: float) -> dict[tuple[int, int], DeliveryRecord]:
        assert self._conn is not None
        records = {r.post_key: r for r in map(_row_to_delivery, self._conn.execute(_DELIVERY_SELECT))}
        records.update(self._unpersisted_unknowns)
        return {key: r for key, r in records.items()
                if r.state == ChannelTaskState.DELIVERING or r.expires_at > now}

    def _next_task_id(self, chat_id: int, message_id: int, now: float) -> str:
        self._next_task_seq += 1
        return f"{chat_id}:{message_id}:{int(now * 1000)}:{self._next_task_seq}"

    # ------------------------------------------------------------------
    # Deadlines & reply-index reconciliation
    # ------------------------------------------------------------------

    def backoff_delay(self, attempts: int) -> float:
        return min(self.max_backoff_seconds, self.base_backoff_seconds * (2 ** max(0, attempts - 1)))

    def _compute_deadline(self, now: float, message_date_ts: float | None) -> float:
        deadline = now + self.ttl_seconds
        if message_date_ts is not None and self.post_max_age_seconds is not None:
            return min(deadline, message_date_ts + self.post_max_age_seconds)
        return deadline

    def _compute_delivery_expiry(self, now: float, message_date_ts: float | None) -> float:
        horizon = self.post_max_age_seconds or self.ttl_seconds
        return (message_date_ts if message_date_ts is not None else now) + horizon

    def read_state(self, query: str, params: tuple = ()) -> list[sqlite3.Row]:
        if self._conn is None:
            return []
        return self._conn.execute(query, params).fetchall()

    def write_state(self, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        ok, result = self._write_tx(fn)
        if not ok:
            raise OSError("state transaction failed")
        return cast(_T, result)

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
        records = self._effective_deliveries(now)
        return (chat_id, message_id) not in records and len(records) >= self.unknown_max_size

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
        rec = self._unpersisted_unknowns.get((chat_id, message_id)) or _fetch_delivery(self._conn, chat_id, message_id)
        if rec and rec.state != ChannelTaskState.DELIVERING and rec.expires_at <= now:
            self.prune_expired(now=now)
            return None
        return rec

    def list_delivery_unknown(
        self, *, chat_id: int | None = None, now: float | None = None
    ) -> list[DeliveryRecord]:
        if self._load_error is not None or self._conn is None:
            return []
        now = self._clock() if now is None else now
        self.prune_expired(now=now)
        records = (r for r in self._effective_deliveries(now).values()
                   if r.state == ChannelTaskState.DELIVERY_UNKNOWN and (chat_id is None or r.chat_id == chat_id))
        return sorted(records, key=lambda r: (r.recorded_at, r.chat_id, r.message_id))

    def discard_delivery_unknown(
        self, chat_id: int, message_id: int, *, now: float | None = None
    ) -> tuple[bool, str]:
        if self._load_error is not None:
            return False, "persistence_corrupt"
        now = self._clock() if now is None else now
        self.prune_expired(now=now)
        ok, deleted = self._write_tx(
            lambda c: c.execute(
                "DELETE FROM delivery_records WHERE chat_id=? AND message_id=? AND state='delivery_unknown'",
                (chat_id, message_id),
            ).rowcount > 0, now=now,
        )
        if not ok:
            return False, "persist_failed"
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
            and row["expires_at"] > now
            and row["state"] in {ChannelTaskState.TRANSLATING.value, ChannelTaskState.DELIVERING.value}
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

        allow_unknown = allow_known_edit or allow_explicit_resend

        task_rowid, cap_count = None, 0

        def _tx(conn: sqlite3.Connection) -> DeliveryStartResult:
            nonlocal task_rowid, cap_count
            if lease_id is not None:
                trow = _fetch_task_row(conn, chat_id, message_id, lease_id=lease_id)
                if trow is None or trow["expires_at"] <= now or trow["state"] not in {"translating", "delivering"}:
                    return DeliveryStartResult(False, "lease_invalid")
                task_rowid = trow["rowid"]

            existing_rec = _fetch_delivery(conn, chat_id, message_id)
            if (
                existing_rec is not None
                and existing_rec.state == ChannelTaskState.DELIVERY_UNKNOWN
                and not allow_unknown
            ):
                return DeliveryStartResult(False, "delivery_unknown_blocked")
            if existing_rec is None:
                cap_count = conn.execute("SELECT COUNT(*) FROM delivery_records").fetchone()[0]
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

        ok, result, _ = self._write_pruned(now, _tx)
        if not ok or result is None:
            blocker = self._unpersisted_unknowns.get((chat_id, message_id))
            if blocker and blocker.expires_at > now and not allow_unknown:
                return DeliveryStartResult(False, "delivery_unknown_blocked")
            LOGGER.warning(
                "channel_queue action=delivering_persist_failed chat=%s message=%s source=%s",
                redact_id(chat_id), redact_id(message_id), source,
            )
            return DeliveryStartResult(False, "persist_failed")

        if not result.ok:
            if result.reason == "unknown_cap_reached":
                self._counts["dropped_unknown_cap"] += 1
                LOGGER.warning(
                    "channel_queue action=rejected_unknown_cap chat=%s message=%s source=%s deliveries=%s cap=%s",
                    redact_id(chat_id), redact_id(message_id), source, cap_count, self.unknown_max_size,
                )
            return result

        if task_rowid is not None and task_rowid in self._live_tasks:
            self._live_tasks[task_rowid].state = ChannelTaskState.DELIVERING
            self._live_tasks[task_rowid].updated_at = now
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

        ok, updated = self._write_tx(_tx, now=now)
        return bool(ok and updated)

    def mark_delivery_unknown(
        self,
        chat_id: int,
        message_id: int,
        *,
        reason: str,
        is_edit: bool | None = None,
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
        sup_blocked = False

        # Snapshot existing metadata (read-only) so even if the DB write fails
        # we still record an accurate body-free in-memory unknown blocker.
        prior_rec = self._unpersisted_unknowns.get(key)
        prior_trow: sqlite3.Row | None = None
        if self._conn is not None and self._load_error is None:
            try:
                if prior_rec is None:
                    prior_rec = _fetch_delivery(self._conn, chat_id, message_id)
                prior_trow = _fetch_task_row(self._conn, chat_id, message_id, lease_id=lease_id)
            except sqlite3.Error:
                pass

        eff_date = message_date_ts if message_date_ts is not None else (
            prior_rec.message_date_ts if prior_rec else (prior_trow["message_date_ts"] if prior_trow else None)
        )
        # A rejected explicit resend restores the original kind, which can differ
        # from the temporary DELIVERING record. Queue tasks still defer to it.
        if source == "direct" and is_edit is not None:
            eff_edit = is_edit
        elif prior_rec is not None:
            eff_edit = prior_rec.is_edit
        else:
            eff_edit = bool(prior_trow["is_edit"]) if prior_trow else bool(is_edit)
        eff_uid = update_id if update_id is not None else (
            prior_rec.update_id if prior_rec else (prior_trow["update_id"] if prior_trow else None)
        )
        eff_chunks = expected_chunks if expected_chunks is not None else (prior_rec.expected_chunks if prior_rec else None)
        unknown = DeliveryRecord(
            chat_id, message_id, ChannelTaskState.DELIVERY_UNKNOWN, eff_edit, eff_uid,
            eff_date, prior_rec.recorded_at if prior_rec else now, now,
            self._compute_delivery_expiry(now, eff_date),
            reason or "delivery_unknown", eff_chunks, None,
            prior_rec.source if prior_rec else source,
            prior_rec.chat_type if prior_rec else chat_type,
            prior_rec.length_limit if prior_rec else length_limit,
        )

        def _tx(conn: sqlite3.Connection) -> None:
            nonlocal sup_blocked
            for rid, slot in conn.execute(
                "DELETE FROM queue_tasks WHERE chat_id=? AND message_id=? "
                "AND (slot='supersede' OR ? IS NULL OR lease_id=?) RETURNING rowid, slot",
                (*key, lease_id, lease_id),
            ):
                wiped.append((rid, ChannelTaskState.DELIVERY_UNKNOWN))
                sup_blocked |= slot == "supersede"
            if unknown.expires_at <= now:
                conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", key)
            else:
                _upsert_delivery(conn, unknown)

        ok, _ = self._write_tx(_tx, now=now)
        if not ok:
            # Keep the blocker even after expiry until a transaction removes stale rows.
            self._unpersisted_unknowns[key] = unknown
            wiped = [(rid, ChannelTaskState.DELIVERY_UNKNOWN)
                     for rid, handle in self._live_tasks.items() if handle.post_key == key]
        elif sup_blocked:
            LOGGER.warning(
                "channel_queue action=supersede_blocked_by_unknown chat=%s message=%s reason=%s",
                redact_id(chat_id), redact_id(message_id), reason,
            )
        self._wipe_handles(wiped)
        if unknown.expires_at > now:
            if not prior_rec or prior_rec.state != ChannelTaskState.DELIVERY_UNKNOWN:
                self._counts["delivery_unknown_recorded"] += 1
        elif ok:
            self._counts["expired"] += 1
        LOGGER.warning(
            "channel_queue action=delivery_unknown chat=%s message=%s edit=%s reason=%s persisted=%s",
            redact_id(chat_id), redact_id(message_id), unknown.is_edit, reason, ok,
        )
        self._signal_wakeup()
        return ok

    def confirm_reply(
        self, chat_id: int, message_id: int, lease_id: int | None, update_id: int | None,
        save_reply: Callable[[sqlite3.Connection], None],
    ) -> None:
        """Commit final chunk IDs and retire only the matching delivery together."""
        def save(conn: sqlite3.Connection) -> None:
            if not conn.execute(
                "SELECT 1 FROM delivery_records WHERE chat_id=? AND message_id=? "
                "AND state='delivering' AND lease_id IS ? AND update_id IS ?",
                (chat_id, message_id, lease_id, update_id),
            ).fetchone():
                raise sqlite3.DatabaseError("delivery superseded")
            save_reply(conn)

        if lease_id is not None:
            self._settle_active(chat_id, message_id, terminal_state=ChannelTaskState.COMPLETED,
                                reason="", now=None, lease_id=lease_id, save_reply=save)
            return

        def finish(conn: sqlite3.Connection) -> list[sqlite3.Row]:
            save(conn)
            conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?",
                         (chat_id, message_id))
            return conn.execute(
                "DELETE FROM queue_tasks WHERE chat_id=? AND message_id=? AND state='pending' "
                "AND (? IS NULL OR update_id IS NULL OR update_id<=?) RETURNING rowid",
                (chat_id, message_id, update_id, update_id),
            ).fetchall()

        rows = self.write_state(finish)
        self._wipe_handles([(rid, ChannelTaskState.COMPLETED) for rid, in rows])
        self._signal_wakeup()

    def finish_direct_delivery(
        self, chat_id: int, message_id: int, *, clear_unknown: bool = False, now: float | None = None
    ) -> None:
        if self._load_error is not None or self._conn is None:
            return
        clause = "" if clear_unknown else " AND state != 'delivery_unknown'"
        ok, deleted = self._write_tx(
            lambda c: c.execute(
                f"DELETE FROM delivery_records WHERE chat_id=? AND message_id=? AND lease_id IS NULL{clause}",
                (chat_id, message_id),
            ).rowcount > 0, now=now,
        )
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
        wiped: list[tuple[int, ChannelTaskState]] = []

        def _tx(conn: sqlite3.Connection) -> tuple[str, sqlite3.Row | None]:
            rec = _fetch_delivery(conn, chat_id, message_id)
            if rec and rec.state == ChannelTaskState.DELIVERY_UNKNOWN:
                return "rejected_delivery_unknown", None
            if expires_at <= now:
                return "expired_on_enqueue", None

            existing = _fetch_task_row(conn, chat_id, message_id)
            next_at = now + delay
            slot = "active"
            if existing is None:
                if rec is None and conn.execute("SELECT COUNT(*) FROM delivery_records").fetchone()[0] >= self.unknown_max_size:
                    return "dropped_unknown_cap", None
                if conn.execute("SELECT COUNT(*) FROM queue_tasks WHERE slot='active'").fetchone()[0] >= self.max_size:
                    return "dropped_overflow", None
            elif existing["state"] == "pending":
                if _is_older_or_same_version(update_id, existing["update_id"]):
                    return "ignored_stale_version", existing
                row = conn.execute(
                    "UPDATE queue_tasks SET plain=?, html=?, is_edit=is_edit OR ?, update_id=COALESCE(?,update_id), "
                    "message_date_ts=?, length_limit=?, updated_at=?, next_attempt_at=MAX(next_attempt_at,?), "
                    f"expires_at=?, last_reason=? WHERE rowid=? RETURNING rowid, {_TASK_COLUMNS}",
                    (plain, html, is_edit, update_id, message_date_ts, length_limit, now, next_at,
                     expires_at, reason, existing["rowid"]),
                ).fetchone()
                return "superseded", row
            else:
                slot = "supersede"
                buffered = _fetch_task_row(conn, chat_id, message_id, slot=slot)
                latest = buffered if buffered and buffered["update_id"] is not None else existing
                if _is_older_or_same_version(update_id, latest["update_id"]):
                    return "ignored_stale_inflight_version", buffered or existing
                if buffered:
                    next_at = max(next_at, buffered["next_attempt_at"])
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (buffered["rowid"],))
                    wiped.append((buffered["rowid"], ChannelTaskState.COMPLETED))

            task = ChannelTask(
                self._next_task_id(chat_id, message_id, now), chat_id, message_id, chat_type, plain, html,
                is_edit or bool(existing and existing["is_edit"]), update_id, message_date_ts, length_limit,
                ChannelTaskState.PENDING, 0, now, now, next_at, expires_at, reason,
            )
            row = conn.execute(
                f"{_INSERT_TASK_SQL} RETURNING rowid, {_TASK_COLUMNS}", vars(task) | {"slot": slot}
            ).fetchone()
            return ("enqueued" if slot == "active" else "buffered_during_inflight"), row

        ok, result, _ = self._write_pruned(now, _tx)
        if not ok or result is None:
            return None
        self._wipe_handles(wiped)
        act, row = result
        level = logging.INFO if row or act == "expired_on_enqueue" else logging.WARNING
        LOGGER.log(level, "channel_queue action=%s chat=%s message=%s reason=%s",
                   act, redact_id(chat_id), redact_id(message_id), reason)
        if row is None:
            if act == "expired_on_enqueue":
                self._counts["expired"] += 1
            elif act in {"dropped_unknown_cap", "dropped_overflow"}:
                self._counts[act] += 1
            return None
        task = self._hydrate_task(row, keep_memory_body=True)
        if act in {"superseded", "buffered_during_inflight"}:
            task.document = None
            self._counts["superseded"] += 1
        if act in {"superseded", "buffered_during_inflight", "enqueued"}:
            self._signal_wakeup()
        return task

    def cancel_pending(self, chat_id: int, message_id: int, *, update_id: int | None = None) -> bool:
        if self._load_error is not None or self._conn is None:
            return False
        match = (
            "FROM queue_tasks WHERE chat_id=? AND message_id=? AND state='pending' "
            "AND (? IS NULL OR update_id IS NULL OR update_id<=?)"
        )
        params = (chat_id, message_id, update_id, update_id)
        if not self._needs_write(f"SELECT 1 {match} LIMIT 1", params):
            return False
        ok, rows = self._write_tx(lambda c: c.execute(
            f"DELETE {match} RETURNING rowid", params,
        ).fetchall())
        if not ok or not rows:
            return False
        self._wipe_handles([(rid, ChannelTaskState.COMPLETED) for rid, in rows])
        return True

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

        for rowid, in conn.execute(
            "DELETE FROM queue_tasks WHERE slot='supersede' AND expires_at <= ? RETURNING rowid", (now,)
        ):
            wiped.append((rowid, ChannelTaskState.EXPIRED))
            expired_count += 1

        for cid, mid in conn.execute(
            _ORPHAN_SUPERSEDES
        ).fetchall():
            if self._promote_supersede_in_tx(conn, (cid, mid), now=now, wiped=wiped)[1]:
                expired_count += 1
        return expired_count

    def _write_pruned(
        self, now: float, fn: Callable[[sqlite3.Connection], _T]
    ) -> tuple[bool, _T | None, int]:
        wiped: list[tuple[int, ChannelTaskState]] = []
        ram_wiped: list[int] = []
        expired = 0

        def _tx(conn: sqlite3.Connection) -> _T:
            nonlocal expired
            expired = self._prune_expired_in_tx(conn, now=now, wiped=wiped, body_wiped_delivering=ram_wiped)
            return fn(conn)

        ok, result = self._write_tx(_tx, now=now)
        if not ok:
            return False, None, 0
        self._counts["expired"] += sum(st == ChannelTaskState.EXPIRED for _, st in wiped)
        self._wipe_handles(wiped)
        for rowid in ram_wiped:
            handle = self._live_tasks.get(rowid)
            if handle is not None:
                handle.plain, handle.html, handle.document = "", None, None
        if expired:
            LOGGER.info("channel_queue action=expired count=%s", expired)
            self._signal_wakeup()
        return True, result, expired

    def prune_expired(self, *, now: float | None = None) -> int:
        if self._load_error is not None or self._conn is None:
            return 0
        now = self._clock() if now is None else now
        if not self._needs_write(
            "SELECT 1 FROM queue_tasks WHERE expires_at <= ? "
            "UNION ALL SELECT 1 FROM delivery_records WHERE state='delivery_unknown' AND expires_at <= ? "
            f"UNION ALL SELECT 1 FROM ({_ORPHAN_SUPERSEDES}) LIMIT 1",
            (now, now),
        ):
            return 0
        _, _, expired = self._write_pruned(now, lambda _: None)
        return expired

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
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (sup["rowid"],))
                    wiped.append((sup["rowid"], ChannelTaskState.DELIVERY_UNKNOWN))
                    LOGGER.warning("channel_queue action=supersede_blocked_by_unknown chat=%s message=%s", redact_id(cid), redact_id(mid))
                return False, False
            conn.execute("DELETE FROM delivery_records WHERE chat_id=? AND message_id=?", (cid, mid))

        sup = _fetch_task_row(conn, cid, mid, slot="supersede")
        if sup is None:
            return False, False
        if sup["expires_at"] <= now:
            conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (sup["rowid"],))
            wiped.append((sup["rowid"], ChannelTaskState.EXPIRED))
            return False, True
        conn.execute(
            "UPDATE queue_tasks SET slot='active', state='pending', updated_at=? WHERE rowid=?",
            (now, sup["rowid"]),
        )
        LOGGER.info("channel_queue action=promoted_supersede chat=%s message=%s", redact_id(cid), redact_id(mid))
        return True, False

    def _promote_supersede(self, key: tuple[int, int], *, now: float) -> bool:
        if self._load_error is not None or self._conn is None:
            return False
        wiped: list[tuple[int, ChannelTaskState]] = []
        ok, res = self._write_tx(lambda c: self._promote_supersede_in_tx(c, key, now=now, wiped=wiped), now=now)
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

        def _tx(conn: sqlite3.Connection) -> sqlite3.Row | None:
            self._next_lease_id += 1
            return conn.execute(
                "UPDATE queue_tasks SET state='translating', lease_id=?, attempts=attempts+1, updated_at=? "
                "WHERE rowid=(SELECT rowid FROM queue_tasks WHERE slot='active' AND state='pending' "
                "AND next_attempt_at<=? AND NOT EXISTS (SELECT 1 FROM delivery_records d "
                "WHERE d.chat_id=queue_tasks.chat_id AND d.message_id=queue_tasks.message_id) "
                f"ORDER BY next_attempt_at, created_at LIMIT 1) RETURNING rowid, {_TASK_COLUMNS}",
                (self._next_lease_id, now, now),
            ).fetchone()

        ok, row, _ = self._write_pruned(now, _tx)
        return self._hydrate_task(row) if ok and row is not None else None

    def _settle_active(
        self, chat_id: int, message_id: int, *, terminal_state: ChannelTaskState,
        reason: str, now: float | None, lease_id: int | None,
        save_reply: Callable[[sqlite3.Connection], None] | None = None,
    ) -> None:
        if self._load_error is not None or self._conn is None:
            return
        now = self._clock() if now is None else now
        wiped: list[tuple[int, ChannelTaskState]] = []
        key = (chat_id, message_id)
        keep_unknown = terminal_state == ChannelTaskState.EXPIRED or key in self._unpersisted_unknowns

        def _tx(conn: sqlite3.Connection) -> tuple[sqlite3.Row | None, bool, bool]:
            active = conn.execute(
                "DELETE FROM queue_tasks WHERE chat_id=? AND message_id=? AND slot='active' "
                "AND (? IS NULL OR lease_id=?) RETURNING rowid, attempts",
                (*key, lease_id, lease_id),
            ).fetchone()
            if active is None and lease_id is not None:
                if save_reply:
                    raise sqlite3.DatabaseError("lost delivery lease")
                return None, False, False
            if save_reply:
                save_reply(conn)
            deleted = conn.execute(
                "DELETE FROM delivery_records WHERE chat_id=? AND message_id=? "
                "AND (? IS NULL OR lease_id IS NULL OR lease_id=?) AND (NOT ? OR state='delivering')",
                (*key, lease_id, lease_id, keep_unknown),
            ).rowcount
            if active:
                wiped.append((active["rowid"], terminal_state))
            promoted, expired = self._promote_supersede_in_tx(conn, key, now=now, wiped=wiped)
            return active, bool(promoted or deleted), expired

        ok, result = self._write_tx(_tx, now=now)
        if not ok or result is None:
            if save_reply:
                raise OSError("could not commit delivered reply")
            return
        active_info, wake, sup_expired = result
        count_key = terminal_state.value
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
        if wake:
            self._signal_wakeup()

    def complete(
        self, chat_id: int, message_id: int, *, now: float | None = None, lease_id: int | None = None
    ) -> None:
        self._settle_active(
            chat_id, message_id, terminal_state=ChannelTaskState.COMPLETED,
            reason="", now=now, lease_id=lease_id,
        )

    def expire(
        self, chat_id: int, message_id: int, *, reason: str = "expired",
        now: float | None = None, lease_id: int | None = None,
    ) -> None:
        self._settle_active(
            chat_id, message_id, terminal_state=ChannelTaskState.EXPIRED,
            reason=reason, now=now, lease_id=lease_id,
        )

    def fail_or_requeue(
        self, chat_id: int, message_id: int, *, reason: str, retryable: bool = True,
        now: float | None = None, lease_id: int | None = None, min_delay_seconds: float = 0.0,
    ) -> None:
        """Retry with exponential backoff or move to terminal failed/expired/unknown state."""
        if self._load_error is not None or self._conn is None:
            return
        now = self._clock() if now is None else now
        mem_unk = self._unpersisted_unknowns.get((chat_id, message_id))
        if mem_unk is not None and mem_unk.expires_at > now:
            return
        wiped: list[tuple[int, ChannelTaskState]] = []
        requeued: sqlite3.Row | None = None
        wake = False
        attempts = 0
        delay = 0.0

        def _tx(conn: sqlite3.Connection) -> None:
            nonlocal requeued, wake, attempts, delay
            rec = _fetch_delivery(conn, chat_id, message_id)
            trow = _fetch_task_row(conn, chat_id, message_id, lease_id=lease_id)
            if rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN:
                if trow is not None:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (trow["rowid"],))
                    wiped.append((trow["rowid"], ChannelTaskState.DELIVERY_UNKNOWN))
                return

            if lease_id is not None and trow is None:
                return
            wake = bool(conn.execute(
                "DELETE FROM delivery_records WHERE chat_id=? AND message_id=? AND state='delivering' "
                "AND (? IS NULL OR lease_id IS NULL OR lease_id=?)", (chat_id, message_id, lease_id, lease_id),
            ).rowcount)
            if conn.execute(
                "UPDATE queue_tasks SET next_attempt_at=MAX(next_attempt_at, ?) "
                "WHERE chat_id=? AND message_id=? AND slot='supersede'",
                (now + min_delay_seconds, chat_id, message_id),
            ).rowcount:
                if trow is not None:
                    conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (trow["rowid"],))
                    wiped.append((trow["rowid"], ChannelTaskState.COMPLETED))
                promoted, _ = self._promote_supersede_in_tx(conn, (chat_id, message_id), now=now, wiped=wiped)
                wake |= promoted
                return

            if trow is None:
                return
            rowid, attempts, expires_at = trow["rowid"], trow["attempts"], trow["expires_at"]
            can_retry = retryable and attempts < self.max_attempts
            delay = max(self.backoff_delay(attempts), min_delay_seconds) if can_retry else 0.0
            if can_retry and now + delay < expires_at:
                plain, html = trow["plain"], trow["html"]
                if not plain and rowid in self._live_tasks:
                    plain, html = self._live_tasks[rowid].plain, self._live_tasks[rowid].html
                requeued = conn.execute(
                    "UPDATE queue_tasks SET state='pending', lease_id=NULL, plain=?, html=?, "
                    f"last_reason=?, updated_at=?, next_attempt_at=? WHERE rowid=? RETURNING rowid, {_TASK_COLUMNS}",
                    (plain, html, reason, now, now + delay, rowid),
                ).fetchone()
                return

            terminal = ChannelTaskState.EXPIRED if now + delay >= expires_at else ChannelTaskState.FAILED
            conn.execute("DELETE FROM queue_tasks WHERE rowid=?", (rowid,))
            wiped.append((rowid, terminal))

        ok, _ = self._write_tx(_tx, now=now)
        if not ok:
            return
        for rid, state in wiped:
            if state in {ChannelTaskState.EXPIRED, ChannelTaskState.FAILED}:
                self._counts[state.value] += 1
                if rid in self._live_tasks:
                    self._live_tasks[rid].last_reason = reason
                if state == ChannelTaskState.FAILED:
                    LOGGER.warning("channel_queue action=failed chat=%s message=%s attempts=%s reason=%s",
                                   redact_id(chat_id), redact_id(message_id), attempts, reason)
        self._wipe_handles(wiped)
        if requeued is not None:
            self._hydrate_task(requeued)
            LOGGER.info(
                "channel_queue action=requeued chat=%s message=%s attempts=%s delay=%.1fs reason=%s",
                redact_id(chat_id), redact_id(message_id), attempts, delay, reason,
            )
        if wake or requeued is not None:
            self._signal_wakeup()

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
                    if row["expires_at"] <= current_now:
                        self.expire(task.chat_id, task.message_id, reason="expired_on_cancel", now=current_now, lease_id=lease_id)
                    else:
                        ok, updated = self._write_tx(
                            lambda c: c.execute(
                                "UPDATE queue_tasks SET state='pending', lease_id=NULL, "
                                "attempts=MAX(0, attempts-1), updated_at=? WHERE rowid=? "
                                f"RETURNING rowid, {_TASK_COLUMNS}", (current_now, row["rowid"]),
                            ).fetchone(), now=current_now,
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
        else:
            retry = outcome.status == "retry"
            self.fail_or_requeue(
                task.chat_id, task.message_id, reason=outcome.reason or ("retry" if retry else "failed"),
                retryable=retry, now=now, lease_id=lease_id,
                min_delay_seconds=outcome.retry_after_seconds if retry else 0.0,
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
                self._run_worker(executor),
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

    async def _run_worker(self, executor: TaskExecutor) -> None:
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
        if self._unpersisted_unknowns:
            candidates.append(now + min(0.5, max(0.05, self.base_backoff_seconds or 0.25)))
            candidates.extend(r.expires_at for r in self._unpersisted_unknowns.values() if r.expires_at > now)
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
            (deadline,) = self._conn.execute(sql).fetchone()
            if deadline is not None:
                candidates.append(deadline)
        return min(candidates, default=None)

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
        pending = translating = 0
        records = {}
        if self._conn is not None and self._load_error is None:
            now = self._clock()
            self.prune_expired(now=now)
            counts = dict(self._conn.execute("SELECT state, COUNT(*) FROM queue_tasks GROUP BY state"))
            pending, translating = counts.get("pending", 0), counts.get("translating", 0)
            records = self._effective_deliveries(now)
        reasons = Counter(r.reason or "unknown" for r in records.values()
                          if r.state == ChannelTaskState.DELIVERY_UNKNOWN)
        total_deliveries = len(records)
        delivering = total_deliveries - sum(reasons.values())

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
            persistence_corrupt=self._load_error is not None, persistence_error=self._load_error or "",
            dropped_persistence_locked=self._counts["dropped_persistence_locked"],
        )

    def _signal_wakeup(self) -> None:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        self._wakeup.set()
        self._expiry_wakeup.set()


def export_queue_to_legacy_json(db_path: str | Path, json_path: str | Path) -> None:
    """Export a SQLite queue DB back to v1 ``channel_queue.json`` for rollback."""
    src, dst = Path(db_path), Path(json_path)
    conn = sqlite3.connect(f"{src.resolve().as_uri()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    try:
        def _fmt(row: sqlite3.Row) -> dict[str, object]:
            return {k: bool(row[k]) if k == "is_edit" else row[k]
                    for k in row.keys() if k not in {"rowid", "lease_id"}}

        deliveries = [_fmt(r) for r in conn.execute(_DELIVERY_SELECT)]
        del_keys = {(d["chat_id"], d["message_id"]) for d in deliveries}
        tasks = [
            _fmt(r)
            for r in conn.execute(f"{_TASK_SELECT} WHERE slot='active' AND state IN ('pending','translating')")
            if (r["chat_id"], r["message_id"]) not in del_keys
        ]
        supersede = [_fmt(r) for r in conn.execute(f"{_TASK_SELECT} WHERE slot='supersede'")]
    finally:
        conn.close()

    dst.parent.mkdir(parents=True, exist_ok=True)
    with staged_text(dst) as handle:
        json.dump(
            {"version": 1, "tasks": tasks, "supersede": supersede, "deliveries": deliveries},
            handle, ensure_ascii=False, separators=(",", ":"),
        )
    if os.name == "posix":
        os.chmod(dst, 0o600)
    sync_parent(dst)


def export_v1_state(source: Path, destination: Path) -> None:
    """Create the complete v0.20.12 layout from one stopped SQLite snapshot."""
    destination.mkdir(mode=0o700)
    target = destination / "channel_queue.db"
    os.close(os.open(target, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600))
    with closing(sqlite3.connect(target)) as db:
        with closing(sqlite3.connect(f"{source.resolve().as_uri()}?mode=ro", uri=True)) as src:
            if src.execute("PRAGMA user_version").fetchone()[0] != QUEUE_SCHEMA_VERSION:
                raise ValueError("expected a migrated database")
            src.backup(db)
        settings = db.execute("SELECT * FROM chat_settings ORDER BY chat_id").fetchall()
        chats = {"public": {str(cid): bool(public) for cid, public, _ in settings},
                 "allowed": [cid for cid, _, allowed in settings if allowed]}
        trail = db.execute("SELECT value FROM queue_meta WHERE key='diagnostics'").fetchone()
        replies = json.loads(trail[0]) if trail else {}
        replies.update(version=1, entries=[], observed=[])
        for cid, mid, expiry, ids, expected in db.execute("SELECT * FROM reply_index"):
            row = {"chat_id": cid, "message_id": mid, "expires_at": expiry}
            if ids is not None:
                row["reply_message_ids"] = json.loads(ids)
                if expected is not None:
                    row["expected_chunks"] = expected
            replies["observed" if ids is None else "entries"].append(row)
        for name, payload in (("chat_settings.json", chats), ("channel_replies.json", replies)):
            with staged_text(destination / name) as handle:
                json.dump(payload, handle)
        db.executescript("""
            PRAGMA secure_delete=ON;
            BEGIN IMMEDIATE;
            DROP TABLE reply_index;
            DROP TABLE chat_settings;
            DELETE FROM queue_meta WHERE key IN ('replies', 'settings', 'diagnostics');
            PRAGMA user_version=1;
            COMMIT;
        """)
    sync_parent(target)
    sync_parent(destination)


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "export-json":
        export_queue_to_legacy_json(sys.argv[2], sys.argv[3])
    elif len(sys.argv) == 4 and sys.argv[1] == "export-v1":
        export_v1_state(Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        raise SystemExit("Usage: python -m wuwaterm_telegram.channel_queue "
                         "export-v1 <db_path> <new_directory> | export-json <db_path> <json_path>")
