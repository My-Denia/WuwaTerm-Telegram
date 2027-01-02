"""Unified SQLite channel post state, delivery gate, reply index, and retry queue.

Schema v3 consolidates ``queue_tasks``, ``delivery_records``, and ``reply_index``
into one STRICT ``channel_posts`` table keyed by ``(chat_id, message_id)`` with
three partial indexes. Existing v2 databases migrate atomically in place.
"""

from __future__ import annotations

import asyncio
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, suppress
from dataclasses import dataclass
from enum import Enum
import json
import logging
import math
import os
from pathlib import Path
import re
import sqlite3
import stat
import threading
import time
from typing import TYPE_CHECKING, Any, Callable, Coroutine, TypeVar, cast

from .redaction import redact_id, safe_error_type

if TYPE_CHECKING:
    from .document import Document

LOGGER = logging.getLogger(__name__)
QUEUE_SCHEMA_VERSION = 3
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
# Exclude transient 'delivering' from the partial index so direct posts touch zero work-index pages.
_WORK_PRED = "task_state IS NOT NULL OR delivery_state = 'delivery_unknown' OR supersede_expires_at IS NOT NULL"
_ALL_WORK_PRED = "task_state IS NOT NULL OR delivery_state IS NOT NULL OR supersede_expires_at IS NOT NULL"
_WORK_COLS = (
    "delivery_state", "delivery_meta", "delivery_expires_at",
    "task_state", "task_plain", "task_html", "task_meta",
    "task_created_at", "task_next_attempt_at", "task_expires_at",
    "supersede_json", "supersede_expires_at",
)
_REPLY_COLS = ("reply_ids", "reply_expected_chunks", "reply_expires_at")
_CLEAR_WORK_SQL = ", ".join(f"{c}=NULL" for c in _WORK_COLS)
_SET_WORK_SQL = ", ".join(f"{c}=excluded.{c}" for c in _WORK_COLS)
_SET_ALL_SQL = ", ".join(f"{c}=excluded.{c}" for c in (*_REPLY_COLS, *_WORK_COLS))
_WORK_COL_LIST = ", ".join(_WORK_COLS)
_WORK_PH = ", ".join("?" for _ in _WORK_COLS)
_ALL_PH = ", ".join("?" for _ in range(2 + len(_REPLY_COLS) + len(_WORK_COLS)))
_REC_SKIP = frozenset({"chat_id", "message_id", "state", "expires_at"})
_ACT_SKIP = frozenset({"chat_id", "message_id", "plain", "html", "state", "created_at", "next_attempt_at", "expires_at"})
_SUP_SKIP = frozenset({"chat_id", "message_id", "state", "lease_id"})
_PRUNE_WHERE = (
    f"({_WORK_PRED}) AND ((delivery_state='delivery_unknown' AND delivery_expires_at<=?) "
    "OR task_expires_at<=? OR supersede_expires_at<=? OR (task_state IS NULL AND supersede_json IS NOT NULL))"
)


class ChannelTaskState(str, Enum):
    PENDING = "pending"
    TRANSLATING = "translating"
    DELIVERING = "delivering"
    COMPLETED = "completed"
    DELIVERY_UNKNOWN = "delivery_unknown"
    FAILED = "failed"
    EXPIRED = "expired"


_DELIVERY_INDEX_DDL = (
    "CREATE INDEX IF NOT EXISTS idx_channel_posts_delivery ON channel_posts "
    "(delivery_expires_at, delivery_state) WHERE delivery_state IS NOT NULL"
)
_POSTS_DDL = (
    "CREATE TABLE IF NOT EXISTS channel_posts ("
    "chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, "
    "reply_ids TEXT, reply_expected_chunks INTEGER CHECK (reply_expected_chunks IS NULL OR reply_expected_chunks >= 1), "
    "reply_expires_at REAL, "
    "delivery_state TEXT CHECK (delivery_state IS NULL OR delivery_state IN ('delivering', 'delivery_unknown')), "
    "delivery_meta TEXT, delivery_expires_at REAL, "
    "task_state TEXT CHECK (task_state IS NULL OR task_state IN ('pending', 'translating', 'delivering')), "
    "task_plain TEXT, task_html TEXT, task_meta TEXT, "
    "task_created_at REAL, task_next_attempt_at REAL, task_expires_at REAL, "
    "supersede_json TEXT, supersede_expires_at REAL, PRIMARY KEY (chat_id, message_id)) STRICT;\n"
    "CREATE INDEX IF NOT EXISTS idx_channel_posts_reply_expiry ON channel_posts "
    "(reply_expires_at, chat_id, message_id) WHERE reply_expires_at IS NOT NULL;\n"
    f"CREATE INDEX IF NOT EXISTS idx_channel_posts_work ON channel_posts (task_next_attempt_at, task_created_at) WHERE {_WORK_PRED};\n"
    f"{_DELIVERY_INDEX_DDL};\n"
)
_SCHEMA_V3_SQL = _POSTS_DDL + (
    "CREATE TABLE IF NOT EXISTS queue_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;\n"
    "CREATE TABLE IF NOT EXISTS chat_settings (chat_id INTEGER PRIMARY KEY, "
    "public INTEGER NOT NULL DEFAULT 0 CHECK(public IN (0,1)), allowed INTEGER NOT NULL DEFAULT 0 CHECK(allowed IN (0,1))) STRICT;\n"
)
_V2_SCHEMA_SQL = (
    "CREATE TABLE queue_tasks (chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, "
    "slot TEXT NOT NULL CHECK (slot IN ('active', 'supersede')), task_id TEXT NOT NULL, chat_type TEXT NOT NULL, "
    "plain TEXT NOT NULL, html TEXT, is_edit INTEGER NOT NULL CHECK (is_edit IN (0, 1)), update_id INTEGER, "
    "message_date_ts REAL, length_limit INTEGER NOT NULL CHECK (length_limit >= 1), "
    "state TEXT NOT NULL CHECK ((slot = 'active' AND state IN ('pending', 'translating', 'delivering')) OR (slot = 'supersede' AND state = 'pending')), "
    "attempts INTEGER NOT NULL CHECK (attempts >= 0), created_at REAL NOT NULL, updated_at REAL NOT NULL, "
    "next_attempt_at REAL NOT NULL, expires_at REAL NOT NULL, last_reason TEXT NOT NULL, lease_id INTEGER, "
    "PRIMARY KEY (chat_id, message_id, slot)) STRICT;"
    "CREATE TABLE delivery_records (chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, "
    "state TEXT NOT NULL CHECK (state IN ('delivering', 'delivery_unknown')), is_edit INTEGER NOT NULL CHECK (is_edit IN (0, 1)), "
    "update_id INTEGER, message_date_ts REAL, recorded_at REAL NOT NULL, updated_at REAL NOT NULL, expires_at REAL NOT NULL, "
    "reason TEXT NOT NULL, expected_chunks INTEGER CHECK (expected_chunks IS NULL OR expected_chunks >= 1), "
    "lease_id INTEGER, source TEXT NOT NULL, chat_type TEXT NOT NULL, length_limit INTEGER NOT NULL CHECK (length_limit >= 1), "
    "PRIMARY KEY (chat_id, message_id)) STRICT;"
    "CREATE TABLE queue_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;"
    "CREATE TABLE reply_index (chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL, expires_at REAL NOT NULL, "
    "reply_ids TEXT, expected_chunks INTEGER CHECK(expected_chunks > 0), PRIMARY KEY(chat_id, message_id)) STRICT;"
    "CREATE TABLE chat_settings (chat_id INTEGER PRIMARY KEY, public INTEGER NOT NULL DEFAULT 0 CHECK(public IN (0,1)), "
    "allowed INTEGER NOT NULL DEFAULT 0 CHECK(allowed IN (0,1))) STRICT;"
)
_TEMP_POSTS_DDL = (
    _POSTS_DDL.replace("CREATE TABLE IF NOT EXISTS channel_posts", "CREATE TEMP TABLE IF NOT EXISTS channel_posts")
    .replace("CREATE INDEX IF NOT EXISTS idx_channel_posts_reply_expiry", "CREATE INDEX IF NOT EXISTS temp.idx_channel_posts_reply_expiry")
    .replace("CREATE INDEX IF NOT EXISTS idx_channel_posts_work", "CREATE INDEX IF NOT EXISTS temp.idx_channel_posts_work")
    .replace("CREATE INDEX IF NOT EXISTS idx_channel_posts_delivery", "CREATE INDEX IF NOT EXISTS temp.idx_channel_posts_delivery")
)


class StateMigrationError(RuntimeError):
    """State must be migrated before the bot can start."""


def check_legacy_json(*directories: Path, explicit: tuple[Path, ...] = ()) -> None:
    names = ("channel_queue.json", "chat_settings.json", "channel_replies.json")
    if any(p.exists() for p in {d / n for d in directories for n in names}.union(explicit)):
        raise StateMigrationError("Legacy JSON state found. Migrate with v0.21.0 before upgrading.")


def _sync_parent(path: Path) -> None:
    if os.name != "nt":
        fd = os.open(path.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _db_files(db_path: Path) -> list[Path]:
    return [db_path, *(Path(f"{db_path}{s}") for s in ("-journal", "-wal", "-shm"))]


def _enforce_mode_0600(path: Path) -> None:
    if os.name == "posix":
        os.chmod(path, 0o600)
        if (actual := stat.S_IMODE(path.stat().st_mode)) != 0o600:
            raise PermissionError(f"expected 0600 mode, got {oct(actual)}")


def _unique_backup_paths(targets: list[Path], tag: str, stamp: int) -> list[tuple[Path, Path]]:
    suffix = 0
    while True:
        extra = "" if suffix == 0 else f".{suffix}"
        pairs = [(p, p.with_name(f"{p.name}.{tag}.{stamp}{extra}.bak")) for p in targets]
        if not any(dst.exists() for _, dst in pairs):
            return pairs
        suffix += 1


async def _cancel_task(task: asyncio.Task[Any] | None) -> None:
    if task is not None and not task.done():
        task.cancel()
        with suppress(asyncio.CancelledError):
            await task


@dataclass
class ChannelTask:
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
    document: Document | None = None

    @property
    def post_key(self) -> tuple[int, int]:
        return (self.chat_id, self.message_id)


@dataclass
class DeliveryRecord:
    chat_id: int
    message_id: int
    state: ChannelTaskState
    is_edit: bool
    update_id: int | None
    message_date_ts: float | None
    recorded_at: float
    updated_at: float
    expires_at: float
    reason: str
    expected_chunks: int | None
    lease_id: int | None
    source: str
    chat_type: str
    length_limit: int

    @property
    def post_key(self) -> tuple[int, int]:
        return (self.chat_id, self.message_id)


@dataclass(frozen=True)
class DeliveryStartResult:
    ok: bool
    reason: str = ""
    record: DeliveryRecord | None = None
    prior: DeliveryRecord | None = None


@dataclass(frozen=True)
class PostSnapshot:
    allowed: bool
    reply_ids: tuple[int, ...] = ()
    reply_expected_chunks: int | None = None
    observed_without_reply: bool = False
    delivery_unknown: DeliveryRecord | None = None
    unknown_cap_reached: bool = False


@dataclass(frozen=True)
class ChannelQueueStats:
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
    status: str
    reason: str = ""
    retry_after_seconds: float = 0.0
    settled: bool = False


TaskExecutor = Callable[[ChannelTask], Coroutine[Any, Any, TaskExecutionOutcome]]
_Wipe = tuple[tuple[int, int, str], ChannelTaskState, ChannelTask | None, str]
_Promote = tuple[int, int, ChannelTask | None, float]
_Wipes = list[_Wipe]
_Promotes = list[_Promote]
_Work = tuple[DeliveryRecord | None, dict[str, Any] | None, dict[str, Any] | None]


class _HandleOps:
    __slots__ = ("wiped", "promoted")

    def __init__(self) -> None:
        self.wiped: _Wipes = []
        self.promoted: _Promotes = []
_CHECK_RE = re.compile(r"\bCHECK\s*\(", re.IGNORECASE)
_SQL_STRING_RE = re.compile(r"('(?:''|[^'])*')")
_SQL_OP_SPACE_RE = re.compile(r"\s*([(),=<>!]+)\s*")


def _dumps(obj: dict[str, Any]) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def _stale_ver(incoming: int | None, existing: int | None) -> bool:
    return incoming is not None and existing is not None and incoming <= existing


def _wipe_task(task: ChannelTask, terminal_state: ChannelTaskState) -> None:
    task.state, task.plain, task.html, task.document = terminal_state, "", None, None


def _first(*values: Any) -> Any:
    return next((v for v in values if v is not None), None)


def _row_expiry_ts(rec: DeliveryRecord | None, act: dict[str, Any] | None, sup: dict[str, Any] | None) -> float:
    if act is None and sup is not None:
        return -math.inf
    earliest = math.inf
    if rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN:
        earliest = min(earliest, rec.expires_at)
    if act is not None:
        earliest = min(earliest, act["expires_at"])
    if sup is not None:
        earliest = min(earliest, sup["expires_at"])
    return earliest


def _load_work(row: sqlite3.Row | None) -> _Work:
    if row is None:
        return None, None, None
    cid, mid = row["chat_id"], row["message_id"]
    rec = DeliveryRecord(cid, mid, ChannelTaskState(row["delivery_state"]), expires_at=row["delivery_expires_at"], **json.loads(row["delivery_meta"])) if row["delivery_state"] is not None else None
    act = {
        **json.loads(row["task_meta"]), "chat_id": cid, "message_id": mid,
        "plain": row["task_plain"] or "", "html": row["task_html"], "state": ChannelTaskState(row["task_state"]),
        "created_at": row["task_created_at"], "next_attempt_at": row["task_next_attempt_at"], "expires_at": row["task_expires_at"],
    } if row["task_state"] is not None else None
    sup = {**json.loads(row["supersede_json"]), "chat_id": cid, "message_id": mid, "state": ChannelTaskState.PENDING, "lease_id": None} if row["supersede_json"] else None
    return rec, act, sup


def _extract_checks(ddl: str) -> set[str]:
    checks: set[str] = set()
    i, n = 0, len(ddl)
    while (match := _CHECK_RE.search(ddl, i)) is not None:
        start, depth, j, in_quote = match.end(), 1, match.end(), False
        while j < n and depth > 0:
            ch = ddl[j]
            if ch == "'":
                in_quote = not in_quote
            elif not in_quote:
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
            j += 1
        if depth != 0:
            raise ValueError("invalid queue schema")
        expr = ddl[start : j - 1]
        norm = "".join(
            p if p.startswith("'") else _SQL_OP_SPACE_RE.sub(r"\1", " ".join(p.split())).lower()
            for p in _SQL_STRING_RE.split(expr)
        )
        checks.add(norm)
        i = j
    return checks


_DOMAIN_CHECKS: dict[str, str] = {
    "chat_settings": "public NOT IN (0, 1) OR allowed NOT IN (0, 1)",
    "channel_posts": (
        "(reply_expected_chunks IS NOT NULL AND reply_expected_chunks < 1) "
        "OR (delivery_state IS NOT NULL AND delivery_state NOT IN ('delivering', 'delivery_unknown')) "
        "OR (task_state IS NOT NULL AND task_state NOT IN ('pending', 'translating', 'delivering'))"
    ),
    "queue_tasks": (
        "slot NOT IN ('active', 'supersede') OR is_edit NOT IN (0, 1) OR length_limit < 1 OR attempts < 0 "
        "OR NOT ((slot = 'active' AND state IN ('pending', 'translating', 'delivering')) "
        "OR (slot = 'supersede' AND state = 'pending'))"
    ),
    "delivery_records": (
        "state NOT IN ('delivering', 'delivery_unknown') OR is_edit NOT IN (0, 1) "
        "OR length_limit < 1 OR (expected_chunks IS NOT NULL AND expected_chunks < 1)"
    ),
    "reply_index": "expected_chunks IS NOT NULL AND expected_chunks <= 0",
}


def _validate_schema(conn: sqlite3.Connection, expected_sql: str) -> None:
    with closing(sqlite3.connect(":memory:")) as expected:
        expected.executescript(expected_sql)
        expected_ddls = {
            name: sql
            for name, sql in expected.execute("SELECT name, sql FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")
        }
        actual_tables = {
            r["name"]: bool(r["strict"])
            for r in conn.execute("PRAGMA main.table_list")
            if r["schema"] == "main" and not r["name"].startswith("sqlite_")
        }
        if set(actual_tables) != set(expected_ddls) or not all(actual_tables.values()):
            raise ValueError("invalid queue schema")
        actual_ddls = {
            r["name"]: r["sql"] or ""
            for r in conn.execute("SELECT name, sql FROM main.sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%'")
        }
        for name, exp_ddl in expected_ddls.items():
            q = f"PRAGMA main.table_xinfo({name})"
            if list(map(tuple, conn.execute(q))) != expected.execute(q).fetchall():
                raise ValueError("invalid queue schema")
            if _extract_checks(actual_ddls.get(name, "")) != _extract_checks(exp_ddl):
                raise ValueError("invalid queue schema")
            if (bad_where := _DOMAIN_CHECKS.get(name)) is not None:
                if conn.execute(f"SELECT 1 FROM main.{name} WHERE {bad_where} LIMIT 1").fetchone() is not None:
                    raise ValueError("invalid queue schema")


class ChannelTaskQueue:
    """Unified single-table SQLite channel post store, delivery gate, and retry queue."""

    def __init__(
        self, *, max_size: int = DEFAULT_QUEUE_MAX_SIZE, ttl_seconds: float = DEFAULT_QUEUE_TTL_SECONDS,
        post_max_age_seconds: float | None = None, max_attempts: int = DEFAULT_QUEUE_MAX_ATTEMPTS,
        base_backoff_seconds: float = DEFAULT_QUEUE_BASE_BACKOFF_SECONDS,
        max_backoff_seconds: float = DEFAULT_QUEUE_MAX_BACKOFF_SECONDS,
        unknown_max_size: int = DEFAULT_DELIVERY_UNKNOWN_MAX_SIZE,
        shutdown_delivery_grace_seconds: float = DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS,
        storage_path: str | Path | None = None, persist_tasks: bool = True,
        clock: Callable[[], float] = time.time,
    ) -> None:
        checks = (
            (max_size >= 1, "max_size"), (ttl_seconds > 0, "ttl_seconds"),
            (post_max_age_seconds is None or post_max_age_seconds > 0, "post_max_age_seconds"),
            (max_attempts >= 1, "max_attempts"), (base_backoff_seconds >= 0, "base_backoff_seconds"),
            (max_backoff_seconds >= base_backoff_seconds, "max_backoff_seconds"),
            (unknown_max_size >= 1, "unknown_max_size"), (shutdown_delivery_grace_seconds > 0, "shutdown_delivery_grace_seconds"),
        )
        for ok, name in checks:
            if not ok:
                raise ValueError(f"invalid {name}")
        self.max_size, self.ttl_seconds, self.max_attempts = max_size, float(ttl_seconds), max_attempts
        self.post_max_age_seconds = None if post_max_age_seconds is None else float(post_max_age_seconds)
        self.base_backoff_seconds, self.max_backoff_seconds = float(base_backoff_seconds), float(max_backoff_seconds)
        self.unknown_max_size, self.shutdown_delivery_grace_seconds = unknown_max_size, float(shutdown_delivery_grace_seconds)
        self.storage_path: Path | None = None
        if storage_path is not None:
            path = Path(storage_path)
            legacy = path if path.suffix.lower() == ".json" else path.with_suffix(".json")
            self.storage_path = (path.with_suffix(".db") if path.suffix.lower() == ".json" else path).resolve()
            if not self.storage_path.exists():
                check_legacy_json(path.parent, self.storage_path.parent, explicit=(legacy,))
        self._persist_tasks, self._clock, self._conn = persist_tasks, clock, None
        self._wt = "main.channel_posts" if (persist_tasks or self.storage_path is None) else "temp.channel_posts"
        self._live_tasks: dict[tuple[int, int, str], ChannelTask] = {}
        self._unpersisted_unknowns: dict[tuple[int, int], DeliveryRecord] = {}
        self._counts: Counter[str] = Counter()
        self._persist_failures = self._last_pruned = self._next_lease_id = self._next_task_seq = 0
        self._last_persist_ok: bool | None = None
        self._load_error: str | None = None
        self._wakeup, self._expiry_wakeup = asyncio.Event(), asyncio.Event()
        self._worker_task = self._sweeper_task = self._active_exec_task = self._active_exec_item = None
        self._stop_requested = self._stopped = False
        self._stop_lock = asyncio.Lock()
        self._db_worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="channel-sqlite") if self.storage_path else None
        self._read_worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="channel-sqlite-read") if self.storage_path else None
        self._conn_lock = threading.RLock()
        self._dispatch = threading.local()
        self._next_expiry_ts: float | None = None
        self._next_expiry_changes = -1
        self._next_expiry_data_version: int | None = None
        self._next_expiry_clock_floor: float | None = None
        self._tx_next_expiry: float | None = None
        self._open_and_recover()

    def _run_on_conn(self, loop: asyncio.AbstractEventLoop, fn: Callable[..., _T], args: tuple[Any, ...], kwargs: dict[str, Any]) -> _T:
        self._dispatch.loop = loop
        try:
            with self._conn_lock:
                return fn(*args, **kwargs)
        finally:
            del self._dispatch.loop

    async def run(self, fn: Callable[..., _T], /, *args, **kwargs) -> _T:
        if (worker := self._db_worker) is None:
            return fn(*args, **kwargs)
        loop = asyncio.get_running_loop()
        future, cancelled = loop.run_in_executor(worker, self._run_on_conn, loop, fn, args, kwargs), False
        while not future.done():
            try:
                await asyncio.shield(future)
            except asyncio.CancelledError:
                cancelled = True
        result = future.result()
        if cancelled:
            raise asyncio.CancelledError
        return result

    async def run_read(self, fn: Callable[..., _T], /, *args, **kwargs) -> _T:
        """Run a read-only DB call off the write queue on a dedicated single reader thread."""
        if (worker := self._read_worker) is None:
            return fn(*args, **kwargs)
        loop = asyncio.get_running_loop()
        try:
            return await loop.run_in_executor(worker, self._run_on_conn, loop, fn, args, kwargs)
        except RuntimeError:
            if self._read_worker is None or self._conn is None:
                return fn(*args, **kwargs)
            raise

    def _usable(self) -> sqlite3.Connection | None:
        return None if self._load_error is not None else self._conn

    def _now(self, now: float | None = None) -> float:
        return self._clock() if now is None else now

    def persistence_enabled(self) -> bool:
        return self.storage_path is not None and self._persist_tasks

    def is_persistence_corrupt(self) -> bool:
        return self._load_error is not None

    def persistence_error(self) -> str | None:
        return self._load_error

    def can_reset_corrupt_persistence(self) -> bool:
        return self._load_error is not None and self.storage_path is not None

    def close(self) -> None:
        wait = not hasattr(self._dispatch, "loop")
        db_worker, read_worker = self._db_worker, self._read_worker
        self._db_worker = self._read_worker = None
        if db_worker is not None:
            db_worker.shutdown(wait=wait)
        if read_worker is not None:
            read_worker.shutdown(wait=wait)
        with self._conn_lock:
            self._close_conn_only()
            for task in self._live_tasks.values():
                _wipe_task(task, task.state)
            self._live_tasks.clear()
            self._unpersisted_unknowns.clear()

    def _invalidate_next_expiry(self) -> None:
        self._next_expiry_ts = None
        self._next_expiry_changes = -1
        self._next_expiry_data_version = None
        self._next_expiry_clock_floor = None

    def _read_data_version(self, conn: sqlite3.Connection) -> int | None:
        if self._wt != "main.channel_posts" or self.storage_path is None:
            return None
        return conn.execute("PRAGMA data_version").fetchone()[0]

    def _compute_next_expiry_in_tx(self, conn: sqlite3.Connection) -> float:
        row = conn.execute(
            f"SELECT EXISTS(SELECT 1 FROM {self._wt} WHERE ({_WORK_PRED}) AND task_state IS NULL AND supersede_json IS NOT NULL), "
            "MIN(CASE WHEN delivery_state='delivery_unknown' THEN delivery_expires_at END), "
            "MIN(task_expires_at), MIN(supersede_expires_at) "
            f"FROM {self._wt} WHERE {_WORK_PRED}"
        ).fetchone()
        if row is None:
            return math.inf
        if row[0]:
            return -math.inf
        return min((ts for ts in row[1:] if ts is not None), default=math.inf)

    def _sync_next_expiry(self, conn: sqlite3.Connection, *, now: float | None = None) -> None:
        dv = self._read_data_version(conn)
        self._next_expiry_ts = self._compute_next_expiry_in_tx(conn)
        self._next_expiry_changes = conn.total_changes
        self._next_expiry_data_version = dv
        self._next_expiry_clock_floor = self._clock() if now is None else now

    def _expiry_cache_valid(self, conn: sqlite3.Connection, ts: float, *, data_version: int | None) -> bool:
        return (
            self._next_expiry_ts is not None
            and not self._unpersisted_unknowns
            and conn.total_changes == self._next_expiry_changes
            and (self._next_expiry_clock_floor is None or ts >= self._next_expiry_clock_floor)
            and (data_version is None or data_version == self._next_expiry_data_version)
        )

    def _close_conn_only(self) -> None:
        self._invalidate_next_expiry()
        if self._conn is not None:
            with suppress(sqlite3.Error):
                self._conn.close()
            self._conn = None

    def _lock_corrupt_persistence(self, error_code: str, detail: str) -> None:
        self._close_conn_only()
        for task in self._live_tasks.values():
            _wipe_task(task, ChannelTaskState.FAILED)
        self._live_tasks.clear()
        self._unpersisted_unknowns.clear()
        self._counts.clear()
        self._load_error = error_code
        LOGGER.error("channel_queue persistence fail-closed lock error=%s detail=%s", error_code, detail)

    def _save_work(
        self, conn: sqlite3.Connection, cid: int, mid: int,
        rec: DeliveryRecord | None, act: dict[str, Any] | None, sup: dict[str, Any] | None,
        *, reply: tuple[str | None, int | None, float] | None = None, table: str | None = None,
    ) -> None:
        tbl = table or self._wt
        if self._tx_next_expiry is not None and tbl == self._wt:
            self._tx_next_expiry = min(self._tx_next_expiry, _row_expiry_ts(rec, act, sup))
        wipe = act is None or act["state"] == ChannelTaskState.DELIVERING
        vals = (
            rec.state.value if rec else None,
            _dumps({k: v for k, v in vars(rec).items() if k not in _REC_SKIP}) if rec else None,
            rec.expires_at if rec else None,
            act["state"].value if act else None,
            None if (wipe or not act["plain"]) else act["plain"],
            None if wipe else act["html"],
            _dumps({k: v for k, v in act.items() if k not in _ACT_SKIP}) if act else None,
            act["created_at"] if act else None, act["next_attempt_at"] if act else None, act["expires_at"] if act else None,
            _dumps({k: v for k, v in sup.items() if k not in _SUP_SKIP}) if sup else None,
            sup["expires_at"] if sup else None,
        )
        if reply is not None and tbl == "main.channel_posts":
            conn.execute(f"INSERT INTO main.channel_posts VALUES ({_ALL_PH}) ON CONFLICT(chat_id, message_id) DO UPDATE SET {_SET_ALL_SQL}", (cid, mid, *reply, *vals))
            return
        if reply is not None:
            conn.execute(
                "INSERT INTO main.channel_posts (chat_id, message_id, reply_ids, reply_expected_chunks, reply_expires_at) "
                "VALUES (?, ?, ?, ?, ?) ON CONFLICT(chat_id, message_id) DO UPDATE SET "
                "reply_ids=excluded.reply_ids, reply_expected_chunks=excluded.reply_expected_chunks, reply_expires_at=excluded.reply_expires_at",
                (cid, mid, *reply),
            )
        if rec is None and act is None and sup is None:
            if tbl == "temp.channel_posts":
                conn.execute("DELETE FROM temp.channel_posts WHERE chat_id=? AND message_id=?", (cid, mid))
            else:
                conn.execute(f"UPDATE main.channel_posts SET {_CLEAR_WORK_SQL} WHERE chat_id=? AND message_id=?", (cid, mid))
                self._gc_row(conn, "main.channel_posts", cid, mid)
            return
        if rec is not None and tbl == "temp.channel_posts":
            conn.execute("UPDATE main.channel_posts SET reply_expires_at=NULL WHERE chat_id=? AND message_id=? AND reply_ids IS NULL", (cid, mid))
            self._gc_row(conn, "main.channel_posts", cid, mid)
        obs = "reply_expires_at=CASE WHEN reply_ids IS NULL THEN NULL ELSE reply_expires_at END, " if (rec is not None and tbl == "main.channel_posts") else ""
        conn.execute(
            f"INSERT INTO {tbl} (chat_id, message_id, {_WORK_COL_LIST}) VALUES (?, ?, {_WORK_PH}) "
            f"ON CONFLICT(chat_id, message_id) DO UPDATE SET {obs}{_SET_WORK_SQL}",
            (cid, mid, *vals),
        )

    def _migrate_v2_to_v3(self, conn: sqlite3.Connection) -> None:
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            if conn.execute("SELECT 1 FROM main.sqlite_schema WHERE type='table' AND name='channel_posts'").fetchone() is not None:
                raise ValueError("conflicting channel_posts table in v2 database")
            posts_ddl = _POSTS_DDL.replace("CREATE TABLE IF NOT EXISTS channel_posts", "CREATE TABLE channel_posts", 1)
            for stmt in filter(str.strip, posts_ddl.split(";")):
                conn.execute(stmt)
            conn.execute(
                "INSERT INTO main.channel_posts (chat_id, message_id, reply_ids, reply_expected_chunks, reply_expires_at) "
                "SELECT chat_id, message_id, reply_ids, expected_chunks, expires_at FROM reply_index"
            )
            deliveries = {
                (r["chat_id"], r["message_id"]): DeliveryRecord(
                    r["chat_id"], r["message_id"], ChannelTaskState(r["state"]), bool(r["is_edit"]),
                    r["update_id"], r["message_date_ts"], r["recorded_at"], r["updated_at"], r["expires_at"],
                    r["reason"], r["expected_chunks"], r["lease_id"], r["source"], r["chat_type"], r["length_limit"],
                )
                for r in conn.execute("SELECT * FROM delivery_records").fetchall()
            }
            actives: dict[tuple[int, int], dict[str, Any]] = {}
            supersedes: dict[tuple[int, int], dict[str, Any]] = {}
            for r in conn.execute("SELECT * FROM queue_tasks").fetchall():
                d = dict(r)
                d["is_edit"], d["state"] = bool(d["is_edit"]), ChannelTaskState(d["state"])
                (actives if d.pop("slot") == "active" else supersedes)[(d["chat_id"], d["message_id"])] = d
            for key in set(deliveries) | set(actives) | set(supersedes):
                self._save_work(conn, *key, deliveries.get(key), actives.get(key), supersedes.get(key), table="main.channel_posts")
            for old in ("reply_index", "delivery_records", "queue_tasks"):
                conn.execute(f"DROP TABLE {old}")
            _validate_schema(conn, _SCHEMA_V3_SQL)
            conn.execute(f"PRAGMA user_version={QUEUE_SCHEMA_VERSION}")
        LOGGER.info("channel_queue migrated SQLite schema v2 -> v%s", QUEUE_SCHEMA_VERSION)

    def _connect_and_configure(self, target: str | Path, *, is_new: bool) -> sqlite3.Connection:
        if isinstance(target, Path):
            target.parent.mkdir(parents=True, exist_ok=True)
            if is_new and os.name == "posix" and not target.exists():
                os.close(os.open(target, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600))
            _enforce_mode_0600(target)
        conn = sqlite3.connect(str(target), isolation_level=None, check_same_thread=False)
        conn.row_factory = sqlite3.Row
        try:
            ver = QUEUE_SCHEMA_VERSION
            if not is_new:
                if [r for r, in conn.execute("PRAGMA integrity_check")] != ["ok"]:
                    raise sqlite3.DatabaseError("integrity_check failed")
                ver = conn.execute("PRAGMA user_version").fetchone()[0]
                if ver not in (2, QUEUE_SCHEMA_VERSION):
                    raise ValueError("unsupported queue schema version")
                _validate_schema(conn, _SCHEMA_V3_SQL if ver == QUEUE_SCHEMA_VERSION else _V2_SCHEMA_SQL)
            conn.execute("PRAGMA secure_delete=ON")
            if isinstance(target, Path):
                conn.execute("PRAGMA synchronous=EXTRA")
                if conn.execute("PRAGMA journal_mode=DELETE").fetchone()[0] != "delete":
                    raise sqlite3.DatabaseError("journal mode change failed")
            if is_new:
                conn.executescript(f"BEGIN IMMEDIATE;{_SCHEMA_V3_SQL}PRAGMA user_version={QUEUE_SCHEMA_VERSION}; COMMIT;")
            elif ver == 2:
                self._migrate_v2_to_v3(conn)
            elif ver == QUEUE_SCHEMA_VERSION:
                if conn.execute(
                    "SELECT 1 FROM main.sqlite_schema WHERE type='index' AND name='idx_channel_posts_delivery'"
                ).fetchone() is None:
                    with conn:
                        conn.execute("BEGIN IMMEDIATE")
                        conn.execute(_DELIVERY_INDEX_DDL)
            if not self._persist_tasks and isinstance(target, Path):
                conn.execute("PRAGMA temp_store=MEMORY")
                conn.executescript(_TEMP_POSTS_DDL)
            return conn
        except Exception:
            conn.close()
            raise

    def _open_and_recover(self) -> None:
        db_path = self.storage_path
        if db_path is None:
            self._conn = self._connect_and_configure(":memory:", is_new=True)
            self._sync_next_expiry(self._conn)
            return
        try:
            exists = db_path.exists()
            if (exists and not db_path.stat().st_size) or (not exists and any(p.exists() for p in _db_files(db_path)[1:])):
                raise sqlite3.DatabaseError("empty or orphan journal")
            if Path(f"{db_path}-wal").exists() or Path(f"{db_path}-shm").exists():
                self._lock_corrupt_persistence("persistence_unexpected_wal", "unexpected_wal_sidecar")
                return
            self._conn = self._connect_and_configure(db_path, is_new=not exists)
            if self._persist_tasks and exists:
                self._recover_open_db()
            if self._usable() is not None:
                self._sync_next_expiry(self._conn)
        except (OSError, sqlite3.Error, ValueError, OverflowError) as exc:
            code = (
                "persistence_insecure_permissions" if isinstance(exc, PermissionError)
                else "persistence_unreadable" if isinstance(exc, OSError)
                else "persistence_invalid_schema" if isinstance(exc, ValueError)
                else "persistence_corrupt_db"
            )
            self._lock_corrupt_persistence(code, safe_error_type(exc))

    def _recover_open_db(self) -> None:
        now, deltas = self._clock(), Counter()
        max_age = self.post_max_age_seconds

        def clamp(exp: float, msg_ts: float | None) -> float:
            return min(exp, msg_ts + max_age) if (msg_ts is not None and max_age is not None) else exp

        def _tx(conn: sqlite3.Connection) -> None:
            survivors = []
            for row in conn.execute(f"SELECT rowid, * FROM main.channel_posts WHERE {_ALL_WORK_PRED}").fetchall():
                cid, mid = row["chat_id"], row["message_id"]
                rec, act, sup = _load_work(row)
                if rec is not None:
                    rec.expires_at = clamp(rec.expires_at, rec.message_date_ts)
                    if rec.expires_at <= now:
                        rec = None
                    elif rec.state == ChannelTaskState.DELIVERING:
                        rec.state, rec.lease_id, rec.updated_at = ChannelTaskState.DELIVERY_UNKNOWN, None, now
                        rec.reason = "crash_during_delivery" if rec.reason in ("", "delivering") else rec.reason
                    else:
                        rec.lease_id = None
                if act is not None and (act.update(expires_at=clamp(act["expires_at"], act["message_date_ts"])) or act["expires_at"] <= now):
                    deltas["expired"] += 1
                    act = None
                if sup is not None and (sup.update(expires_at=clamp(sup["expires_at"], sup["message_date_ts"])) or sup["expires_at"] <= now):
                    deltas["expired"] += 1
                    sup = None
                if rec is not None:
                    if sup is not None:
                        LOGGER.warning("channel_queue action=recovery_supersede_blocked_by_unknown chat=%s message=%s", redact_id(cid), redact_id(mid))
                    act = sup = None
                elif act is not None and act["state"] == ChannelTaskState.DELIVERING:
                    act = None
                if act is not None or sup is not None:
                    survivors.append(((0 if act else 1, (act or sup)["created_at"], row["rowid"]), cid, mid, rec, act, sup))
                else:
                    self._save_work(conn, cid, mid, rec, None, None)
            for idx, (_ord, cid, mid, rec, act, sup) in enumerate(sorted(survivors, key=lambda x: x[0])):
                if idx >= self.max_size:
                    deltas["dropped_overflow"] += int(act is not None) + int(sup is not None)
                    self._save_work(conn, cid, mid, rec, None, None)
                    continue
                if sup is not None and (act is None or not _stale_ver(sup["update_id"], act["update_id"])):
                    sup["is_edit"] = bool(sup["is_edit"] or (act and act["is_edit"]))
                    act = sup
                assert act is not None
                act.update(state=ChannelTaskState.PENDING, lease_id=None, updated_at=now,
                           next_attempt_at=max(now, act["next_attempt_at"]), expires_at=min(now + self.ttl_seconds, act["expires_at"]))
                self._save_work(conn, cid, mid, rec, act, None)

        if not self._write_tx(_tx)[0]:
            self._lock_corrupt_persistence("persistence_corrupt_db", "recovery_failed")
            return
        self._counts.update(deltas)

    def reset_corrupt_persistence(self, *, backup: bool = True) -> tuple[bool, str]:
        with self._conn_lock:
            return self._reset_corrupt_persistence_locked(backup=backup)

    def _reset_corrupt_persistence_locked(self, *, backup: bool = True) -> tuple[bool, str]:
        if self._load_error is None or self.storage_path is None:
            return False, "not_corrupt"
        prev_error, moved = self._load_error, []
        self._close_conn_only()
        targets = [p for p in _db_files(self.storage_path) if p.exists()]

        def restore() -> None:
            for src, dst in reversed(moved):
                with suppress(OSError):
                    os.replace(dst, src)

        try:
            if backup and targets:
                for src, dst in _unique_backup_paths(targets, "corrupt", int(self._clock())):
                    os.replace(src, dst)
                    moved.append((src, dst))
                    _enforce_mode_0600(dst)
                _sync_parent(moved[-1][1])
            else:
                for src in targets:
                    src.unlink()
        except OSError as exc:
            restore()
            LOGGER.error("channel_queue failed to archive corrupt file error_type=%s", safe_error_type(exc))
            return False, "backup_failed"
        self._load_error = None
        try:
            self._conn = self._connect_and_configure(self.storage_path, is_new=not self.storage_path.exists())
            self._sync_next_expiry(self._conn)
        except (OSError, sqlite3.Error, ValueError, OverflowError):
            restore()
            self._load_error = prev_error
            return False, "persist_failed"
        self._last_persist_ok = True
        LOGGER.warning("channel_queue corrupt persistence archived and reset by owner")
        return True, "reset"

    def _fetch_work_row(self, conn: sqlite3.Connection, chat_id: int, message_id: int) -> sqlite3.Row | None:
        return conn.execute(f"SELECT * FROM {self._wt} WHERE chat_id=? AND message_id=?", (chat_id, message_id)).fetchone()

    def _gc_row(self, conn: sqlite3.Connection, table: str, chat_id: int, message_id: int) -> None:
        conn.execute(
            f"DELETE FROM {table} WHERE chat_id=? AND message_id=? AND reply_expires_at IS NULL "
            "AND delivery_state IS NULL AND task_state IS NULL AND supersede_expires_at IS NULL",
            (chat_id, message_id),
        )

    def _needs_write(self, query: str, params: tuple = ()) -> bool:
        if self._unpersisted_unknowns:
            return True
        assert self._conn is not None
        try:
            return self._conn.execute(query, params).fetchone() is not None
        except (sqlite3.Error, OSError, OverflowError):
            return True

    def _queue_wipe(self, ops: _HandleOps, key: tuple[int, int, str], state: ChannelTaskState, reason: str = "") -> None:
        ops.wiped.append((key, state, self._live_tasks.get(key), reason))

    def _queue_promote(self, ops: _HandleOps, cid: int, mid: int, updated_at: float) -> None:
        ops.promoted.append((cid, mid, self._live_tasks.get((cid, mid, "supersede")), updated_at))

    def _apply_handle_ops(self, ops: _HandleOps) -> None:
        for key, st, handle, reason in ops.wiped:
            target = handle if handle is not None else self._live_tasks.get(key)
            if target is not None:
                if self._live_tasks.get(key) is target:
                    self._live_tasks.pop(key, None)
                if reason:
                    target.last_reason = reason
                _wipe_task(target, st)
        for cid, mid, handle, updated_at in ops.promoted:
            sup_key, act_key = (cid, mid, "supersede"), (cid, mid, "active")
            target = handle if handle is not None else self._live_tasks.get(sup_key)
            if target is not None:
                if self._live_tasks.get(sup_key) is target:
                    self._live_tasks.pop(sup_key, None)
                target.state, target.lease_id, target.updated_at = ChannelTaskState.PENDING, None, updated_at
                self._live_tasks[act_key] = target

    def _write_tx(
        self, fn: Callable[[sqlite3.Connection], _T], *, now: float | None = None,
        prune: bool = False, ops: _HandleOps | None = None,
    ) -> tuple[bool, _T | None]:
        with self._conn_lock:
            return self._write_tx_locked(fn, now=now, prune=prune, ops=ops)

    def _write_tx_locked(
        self, fn: Callable[[sqlite3.Connection], _T], *, now: float | None = None,
        prune: bool = False, ops: _HandleOps | None = None,
    ) -> tuple[bool, _T | None]:
        conn, ts, expired = self._usable(), self._now(now), 0
        tx_ops = ops if ops is not None else _HandleOps()
        ram_wiped: list[tuple[int, int]] = []
        prune_wipe_end = 0
        did_prune = False
        tx_dv: int | None = None
        self._tx_next_expiry = None
        try:
            if conn is None:
                raise sqlite3.DatabaseError("queue unavailable")
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                tx_dv = self._read_data_version(conn)
                cache_valid = self._expiry_cache_valid(conn, ts, data_version=tx_dv)
                self._tx_next_expiry = self._next_expiry_ts if cache_valid else None
                for key, rec in self._unpersisted_unknowns.items():
                    _, act, sup = _load_work(self._fetch_work_row(conn, *key))
                    for slot, item in (("active", act), ("supersede", sup)):
                        if item is not None:
                            self._queue_wipe(tx_ops, (*key, slot), ChannelTaskState.DELIVERY_UNKNOWN)
                    self._save_work(conn, *key, None if rec.expires_at <= ts else rec, None, None)
                if prune and (self._tx_next_expiry is None or ts >= self._tx_next_expiry):
                    did_prune = True
                    expired = self._prune_expired_in_tx(conn, now=ts, ops=tx_ops, body_wiped_delivering=ram_wiped)
                    prune_wipe_end = len(tx_ops.wiped)
                    self._tx_next_expiry = self._compute_next_expiry_in_tx(conn)
                result = fn(conn)
        except (sqlite3.Error, OSError, OverflowError) as exc:
            self._tx_next_expiry = None
            self._invalidate_next_expiry()
            self._persist_failures += 1
            self._last_persist_ok = False
            LOGGER.warning("channel_queue persistence write failed error_type=%s", safe_error_type(exc))
            return False, None
        next_expiry = self._tx_next_expiry
        self._tx_next_expiry = None
        if next_expiry is not None:
            self._next_expiry_ts = next_expiry
            self._next_expiry_changes = conn.total_changes
            self._next_expiry_data_version = tx_dv
            self._next_expiry_clock_floor = ts
        else:
            self._invalidate_next_expiry()
        flushed = bool(self._unpersisted_unknowns)
        self._unpersisted_unknowns.clear()
        if did_prune:
            self._counts["expired"] += sum(st == ChannelTaskState.EXPIRED for _, st, _, _ in tx_ops.wiped[:prune_wipe_end])
            for cid, mid in ram_wiped:
                if (h := self._live_tasks.get((cid, mid, "active"))) is not None:
                    h.plain, h.html, h.document = "", None, None
        self._apply_handle_ops(tx_ops)
        if flushed or expired:
            if expired:
                LOGGER.info("channel_queue action=expired count=%s", expired)
            self._signal_wakeup(worker=True, sweeper=True)
        if self.persistence_enabled():
            self._last_persist_ok = True
        self._last_pruned = expired
        return True, result

    def _post_tx(
        self, cid: int, mid: int,
        fn: Callable[[sqlite3.Connection, DeliveryRecord | None, dict[str, Any] | None, dict[str, Any] | None, _HandleOps], tuple[bool, DeliveryRecord | None, dict[str, Any] | None, dict[str, Any] | None, _T]],
        *, now: float | None = None, prune: bool = False,
        wake_worker: bool = False, wake_sweeper: bool = False,
    ) -> tuple[bool, _T | None]:
        ops = _HandleOps()
        saved = False

        def _tx(conn: sqlite3.Connection) -> _T:
            nonlocal saved
            rec, act, sup = _load_work(self._fetch_work_row(conn, cid, mid))
            changed, rec, act, sup, value = fn(conn, rec, act, sup, ops)
            if changed:
                self._save_work(conn, cid, mid, rec, act, sup)
                saved = True
            return value

        ok, value = self._write_tx(_tx, now=now, prune=prune, ops=ops)
        if ok and saved and (wake_worker or wake_sweeper):
            self._signal_wakeup(worker=wake_worker, sweeper=wake_sweeper)
        return ok, value

    def _hydrate_task(self, fields: dict[str, Any], *, slot: str = "active", keep_memory_body: bool = False) -> ChannelTask:
        key = (fields["chat_id"], fields["message_id"], slot)
        if (task := self._live_tasks.get(key)) is None:
            task = self._live_tasks[key] = ChannelTask(**fields)
        else:
            upd = dict(fields)
            if keep_memory_body and upd["state"] == ChannelTaskState.DELIVERING and not upd["plain"]:
                del upd["plain"], upd["html"]
            vars(task).update(upd)
        return task

    def _effective_deliveries(self, now: float) -> dict[tuple[int, int], DeliveryRecord]:
        assert self._conn is not None
        records = {r.post_key: r for r in (_load_work(row)[0] for row in self._conn.execute(f"SELECT * FROM {self._wt} WHERE delivery_state IS NOT NULL")) if r is not None}
        records.update(self._unpersisted_unknowns)
        return {k: r for k, r in records.items() if r.state == ChannelTaskState.DELIVERING or r.expires_at > now}

    def _new_task_dict(
        self, cid: int, mid: int, chat_type: str, plain: str, html: str | None, is_edit: bool,
        update_id: int | None, message_date_ts: float | None, length_limit: int,
        now: float, next_at: float, expires_at: float, reason: str,
    ) -> dict[str, Any]:
        self._next_task_seq += 1
        return {
            "task_id": f"{cid}:{mid}:{int(now * 1000)}:{self._next_task_seq}", "chat_id": cid, "message_id": mid,
            "chat_type": chat_type, "plain": plain, "html": html, "is_edit": is_edit, "update_id": update_id,
            "message_date_ts": message_date_ts, "length_limit": length_limit, "state": ChannelTaskState.PENDING,
            "attempts": 0, "created_at": now, "updated_at": now, "next_attempt_at": next_at,
            "expires_at": expires_at, "last_reason": reason, "lease_id": None,
        }

    def backoff_delay(self, attempts: int) -> float:
        return min(self.max_backoff_seconds, self.base_backoff_seconds * (2 ** max(0, attempts - 1)))

    def _compute_deadline(self, now: float, message_date_ts: float | None) -> float:
        deadline = now + self.ttl_seconds
        return min(deadline, message_date_ts + self.post_max_age_seconds) if (message_date_ts is not None and self.post_max_age_seconds is not None) else deadline

    def _compute_delivery_expiry(self, now: float, message_date_ts: float | None) -> float:
        return (now if message_date_ts is None else message_date_ts) + (self.post_max_age_seconds or self.ttl_seconds)

    def read_state(self, query: str, params: tuple = ()) -> list[sqlite3.Row]:
        with self._conn_lock:
            return [] if self._conn is None else self._conn.execute(query, params).fetchall()

    def write_state(self, fn: Callable[[sqlite3.Connection], _T]) -> _T:
        ok, result = self._write_tx(fn)
        if not ok:
            raise OSError("state transaction failed")
        return cast(_T, result)

    def _reject_corrupt(self, action: str, cid: int, mid: int, source: str = "") -> None:
        self._counts["dropped_persistence_locked"] += 1
        LOGGER.error("channel_queue action=%s chat=%s message=%s%s error=%s", action, redact_id(cid), redact_id(mid), f" source={source}" if source else "", self._load_error)

    def _delivery_count(self, conn: sqlite3.Connection, active_only_ts: float | None = None) -> int:
        if active_only_ts is None:
            return conn.execute(f"SELECT COUNT(*) FROM {self._wt} WHERE delivery_state IS NOT NULL").fetchone()[0]
        return conn.execute(f"SELECT COUNT(*) FROM {self._wt} WHERE delivery_state IS NOT NULL AND (delivery_state='delivering' OR delivery_expires_at>?)", (active_only_ts,)).fetchone()[0]

    def inspect_post(self, chat_id: int, message_id: int, *, now: float | None = None, check_allowed: Callable[[int], bool] | None = None) -> PostSnapshot:
        with self._conn_lock:
            if check_allowed is not None and not check_allowed(chat_id):
                return PostSnapshot(allowed=False)
            if (conn := self._usable()) is None:
                return PostSnapshot(allowed=True)
            ts, key = self._now(now), (chat_id, message_id)
            row = conn.execute("SELECT * FROM main.channel_posts WHERE chat_id=? AND message_id=?", key).fetchone()
            live_reply = row is not None and row["reply_expires_at"] is not None and row["reply_expires_at"] > ts
            reply_ids = tuple(json.loads(row["reply_ids"])) if (live_reply and row["reply_ids"] is not None) else ()
            reply_expected = row["reply_expected_chunks"] if (live_reply and row["reply_ids"] is not None) else None
            observed = live_reply and row["reply_ids"] is None
            rec = self._unpersisted_unknowns.get(key) or _load_work(row if self._wt == "main.channel_posts" else self._fetch_work_row(conn, *key))[0]
            unknown = rec if (rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN and rec.expires_at > ts) else None
            if rec is not None and (rec.state == ChannelTaskState.DELIVERING or rec.expires_at > ts):
                cap_reached = False
            else:
                count = len(self._effective_deliveries(ts)) if self._unpersisted_unknowns else self._delivery_count(conn, ts)
                cap_reached = count >= self.unknown_max_size
            return PostSnapshot(True, reply_ids, reply_expected, observed, unknown, cap_reached)

    def has_unblocked_delivery_in_tx(self, db: sqlite3.Connection, chat_id: int, message_id: int, now: float) -> bool:
        if (rec := self._unpersisted_unknowns.get((chat_id, message_id))) is not None and rec.expires_at > now:
            return True
        return (wrow := self._fetch_work_row(db, chat_id, message_id)) is not None and wrow["delivery_state"] is not None

    def is_unknown_cap_reached(self, *, chat_id: int | None = None, message_id: int | None = None, now: float | None = None) -> bool:
        if self._usable() is None:
            return False
        ts = self._now(now)
        self.prune_expired(now=ts)
        records = self._effective_deliveries(ts)
        return (chat_id, message_id) not in records and len(records) >= self.unknown_max_size

    def has_delivery_unknown(self, chat_id: int, message_id: int, *, now: float | None = None) -> bool:
        return self.get_delivery_unknown(chat_id, message_id, now=now) is not None

    def get_delivery_unknown(self, chat_id: int, message_id: int, *, now: float | None = None) -> DeliveryRecord | None:
        rec = self.get_delivery_record(chat_id, message_id, now=now)
        return rec if (rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN) else None

    def get_delivery_record(self, chat_id: int, message_id: int, *, now: float | None = None) -> DeliveryRecord | None:
        if (conn := self._usable()) is None:
            return None
        ts = self._now(now)
        rec = self._unpersisted_unknowns.get((chat_id, message_id)) or _load_work(self._fetch_work_row(conn, chat_id, message_id))[0]
        if rec and rec.state != ChannelTaskState.DELIVERING and rec.expires_at <= ts:
            self.prune_expired(now=ts)
            return None
        return rec

    def list_delivery_unknown(self, *, chat_id: int | None = None, now: float | None = None) -> list[DeliveryRecord]:
        if self._usable() is None:
            return []
        ts = self._now(now)
        self.prune_expired(now=ts)
        return sorted(
            (r for r in self._effective_deliveries(ts).values() if r.state == ChannelTaskState.DELIVERY_UNKNOWN and (chat_id is None or r.chat_id == chat_id)),
            key=lambda r: (r.recorded_at, r.chat_id, r.message_id),
        )

    def discard_delivery_unknown(self, chat_id: int, message_id: int, *, now: float | None = None) -> tuple[bool, str]:
        if self._load_error is not None:
            return False, "persistence_corrupt"
        ts = self._now(now)
        self.prune_expired(now=ts)
        ok, deleted = self._post_tx(
            chat_id, message_id,
            lambda _c, rec, act, sup, _w: (True, None, act, sup, True) if (rec and rec.state == ChannelTaskState.DELIVERY_UNKNOWN) else (False, rec, act, sup, False),
            now=ts, wake_worker=True, wake_sweeper=True,
        )
        if not ok:
            return False, "persist_failed"
        if not deleted:
            return False, "not_found"
        LOGGER.info("channel_queue action=admin_discard_unknown chat=%s message=%s", redact_id(chat_id), redact_id(message_id))
        return True, "discarded"

    def is_delivery_lease_valid(self, chat_id: int, message_id: int, *, lease_id: int | None, now: float | None = None) -> bool:
        if lease_id is None:
            return True
        if (conn := self._usable()) is None:
            return False
        _, act, _ = _load_work(self._fetch_work_row(conn, chat_id, message_id))
        return act is not None and act["lease_id"] == lease_id and act["expires_at"] > self._now(now) and act["state"] in {ChannelTaskState.TRANSLATING, ChannelTaskState.DELIVERING}

    def begin_delivery(
        self, *, chat_id: int, message_id: int, is_edit: bool, update_id: int | None,
        message_date_ts: float | None, expected_chunks: int | None = None, lease_id: int | None = None,
        source: str = "direct", chat_type: str = "supergroup", length_limit: int = 4096,
        allow_known_edit: bool = False, allow_explicit_resend: bool = False, now: float | None = None,
        check_allowed: Callable[[], bool] | None = None,
    ) -> DeliveryStartResult:
        ts = self._now(now)
        if self._load_error is not None:
            self._reject_corrupt("rejected_persistence_corrupt", chat_id, message_id, source)
            return DeliveryStartResult(False, "persistence_corrupt")
        allow_unknown, has_task, cap_count = allow_known_edit or allow_explicit_resend, False, 0

        def mut(conn: sqlite3.Connection, existing, act, sup, _w):
            nonlocal has_task, cap_count
            if check_allowed is not None and not check_allowed():
                return False, existing, act, sup, DeliveryStartResult(False, "authorization_changed_before_delivery")
            if lease_id is not None:
                if act is None or act["lease_id"] != lease_id or act["expires_at"] <= ts or act["state"] not in {ChannelTaskState.TRANSLATING, ChannelTaskState.DELIVERING}:
                    return False, existing, act, sup, DeliveryStartResult(False, "lease_invalid")
                has_task = True
            if existing and existing.state == ChannelTaskState.DELIVERY_UNKNOWN and not allow_unknown:
                return False, existing, act, sup, DeliveryStartResult(False, "delivery_unknown_blocked")
            if existing is None and (cap_count := self._delivery_count(conn)) >= self.unknown_max_size:
                return False, existing, act, sup, DeliveryStartResult(False, "unknown_cap_reached")
            if (expires_at := self._compute_delivery_expiry(ts, message_date_ts)) <= ts:
                return False, existing, act, sup, DeliveryStartResult(False, "expired")
            rec = DeliveryRecord(
                chat_id, message_id, ChannelTaskState.DELIVERING, is_edit, update_id, message_date_ts,
                existing.recorded_at if existing else ts, ts, expires_at, "delivering",
                expected_chunks, lease_id, source, chat_type, length_limit,
            )
            if has_task and act is not None:
                act["state"], act["updated_at"] = ChannelTaskState.DELIVERING, ts
            return True, rec, act, sup, DeliveryStartResult(True, "ok", rec, existing)

        ok, result = self._post_tx(chat_id, message_id, mut, now=ts, prune=True)
        if not ok or result is None:
            blocker = self._unpersisted_unknowns.get((chat_id, message_id))
            if blocker and blocker.expires_at > ts and not allow_unknown:
                return DeliveryStartResult(False, "delivery_unknown_blocked")
            LOGGER.warning("channel_queue action=delivering_persist_failed chat=%s message=%s source=%s", redact_id(chat_id), redact_id(message_id), source)
            return DeliveryStartResult(False, "persist_failed")
        if not result.ok:
            if result.reason == "unknown_cap_reached":
                self._counts["dropped_unknown_cap"] += 1
                LOGGER.warning("channel_queue action=rejected_unknown_cap chat=%s message=%s source=%s deliveries=%s cap=%s",
                               redact_id(chat_id), redact_id(message_id), source, cap_count, self.unknown_max_size)
            return result
        if has_task and (live := self._live_tasks.get((chat_id, message_id, "active"))) is not None:
            live.state, live.updated_at = ChannelTaskState.DELIVERING, ts
        LOGGER.info("channel_queue action=delivering chat=%s message=%s edit=%s source=%s chunks=%s",
                    redact_id(chat_id), redact_id(message_id), is_edit, source, expected_chunks)
        return result

    def undo_delivery(self, start: DeliveryStartResult) -> None:
        record = start.record
        assert record is not None
        key = record.post_key

        def undo(conn: sqlite3.Connection) -> tuple[dict[str, Any] | None, bool, bool]:
            rec, act, sup = _load_work(self._fetch_work_row(conn, *key))
            if rec != record:
                return None, False, False
            restored = None
            if record.lease_id is not None and act is not None and act["lease_id"] == record.lease_id:
                live = self._live_tasks[(*key, "active")]
                act.update(state=ChannelTaskState.TRANSLATING, plain=live.plain, html=live.html)
                restored = act
            self._save_work(conn, *key, start.prior, act, sup)
            return restored, (act is not None or sup is not None), (start.prior is not None and start.prior.state == ChannelTaskState.DELIVERY_UNKNOWN)

        fields, has_work, restored_unknown = self.write_state(undo)
        if fields is not None:
            self._hydrate_task(fields)
        if has_work or restored_unknown:
            self._signal_wakeup(worker=has_work, sweeper=restored_unknown)

    def update_delivery_expected_chunks(self, record: DeliveryRecord, expected_chunks: int, now: float) -> bool:
        def mut(_c, rec, act, sup, _w):
            if rec != record:
                return False, rec, act, sup, False
            rec.expected_chunks, rec.updated_at = expected_chunks, now
            return True, rec, act, sup, True

        if not all(self._post_tx(*record.post_key, mut, now=now)):
            return False
        record.expected_chunks, record.updated_at = expected_chunks, now
        return True

    def mark_delivery_unknown(
        self, chat_id: int, message_id: int, *, reason: str, is_edit: bool | None = None,
        update_id: int | None = None, message_date_ts: float | None = None, expected_chunks: int | None = None,
        lease_id: int | None = None, source: str = "direct", chat_type: str = "supergroup",
        length_limit: int = 4096, now: float | None = None,
    ) -> bool:
        ts, key = self._now(now), (chat_id, message_id)
        prior_rec, prior_act = self._unpersisted_unknowns.get(key), None
        if (conn := self._usable()) is not None:
            with suppress(sqlite3.Error):
                r, a, _ = _load_work(self._fetch_work_row(conn, *key))
                prior_rec = prior_rec or r
                if a is not None and (lease_id is None or a["lease_id"] == lease_id):
                    prior_act = a
        eff_date = _first(message_date_ts, prior_rec.message_date_ts if prior_rec else None, prior_act["message_date_ts"] if prior_act else None)
        eff_edit = is_edit if (source == "direct" and is_edit is not None) else (prior_rec.is_edit if prior_rec else bool(prior_act["is_edit"] if prior_act else is_edit))
        unknown = DeliveryRecord(
            chat_id, message_id, ChannelTaskState.DELIVERY_UNKNOWN, eff_edit,
            _first(update_id, prior_rec.update_id if prior_rec else None, prior_act["update_id"] if prior_act else None),
            eff_date, prior_rec.recorded_at if prior_rec else ts, ts, self._compute_delivery_expiry(ts, eff_date),
            reason or "delivery_unknown", _first(expected_chunks, prior_rec.expected_chunks if prior_rec else None),
            None, prior_rec.source if prior_rec else source, prior_rec.chat_type if prior_rec else chat_type,
            prior_rec.length_limit if prior_rec else length_limit,
        )

        def mut(_c, _rec, act, sup, ops):
            sup_blocked = sup is not None
            if act is not None and (lease_id is None or act["lease_id"] == lease_id):
                self._queue_wipe(ops, (*key, "active"), ChannelTaskState.DELIVERY_UNKNOWN)
                act = None
            if sup_blocked:
                self._queue_wipe(ops, (*key, "supersede"), ChannelTaskState.DELIVERY_UNKNOWN)
            return True, (None if unknown.expires_at <= ts else unknown), act, None, sup_blocked

        ok, sup_blocked = self._post_tx(chat_id, message_id, mut, now=ts)
        if not ok:
            self._unpersisted_unknowns[key] = unknown
            fallback = _HandleOps()
            for k, handle in list(self._live_tasks.items()):
                if k[:2] == key:
                    fallback.wiped.append((k, ChannelTaskState.DELIVERY_UNKNOWN, handle, ""))
            self._apply_handle_ops(fallback)
        elif sup_blocked:
            LOGGER.warning("channel_queue action=supersede_blocked_by_unknown chat=%s message=%s reason=%s", redact_id(chat_id), redact_id(message_id), reason)
        if unknown.expires_at > ts:
            if not prior_rec or prior_rec.state != ChannelTaskState.DELIVERY_UNKNOWN:
                self._counts["delivery_unknown_recorded"] += 1
        elif ok:
            self._counts["expired"] += 1
        LOGGER.warning("channel_queue action=delivery_unknown chat=%s message=%s edit=%s reason=%s persisted=%s",
                       redact_id(chat_id), redact_id(message_id), unknown.is_edit, reason, ok)
        self._signal_wakeup(worker=bool(self._unpersisted_unknowns), sweeper=True)
        return ok

    def confirm_reply(
        self, chat_id: int, message_id: int, lease_id: int | None, update_id: int | None,
        save_reply: Callable[[sqlite3.Connection], None] | None = None,
        *, reply_data: tuple[str, int | None, float] | None = None,
        after_save: Callable[[sqlite3.Connection], None] | None = None,
    ) -> None:
        self._settle_active(
            chat_id, message_id, terminal_state=ChannelTaskState.COMPLETED, reason="", now=None,
            lease_id=lease_id, save_reply=save_reply, reply_data=reply_data, after_save=after_save,
            verify_delivery_update_id=(True, update_id),
        )

    def finish_direct_delivery(self, chat_id: int, message_id: int, *, now: float | None = None) -> None:
        if self._usable() is not None:
            ok, has_waiting = self._post_tx(
                chat_id, message_id,
                lambda _c, rec, act, sup, _w: (True, None, act, sup, act is not None or sup is not None) if (rec and rec.state == ChannelTaskState.DELIVERING and rec.lease_id is None) else (False, rec, act, sup, False),
                now=now,
            )
            if ok and has_waiting:
                self._signal_wakeup(worker=True, sweeper=False)

    def enqueue(
        self, *, chat_id: int, message_id: int, chat_type: str, plain: str, html: str | None,
        is_edit: bool, update_id: int | None, message_date_ts: float | None, length_limit: int,
        reason: str, initial_delay_seconds: float | None = None, document: Document | None = None,
    ) -> ChannelTask | None:
        now = self._clock()
        if self._load_error is not None:
            self._reject_corrupt("rejected_enqueue_persistence_corrupt", chat_id, message_id)
            return None
        delay = self.base_backoff_seconds if initial_delay_seconds is None else max(0.0, float(initial_delay_seconds))
        expires_at = self._compute_deadline(now, message_date_ts)

        def mut(conn: sqlite3.Connection, rec, act, sup, ops):
            if rec and rec.state == ChannelTaskState.DELIVERY_UNKNOWN:
                return False, rec, act, sup, ("rejected_delivery_unknown", "active", None)
            if expires_at <= now:
                return False, rec, act, sup, ("expired_on_enqueue", "active", None)
            next_at = now + delay
            if act is None:
                if rec is None and self._delivery_count(conn) >= self.unknown_max_size:
                    return False, rec, act, sup, ("dropped_unknown_cap", "active", None)
                if conn.execute(f"SELECT COUNT(*) FROM {self._wt} WHERE ({_WORK_PRED}) AND task_state IS NOT NULL").fetchone()[0] >= self.max_size:
                    return False, rec, act, sup, ("dropped_overflow", "active", None)
                act = self._new_task_dict(chat_id, message_id, chat_type, plain, html, is_edit, update_id, message_date_ts, length_limit, now, next_at, expires_at, reason)
                return True, rec, act, sup, ("enqueued", "active", act)
            if act["state"] == ChannelTaskState.PENDING:
                if _stale_ver(update_id, act["update_id"]):
                    return False, rec, act, sup, ("ignored_stale_version", "active", act)
                act.update(
                    plain=plain, html=html, is_edit=bool(act["is_edit"] or is_edit),
                    update_id=update_id if update_id is not None else act["update_id"],
                    message_date_ts=message_date_ts, length_limit=length_limit, updated_at=now,
                    next_attempt_at=max(act["next_attempt_at"], next_at), expires_at=expires_at, last_reason=reason,
                )
                return True, rec, act, sup, ("superseded", "active", act)
            latest = sup if sup and sup["update_id"] is not None else act
            if _stale_ver(update_id, latest["update_id"]):
                return False, rec, act, sup, ("ignored_stale_inflight_version", ("supersede" if sup else "active"), (sup or act))
            if sup is not None:
                next_at = max(next_at, sup["next_attempt_at"])
                self._queue_wipe(ops, (chat_id, message_id, "supersede"), ChannelTaskState.COMPLETED)
            sup = self._new_task_dict(chat_id, message_id, chat_type, plain, html, bool(is_edit or act["is_edit"]), update_id, message_date_ts, length_limit, now, next_at, expires_at, reason)
            return True, rec, act, sup, ("buffered_during_inflight", "supersede", sup)

        ok, result = self._post_tx(chat_id, message_id, mut, now=now, prune=True, wake_worker=True, wake_sweeper=True)
        if not ok or result is None:
            return None
        action, slot, fields = result
        LOGGER.log(logging.INFO if fields or action == "expired_on_enqueue" else logging.WARNING,
                   "channel_queue action=%s chat=%s message=%s reason=%s", action, redact_id(chat_id), redact_id(message_id), reason)
        if fields is None:
            if action in {"expired_on_enqueue", "dropped_unknown_cap", "dropped_overflow"}:
                self._counts["expired" if action == "expired_on_enqueue" else action] += 1
            return None
        task = self._hydrate_task(fields, slot=slot, keep_memory_body=True)
        if action in {"superseded", "buffered_during_inflight"}:
            self._counts["superseded"] += 1
        if action in {"superseded", "buffered_during_inflight", "enqueued"}:
            task.document = document
        return task

    def cancel_pending(self, chat_id: int, message_id: int, *, update_id: int | None = None) -> bool:
        if self._usable() is None or not self._needs_write(
            f"SELECT 1 FROM {self._wt} WHERE chat_id=? AND message_id=? AND (task_state='pending' OR supersede_json IS NOT NULL) LIMIT 1",
            (chat_id, message_id),
        ):
            return False

        def mut(_c, rec, act, sup, ops):
            changed = False
            if act is not None and act["state"] == ChannelTaskState.PENDING and (update_id is None or act["update_id"] is None or act["update_id"] <= update_id):
                self._queue_wipe(ops, (chat_id, message_id, "active"), ChannelTaskState.COMPLETED)
                act, changed = None, True
            if sup is not None and (update_id is None or sup["update_id"] is None or sup["update_id"] <= update_id):
                self._queue_wipe(ops, (chat_id, message_id, "supersede"), ChannelTaskState.COMPLETED)
                sup, changed = None, True
            return changed, rec, act, sup, changed

        return self._post_tx(chat_id, message_id, mut) == (True, True)

    def get(self, chat_id: int, message_id: int) -> ChannelTask | None:
        if (conn := self._usable()) is None:
            return None
        _, act, _ = _load_work(self._fetch_work_row(conn, chat_id, message_id))
        return self._hydrate_task(act, keep_memory_body=True) if act is not None else None

    def get_buffered_supersede(self, chat_id: int, message_id: int) -> ChannelTask | None:
        if (conn := self._usable()) is None:
            return None
        _, _, sup = _load_work(self._fetch_work_row(conn, chat_id, message_id))
        return self._hydrate_task(sup, slot="supersede") if sup is not None else None

    def _prune_expired_in_tx(self, conn: sqlite3.Connection, *, now: float, ops: _HandleOps, body_wiped_delivering: list[tuple[int, int]]) -> int:
        expired_count = 0
        for row in conn.execute(f"SELECT * FROM {self._wt} WHERE {_PRUNE_WHERE}", (now, now, now)).fetchall():
            cid, mid = row["chat_id"], row["message_id"]
            rec, act, sup = _load_work(row)
            if rec is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN and rec.expires_at <= now:
                rec, expired_count = None, expired_count + 1
            if act is not None and act["expires_at"] <= now:
                if act["state"] == ChannelTaskState.DELIVERING or (rec is not None and rec.state == ChannelTaskState.DELIVERING):
                    act["plain"], act["html"] = "", None
                    body_wiped_delivering.append((cid, mid))
                else:
                    self._queue_wipe(ops, (cid, mid, "active"), ChannelTaskState.EXPIRED)
                    act, expired_count = None, expired_count + 1
            if sup is not None and sup["expires_at"] <= now:
                self._queue_wipe(ops, (cid, mid, "supersede"), ChannelTaskState.EXPIRED)
                sup, expired_count = None, expired_count + 1
            if act is None and sup is not None:
                rec, act, sup, _, sup_exp = self._resolve_promote(cid, mid, rec, sup, now=now, ops=ops)
                expired_count += int(sup_exp)
            self._save_work(conn, cid, mid, rec, act, sup)
        return expired_count

    def prune_expired(self, *, now: float | None = None) -> int:
        with self._conn_lock:
            if (conn := self._usable()) is None:
                return 0
            ts = self._now(now)
            dv = self._read_data_version(conn)
            if self._expiry_cache_valid(conn, ts, data_version=dv):
                assert self._next_expiry_ts is not None
                if ts < self._next_expiry_ts:
                    self._next_expiry_clock_floor = ts
                    return 0
            if not self._needs_write(f"SELECT 1 FROM {self._wt} WHERE {_PRUNE_WHERE} LIMIT 1", (ts, ts, ts)):
                if not self._unpersisted_unknowns:
                    self._sync_next_expiry(conn, now=ts)
                return 0
            return self._last_pruned if self._write_tx_locked(lambda _: None, now=ts, prune=True)[0] else 0

    def _resolve_promote(self, cid: int, mid: int, rec: DeliveryRecord | None, sup: dict[str, Any] | None, *, now: float, ops: _HandleOps):
        if sup is None:
            return rec, None, None, False, False
        if rec is not None:
            if rec.state == ChannelTaskState.DELIVERING:
                LOGGER.info("channel_queue action=supersede_deferred_while_delivering chat=%s message=%s", redact_id(cid), redact_id(mid))
                return rec, None, sup, False, False
            if rec.expires_at > now:
                self._queue_wipe(ops, (cid, mid, "supersede"), ChannelTaskState.DELIVERY_UNKNOWN)
                LOGGER.warning("channel_queue action=supersede_blocked_by_unknown chat=%s message=%s", redact_id(cid), redact_id(mid))
                return rec, None, None, False, False
            rec = None
        if sup["expires_at"] <= now:
            self._queue_wipe(ops, (cid, mid, "supersede"), ChannelTaskState.EXPIRED)
            return rec, None, None, False, True
        sup["updated_at"] = now
        self._queue_promote(ops, cid, mid, now)
        LOGGER.info("channel_queue action=promoted_supersede chat=%s message=%s", redact_id(cid), redact_id(mid))
        return rec, sup, None, True, False

    def _promote_supersede(self, key: tuple[int, int], *, now: float) -> bool:
        if self._usable() is None:
            return False

        def mut(_c, rec, act, sup, ops):
            if act is not None or sup is None:
                return False, rec, act, sup, (False, False)
            rec, act, sup, promoted, expired = self._resolve_promote(*key, rec, sup, now=now, ops=ops)
            return True, rec, act, sup, (promoted, expired)

        ok, res = self._post_tx(*key, mut, now=now)
        if not ok or res is None:
            return False
        if res[1]:
            self._counts["expired"] += 1
        if res[0]:
            self._signal_wakeup(worker=True, sweeper=False)
        return res[0]

    def lease_due(self, *, now: float | None = None) -> ChannelTask | None:
        if self._stop_requested or self._usable() is None:
            return None
        ts = self._now(now)
        if not self._needs_write(
            f"SELECT 1 FROM {self._wt} WHERE (({_WORK_PRED}) AND task_state='pending' AND delivery_state IS NULL AND task_next_attempt_at<=?) OR ({_PRUNE_WHERE}) LIMIT 1",
            (ts, ts, ts, ts),
        ):
            return None

        def _tx(conn: sqlite3.Connection) -> dict[str, Any] | None:
            row = conn.execute(
                f"SELECT * FROM {self._wt} WHERE ({_WORK_PRED}) AND task_state='pending' AND delivery_state IS NULL "
                "AND task_next_attempt_at<=? ORDER BY task_next_attempt_at, task_created_at LIMIT 1", (ts,),
            ).fetchone()
            rec, act, sup = _load_work(row)
            if act is None:
                return None
            self._next_lease_id += 1
            act.update(state=ChannelTaskState.TRANSLATING, lease_id=self._next_lease_id, attempts=act["attempts"] + 1, updated_at=ts)
            self._save_work(conn, row["chat_id"], row["message_id"], rec, act, sup)
            return act

        ok, fields = self._write_tx(_tx, now=ts, prune=True)
        return self._hydrate_task(fields) if ok and fields is not None else None

    def _settle_active(
        self, chat_id: int, message_id: int, *, terminal_state: ChannelTaskState, reason: str,
        now: float | None, lease_id: int | None,
        save_reply: Callable[[sqlite3.Connection], None] | None = None,
        reply_data: tuple[str, int | None, float] | None = None,
        after_save: Callable[[sqlite3.Connection], None] | None = None,
        verify_delivery_update_id: tuple[bool, int | None] = (False, None),
    ) -> None:
        check_del, expected_uid = verify_delivery_update_id
        must_commit = check_del or save_reply is not None or reply_data is not None
        if self._usable() is None:
            if must_commit:
                raise OSError("could not commit delivered reply")
            return
        ts, key = self._now(now), (chat_id, message_id)
        ops = _HandleOps()
        keep_unknown = terminal_state == ChannelTaskState.EXPIRED or key in self._unpersisted_unknowns

        def _tx(conn: sqlite3.Connection) -> tuple[int | None, bool, bool]:
            rec, act, sup = _load_work(self._fetch_work_row(conn, *key))
            if check_del and (rec is None or rec.state != ChannelTaskState.DELIVERING or rec.lease_id != lease_id or rec.update_id != expected_uid):
                raise sqlite3.DatabaseError("delivery superseded")
            if check_del and lease_id is None:
                if act is not None and act["state"] == ChannelTaskState.PENDING and (expected_uid is None or act["update_id"] is None or act["update_id"] <= expected_uid):
                    self._queue_wipe(ops, (*key, "active"), ChannelTaskState.COMPLETED)
                    act = None
                if save_reply is not None:
                    save_reply(conn)
                rec_after: DeliveryRecord | None = None
                sup_exp = False
                if act is None and sup is not None:
                    rec_after, act, sup, _, sup_exp = self._resolve_promote(*key, None, sup, now=ts, ops=ops)
                self._save_work(conn, *key, rec_after, act, sup, reply=reply_data)
                if after_save is not None:
                    after_save(conn)
                return None, bool(act is not None or sup is not None), sup_exp
            has_active = act is not None and (lease_id is None or act["lease_id"] == lease_id)
            if not has_active and lease_id is not None:
                if must_commit:
                    raise sqlite3.DatabaseError("lost delivery lease")
                return None, False, False
            attempts = act["attempts"] if has_active and act is not None else None
            if save_reply is not None:
                save_reply(conn)
            clear_del = rec is not None and (lease_id is None or rec.lease_id is None or rec.lease_id == lease_id) and (not keep_unknown or rec.state == ChannelTaskState.DELIVERING)
            if clear_del:
                rec = None
            if has_active:
                self._queue_wipe(ops, (*key, "active"), terminal_state, reason)
                act = None
            promoted, sup_exp = False, False
            if act is None and sup is not None:
                rec, act, sup, promoted, sup_exp = self._resolve_promote(*key, rec, sup, now=ts, ops=ops)
            self._save_work(conn, *key, rec, act, sup, reply=reply_data)
            if after_save is not None:
                after_save(conn)
            return attempts, bool(promoted or (clear_del and (act is not None or sup is not None))), sup_exp

        ok, result = self._write_tx(_tx, now=ts, ops=ops)
        if not ok or result is None:
            if must_commit:
                raise OSError("could not commit delivered reply")
            return
        attempts, wake, sup_expired = result
        if attempts is not None:
            self._counts[terminal_state.value] += 1
            LOGGER.info("channel_queue action=%s chat=%s message=%s attempts=%s reason=%s",
                        terminal_state.value, redact_id(chat_id), redact_id(message_id), attempts, reason or "ok")
        if sup_expired:
            self._counts["expired"] += 1
        if wake:
            self._signal_wakeup(worker=True, sweeper=False)

    def complete(self, chat_id: int, message_id: int, *, now: float | None = None, lease_id: int | None = None) -> None:
        self._settle_active(chat_id, message_id, terminal_state=ChannelTaskState.COMPLETED, reason="", now=now, lease_id=lease_id)

    def expire(self, chat_id: int, message_id: int, *, reason: str = "expired", now: float | None = None, lease_id: int | None = None) -> None:
        self._settle_active(chat_id, message_id, terminal_state=ChannelTaskState.EXPIRED, reason=reason, now=now, lease_id=lease_id)

    def fail_or_requeue(
        self, chat_id: int, message_id: int, *, reason: str, retryable: bool = True,
        now: float | None = None, lease_id: int | None = None, min_delay_seconds: float = 0.0,
    ) -> None:
        if self._usable() is None:
            return
        ts, key = self._now(now), (chat_id, message_id)
        if (mem_unk := self._unpersisted_unknowns.get(key)) is not None and mem_unk.expires_at > ts:
            return
        requeued, wake, attempts, delay, terminal = None, False, 0, 0.0, None

        def mut(_c, rec, act, sup, ops):
            nonlocal requeued, wake, attempts, delay, terminal
            has_act = act is not None and (lease_id is None or act["lease_id"] == lease_id)
            if rec and rec.state == ChannelTaskState.DELIVERY_UNKNOWN:
                if has_act:
                    self._queue_wipe(ops, (*key, "active"), ChannelTaskState.DELIVERY_UNKNOWN)
                    return True, rec, None, sup, None
                return False, rec, act, sup, None
            if lease_id is not None and not has_act:
                return False, rec, act, sup, None
            cleared_del = False
            if rec and rec.state == ChannelTaskState.DELIVERING and (lease_id is None or rec.lease_id is None or rec.lease_id == lease_id):
                rec, cleared_del = None, True
            if sup is not None:
                sup["next_attempt_at"] = max(sup["next_attempt_at"], ts + min_delay_seconds)
                if has_act:
                    self._queue_wipe(ops, (*key, "active"), ChannelTaskState.COMPLETED)
                    act = None
                if act is None:
                    rec, act, sup, promoted, _ = self._resolve_promote(*key, rec, sup, now=ts, ops=ops)
                    wake |= promoted
                wake |= cleared_del and act is not None
                return True, rec, act, sup, None
            if not has_act or act is None:
                wake |= cleared_del and act is not None
                return cleared_del, rec, act, sup, None
            attempts, expires_at = act["attempts"], act["expires_at"]
            can_retry = retryable and attempts < self.max_attempts
            delay = max(self.backoff_delay(attempts), min_delay_seconds) if can_retry else 0.0
            if can_retry and ts + delay < expires_at:
                plain, html = act["plain"], act["html"]
                if not plain and (live := self._live_tasks.get((*key, "active"))) is not None:
                    plain, html = live.plain, live.html
                act.update(state=ChannelTaskState.PENDING, lease_id=None, plain=plain, html=html, last_reason=reason, updated_at=ts, next_attempt_at=ts + delay)
                requeued = act
                return True, rec, act, sup, None
            terminal = ChannelTaskState.EXPIRED if ts + delay >= expires_at else ChannelTaskState.FAILED
            self._queue_wipe(ops, (*key, "active"), terminal, reason)
            return True, rec, None, sup, None

        if not self._post_tx(chat_id, message_id, mut, now=ts)[0]:
            return
        if terminal is not None:
            self._counts[terminal.value] += 1
            if terminal == ChannelTaskState.FAILED:
                LOGGER.warning("channel_queue action=failed chat=%s message=%s attempts=%s reason=%s", redact_id(chat_id), redact_id(message_id), attempts, reason)
        if requeued is not None:
            self._hydrate_task(requeued)
            LOGGER.info("channel_queue action=requeued chat=%s message=%s attempts=%s delay=%.1fs reason=%s", redact_id(chat_id), redact_id(message_id), attempts, delay, reason)
        if wake or requeued is not None:
            self._signal_wakeup(worker=True, sweeper=requeued is not None)

    def _task_is_delivering(self, task: ChannelTask, lease_id: int | None) -> bool:
        rec = self.get_delivery_record(*task.post_key)
        return task.state == ChannelTaskState.DELIVERING or (
            rec is not None and rec.lease_id == lease_id and rec.state in {ChannelTaskState.DELIVERING, ChannelTaskState.DELIVERY_UNKNOWN}
        )

    def _mark_task_unknown(self, task: ChannelTask, *, lease_id: int | None, reason: str, now: float | None = None) -> bool:
        return self.mark_delivery_unknown(
            *task.post_key, reason=reason, is_edit=task.is_edit, update_id=task.update_id,
            message_date_ts=task.message_date_ts, lease_id=lease_id, source="queue",
            chat_type=task.chat_type, length_limit=task.length_limit, now=now,
        )

    async def process_once(self, executor: TaskExecutor, *, now: float | None = None) -> bool:
        task = None

        def claim() -> None:
            nonlocal task
            task = self.lease_due(now=now)

        try:
            await self.run(claim)
        except asyncio.CancelledError:
            if task is not None:
                await self.run(self._finish_lease, task, task.lease_id, now, mode="cancel")
            raise
        if task is None:
            return False
        if self._stop_requested:
            await self.run(self._finish_lease, task, task.lease_id, now, mode="cancel")
            return False
        lease_id = task.lease_id
        exec_task = asyncio.create_task(executor(task))
        self._active_exec_task, self._active_exec_item = exec_task, (task, lease_id)
        try:
            outcome = await asyncio.shield(exec_task)
        except asyncio.CancelledError:
            if not exec_task.done() and not exec_task.cancelling():
                exec_task.cancel()
            while not exec_task.done():
                with suppress(asyncio.CancelledError, Exception):
                    await asyncio.shield(exec_task)
            if not exec_task.cancelled():
                exec_task.exception()
            await self.run(self._finish_lease, task, lease_id, now, mode="cancel")
            raise
        except Exception as exc:  # noqa: BLE001
            await self.run(self._finish_lease, task, lease_id, now, mode="fail", reason=safe_error_type(exc))
            return True
        finally:
            if self._active_exec_task is exec_task:
                self._active_exec_task = self._active_exec_item = None
        if not outcome.settled:
            await self.run(self._finish_lease, task, lease_id, now, mode="outcome", outcome=outcome)
        return True

    def _finish_lease(
        self, task: ChannelTask, lease_id: int | None, now: float | None, *,
        mode: str, reason: str = "", outcome: TaskExecutionOutcome | None = None,
    ) -> None:
        ts, key = self._now(now), task.post_key
        if mode in {"cancel", "fail"}:
            if self._task_is_delivering(task, lease_id):
                why = ("shutdown_timeout" if self._stop_requested else "cancelled_during_delivery") if mode == "cancel" else reason
                self._mark_task_unknown(task, lease_id=lease_id, reason=why, now=ts)
                return
            if self._conn is None:
                return
            _, act, sup = _load_work(self._fetch_work_row(self._conn, *key))
            if act is None or act["lease_id"] != lease_id:
                return
            if mode == "fail" or sup is not None:
                self.fail_or_requeue(*key, reason=reason if mode == "fail" else "superseded", retryable=True, now=ts, lease_id=lease_id)
            elif act["expires_at"] <= ts:
                self.expire(*key, reason="expired_on_cancel", now=ts, lease_id=lease_id)
            else:
                def refund(_c, rec, cur_act, cur_sup, _w):
                    if cur_act is None or cur_act["lease_id"] != lease_id:
                        return False, rec, cur_act, cur_sup, None
                    cur_act.update(state=ChannelTaskState.PENDING, lease_id=None, attempts=max(0, cur_act["attempts"] - 1), updated_at=ts)
                    return True, rec, cur_act, cur_sup, cur_act

                ok, updated = self._post_tx(*key, refund, now=ts, wake_worker=True)
                if ok and updated is not None:
                    self._hydrate_task(updated)
            return
        assert outcome is not None
        if (rec := self.get_delivery_record(*key, now=now)) is not None and rec.state == ChannelTaskState.DELIVERY_UNKNOWN:
            return
        if outcome.status == "delivery_unknown":
            self._mark_task_unknown(task, lease_id=lease_id, reason=outcome.reason or "delivery_unknown", now=now)
            return
        _, act, sup = _load_work(self._fetch_work_row(self._conn, *key)) if self._conn is not None else (None, None, None)
        if act is None or act["lease_id"] != lease_id:
            if act is None and sup is not None:
                self._promote_supersede(key, now=ts)
            return
        if outcome.status == "completed":
            self.complete(*key, now=now, lease_id=lease_id)
        elif outcome.status == "expired":
            self.expire(*key, reason=outcome.reason or "expired", now=now, lease_id=lease_id)
        else:
            retry = outcome.status == "retry"
            self.fail_or_requeue(*key, reason=outcome.reason or ("retry" if retry else "failed"), retryable=retry, now=now, lease_id=lease_id, min_delay_seconds=outcome.retry_after_seconds if retry else 0.0)

    def start(self, executor: TaskExecutor, *, poll_interval_seconds: float = DEFAULT_QUEUE_POLL_INTERVAL_SECONDS) -> None:
        self._stop_requested = self._stopped = False
        loop = asyncio.get_running_loop()
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = loop.create_task(self._run_worker(executor), name="wuwaterm-channel-queue-worker")
        if self._sweeper_task is None or self._sweeper_task.done():
            self._sweeper_task = loop.create_task(self._run_expiry_sweeper(poll_interval_seconds=poll_interval_seconds), name="wuwaterm-channel-queue-sweeper")

    async def stop(self) -> None:
        async with self._stop_lock:
            if self._stopped and self._worker_task is None and self._sweeper_task is None:
                return
            self._stop_requested = True
            self._signal_wakeup()
            worker_task, sweeper_task = self._worker_task, self._sweeper_task
            self._worker_task = self._sweeper_task = None
            await _cancel_task(sweeper_task)
            if worker_task is not None and not worker_task.done():
                exec_task, exec_item = self._active_exec_task, self._active_exec_item
                if exec_task is not None and not exec_task.done() and exec_item is not None and await self.run(self._task_is_delivering, *exec_item):
                    with suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(asyncio.shield(worker_task), timeout=self.shutdown_delivery_grace_seconds)
                await _cancel_task(worker_task)
            if self._load_error is None:
                await self.run(self.prune_expired)
            self._stopped = True

    async def _wait_event(self, event: asyncio.Event, wait_seconds: float | None) -> None:
        if wait_seconds is None:
            await event.wait()
        elif wait_seconds <= 0:
            await asyncio.sleep(0)
        else:
            with suppress(asyncio.TimeoutError):
                await asyncio.wait_for(event.wait(), timeout=wait_seconds)

    async def _run_expiry_sweeper(self, *, poll_interval_seconds: float) -> None:
        while not self._stop_requested:
            try:
                await self.run(self.prune_expired)
                self._expiry_wakeup.clear()
                await self._wait_event(self._expiry_wakeup, await self.run_read(self._next_wait_seconds, expiry_only=True))
            except asyncio.CancelledError:
                return
            except Exception as exc:  # noqa: BLE001
                LOGGER.warning("channel_queue sweeper iteration error error_type=%s", safe_error_type(exc))
                await asyncio.sleep(min(0.5, max(0.01, poll_interval_seconds)))

    async def _run_worker(self, executor: TaskExecutor) -> None:
        while not self._stop_requested:
            try:
                processed = await self.process_once(executor)
            except asyncio.CancelledError:
                return
            except Exception as exc:  # noqa: BLE001
                LOGGER.warning("channel_queue worker iteration error error_type=%s", safe_error_type(exc))
                processed = False
            if self._stop_requested:
                return
            if processed:
                await asyncio.sleep(0)
                continue
            self._wakeup.clear()
            await self._wait_event(self._wakeup, await self.run_read(self._next_wait_seconds))

    def _next_deadline(self, *, expiry_only: bool = False) -> float | None:
        if (conn := self._usable()) is None:
            return None
        now = self._clock()
        candidates = [live.expires_at for live in self._live_tasks.values() if live.state == ChannelTaskState.DELIVERING and (live.plain or live.html is not None)]
        if self._unpersisted_unknowns:
            candidates.append(now + min(0.5, max(0.05, self.base_backoff_seconds or 0.25)))
            candidates.extend(r.expires_at for r in self._unpersisted_unknowns.values() if r.expires_at > now)
        due_expr = "NULL" if expiry_only else "MIN(CASE WHEN task_state='pending' AND delivery_state IS NULL THEN task_next_attempt_at END)"
        row = conn.execute(
            "SELECT MIN(CASE WHEN task_state IS NOT NULL AND task_state!='delivering' THEN task_expires_at END), "
            f"MIN(CASE WHEN delivery_state='delivery_unknown' THEN delivery_expires_at END), MIN(supersede_expires_at), {due_expr} "
            f"FROM {self._wt} WHERE {_WORK_PRED}"
        ).fetchone()
        if row is not None:
            candidates.extend(ts for ts in row if ts is not None)
        return min(candidates, default=None)

    def _next_wait_seconds(self, default_interval: float | None = None, *, expiry_only: bool = False) -> float | None:
        if (soonest := self._next_deadline(expiry_only=expiry_only)) is None:
            return default_interval
        now = self._clock()
        if default_interval is not None:
            soonest = min(soonest, now + default_interval)
        return 0.0 if soonest <= now else max(0.01, soonest - now)

    def stats(self) -> ChannelQueueStats:
        pending = translating = 0
        records: dict[tuple[int, int], DeliveryRecord] = {}
        if (conn := self._usable()) is not None:
            now = self._clock()
            self.prune_expired(now=now)
            counts = dict(conn.execute(f"SELECT task_state, COUNT(*) FROM {self._wt} WHERE ({_WORK_PRED}) AND task_state IS NOT NULL GROUP BY task_state"))
            pending = counts.get("pending", 0) + conn.execute(f"SELECT COUNT(*) FROM {self._wt} WHERE ({_WORK_PRED}) AND supersede_json IS NOT NULL").fetchone()[0]
            translating = counts.get("translating", 0)
            records = self._effective_deliveries(now)
        reasons = Counter(r.reason or "unknown" for r in records.values() if r.state == ChannelTaskState.DELIVERY_UNKNOWN)
        unknown_total = sum(reasons.values())
        return ChannelQueueStats(
            pending=pending, in_flight=translating + len(records) - unknown_total,
            completed=self._counts["completed"], failed=self._counts["failed"],
            expired=self._counts["expired"], superseded=self._counts["superseded"],
            dropped_overflow=self._counts["dropped_overflow"], persistence_enabled=self.persistence_enabled(),
            translating=translating, delivering=len(records) - unknown_total, delivery_unknown=unknown_total,
            unknown_cap=self.unknown_max_size, unknown_full=len(records) >= self.unknown_max_size,
            unknown_reasons=tuple(sorted(reasons.items())), dropped_unknown_cap=self._counts["dropped_unknown_cap"],
            persist_failures=self._persist_failures, last_persist_ok=self._last_persist_ok,
            persistence_corrupt=self._load_error is not None, persistence_error=self._load_error or "",
            dropped_persistence_locked=self._counts["dropped_persistence_locked"],
        )

    def on_loop(self, fn, *args) -> None:
        if (loop := getattr(self._dispatch, "loop", None)) is not None:
            loop.call_soon_threadsafe(fn, *args)
        else:
            fn(*args)

    def _signal_wakeup(self, *, worker: bool = True, sweeper: bool = True) -> None:
        if worker and self._worker_task:
            self.on_loop(self._wakeup.set)
        if sweeper and self._sweeper_task:
            self.on_loop(self._expiry_wakeup.set)
