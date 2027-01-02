"""Channel reply tracking and per-post asyncio.Lock concurrency coordination."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
import logging
import sqlite3
import time
from typing import Callable, Literal

from .channel_queue import ChannelTaskQueue, PostSnapshot

MISSED_POSTS_MAX_ENTRIES = 200
LOGGER = logging.getLogger(__name__)
CHANNEL_REPLY_INDEX_MAX_ENTRIES = 1024
_TRIM_INTERVAL_SECONDS = 60.0
_TRIM_WRITE_THRESHOLD = 64
_UPSERT_REPLY_SQL = (
    "INSERT INTO main.channel_posts (chat_id, message_id, reply_ids, reply_expected_chunks, reply_expires_at) "
    "VALUES (?, ?, ?, ?, ?) ON CONFLICT(chat_id, message_id) DO UPDATE SET "
    "reply_ids=excluded.reply_ids, reply_expected_chunks=excluded.reply_expected_chunks, reply_expires_at=excluded.reply_expires_at"
)
_CLEAR_REPLY_SQL = "UPDATE main.channel_posts SET reply_ids=NULL, reply_expected_chunks=NULL, reply_expires_at=NULL"
OriginalPostClaimRole = Literal["producer", "partial_producer", "waiter", "done", "partial"]


@dataclass(frozen=True)
class OriginalPostClaim:
    key: tuple[int, int]
    event: asyncio.Event | None
    role: OriginalPostClaimRole


@dataclass(frozen=True)
class _TrimSnapshot:
    connection: sqlite3.Connection
    version: int
    entries: int
    observed: int


class ChannelReplyIndex:
    """Thin per-post concurrency coordinator backed by ``channel_posts`` in SQLite."""

    def __init__(
        self, ttl_seconds: float = 300.0, queue: ChannelTaskQueue | None = None,
        clock: Callable[[], float] = time.time, *, max_entries: int = CHANNEL_REPLY_INDEX_MAX_ENTRIES,
    ):
        if max_entries < 1:
            raise ValueError("max_entries must be at least 1")
        self.ttl_seconds, self.max_entries, self._clock = ttl_seconds, max_entries, clock
        self.queue = queue or ChannelTaskQueue(clock=clock, post_max_age_seconds=ttl_seconds)
        self._started_at = clock()
        self._claimed: dict[tuple[int, int], float] = {}
        rows = self.queue.read_state("SELECT value FROM queue_meta WHERE key='diagnostics'")
        trail = json.loads(rows[0][0]) if rows else {}
        self._missed_posts: dict[object, dict] = {object(): r for r in trail.get("missed_posts", [])}
        self.last_channel_update: str | None = trail.get("last_channel_update")
        self._diagnostics_dirty = False
        self._in_flight: dict[tuple[int, int], asyncio.Event] = {}
        self._latest_edit_tokens: dict[tuple[int, int], tuple[int, float]] = {}
        self._edit_delivery_locks: dict[tuple[int, int], asyncio.Lock] = {}
        self._next_edit_token = self._writes_since_trim = self._approx_entries = self._approx_observed = 0
        self._last_trim_at: float | None = None
        self._snapshot: _TrimSnapshot | None = None
        if not self.queue.is_persistence_corrupt():
            self.prune()

    def _after_write(self, now: float, trimmed: _TrimSnapshot | None, *, observed: bool) -> None:
        if trimmed is not None:
            self._last_trim_at, self._writes_since_trim, self._snapshot = now, 0, trimmed
            self._approx_entries, self._approx_observed = trimmed.entries, trimmed.observed
            return
        self._writes_since_trim += 1
        if observed:
            self._approx_observed += 1
        else:
            self._approx_entries += 1

    def remember(self, chat_id: int, message_id: int, reply_message_id: int, now: float | None = None) -> None:
        self.remember_many(chat_id, message_id, (reply_message_id,), now=now)

    def remember_many(
        self, chat_id: int, message_id: int, reply_message_ids: tuple[int, ...], now: float | None = None,
        *, complete: bool = True, expected_chunks: int | None = None,
        delivery: tuple[int | None, int | None] | None = None,
    ) -> None:
        if not reply_message_ids:
            return
        ts = self._clock() if now is None else now
        expected = None if complete else max(len(reply_message_ids) + 1, expected_chunks or 0)
        reply_json, expires_at = json.dumps(reply_message_ids), ts + self.ttl_seconds
        trimmed: _TrimSnapshot | None = None

        def maybe_trim(db: sqlite3.Connection) -> None:
            nonlocal trimmed
            if self._should_trim(db, ts, adding_observed=False):
                trimmed = self._trim(db, ts)

        if delivery is not None:
            self.queue.confirm_reply(chat_id, message_id, *delivery, reply_data=(reply_json, expected, expires_at), after_save=maybe_trim)
        else:
            def save(db: sqlite3.Connection) -> None:
                db.execute(_UPSERT_REPLY_SQL, (chat_id, message_id, reply_json, expected, expires_at))
                maybe_trim(db)

            self.queue.write_state(save)
        self._after_write(ts, trimmed, observed=False)
        self._prune_edit_state()

    def _row(self, chat_id: int, message_id: int, now: float | None) -> sqlite3.Row | None:
        rows = self.queue.read_state(
            "SELECT reply_ids, reply_expected_chunks FROM main.channel_posts WHERE chat_id=? AND message_id=? AND reply_expires_at>?",
            (chat_id, message_id, self._clock() if now is None else now),
        )
        return rows[0] if rows else None

    def is_partial_delivery(self, chat_id: int, message_id: int, now: float | None = None) -> bool:
        return (row := self._row(chat_id, message_id, now)) is not None and row[1] is not None

    def expected_chunks(self, chat_id: int, message_id: int) -> int | None:
        return row[1] if (row := self._row(chat_id, message_id, None)) else None

    def get(self, chat_id: int, message_id: int, now: float | None = None) -> int | None:
        ids = self.get_many(chat_id, message_id, now)
        return ids[0] if ids else None

    def get_many(self, chat_id: int, message_id: int, now: float | None = None) -> tuple[int, ...]:
        row = self._row(chat_id, message_id, now)
        return tuple(json.loads(row[0])) if row and row[0] else ()

    def forget(self, chat_id: int, message_id: int) -> None:
        def _clear(db: sqlite3.Connection) -> None:
            db.execute(f"{_CLEAR_REPLY_SQL} WHERE chat_id=? AND message_id=?", (chat_id, message_id))
            self.queue._gc_row(db, "main.channel_posts", chat_id, message_id)

        self.queue.write_state(_clear)
        self._prune_edit_state()

    def remember_observed_without_reply(self, chat_id: int, message_id: int, now: float | None = None) -> None:
        ts = self._clock() if now is None else now
        if self._row(chat_id, message_id, ts):
            return
        trimmed: _TrimSnapshot | None = None

        def observe(db: sqlite3.Connection) -> None:
            nonlocal trimmed
            if self.queue.has_unblocked_delivery_in_tx(db, chat_id, message_id, ts):
                return
            db.execute(
                "INSERT INTO main.channel_posts (chat_id, message_id, reply_ids, reply_expected_chunks, reply_expires_at) "
                "VALUES (?, ?, NULL, NULL, ?) ON CONFLICT(chat_id, message_id) DO UPDATE SET "
                "reply_ids=NULL, reply_expected_chunks=NULL, reply_expires_at=excluded.reply_expires_at "
                "WHERE (reply_expires_at IS NULL OR reply_expires_at<=?) AND delivery_state IS NULL",
                (chat_id, message_id, ts + self.ttl_seconds, ts),
            )
            if self._should_trim(db, ts, adding_observed=True):
                trimmed = self._trim(db, ts)

        try:
            self.queue.write_state(observe)
        except OSError:
            LOGGER.warning("could not save channel observation")
            return
        self._after_write(ts, trimmed, observed=True)

    def was_observed_without_reply(self, chat_id: int, message_id: int, now: float | None = None) -> bool:
        return (row := self._row(chat_id, message_id, now)) is not None and row[0] is None

    async def flush_diagnostics(self) -> None:
        if not self._diagnostics_dirty:
            return
        value = json.dumps({"last_channel_update": self.last_channel_update, "missed_posts": self.missed_posts()})
        self._diagnostics_dirty = False
        try:
            await self.queue.run(self.queue.write_state, lambda db: db.execute(
                "INSERT OR REPLACE INTO queue_meta VALUES ('diagnostics', ?)", (value,)
            ).rowcount)
        except OSError:
            self._diagnostics_dirty = True
            LOGGER.warning("could not save channel diagnostics")

    def note_channel_update(self, at: str) -> None:
        self.last_channel_update, self._diagnostics_dirty = at, True

    def missed_post(self, key: object) -> dict | None:
        return self._missed_posts.get(key)

    def missed_posts(self) -> list[dict]:
        return list(self._missed_posts.values())

    async def note_missed_post(self, key: object, row: dict) -> None:
        self._missed_posts[key] = row
        while len(self._missed_posts) > MISSED_POSTS_MAX_ENTRIES:
            del self._missed_posts[next(iter(self._missed_posts))]
        self._diagnostics_dirty = True
        await self.flush_diagnostics()

    async def forget_missed_posts(self, *keys: object) -> None:
        if [self._missed_posts.pop(key) for key in keys if key in self._missed_posts]:
            self._diagnostics_dirty = True
            await self.flush_diagnostics()

    def _count(self, observed: bool, now: float | None) -> int:
        rows = self.queue.read_state(
            "SELECT COUNT(*) FROM main.channel_posts WHERE reply_expires_at>? AND (reply_ids IS NULL)=?",
            (self._clock() if now is None else now, observed),
        )
        return rows[0][0] if rows else 0

    def entry_count(self, now: float | None = None) -> int:
        return self._count(False, now)

    def observed_count(self, now: float | None = None) -> int:
        return self._count(True, now)

    def _should_trim(self, db: sqlite3.Connection, now: float, *, adding_observed: bool) -> bool:
        if self._last_trim_at is None or self._writes_since_trim + 1 >= _TRIM_WRITE_THRESHOLD or abs(now - self._last_trim_at) >= _TRIM_INTERVAL_SECONDS:
            return True
        snap = self._snapshot
        if snap is None or snap.connection is not db or snap.version != db.execute("PRAGMA data_version").fetchone()[0]:
            return True
        return (self._approx_observed if adding_observed else self._approx_entries) + 1 > self.max_entries

    def _trim(self, db: sqlite3.Connection, now: float) -> _TrimSnapshot:
        db.execute(f"{_CLEAR_REPLY_SQL} WHERE reply_expires_at<=?", (now,))
        for observed in (False, True):
            db.execute(
                f"{_CLEAR_REPLY_SQL} WHERE rowid IN (SELECT rowid FROM main.channel_posts WHERE reply_expires_at IS NOT NULL "
                "AND (reply_ids IS NULL)=? ORDER BY reply_expires_at DESC, chat_id DESC, message_id DESC LIMIT -1 OFFSET ?)",
                (observed, self.max_entries),
            )
        db.execute("DELETE FROM main.channel_posts WHERE reply_expires_at IS NULL AND delivery_state IS NULL AND task_state IS NULL AND supersede_expires_at IS NULL")
        counts = dict(db.execute("SELECT (reply_ids IS NULL), COUNT(*) FROM main.channel_posts WHERE reply_expires_at IS NOT NULL GROUP BY (reply_ids IS NULL)"))
        return _TrimSnapshot(db, db.execute("PRAGMA data_version").fetchone()[0], counts.get(0, 0), counts.get(1, 0))

    def prune(self, now: float | None = None) -> None:
        ts = self._clock() if now is None else now
        self._after_write(ts, self.queue.write_state(lambda db: self._trim(db, ts)), observed=False)
        self._prune_edit_state()

    def begin_edit(self, chat_id: int, message_id: int, update_id: int | None = None) -> int:
        key, now = (chat_id, message_id), self._clock()
        self._latest_edit_tokens = {k: v for k, v in self._latest_edit_tokens.items() if v[1] > now}
        if (overflow := len(self._latest_edit_tokens) - self.max_entries) > 0:
            for k in sorted(self._latest_edit_tokens, key=lambda k: (self._latest_edit_tokens[k][1], k))[:overflow]:
                self._latest_edit_tokens.pop(k, None)
        latest = self._latest_edit_tokens[key][0] if key in self._latest_edit_tokens else None
        token = (max(self._next_edit_token, latest or 0) + 1) if update_id is None else update_id
        self._next_edit_token = max(self._next_edit_token, token)
        if latest is None or token > latest:
            self._latest_edit_tokens[key] = (token, now + self.ttl_seconds)
        return token

    def is_latest_edit(self, chat_id: int, message_id: int, token: int) -> bool:
        entry = self._latest_edit_tokens.get((chat_id, message_id))
        return entry is not None and self._clock() < entry[1] and entry[0] == token

    def edit_delivery_lock(self, chat_id: int, message_id: int) -> asyncio.Lock:
        return self._edit_delivery_locks.setdefault((chat_id, message_id), asyncio.Lock())

    def _prune_edit_state(self) -> None:
        if self._latest_edit_tokens or self._edit_delivery_locks:
            live = {tuple(r) for r in self.queue.read_state("SELECT chat_id, message_id FROM main.channel_posts WHERE reply_ids IS NOT NULL")}
            self.queue.on_loop(self._retain_edits, live)

    def _retain_edits(self, live_keys: set[tuple[int, int]]) -> None:
        self._latest_edit_tokens = {k: v for k, v in self._latest_edit_tokens.items() if k in live_keys}
        self._edit_delivery_locks = {k: lk for k, lk in self._edit_delivery_locks.items() if k in live_keys or lk.locked()}

    async def claim_original(
        self, chat_id: int, message_id: int, *, resume_observed: bool = False,
        resume_partial: bool = False, now: float | None = None, snapshot: PostSnapshot | None = None,
    ) -> OriginalPostClaim:
        if snapshot is not None:
            has_row, is_partial, has_reply = bool(snapshot.reply_ids or snapshot.observed_without_reply), snapshot.reply_expected_chunks is not None, bool(snapshot.reply_ids)
        else:
            row = await self.queue.run_read(self._row, chat_id, message_id, now)
            has_row, is_partial, has_reply = row is not None, bool(row and row[1] is not None), bool(row and row[0] is not None)
        key = (chat_id, message_id)
        if (event := self._in_flight.get(key)) is not None:
            return OriginalPostClaim(key, event, "waiter")
        if has_row:
            if is_partial:
                return OriginalPostClaim(key, self._in_flight.setdefault(key, asyncio.Event()), "partial_producer") if resume_partial else OriginalPostClaim(key, None, "partial")
            if has_reply or not resume_observed:
                return OriginalPostClaim(key, None, "done")
        event = self._in_flight[key] = asyncio.Event()
        ts = self._clock() if now is None else now
        self._claimed = {k: exp for k, exp in self._claimed.items() if exp > ts}
        self._claimed[key] = ts + self.ttl_seconds
        return OriginalPostClaim(key, event, "producer")

    def is_unhandled(self, chat_id: int, message_id: int, published_at: float) -> bool:
        return published_at >= self._started_at and (chat_id, message_id) not in self._claimed

    async def wait_for_original(self, claim: OriginalPostClaim) -> None:
        if claim.role == "waiter" and claim.event is not None:
            await claim.event.wait()

    async def wait_in_flight(self, chat_id: int, message_id: int) -> bool:
        if (event := self._in_flight.get((chat_id, message_id))) is None:
            return False
        await event.wait()
        return True

    def finish_original(self, claim: OriginalPostClaim) -> None:
        if claim.role in {"producer", "partial_producer"} and claim.event is not None:
            if self._in_flight.get(claim.key) is claim.event:
                self._in_flight.pop(claim.key, None)
            claim.event.set()
