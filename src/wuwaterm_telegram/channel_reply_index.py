"""Channel reply tracking and per-post concurrency coordination."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
import logging
import sqlite3
import time
from typing import Callable, Literal

from .channel_queue import ChannelTaskQueue

MISSED_POSTS_MAX_ENTRIES = 200
LOGGER = logging.getLogger(__name__)
CHANNEL_REPLY_INDEX_MAX_ENTRIES = 1024
_TRIM_INTERVAL_SECONDS = 60.0
_TRIM_WRITE_THRESHOLD = 64
OriginalPostClaimRole = Literal[
    "producer",
    "partial_producer",
    "waiter",
    "done",
    "partial",
]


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
    """Maps a forwarded channel post to the bot's translation reply IDs in SQLite."""

    def __init__(
        self,
        ttl_seconds: float = 300.0,
        queue: ChannelTaskQueue | None = None,
        clock: Callable[[], float] = time.time,
        *,
        max_entries: int = CHANNEL_REPLY_INDEX_MAX_ENTRIES,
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
        self._next_edit_token = 0
        self._last_trim_at: float | None = None
        self._writes_since_trim = 0
        self._snapshot: _TrimSnapshot | None = None
        self._approx_entries = 0
        self._approx_observed = 0
        if not self.queue.is_persistence_corrupt():
            self.prune()

    def remember(
        self,
        chat_id: int,
        message_id: int,
        reply_message_id: int,
        now: float | None = None,
    ) -> None:
        self.remember_many(chat_id, message_id, (reply_message_id,), now=now)

    def remember_many(
        self,
        chat_id: int,
        message_id: int,
        reply_message_ids: tuple[int, ...],
        now: float | None = None,
        *,
        complete: bool = True,
        expected_chunks: int | None = None,
        delivery: tuple[int | None, int | None] | None = None,
    ) -> None:
        if not reply_message_ids:
            return
        now = self._clock() if now is None else now
        expected = None if complete else max(len(reply_message_ids) + 1, expected_chunks or 0)

        trimmed: _TrimSnapshot | None = None

        def save(db: sqlite3.Connection) -> None:
            nonlocal trimmed
            db.execute("INSERT OR REPLACE INTO reply_index VALUES (?, ?, ?, ?, ?)",
                       (chat_id, message_id, now + self.ttl_seconds, json.dumps(reply_message_ids), expected))
            if self._should_trim(db, now, adding_observed=False):
                trimmed = self._trim(db, now)

        if delivery is not None:
            self.queue.confirm_reply(chat_id, message_id, *delivery, save)
        else:
            self.queue.write_state(save)
        if trimmed is not None:
            self._record_trim(now, trimmed)
        else:
            self._writes_since_trim += 1
            self._approx_entries += 1
        self._prune_edit_state()

    def _row(self, chat_id: int, message_id: int, now: float | None) -> sqlite3.Row | None:
        rows = self.queue.read_state(
            "SELECT reply_ids, expected_chunks FROM reply_index WHERE chat_id=? AND message_id=? AND expires_at>?",
            (chat_id, message_id, self._clock() if now is None else now),
        )
        return rows[0] if rows else None

    def is_partial_delivery(self, chat_id: int, message_id: int, now: float | None = None) -> bool:
        row = self._row(chat_id, message_id, now)
        return row is not None and row[1] is not None

    def expected_chunks(self, chat_id: int, message_id: int) -> int | None:
        row = self._row(chat_id, message_id, None)
        return row[1] if row else None

    def get(self, chat_id: int, message_id: int, now: float | None = None) -> int | None:
        ids = self.get_many(chat_id, message_id, now)
        return ids[0] if ids else None

    def get_many(self, chat_id: int, message_id: int, now: float | None = None) -> tuple[int, ...]:
        row = self._row(chat_id, message_id, now)
        return tuple(json.loads(row[0])) if row and row[0] else ()

    def forget(self, chat_id: int, message_id: int) -> None:
        self.queue.write_state(lambda db: db.execute(
            "DELETE FROM reply_index WHERE chat_id=? AND message_id=?", (chat_id, message_id)
        ))
        self._prune_edit_state()

    def remember_observed_without_reply(
        self, chat_id: int, message_id: int, now: float | None = None
    ) -> None:
        now = self._clock() if now is None else now
        if self._row(chat_id, message_id, now):
            return

        trimmed: _TrimSnapshot | None = None

        def observe(db: sqlite3.Connection) -> None:
            nonlocal trimmed
            db.execute(
                "INSERT INTO reply_index VALUES (?, ?, ?, NULL, NULL) "
                "ON CONFLICT DO UPDATE SET expires_at=excluded.expires_at, reply_ids=NULL, "
                "expected_chunks=NULL WHERE expires_at<=?",
                (chat_id, message_id, now + self.ttl_seconds, now),
            )
            if self._should_trim(db, now, adding_observed=True):
                trimmed = self._trim(db, now)

        try:
            self.queue.write_state(observe)
        except OSError:
            LOGGER.warning("could not save channel observation")
            return
        if trimmed is not None:
            self._record_trim(now, trimmed)
        else:
            self._writes_since_trim += 1
            self._approx_observed += 1

    def was_observed_without_reply(self, chat_id: int, message_id: int, now: float | None = None) -> bool:
        row = self._row(chat_id, message_id, now)
        return row is not None and row[0] is None

    async def flush_diagnostics(self) -> None:
        if not self._diagnostics_dirty:
            return
        value = json.dumps({"last_channel_update": self.last_channel_update,
                            "missed_posts": self.missed_posts()})
        self._diagnostics_dirty = False
        try:
            await self.queue.run(self.queue.write_state, lambda db: db.execute(
                "INSERT OR REPLACE INTO queue_meta VALUES ('diagnostics', ?)", (value,)
            ).rowcount)
        except OSError:
            self._diagnostics_dirty = True
            LOGGER.warning("could not save channel diagnostics")

    def note_channel_update(self, at: str) -> None:
        # Snapshot with the next missed-post change or orderly shutdown.
        self.last_channel_update = at
        self._diagnostics_dirty = True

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
            "SELECT count(*) FROM reply_index WHERE (reply_ids IS NULL)=? AND expires_at>?",
            (observed, self._clock() if now is None else now),
        )
        return rows[0][0] if rows else 0

    def entry_count(self, now: float | None = None) -> int:
        return self._count(False, now)

    def observed_count(self, now: float | None = None) -> int:
        return self._count(True, now)

    def _should_trim(self, db: sqlite3.Connection, now: float, *, adding_observed: bool) -> bool:
        if self._last_trim_at is None:
            return True
        if self._writes_since_trim + 1 >= _TRIM_WRITE_THRESHOLD:
            return True
        if abs(now - self._last_trim_at) >= _TRIM_INTERVAL_SECONDS:
            return True
        # BEGIN IMMEDIATE keeps this check and the capacity decision atomic.
        snapshot = self._snapshot
        if snapshot is None or snapshot.connection is not db:
            return True
        if snapshot.version != db.execute("PRAGMA data_version").fetchone()[0]:
            return True
        if adding_observed:
            return self._approx_observed + 1 > self.max_entries
        return self._approx_entries + 1 > self.max_entries

    def _record_trim(self, now: float, counts: _TrimSnapshot) -> None:
        self._last_trim_at = now
        self._writes_since_trim = 0
        self._snapshot = counts
        self._approx_entries, self._approx_observed = counts.entries, counts.observed

    def _trim(self, db: sqlite3.Connection, now: float) -> _TrimSnapshot:
        db.execute("DELETE FROM reply_index WHERE expires_at<=?", (now,))
        for observed in (False, True):
            db.execute(
                "DELETE FROM reply_index WHERE rowid IN (SELECT rowid FROM reply_index "
                "WHERE (reply_ids IS NULL)=? ORDER BY expires_at DESC, chat_id DESC, message_id DESC "
                "LIMIT -1 OFFSET ?)", (observed, self.max_entries),
            )
        counts = dict(db.execute(
            "SELECT (reply_ids IS NULL), COUNT(*) FROM reply_index GROUP BY (reply_ids IS NULL)"
        ))
        return _TrimSnapshot(db, db.execute("PRAGMA data_version").fetchone()[0], counts.get(0, 0), counts.get(1, 0))

    def prune(self, now: float | None = None) -> None:
        ts = self._clock() if now is None else now
        counts = self.queue.write_state(lambda db: self._trim(db, ts))
        self._record_trim(ts, counts)
        self._prune_edit_state()

    def begin_edit(
        self, chat_id: int, message_id: int, update_id: int | None = None
    ) -> int:
        key = (chat_id, message_id)
        now = self._clock()
        self._prune_edit_tokens(now)
        latest_entry = self._latest_edit_tokens.get(key)
        latest = latest_entry[0] if latest_entry is not None else None
        if update_id is None:
            floor = latest if latest is not None else 0
            self._next_edit_token = max(self._next_edit_token, floor) + 1
            token = self._next_edit_token
        else:
            token = update_id
            self._next_edit_token = max(self._next_edit_token, token)
        if latest is None or token > latest:
            self._latest_edit_tokens[key] = (token, now + self.ttl_seconds)
        return token

    def is_latest_edit(self, chat_id: int, message_id: int, token: int) -> bool:
        entry = self._latest_edit_tokens.get((chat_id, message_id))
        if entry is None:
            return False
        latest, expires_at = entry
        if self._clock() >= expires_at:
            return False
        return latest == token

    def _prune_edit_tokens(self, now: float) -> None:
        self._latest_edit_tokens = {k: v for k, v in self._latest_edit_tokens.items() if v[1] > now}
        overflow = len(self._latest_edit_tokens) - self.max_entries
        if overflow > 0:
            for k in sorted(self._latest_edit_tokens, key=lambda k: (self._latest_edit_tokens[k][1], k))[:overflow]:
                self._latest_edit_tokens.pop(k, None)

    def edit_delivery_lock(self, chat_id: int, message_id: int) -> asyncio.Lock:
        return self._edit_delivery_locks.setdefault((chat_id, message_id), asyncio.Lock())

    def _prune_edit_state(self) -> None:
        if not self._latest_edit_tokens and not self._edit_delivery_locks:
            return
        live_keys = {tuple(r) for r in self.queue.read_state(
            "SELECT chat_id, message_id FROM reply_index WHERE reply_ids IS NOT NULL"
        )}
        self.queue.on_loop(self._retain_edits, live_keys)

    def _retain_edits(self, live_keys: set[tuple[int, int]]) -> None:
        self._latest_edit_tokens = {k: v for k, v in self._latest_edit_tokens.items() if k in live_keys}
        self._edit_delivery_locks = {k: lk for k, lk in self._edit_delivery_locks.items() if k in live_keys or lk.locked()}

    async def claim_original(
        self,
        chat_id: int,
        message_id: int,
        *,
        resume_observed: bool = False,
        resume_partial: bool = False,
        now: float | None = None,
    ) -> OriginalPostClaim:
        row = await self.queue.run(self._row, chat_id, message_id, now)
        # Only the loop owns claims. Check after the read, with no yield
        # between finding a free key and publishing its producer event.
        key = (chat_id, message_id)
        event = self._in_flight.get(key)
        if event is not None:
            return OriginalPostClaim(key, event, "waiter")
        if row is not None:
            if row[1] is not None:
                if resume_partial:
                    event = asyncio.Event()
                    self._in_flight[key] = event
                    return OriginalPostClaim(key, event, "partial_producer")
                return OriginalPostClaim(key, None, "partial")
            if row[0] is not None or not resume_observed:
                return OriginalPostClaim(key, None, "done")
        event = asyncio.Event()
        self._in_flight[key] = event
        now = self._clock() if now is None else now
        self._claimed = {k: expiry for k, expiry in self._claimed.items() if expiry > now}
        self._claimed[key] = now + self.ttl_seconds
        return OriginalPostClaim(key, event, "producer")

    def is_unhandled(self, chat_id: int, message_id: int, published_at: float) -> bool:
        """True when nothing can have been sent for this post.

        It was published after this index started and was never claimed since.
        For an older post an uncertain delivery may have been lost with the
        previous process, which by design leaves no sentinel behind.
        """
        return published_at >= self._started_at and (chat_id, message_id) not in self._claimed

    async def wait_for_original(self, claim: OriginalPostClaim) -> None:
        if claim.role == "waiter" and claim.event is not None:
            await claim.event.wait()

    async def wait_in_flight(self, chat_id: int, message_id: int) -> bool:
        event = self._in_flight.get((chat_id, message_id))
        if event is None:
            return False
        await event.wait()
        return True

    def finish_original(self, claim: OriginalPostClaim) -> None:
        if claim.role not in {"producer", "partial_producer"} or claim.event is None:
            return
        if self._in_flight.get(claim.key) is claim.event:
            self._in_flight.pop(claim.key, None)
        claim.event.set()
