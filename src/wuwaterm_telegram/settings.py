"""Chat authorization and public mode in the bot's SQLite database."""

from __future__ import annotations

from collections import Counter
import sqlite3
import threading
from typing import Literal

from .channel_queue import ChannelTaskQueue


class ChatSettings:
    def __init__(self, queue: ChannelTaskQueue):
        self.queue = queue
        # Revocations take immediate effect even if SQLite cannot commit.
        self._denied: set[tuple[int, str]] = set()
        self._revoking: Counter[tuple[int, str]] = Counter()
        self._revoked: set[tuple[int, str]] = set()
        self._lock = threading.Lock()
        self._allowed_cache: set[int] = set()
        self._public_cache: set[int] = set()
        self._cached_conn: sqlite3.Connection | None = None
        self._loaded = False
        self._write_gen = 0

    def _invalidate_cache_locked(self) -> None:
        self._loaded = False
        self._cached_conn = None
        self._allowed_cache.clear()
        self._public_cache.clear()

    def _cached_enabled(self, chat_id: int, field: Literal["public", "allowed"]) -> bool | None:
        key = (chat_id, field)
        conn = self.queue._conn
        if conn is None or self.queue.is_persistence_corrupt():
            return False
        with self._lock:
            if key in self._denied:
                return False
            if not self._loaded or self._cached_conn is not conn:
                return None
            target = self._allowed_cache if field == "allowed" else self._public_cache
            return chat_id in target

    def _load_sets(self) -> tuple[set[int], set[int]]:
        conn = self.queue._conn
        if conn is None or self.queue.is_persistence_corrupt():
            with self._lock:
                self._invalidate_cache_locked()
            return set(), set()
        with self._lock:
            if self._loaded and self._cached_conn is conn:
                return set(self._allowed_cache), set(self._public_cache)
            gen = self._write_gen
        rows = self.queue.read_state("SELECT chat_id, public, allowed FROM chat_settings")
        allowed = {cid for cid, _pub, allw in rows if allw}
        public = {cid for cid, pub, _allw in rows if pub}
        with self._lock:
            if self._write_gen == gen and self.queue._conn is conn and not self.queue.is_persistence_corrupt():
                self._allowed_cache = set(allowed)
                self._public_cache = set(public)
                self._cached_conn = conn
                self._loaded = True
        return allowed, public

    async def change(self, chat_id: int, field: Literal["public", "allowed"], value: bool) -> bool:
        # An older grant may still be committing when a revoke arrives.
        key = (chat_id, field)
        if not value:
            self._revoking[key] += 1
        try:
            if field == "allowed":
                return await self.queue.run(self.allow if value else self.disallow, chat_id)
            return await self.queue.run(self.set_public, chat_id, value)
        finally:
            if not value:
                self._revoking[key] -= 1
                if not self._revoking[key]:
                    del self._revoking[key]

    def revoked(self, chat_id: int, field: Literal["public", "allowed"] = "allowed") -> bool:
        """Synchronous invalidation for a previously authorized Core request."""
        key = (chat_id, field)
        with self._lock:
            denied_or_revoked = key in self._denied or key in self._revoked
        return key in self._revoking or denied_or_revoked

    async def allowed(self, chat_id: int) -> bool:
        if (chat_id, "allowed") in self._revoking:
            return False
        cached = self._cached_enabled(chat_id, "allowed")
        if cached is not None:
            return cached and not self.revoked(chat_id)
        return await self.queue.run(self.is_allowed, chat_id) and not self.revoked(chat_id)

    async def public(self, chat_id: int) -> bool:
        if (chat_id, "public") in self._revoking:
            return False
        cached = self._cached_enabled(chat_id, "public")
        if cached is not None:
            return cached and not self.revoked(chat_id, "public")
        return await self.queue.run(self.is_public, chat_id) and not self.revoked(chat_id, "public")

    def _set(self, chat_id: int, field: Literal["public", "allowed"], value: bool) -> bool:
        key = (chat_id, field)
        with self._lock:
            self._write_gen += 1
            if not value:
                self._denied.add(key)
                target = self._allowed_cache if field == "allowed" else self._public_cache
                target.discard(chat_id)
        try:
            changed = self.queue.write_state(lambda db: db.execute(
                f"INSERT INTO chat_settings(chat_id, {field}) VALUES (?, 1) "
                f"ON CONFLICT(chat_id) DO UPDATE SET {field}=1 WHERE {field}=0"
                if value else f"UPDATE chat_settings SET {field}=0 WHERE chat_id=? AND {field}=1",
                (chat_id,),
            ).rowcount)
        except BaseException:
            # Invalidate the read cache so subsequent reads resync from SQLite
            # while _denied keeps fail-closed denial active for this key.
            with self._lock:
                self._write_gen += 1
                self._invalidate_cache_locked()
            raise
        with self._lock:
            self._write_gen += 1
            if value:
                self._revoked.discard(key)
            elif changed:
                self._revoked.add(key)
            self._denied.discard(key)
            if self._loaded and self._cached_conn is self.queue._conn:
                target = self._allowed_cache if field == "allowed" else self._public_cache
                if value:
                    target.add(chat_id)
                else:
                    target.discard(chat_id)
        return bool(changed)

    def _enabled(self, chat_id: int, field: Literal["public", "allowed"]) -> bool:
        cached = self._cached_enabled(chat_id, field)
        if cached is not None:
            return cached
        allowed, public = self._load_sets()
        with self._lock:
            if (chat_id, field) in self._denied:
                return False
        return chat_id in (allowed if field == "allowed" else public)

    def is_public(self, chat_id: int) -> bool:
        return self._enabled(chat_id, "public")

    def set_public(self, chat_id: int, value: bool) -> bool:
        return self._set(chat_id, "public", value)

    def is_allowed(self, chat_id: int) -> bool:
        return self._enabled(chat_id, "allowed")

    def allow(self, chat_id: int) -> bool:
        return self._set(chat_id, "allowed", True)

    def disallow(self, chat_id: int) -> bool:
        return self._set(chat_id, "allowed", False)

    def allowed_chats(self) -> list[int]:
        allowed, _ = self._load_sets()
        with self._lock:
            denied = {cid for cid, field in self._denied if field == "allowed"}
        return sorted(allowed - denied)

    def allowed_count(self) -> int:
        return len(self.allowed_chats())

    def public_count(self) -> int:
        _, public = self._load_sets()
        with self._lock:
            denied = {cid for cid, field in self._denied if field == "public"}
        return len(public - denied)
