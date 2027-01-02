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
        self._allowed_cache: frozenset[int] = frozenset()
        self._public_cache: frozenset[int] = frozenset()
        self._conn_versions: dict[sqlite3.Connection, int] = {}
        self._write_gen = 0

    def _invalidate_cache_locked(self) -> None:
        self._conn_versions.clear()
        self._allowed_cache = frozenset()
        self._public_cache = frozenset()

    def _load_sets(self) -> tuple[frozenset[int], frozenset[int]]:
        with self.queue._acquire_read_conn() as conn:
            if conn is None:
                with self._lock:
                    self._invalidate_cache_locked()
                return frozenset(), frozenset()
            # Sample before SELECT so a concurrent commit cannot tag stale rows
            # with its new version. Private in-memory databases have no other writer.
            version = conn.execute("PRAGMA data_version").fetchone()[0] if self.queue.storage_path else 0
            with self._lock:
                if self._conn_versions.get(conn) == version:
                    return self._allowed_cache, self._public_cache
                gen = self._write_gen
            rows = conn.execute("SELECT chat_id, public, allowed FROM chat_settings").fetchall()
            allowed = frozenset(cid for cid, _pub, allw in rows if allw)
            public = frozenset(cid for cid, pub, _allw in rows if pub)
            with self._lock:
                if self._write_gen == gen and self.queue._is_live_conn(conn):
                    self._allowed_cache = allowed
                    self._public_cache = public
                    self._conn_versions[conn] = version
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
        return await self.queue.run_read(self.is_allowed, chat_id) and not self.revoked(chat_id)

    async def public(self, chat_id: int, *, require_allowed: bool = False) -> bool:
        if (chat_id, "public") in self._revoking:
            return False
        enabled = await self.queue.run_read(self.is_public, chat_id, require_allowed=require_allowed)
        return enabled and not self.revoked(chat_id, "public") and (not require_allowed or not self.revoked(chat_id))

    def _set(self, chat_id: int, field: Literal["public", "allowed"], value: bool) -> bool:
        key = (chat_id, field)
        with self._lock:
            self._write_gen += 1
            if not value:
                self._denied.add(key)
                if field == "allowed":
                    self._allowed_cache = self._allowed_cache - {chat_id}
                else:
                    self._public_cache = self._public_cache - {chat_id}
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
            write_conn = self.queue._conn
            if write_conn is not None and write_conn in self._conn_versions:
                if field == "allowed":
                    self._allowed_cache = (self._allowed_cache | {chat_id}) if value else (self._allowed_cache - {chat_id})
                else:
                    self._public_cache = (self._public_cache | {chat_id}) if value else (self._public_cache - {chat_id})
                self._conn_versions = {write_conn: self._conn_versions[write_conn]}
            else:
                self._conn_versions.clear()
        return bool(changed)

    def is_public(self, chat_id: int, *, require_allowed: bool = False) -> bool:
        # A delivery decision must see both flags in the same snapshot.
        allowed, public = self._load_sets()
        with self._lock:
            if require_allowed and (chat_id not in allowed or (chat_id, "allowed") in self._denied):
                return False
            return chat_id in public and (chat_id, "public") not in self._denied

    def set_public(self, chat_id: int, value: bool) -> bool:
        return self._set(chat_id, "public", value)

    def is_allowed(self, chat_id: int) -> bool:
        allowed, _ = self._load_sets()
        with self._lock:
            return chat_id in allowed and (chat_id, "allowed") not in self._denied

    def allow(self, chat_id: int) -> bool:
        return self._set(chat_id, "allowed", True)

    def disallow(self, chat_id: int) -> bool:
        return self._set(chat_id, "allowed", False)

    def allowed_chats(self) -> list[int]:
        allowed, _ = self._load_sets()
        with self._lock:
            denied = {cid for cid, field in self._denied if field == "allowed"}
            visible = allowed - denied
        return sorted(visible)

    def allowed_count(self) -> int:
        return len(self.allowed_chats())

    def public_count(self) -> int:
        _, public = self._load_sets()
        with self._lock:
            denied = {cid for cid, field in self._denied if field == "public"}
            return len(public - denied)
