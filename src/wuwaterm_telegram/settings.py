"""Chat authorization and public mode in the bot's SQLite database."""

from __future__ import annotations

from typing import Literal

from .channel_queue import ChannelTaskQueue


class ChatSettings:
    def __init__(self, queue: ChannelTaskQueue):
        self.queue = queue
        # Revocations take immediate effect even if SQLite cannot commit.
        self._denied: set[tuple[int, str]] = set()

    def _set(self, chat_id: int, field: Literal["public", "allowed"], value: bool) -> bool:
        key = (chat_id, field)
        if not value:
            self._denied.add(key)
        changed = self.queue.write_state(lambda db: db.execute(
            f"INSERT INTO chat_settings(chat_id, {field}) VALUES (?, 1) "
            f"ON CONFLICT(chat_id) DO UPDATE SET {field}=1 WHERE {field}=0"
            if value else f"UPDATE chat_settings SET {field}=0 WHERE chat_id=? AND {field}=1",
            (chat_id,),
        ).rowcount)
        self._denied.discard(key)
        return bool(changed)

    def _enabled(self, chat_id: int, field: Literal["public", "allowed"]) -> bool:
        return (chat_id, field) not in self._denied and bool(self.queue.read_state(
            f"SELECT 1 FROM chat_settings WHERE chat_id=? AND {field}=1", (chat_id,)
        ))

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
        return [cid for cid, in self.queue.read_state(
            "SELECT chat_id FROM chat_settings WHERE allowed=1 ORDER BY chat_id"
        ) if (cid, "allowed") not in self._denied]

    def allowed_count(self) -> int:
        return len(self.allowed_chats())

    def public_count(self) -> int:
        return sum((cid, "public") not in self._denied for cid, in self.queue.read_state(
            "SELECT chat_id FROM chat_settings WHERE public=1"
        ))
