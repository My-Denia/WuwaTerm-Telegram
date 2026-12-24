"""Strict shared schema for the linked-channel reply index."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import math
from typing import Any


CHANNEL_REPLY_INDEX_VERSION = 1
MISSED_POSTS_MAX_ENTRIES = 200
_MISSED_POST_FIELDS = {
    "at": str,
    "outcome": str,
    "reason": str,
    "length": int,
    "edit": bool,
    "media": str,
}


class ChannelReplyPayloadError(ValueError):
    pass


@dataclass(frozen=True)
class ChannelReplyRow:
    chat_id: int
    message_id: int
    expires_at: float
    reply_message_ids: tuple[int, ...]
    expected_chunks: int | None = None


@dataclass(frozen=True)
class ChannelReplyObservedRow:
    """A post seen without a reply, so a later edit may still translate it."""

    chat_id: int
    message_id: int
    expires_at: float


@dataclass(frozen=True)
class ChannelReplyPayload:
    entries: list[ChannelReplyRow]
    observed: list[ChannelReplyObservedRow]
    malformed: bool


def parse_channel_reply_payload(
    payload: Any,
    *,
    allow_partial: bool = False,
) -> ChannelReplyPayload:
    if not isinstance(payload, dict):
        raise ChannelReplyPayloadError("payload must be an object")
    if (
        type(payload.get("version")) is not int
        or payload["version"] != CHANNEL_REPLY_INDEX_VERSION
    ):
        raise ChannelReplyPayloadError("unsupported payload version")
    entries = payload.get("entries")
    if not isinstance(entries, list):
        raise ChannelReplyPayloadError("entries must be a list")
    observed_raw = payload.get("observed", [])
    if not isinstance(observed_raw, list):
        raise ChannelReplyPayloadError("observed must be a list")
    parsed: list[ChannelReplyRow] = []
    observed: list[ChannelReplyObservedRow] = []
    malformed = False
    for raw in entries:
        try:
            parsed.append(_parse_row(raw))
        except ChannelReplyPayloadError:
            if not allow_partial:
                raise
            malformed = True
    for raw in observed_raw:
        try:
            observed.append(_parse_observed_row(raw))
        except ChannelReplyPayloadError:
            if not allow_partial:
                raise
            malformed = True
    return ChannelReplyPayload(parsed, observed, malformed)


def parse_missed_posts(payload: dict) -> tuple[str | None, list[dict]]:
    """Read the optional missed-post trail, dropping whatever is malformed.

    Never rejects the payload: the trail is for reading back later, and a bad
    row must not take the reply ids down with it.
    """
    last_update = payload.get("last_channel_update")
    raw_rows = payload.get("missed_posts")
    rows = [
        {name: raw[name] for name in _MISSED_POST_FIELDS}
        for raw in (raw_rows if isinstance(raw_rows, list) else [])
        if isinstance(raw, dict)
        and all(type(raw.get(name)) is kind for name, kind in _MISSED_POST_FIELDS.items())
        and _is_aware_time(raw["at"])
    ]
    return (
        last_update if _is_aware_time(last_update) else None,
        rows[-MISSED_POSTS_MAX_ENTRIES:],
    )


def _is_aware_time(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        return datetime.fromisoformat(value).utcoffset() is not None
    except ValueError:
        return False


def _parse_observed_row(raw: Any) -> ChannelReplyObservedRow:
    if not isinstance(raw, dict):
        raise ChannelReplyPayloadError("observed entry must be an object")
    return ChannelReplyObservedRow(
        _strict_int(raw.get("chat_id"), "chat_id"),
        _strict_int(raw.get("message_id"), "message_id"),
        _parse_expires_at(raw.get("expires_at")),
    )


def _parse_row(raw: Any) -> ChannelReplyRow:
    if not isinstance(raw, dict):
        raise ChannelReplyPayloadError("entry must be an object")
    chat_id = _strict_int(raw.get("chat_id"), "chat_id")
    message_id = _strict_int(raw.get("message_id"), "message_id")
    expires_at = _parse_expires_at(raw.get("expires_at"))
    reply_raw = raw.get("reply_message_ids")
    if not isinstance(reply_raw, list) or not reply_raw:
        raise ChannelReplyPayloadError("reply_message_ids must be a non-empty list")
    reply_message_ids = tuple(
        _strict_int(value, "reply_message_id") for value in reply_raw
    )
    expected_raw = raw.get("expected_chunks")
    expected_chunks: int | None = None
    if expected_raw is not None:
        expected_chunks = _strict_int(expected_raw, "expected_chunks")
        if expected_chunks < 1:
            raise ChannelReplyPayloadError("expected_chunks must be positive")
    return ChannelReplyRow(
        chat_id,
        message_id,
        expires_at,
        reply_message_ids,
        expected_chunks=expected_chunks,
    )


def _parse_expires_at(raw: Any) -> float:
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        raise ChannelReplyPayloadError("expires_at must be numeric")
    try:
        expires_at = float(raw)
    except (OverflowError, ValueError) as exc:
        raise ChannelReplyPayloadError("expires_at is out of range") from exc
    if not math.isfinite(expires_at):
        raise ChannelReplyPayloadError("expires_at must be finite")
    return expires_at


def _strict_int(value: Any, name: str) -> int:
    if type(value) is not int:
        raise ChannelReplyPayloadError(f"{name} must be an integer")
    return value
