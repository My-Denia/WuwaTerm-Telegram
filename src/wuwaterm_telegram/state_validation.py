"""Read-only validation of legacy state for upgrades and the operator CLI."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Annotated

from pydantic import (
    AwareDatetime, BaseModel, BeforeValidator, Field, FiniteFloat, PositiveInt,
)


class _Legacy(BaseModel, strict=True, extra="forbid"):
    pass


def _chat_id(value: object) -> int:
    if isinstance(value, str) and str(int(value)) == value.strip():
        return int(value)
    if type(value) is int:
        return value
    raise ValueError("invalid chat id")


_ChatId = Annotated[int, BeforeValidator(_chat_id)]


class LegacySettings(_Legacy):
    public: dict[_ChatId, bool] = {}
    allowed: list[_ChatId] = []


class _Observed(_Legacy):
    chat_id: int
    message_id: int
    expires_at: FiniteFloat


class _Reply(_Observed):
    reply_message_ids: list[int] = Field(min_length=1)
    expected_chunks: PositiveInt | None = None


class _MissedPost(_Legacy):
    at: AwareDatetime
    outcome: str
    reason: str
    length: int
    edit: bool
    media: str


class LegacyReplies(_Legacy):
    version: int = Field(ge=1, le=1)
    entries: list[_Reply]
    observed: list[_Observed] = []
    last_channel_update: AwareDatetime | None = None
    missed_posts: list[_MissedPost] = []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("kind", choices=("chat-settings", "channel-replies"))
    args = parser.parse_args(argv)
    schema = LegacySettings if args.kind == "chat-settings" else LegacyReplies
    try:
        schema.model_validate_json(args.path.read_bytes())
    except (OSError, ValueError):
        print(f"invalid or unreadable {args.kind} state file", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
