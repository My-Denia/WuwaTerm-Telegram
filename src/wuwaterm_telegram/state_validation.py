"""Read-only validation of legacy state for upgrades and the operator CLI."""

from __future__ import annotations

import argparse
from pathlib import Path
import sys
from typing import Annotated, Literal

from pydantic import (
    AwareDatetime, BaseModel, BeforeValidator, ConfigDict, Field, FiniteFloat, PositiveInt,
)


_I64 = Annotated[int, Field(ge=-(1 << 63), le=(1 << 63) - 1)]
_PosI64 = Annotated[int, Field(ge=1, le=(1 << 63) - 1)]
_NonNegI64 = Annotated[int, Field(ge=0, le=(1 << 63) - 1)]


class _Legacy(BaseModel, strict=True, extra="forbid"):
    pass


class LegacyQueueTask(BaseModel):
    model_config = ConfigDict(strict=True, extra="ignore")
    task_id: str = Field(min_length=1)
    chat_id: _I64
    message_id: _I64
    chat_type: str
    plain: str
    html: str | None
    is_edit: bool
    update_id: _I64 | None
    message_date_ts: FiniteFloat | None
    length_limit: _PosI64
    state: Literal["pending", "translating"]
    attempts: _NonNegI64
    created_at: FiniteFloat
    updated_at: FiniteFloat
    next_attempt_at: FiniteFloat
    expires_at: FiniteFloat
    last_reason: str


class LegacyQueueDelivery(BaseModel):
    model_config = ConfigDict(strict=True, extra="ignore")
    chat_id: _I64
    message_id: _I64
    state: Literal["delivering", "delivery_unknown"]
    is_edit: bool
    update_id: _I64 | None
    message_date_ts: FiniteFloat | None
    recorded_at: FiniteFloat
    updated_at: FiniteFloat
    expires_at: FiniteFloat
    reason: str
    expected_chunks: _PosI64 | None
    source: str
    chat_type: str
    length_limit: _PosI64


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
