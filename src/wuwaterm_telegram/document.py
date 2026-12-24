"""In-memory receipts for one Core document. Telegram markup stays local."""

from __future__ import annotations

from bisect import bisect_left
from html import escape
from itertools import accumulate
from typing import Any

from wuwaterm.application import (
    KIND_LLM,
    LLM_INPUT_CHAR_LIMIT,
    ProtectedText,
    TranslationOutcome,
)

from .telegram_html import (
    TelegramHTMLIntegrityError,
    protect_telegram_html,
    restore_telegram_html,
    contains_link,
    telegram_html_has_tags,
    validate_telegram_html,
)


class Document:
    def __init__(self, plain: str, html: str | None, to_chinese: bool | None):
        if telegram_html_has_tags(html):
            self.markup = protect_telegram_html(html)
        elif contains_link(plain):
            self.markup = protect_telegram_html(escape(plain, quote=False))
        else:
            self.markup = None
        self.source = "".join(self.markup.visible_segments) if self.markup else plain
        self.direction = None if to_chinese is None else ("zh" if to_chinese else "en")
        self.segments: dict[int, dict[str, Any]] = {}
        self.limit = max(2, (len(self.source) + 1799) // 1800 + 1)
        self.used = 0

    @property
    def required_calls(self) -> int:
        return (
            self.limit if self.markup or len(self.source) > LLM_INPUT_CHAR_LIMIT else 1
        )

    def request(self, dictionary: bool) -> dict:
        body = dict(
            source=self.source,
            to=self.direction,
            max_model_calls=self.limit,
            done=[],
            include_prompt_references=True,
        )
        if self.markup:
            offsets = accumulate(map(len, self.markup.visible_segments))
            body["structures"] = [
                dict(at=at, hint=item.visible_context[:32])
                for at, item in zip(offsets, self.markup.structures)
            ]
            body["fallback_to_plain"] = True
        elif dictionary:
            body["fallback"] = "dictionary"
        for start, s in sorted(self.segments.items()):
            refs = [
                dict(
                    kind=r["kind"],
                    source=r.get("source")
                    or r["en" if self.direction == "zh" else "zh"],
                    target=r[self.direction],
                )
                for r in (s.get("prompt_references") or {}).get("items", [])
            ]
            body["done"].append(
                dict(
                    start=start,
                    end=s["end"],
                    origin="machine",
                    target=s["text"],
                    refs=refs,
                )
            )
        return body

    def finish(self) -> TranslationOutcome:
        ordered = [self.segments[i] for i in sorted(self.segments)]
        cursor = 0
        plain = []
        for s in ordered:
            if not cursor == s["start"] <= s["core_start"] <= s["core_end"] <= s["end"]:
                raise ValueError("incomplete document")
            plain.extend(
                (
                    self.source[cursor : s["core_start"]],
                    s["text"],
                    self.source[s["core_end"] : s["end"]],
                )
            )
            cursor = s["end"]
        if cursor != len(self.source):
            raise ValueError("missing tail")
        text = "".join(plain)
        formatted = False
        if self.markup:
            try:
                text = self._restore(ordered)
                formatted = True
            except TelegramHTMLIntegrityError:
                pass
        return TranslationOutcome(
            ordered[0]["kind"] if len(ordered) == 1 else KIND_LLM,
            text,
            to_chinese=self.direction == "zh",
            markup_used=formatted,
            dictionary_miss=len(ordered) == 1 and ordered[0]["dictionary_miss"],
        )

    def _restore(self, ordered: list[dict]) -> str:
        # Replace backwards so a length change cannot shift a later source
        # offset. Empty strings and unaddressed structure groups stay local.
        visible = list(self.markup.visible_segments)
        structures = list(self.markup.structures)
        offsets = list(accumulate(map(len, visible), initial=0))
        for segment in reversed(ordered):
            parts = segment.get("parts")
            if parts:
                for p in reversed(parts):
                    i, lo, hi = p["index"], p["lo"], p["hi"]
                    visible[i] = visible[i][:lo] + p["text"] + visible[i][hi:]
                continue

            # A plain retry has no mapping inside this unit. Keep other
            # units' formatting only if no open tag crosses either cut.
            start, end = segment["start"], segment["end"]
            left = bisect_left(offsets, start, lo=1, hi=len(offsets) - 1) - 1
            right = (
                len(structures)
                if end == len(self.source)
                else bisect_left(offsets, end, lo=1, hi=len(offsets) - 1) - 1
            )
            if not validate_telegram_html(
                "".join(t.original for t in structures[:left])
            ):
                raise TelegramHTMLIntegrityError("format crosses plain fallback")
            if not validate_telegram_html(
                "".join(t.original for t in structures[left:right])
            ):
                raise TelegramHTMLIntegrityError("unbalanced plain fallback")
            plain = (
                self.source[start : segment["core_start"]]
                + segment["text"]
                + self.source[segment["core_end"] : end]
            )
            visible[left : right + 1] = [
                visible[left][: start - offsets[left]]
                + plain
                + visible[right][end - offsets[right] :]
            ]
            del structures[left:right]
        if not structures:
            raise TelegramHTMLIntegrityError("plain fallback")
        return restore_telegram_html(
            visible, ProtectedText(tuple(visible), tuple(structures))
        )
