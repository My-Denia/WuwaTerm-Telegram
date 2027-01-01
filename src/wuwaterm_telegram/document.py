"""In-memory receipts for one Core document. Telegram markup stays local."""

from __future__ import annotations

from bisect import bisect_left
from itertools import accumulate
from typing import Any

from .outcome import KIND_LLM, LLM_INPUT_CHAR_LIMIT, TranslationOutcome
from .telegram_html import (
    ProtectedText,
    TelegramHTMLIntegrityError,
    protect_telegram_html,
    restore_telegram_html,
    telegram_html_has_tags,
    validate_telegram_html,
)


class Document:
    def __init__(self, plain: str, html: str | None, to_chinese: bool | None):
        self.markup = protect_telegram_html(html) if html and telegram_html_has_tags(html) else None
        self.source = "".join(self.markup.visible_segments) if self.markup else plain
        self.direction = None if to_chinese is None else ("zh" if to_chinese else "en")
        self.segments: list[dict[str, Any]] = []
        self.limit = max(2, (len(self.source) + 1799) // 1800 + 1)
        self.used = 0

    @property
    def required_calls(self) -> int:
        return (
            self.limit if self.markup or len(self.source) > LLM_INPUT_CHAR_LIMIT else 1
        )

    def request(self, dictionary: bool) -> dict[str, Any]:
        done: list[dict[str, Any]] = []
        body: dict[str, Any] = dict(
            source=self.source,
            to=self.direction,
            max_model_calls=self.limit,
            done=done,
            include_prompt_references=True,
        )
        if self.markup:
            offsets = accumulate(map(len, self.markup.visible_segments))
            body["structures"] = [
                dict(at=at, hint="") for at, _ in zip(offsets, self.markup.structures)
            ]
            body["fallback_to_plain"] = True
        elif dictionary:
            body["fallback"] = "dictionary"
        for s in self.segments:
            refs = [
                dict(
                    kind=r["kind"],
                    source=r.get("source")
                    or r["en" if self.direction == "zh" else "zh"],
                    target=r[self.direction],
                )
                for r in (s.get("prompt_references") or {}).get("items", [])
            ]
            done.append(
                dict(
                    start=s["start"],
                    end=s["end"],
                    origin="machine",
                    target=s["text"],
                    refs=refs,
                )
            )
        return body

    def append(self, frame: dict, announced: dict) -> None:
        """A retry may extend the checked prefix, never replace a previous unit."""
        bounds = ("start", "core_start", "core_end", "end")
        if any(type(frame[k]) is not int or frame[k] != announced[k] for k in bounds):
            raise ValueError("unexpected unit")
        a, lo, hi, b = (frame[k] for k in bounds)
        cursor = self.segments[-1]["end"] if self.segments else 0
        if not (cursor == a <= lo <= hi <= b <= len(self.source) and a < b):
            raise ValueError("unexpected range")
        if self.source[a:lo].strip() or self.source[hi:b].strip():
            raise ValueError("untranslated source outside unit")
        if not isinstance(frame["text"], str) or (not frame["text"].strip() and self.source[lo:hi].strip()):
            raise ValueError("empty translation")
        self.segments.append(frame)

    def finish(self) -> TranslationOutcome:
        if self.source and (not self.segments or self.segments[-1]["end"] != len(self.source)):
            raise ValueError("missing tail")
        text = "".join(
            self.source[s["start"] : s["core_start"]] + s["text"] + self.source[s["core_end"] : s["end"]]
            for s in self.segments
        )
        formatted = False
        if self.markup:
            try:
                text = self._restore(text)
                formatted = True
            except (TelegramHTMLIntegrityError, IndexError, TypeError, KeyError):
                # The checked plain text still belongs to this post.
                pass
        only = self.segments[0] if len(self.segments) == 1 else None
        return TranslationOutcome(
            only["kind"] if only else KIND_LLM,
            text,
            to_chinese=self.direction == "zh",
            markup_used=formatted,
            dictionary_miss=bool(only and only["dictionary_miss"]),
        )

    def _restore(self, checked: str) -> str:
        # Replace backwards so a length change cannot shift a later source
        # offset. Empty strings and unaddressed structure groups stay local.
        assert self.markup is not None
        visible = list(self.markup.visible_segments)
        structures = list(self.markup.structures)
        offsets = list(accumulate(map(len, visible), initial=0))
        for segment in reversed(self.segments):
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
            if not validate_telegram_html("".join(structures[:left])):
                raise TelegramHTMLIntegrityError("format crosses plain fallback")
            if not validate_telegram_html("".join(structures[left:right])):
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
        if not structures or "".join(visible).strip() != checked.strip():
            raise TelegramHTMLIntegrityError("plain fallback")
        return restore_telegram_html(
            visible, ProtectedText(tuple(visible), tuple(structures))
        )
