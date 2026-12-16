"""Read what a user typed after `/tr` or `/sentence`. Pure text handling.

`context.args` is Telegram's whitespace tokenization of the same message, so
joining it back collapses paragraph breaks, tabs and repeated spaces. The raw
tail is kept instead, and only the leading direction flags are parsed from it.
"""

from __future__ import annotations

from dataclasses import dataclass

DIRECTION_VALUES = {"en": False, "zh": True}


@dataclass(frozen=True)
class TranslationInput:
    text: str
    forced_to_chinese: bool | None = None
    direction_error: bool = False
    # Code-point offset of text's first character in the command body.
    text_start: int = 0


def command_body(message_text: str | None) -> tuple[str, int]:
    """The text after the command token, exactly as sent, and its offset.

    Telegram's command handlers drop the first whitespace-delimited token; the
    rest is kept verbatim so paragraph breaks and repeated spaces survive.
    """
    text = message_text or ""
    index = _skip_space(text, 0)
    token_end = index
    while token_end < len(text) and not text[token_end].isspace():
        token_end += 1
    start = _skip_space(text, token_end)
    return text[start:], start


def parse_translation_body(body: str) -> TranslationInput:
    """Parse LEADING direction flags; the rest is literal text.

    The text is returned exactly as written apart from its outer whitespace,
    and `text_start` points at its first character in `body`.
    """
    forced_to_chinese: bool | None = None
    position = 0
    length = len(body)
    while True:
        flag_start = _skip_space(body, position)
        flag_end = _direction_flag_end(body, flag_start)
        if flag_end is None:
            break
        if forced_to_chinese is not None:
            return TranslationInput(text="", direction_error=True)
        value_start = _skip_space(body, flag_end)
        value_end = value_start
        while value_end < length and not body[value_end].isspace():
            value_end += 1
        value = body[value_start:value_end].lower()
        if value not in DIRECTION_VALUES:
            return TranslationInput(text="", direction_error=True)
        forced_to_chinese = DIRECTION_VALUES[value]
        position = value_end
    start = _skip_space(body, position)
    return TranslationInput(
        text=body[start:].strip(),
        forced_to_chinese=forced_to_chinese,
        text_start=start,
    )


def _skip_space(text: str, index: int) -> int:
    while index < len(text) and text[index].isspace():
        index += 1
    return index


def _direction_flag_end(text: str, start: int) -> int | None:
    for flag in ("--to", "-to"):
        end = start + len(flag)
        if text.startswith(flag, start) and (end == len(text) or text[end].isspace()):
            return end
    return None
