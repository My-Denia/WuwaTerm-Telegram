"""Shared fakes for the bot and channel suites.

``placeholder_for`` and ``html_with_segments`` were copied verbatim into
``test_bot.py`` and ``test_channel.py``; both suites now import them here.
Pytest puts ``tests/`` on ``sys.path`` (the same mechanism ``review_fakes``
relies on), so this imports under the isolated runner too.
"""

from __future__ import annotations

import re


def placeholder_for(locks, official, references=(), *, to_chinese=True):
    """What the model would emit for one official term.

    A hard lock stays a placeholder the server restores; a contextual
    reference is written as the official term in the target language.
    """
    for placeholder, _source, en in locks:
        if en == official:
            return placeholder
    for ref in references:
        if ref.en == official:
            return ref.zh if to_chinese else ref.en
    raise AssertionError(f"missing official term {official}")


def html_with_segments(locked_text: str, *segments: str) -> str:
    placeholders = re.findall(r"__WUWA_HTML_[0-9a-f]{16}_[0-9]{4}__", locked_text)
    assert len(segments) == len(placeholders) + 1
    parts: list[str] = []
    for segment, placeholder in zip(segments, placeholders, strict=False):
        parts.extend((segment, placeholder))
    parts.append(segments[-1])
    return "".join(parts)
