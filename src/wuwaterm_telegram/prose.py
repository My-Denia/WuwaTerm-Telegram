"""Clean up incoming text and decide which way it is translated."""

from __future__ import annotations

import re
import unicodedata


# Han, compatibility ideographs, and Hangul so Korean posts are still translated.
_CJK_RE = re.compile(
    "[\u3400-\u4dbf\u4e00-\u9fff\uac00-\ud7a3\uf900-\ufaff\U00020000-\U0002ebef]"
)
_LATIN_RE = re.compile("[A-Za-z]")

# Screenshot furniture around a post: game version tags, spoiler labels and quote
# bars. Bare words count only as a whole line or a line-leading label, so prose
# and hashtags such as "#spoilersafe" stay.
_VERSION = r"(?:ww|wuthering\s*waves)\s*\d+(?:\.\d+){1,2}"
_SPOILER = r"(?:spoilers|spoiler|spoliers|spolier|剧透)"
_WRAPPERS = (
    re.compile(
        rf"(?im)(?:[\[(（【]\s*{_VERSION}\s*[\])）】])|(?:^\s*{_VERSION}\s*$)"
    ),
    re.compile(
        rf"(?im)(?:[\[(（【]\s*{_SPOILER}\s*[:：-]?\s*[\])）】])"
        rf"|(?:#{_SPOILER}(?!\w|-(?=\S))[^\S\n]*(?:[:：]|-(?=\s|$))?[^\S\n]*)"
        rf"|(?:^\s*{_SPOILER}\s*[:：-]\s*)"
        rf"|(?:^[\s*_#-]*{_SPOILER}[\s*_#:：-]*$)"
    ),
    re.compile(r"(?m)^[^\S\n]*(?:[|｜│┃▌▍▏]+[^\S\n]*|>{1,}(?:[^\S\n]+|$))+"),
)
_CUT = "\0"
_CUT_RE = re.compile(rf"[^\S\n]*(?:{_CUT}[^\S\n]*)+")


def normalize_prose_text(text: str) -> str:
    """NFKC, one space between words, at most one blank line between paragraphs."""
    text = unicodedata.normalize("NFKC", text).replace("\r\n", "\n").replace("\r", "\n")
    text = "\n".join(re.sub(r"\s+", " ", line).strip() for line in text.splitlines())
    return re.sub(r"\n{3,}", "\n\n", text).strip()


def count_cjk(text: str) -> int:
    return len(_CJK_RE.findall(text))


def count_latin(text: str) -> int:
    return len(_LATIN_RE.findall(text))


def _mark(match: re.Match[str]) -> str:
    """Stand in for a marker, leaving the whitespace it matched in place."""
    return match[0].replace(match[0].strip(), _CUT)


def _close_cut(match: re.Match[str]) -> str:
    """Keep one of the written separators between two words, nothing at a line end."""
    spaces = match[0].replace(_CUT, "")
    inside = match.start() > 0 and match.end() < len(match.string)
    return spaces[-1] if inside and spaces else ""


def strip_telegram_wrapper_noise(value: str) -> str:
    """Remove wrapper markers and leave every other character as written."""
    for marker in _WRAPPERS:
        kept = []
        for line in value.splitlines(keepends=True):
            body = line.splitlines()[0]
            cut = marker.sub(_mark, body)
            if cut == body:
                kept.append(line)
                continue
            cleaned = _CUT_RE.sub(_close_cut, cut)
            # A line that held only markers goes, together with its line break.
            if cleaned.strip() or not body.strip():
                kept.append(cleaned + line[len(body) :])
        value = "".join(kept)
    return value


def source_to_chinese(text: str) -> bool:
    """Automatic direction: Chinese unless the text is mostly CJK."""
    cjk = count_cjk(text)
    return cjk == 0 or count_latin(text) > cjk * 4
