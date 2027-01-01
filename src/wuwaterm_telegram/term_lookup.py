"""Bounded Telegram layout for ``/kb`` term and knowledge lookup.

Pure functions over backend results. Every dynamic string (dictionary surface,
knowledge gloss, context excerpt, relation) is escaped before it reaches
Telegram HTML, and each section is capped so one reply stays well under the
4096-unit message limit. Nothing here calls a model or writes state.
"""

from __future__ import annotations

from html import escape
import re
from typing import Sequence

from .core_backend import (
    CoreInspectDossier,
    CoreInspectSense,
    CoreKnowledgeHit,
    CoreKnowledgeInspect,
    CoreKnowledgeResult,
    CoreLocalizedTerm,
    CoreTermMatch,
)
from .telegram_text import (
    TELEGRAM_TEXT_MESSAGE_LIMIT,
    telegram_text_units,
)

KB_USAGE_NOTICE = (
    "用法：/kb <词条或名称>（也可回复一条消息）\n"
    "Usage: /kb <term or name> (or reply to a message)"
)
KB_TOO_LONG_NOTICE = (
    "查询太长，请控制在 500 字以内。\n"
    "Query too long: 500 characters at most."
)
KB_LOOKUP_UNAVAILABLE_NOTICE = (
    "查证服务暂不可用，请稍后再试。\n"
    "Term lookup is unavailable right now, please retry."
)

_ELLIPSIS = "…"
_GLOSS_UNITS = 160
_EXCERPT_UNITS = 120
_SURFACE_UNITS = 80
_REASON_UNITS = 30
_MAX_OFFICIAL = 5
_MAX_CANDIDATES = 5
_MAX_KNOWLEDGE_HITS = 3
_MAX_CONTEXTS = 1
_MAX_RELATIONS = 2
_MAX_INSPECT_DOSSIERS = 2
_MAX_INSPECT_DOSSIER_RELATIONS = 2
_MAX_INSPECT_SENSES = 3
_MAX_INSPECT_PHRASES = 3
_MAX_INSPECT_RELATIONS = 4
MAX_INSPECT_CANDIDATES = 3
_SUMMARY_UNITS = 150
_EXAMPLE_UNITS = 140
# Room kept free below the hard Telegram limit for separator accounting.
_MESSAGE_MARGIN = 64

_KANA_RE = re.compile(r"[\u3040-\u30ff\u31f0-\u31ff]")
_HANGUL_RE = re.compile(r"[\uac00-\ud7af\u1100-\u11ff\u3130-\u318f]")
_CJK_RE = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff\uf900-\ufaff]")

_REASON_LABELS = {
    "exact": "精确匹配",
    "prefix": "前缀匹配",
    "contains": "包含匹配",
    "pinyin": "拼音匹配",
    "pinyin-prefix": "拼音前缀",
    "pinyin-abbrev": "拼音缩写",
    "pinyin-substring": "拼音包含",
    "fuzzy": "模糊匹配",
}


def detect_source_lang(query: str) -> str:
    """Best-effort language of a typed query: ko, ja, zh, else en.

    Core requires the language explicitly because script alone cannot decide
    it (a kanji name is also valid Chinese); this only picks the first guess,
    and the zh/en term lookup still runs for every query.
    """
    if _HANGUL_RE.search(query):
        return "ko"
    if _KANA_RE.search(query):
        return "ja"
    if _CJK_RE.search(query):
        return "zh"
    return "en"


def _clip(text: str, units: int) -> str:
    """Escape ``text`` and cut the raw text so the escaped form fits ``units``."""
    flat = " ".join(text.split())
    escaped = escape(flat, quote=False)
    if telegram_text_units(escaped) <= units:
        return escaped
    budget = units - 1  # the ellipsis is one unit
    out: list[str] = []
    used = 0
    for char in flat:
        piece = escape(char, quote=False)
        size = telegram_text_units(piece)
        if used + size > budget:
            break
        out.append(piece)
        used += size
    return "".join(out) + _ELLIPSIS


def _query_snippet(query: str) -> str:
    """The echoed query: one line, escaped, no HTML it could inject."""
    return _clip(query, 120)


def _localized_label(item: CoreLocalizedTerm) -> str:
    parts = ["中", "英"]
    if item.ja:
        parts.append("日")
    if item.ko:
        parts.append("韩")
    return "四语" if len(parts) == 4 else "/".join(parts)


def _official_lines(
    localized: Sequence[CoreLocalizedTerm], terms: Sequence[CoreTermMatch]
) -> list[str]:
    lines: list[str] = []
    seen: set[tuple[str, str]] = set()
    for item in localized:
        if item.match_kind != "exact" or not (item.zh or item.en):
            continue
        key = (item.zh, item.en)
        if key in seen:
            continue
        seen.add(key)
        surfaces = [f"中 {_clip(item.zh, _SURFACE_UNITS)}" if item.zh else ""]
        surfaces.append(f"英 {_clip(item.en, _SURFACE_UNITS)}" if item.en else "")
        if item.ja:
            surfaces.append(f"日 {_clip(item.ja, _SURFACE_UNITS)}")
        if item.ko:
            surfaces.append(f"韩 {_clip(item.ko, _SURFACE_UNITS)}")
        category = f" · 类别 <code>{_clip(item.category, 40)}</code>" if item.category else ""
        lines.append(
            f"• <b>{_clip(item.zh or item.en, _SURFACE_UNITS)}</b>"
            f" / {_clip(item.en or item.zh, _SURFACE_UNITS)}\n"
            f"  官方术语（{_localized_label(item)}）: "
            + " · ".join(part for part in surfaces if part)
            + category
        )
        if len(lines) >= _MAX_OFFICIAL:
            return lines
    for term in terms:
        if term.reason != "exact" or not (term.zh or term.en):
            continue
        key = (term.zh, term.en)
        if key in seen:
            continue
        seen.add(key)
        category = f" · 类别 <code>{_clip(term.category, 40)}</code>" if term.category else ""
        lines.append(
            f"• <b>{_clip(term.zh or term.en, _SURFACE_UNITS)}</b>"
            f" / {_clip(term.en or term.zh, _SURFACE_UNITS)}\n"
            f"  官方术语（中/英）: 中 {_clip(term.zh, _SURFACE_UNITS)}"
            f" · 英 {_clip(term.en, _SURFACE_UNITS)}"
            + category
        )
        if len(lines) >= _MAX_OFFICIAL:
            return lines
    return lines


def _candidate_lines(
    localized: Sequence[CoreLocalizedTerm],
    terms: Sequence[CoreTermMatch],
    official: set[tuple[str, str]],
) -> list[str]:
    lines: list[str] = []
    seen: set[tuple[str, str]] = set(official)
    for item in localized:
        if item.match_kind == "exact" or not (item.zh or item.en):
            continue
        key = (item.zh, item.en)
        if key in seen:
            continue
        seen.add(key)
        kind = _clip(
            _REASON_LABELS.get(item.match_kind, item.match_kind), _REASON_UNITS
        )
        category = f" · <code>{_clip(item.category, 40)}</code>" if item.category else ""
        lines.append(
            f"• {_clip(item.zh or item.en, _SURFACE_UNITS)}"
            f" / {_clip(item.en or item.zh, _SURFACE_UNITS)} · {kind}{category}"
        )
        if len(lines) >= _MAX_CANDIDATES:
            return lines
    for term in terms:
        if term.reason == "exact" or not (term.zh or term.en):
            continue
        key = (term.zh, term.en)
        if key in seen:
            continue
        seen.add(key)
        kind = _clip(_REASON_LABELS.get(term.reason, term.reason or "相近"), _REASON_UNITS)
        category = f" · <code>{_clip(term.category, 40)}</code>" if term.category else ""
        lines.append(
            f"• {_clip(term.zh or term.en, _SURFACE_UNITS)}"
            f" / {_clip(term.en or term.zh, _SURFACE_UNITS)} · {kind}{category}"
        )
        if len(lines) >= _MAX_CANDIDATES:
            return lines
    return lines


def _knowledge_lines(hit: CoreKnowledgeHit) -> list[str]:
    lines = [
        f"• <b>{_clip(hit.zh or hit.en, _SURFACE_UNITS)}</b>"
        f" / {_clip(hit.en or hit.zh, _SURFACE_UNITS)}"
        f" · <code>{_clip(hit.entity_type, 30)}</code>"
        f" · 可信度 {_clip(hit.trust_tier, 20)}"
    ]
    if hit.context_gloss.strip():
        lines.append(f"  说明: {_clip(hit.context_gloss, _GLOSS_UNITS)}")
    if hit.source_file.strip():
        lines.append(f"  出处: <code>{_clip(hit.source_file, 80)}</code>")
    for context in hit.contexts[:_MAX_CONTEXTS]:
        zh = _clip(context.zh, _EXCERPT_UNITS)
        en = _clip(context.en, _EXCERPT_UNITS)
        pair = f"{zh} / {en}" if zh and en and en != zh else (zh or en)
        if pair:
            suffix = "（截断）" if context.truncated else ""
            lines.append(f"  背景: {pair}{suffix}")
    for relation in hit.relations[:_MAX_RELATIONS]:
        arrow = "→" if relation.direction == "outgoing" else "←"
        lines.append(
            f"  关联: <code>{_clip(relation.relation_type, 30)}</code>"
            f" {arrow} {_clip(relation.zh or relation.en, _SURFACE_UNITS)}"
            f" / {_clip(relation.en or relation.zh, _SURFACE_UNITS)}"
        )
    return lines


def format_kb_reply(
    query: str,
    *,
    localized: Sequence[CoreLocalizedTerm] = (),
    terms: Sequence[CoreTermMatch] = (),
    knowledge: CoreKnowledgeResult | None = None,
    terms_checked: bool = True,
    terms_failed: bool = False,
) -> tuple[str, str]:
    """Build one bounded ``/kb`` answer as (HTML text, parse mode).

    ``knowledge=None`` means the knowledge query itself failed (Core
    unreachable); ``knowledge.available=False`` means this Core has no
    knowledge capability. Neither is ever rendered as "未收录", and neither is
    a failed term lookup (``terms_failed``) or a query too long for the term
    endpoint (``terms_checked=False``). The assembled reply is truncated by a
    UTF-16 budget, so the capped input can never overflow one Telegram message.
    """
    official = _official_lines(localized, terms)
    official_pairs = {
        (item.zh, item.en)
        for item in localized
        if item.match_kind == "exact"
    } | {(item.zh, item.en) for item in terms if item.reason == "exact"}
    candidates = _candidate_lines(localized, terms, official_pairs)
    knowledge_hits = list(knowledge.hits[:_MAX_KNOWLEDGE_HITS]) if knowledge else []

    header = f"wuwaterm /kb\n查询 Query: <b>{_query_snippet(query)}</b>"

    # The knowledge status line is always the last block, so its size is
    # reserved before any section is placed.
    if knowledge is None:
        tail = "知识库查询失败，请稍后再试。\nKnowledge lookup failed; try again."
    elif not knowledge.available:
        tail = (
            "知识库当前不可用，以上仅为词典结果。\n"
            "Knowledge base unavailable on this Core; dictionary results only."
        )
    elif not knowledge_hits and (official or candidates):
        tail = "知识库已查询，无相关条目。\nKnowledge base checked: no related entry."
    else:
        tail = ""

    sections: list[tuple[str, list[str]]] = []
    if official:
        sections.append(("<b>官方收录 Official terms</b>", official))
    if candidates:
        sections.append(("<b>检索候选 Candidates</b>", candidates))
    if knowledge_hits:
        sections.append(
            (
                "<b>相关知识 Knowledge</b>",
                [line for hit in knowledge_hits for line in _knowledge_lines(hit)],
            )
        )
    if not official and not candidates and not knowledge_hits:
        sections.extend(_empty_sections(query, knowledge, terms_checked, terms_failed))

    return _assemble(header, sections, tail), "HTML"


def _empty_sections(
    query: str,
    knowledge: CoreKnowledgeResult | None,
    terms_checked: bool,
    terms_failed: bool,
) -> list[tuple[str, list[str]]]:
    """State exactly what was checked when nothing matched.

    A lookup that did not run (or failed) is never reported as "not found".
    """
    snippet = _query_snippet(query)
    if not terms_checked:
        if knowledge is None or not knowledge.available:
            # The knowledge status line says it; claiming a result here would
            # contradict it.
            return []
        return [
            (
                "<b>知识库未找到 Not found in knowledge base</b>",
                [
                    "查询超过 200 字，未查词典。",
                    "Over 200 characters, so the dictionary was not queried.",
                ],
            )
        ]
    if terms_failed:
        return [
            (
                "<b>查询失败 Lookup failed</b>",
                [
                    "词典查询失败，请稍后再试（这不代表该词条不存在）。",
                    "Dictionary lookup failed; this does not mean the term is absent.",
                ],
            )
        ]
    if knowledge is None or not knowledge.available:
        # Dictionary-only claim: the knowledge base was never checked, so
        # "not found" may only speak about the dictionary.
        return [
            (
                "<b>词典查询 Dictionary</b>",
                [
                    f"词典中没有找到「{snippet}」。",
                    "No dictionary entry matched this query.",
                ],
            )
        ]
    return [
        (
            "<b>未收录 Not found</b>",
            [
                f"词典与知识库都没有找到「{snippet}」。",
                "No dictionary or knowledge entry matched this query.",
            ],
        )
    ]


_INSPECT_TITLES = {
    "official_confirmed": "官方收录 Official",
    "retrieval_candidate": "检索候选 Retrieval candidate",
    "unrecorded_model": "未收录 Not recorded",
}
_INSPECT_UNAVAILABLE_TITLE = "知识库暂不可用 Knowledge base unavailable"


def _inspect_title(inspect: CoreKnowledgeInspect) -> str:
    """The four-state heading; an unavailable base is never "not recorded"."""
    title = _INSPECT_TITLES.get(inspect.provenance or "")
    if title is not None:
        return title
    if inspect.knowledge_status == "unavailable":
        return _INSPECT_UNAVAILABLE_TITLE
    if inspect.provenance:
        # A client-overlaid state this adapter does not produce (for example
        # ``user_confirmed``): never claim it is unrecorded.
        return "知识库 Knowledge"
    return _INSPECT_TITLES["unrecorded_model"]


def _inspect_dossier_lines(dossier: CoreInspectDossier) -> list[str]:
    head = f"• <b>{_clip(dossier.zh or dossier.en, _SURFACE_UNITS)}</b>"
    other = _clip(dossier.en or dossier.zh, _SURFACE_UNITS)
    if other:
        head += f" / {other}"
    if dossier.entity_type:
        head += f" · <code>{_clip(dossier.entity_type, 30)}</code>"
    if dossier.field_role:
        head += f" · <code>{_clip(dossier.field_role, 30)}</code>"
    lines = [head]
    if dossier.summary.strip():
        lines.append(f"  摘要: {_clip(dossier.summary, _SUMMARY_UNITS)}")
    for relation in dossier.relations[:_MAX_INSPECT_DOSSIER_RELATIONS]:
        label = relation.label_zh or relation.label_en or relation.target
        if (
            relation.label_zh
            and relation.label_en
            and relation.label_en != relation.label_zh
        ):
            label = f"{relation.label_zh} / {relation.label_en}"
        lines.append(
            f"  关联: <code>{_clip(relation.relation_type, 30)}</code>"
            f" → {_clip(label, _SURFACE_UNITS)}"
        )
    return lines


def _inspect_sense_line(sense: CoreInspectSense) -> str:
    notes: list[str] = []
    if sense.is_multi_translation:
        notes.append("多译")
    if sense.is_multi_role:
        notes.append("多角色")
    suffix = f" · {'/'.join(notes)}" if notes else ""
    count = f" · ×{sense.occurrence_count}" if sense.occurrence_count else ""
    return (
        f"• {_clip(sense.surface, _SURFACE_UNITS)} →"
        f" {_clip(sense.en_norm, _SURFACE_UNITS)}"
        f" · <code>{_clip(sense.field_role, 30)}</code>{count}{suffix}"
    )


def _inspect_candidate_lines(
    candidates: Sequence[CoreLocalizedTerm | CoreTermMatch],
) -> list[str]:
    """Render up to ``MAX_INSPECT_CANDIDATES`` fallback matches as non-official."""
    lines: list[str] = []
    seen: set[tuple[str, str]] = set()
    for item in candidates:
        if not (item.zh or item.en):
            continue
        key = (item.zh, item.en)
        if key in seen:
            continue
        seen.add(key)
        raw_kind = (
            item.match_kind if isinstance(item, CoreLocalizedTerm) else item.reason
        )
        kind = _clip(
            _REASON_LABELS.get(raw_kind, raw_kind or "相近"), _REASON_UNITS
        )
        localized_parts: list[str] = []
        if isinstance(item, CoreLocalizedTerm):
            if item.ja:
                localized_parts.append(f"日 {_clip(item.ja, _SURFACE_UNITS)}")
            if item.ko:
                localized_parts.append(f"韩 {_clip(item.ko, _SURFACE_UNITS)}")
        extra = " · " + " · ".join(localized_parts) if localized_parts else ""
        category = (
            f" · <code>{_clip(item.category, 40)}</code>" if item.category else ""
        )
        lines.append(
            f"• {_clip(item.zh or item.en, _SURFACE_UNITS)}"
            f" / {_clip(item.en or item.zh, _SURFACE_UNITS)}{extra} · {kind}{category}"
        )
        if len(lines) >= MAX_INSPECT_CANDIDATES:
            break
    return lines


def format_inspect_reply(
    query: str,
    inspect: CoreKnowledgeInspect,
    *,
    candidates: Sequence[CoreLocalizedTerm | CoreTermMatch] = (),
) -> tuple[str, str]:
    """Build one bounded ``/kb`` answer from a ``knowledge-inspect-v1`` result.

    The four-state heading is always shown. ``knowledge_status``
    ``unavailable`` is stated as such and never as "not recorded", and a
    ``corpus_free`` base says it has no bilingual examples instead of
    implying the term is absent. Optional fallback ``candidates`` are always
    shown under a "可能是 Candidates" heading and never as official
    confirmation. The assembled reply reuses the same UTF-16 budget and
    escaping as the dictionary reply.
    """
    header = (
        f"wuwaterm /kb\n查询 Query: <b>{_query_snippet(query)}</b>"
        f"\n\n<b>{_inspect_title(inspect)}</b>"
    )
    sections: list[tuple[str, list[str]]] = []
    if inspect.official is not None:
        official_lines = _official_lines((inspect.official,), ())
        if official_lines:
            sections.append(("<b>官方术语 Official terms</b>", official_lines))
    if inspect.dossiers:
        sections.append(
            (
                "<b>档案 Dossiers</b>",
                [
                    line
                    for dossier in inspect.dossiers[:_MAX_INSPECT_DOSSIERS]
                    for line in _inspect_dossier_lines(dossier)
                ],
            )
        )
    if inspect.senses:
        sections.append(
            (
                "<b>多义项 Senses</b>",
                [
                    _inspect_sense_line(sense)
                    for sense in inspect.senses[:_MAX_INSPECT_SENSES]
                ],
            )
        )
    if inspect.phrases:
        sections.append(
            (
                "<b>固定短语 Phrases</b>",
                [
                    f"• {_clip(phrase.phrase_zh, _SURFACE_UNITS)}"
                    f" ⇄ {_clip(phrase.phrase_en, _SURFACE_UNITS)}"
                    + (f" · 支持 {phrase.support}" if phrase.support else "")
                    for phrase in inspect.phrases[:_MAX_INSPECT_PHRASES]
                ],
            )
        )
    if inspect.relations:
        sections.append(
            (
                "<b>关系 Relations</b>",
                [
                    f"• <code>{_clip(relation.relation_type, 30)}</code>"
                    f" {'→' if relation.direction == 'outgoing' else '←'}"
                    f" {_clip(relation.related_zh or relation.related_en, _SURFACE_UNITS)}"
                    f" / {_clip(relation.related_en or relation.related_zh, _SURFACE_UNITS)}"
                    for relation in inspect.relations[:_MAX_INSPECT_RELATIONS]
                ],
            )
        )
    if inspect.examples:
        sections.append(
            (
                "<b>双语例句 Examples</b>",
                [
                    f"• {_clip(example.zh, _EXAMPLE_UNITS)}"
                    f"\n  {_clip(example.en, _EXAMPLE_UNITS)}"
                    for example in inspect.examples
                ],
            )
        )
    if candidates:
        candidate_lines = _inspect_candidate_lines(candidates)
        if candidate_lines:
            sections.append(("<b>可能是 Candidates</b>", candidate_lines))

    tail_lines: list[str] = []
    if inspect.knowledge_status == "unavailable":
        if inspect.official is not None:
            tail_lines.extend(
                [
                    "知识库不可用，以上仅为词典结果。",
                    "Knowledge base unavailable; dictionary results only.",
                ]
            )
        else:
            tail_lines.extend(
                [
                    "知识库不可用（未启用、缺失或版本不匹配）。",
                    "Knowledge base unavailable (not enabled, missing or mismatched).",
                ]
            )
    elif inspect.knowledge_status == "corpus_free" and not inspect.examples_available:
        tail_lines.extend(
            [
                "知识库已加载，但没有可用的双语例句。",
                "Knowledge base loaded, but no bilingual examples are available.",
            ]
        )
    if inspect.truncated:
        tail_lines.extend(
            [
                "内容较多，已省略部分条目。",
                "Some entries were omitted to fit one message.",
            ]
        )
    return _assemble(header, sections, "\n".join(tail_lines)), "HTML"


def _assemble(
    header: str, sections: list[tuple[str, list[str]]], tail: str
) -> str:
    """Join header, sections and tail under the Telegram UTF-16 limit.

    Lines are added while the running reply plus the reserved tail fits;
    an overflowing line ends its section and all later sections are skipped.
    """
    parts = [header]
    used = telegram_text_units(header)
    budget = TELEGRAM_TEXT_MESSAGE_LIMIT - _MESSAGE_MARGIN - telegram_text_units(tail)
    for title, lines in sections:
        kept: list[str] = []
        for line in lines:
            block = title + "\n" + "\n".join(kept + [line])
            cost = telegram_text_units(block) + 2  # "\n\n" separator
            if used + cost > budget:
                break
            kept.append(line)
        if not kept:
            break
        parts.append(title + "\n" + "\n".join(kept))
        used += telegram_text_units(parts[-1]) + 2
    if tail:
        parts.append(tail)
    return "\n\n".join(parts)
