"""Pure layout tests for the /kb term and knowledge reply."""

from __future__ import annotations

import pytest

from wuwaterm_telegram.core_backend import (
    CoreKnowledgeContext,
    CoreKnowledgeHit,
    CoreKnowledgeRelation,
    CoreKnowledgeResult,
    CoreLocalizedTerm,
    CoreTermMatch,
)
from wuwaterm_telegram.telegram_html import validate_telegram_html
from wuwaterm_telegram.telegram_text import (
    TELEGRAM_TEXT_MESSAGE_LIMIT,
    telegram_text_units,
)
from wuwaterm_telegram.term_lookup import detect_source_lang, format_kb_reply


def test_detect_source_lang_is_a_first_guess_not_a_claim():
    assert detect_source_lang("声骸") == "zh"
    assert detect_source_lang("Echo") == "en"
    assert detect_source_lang("音骸だ") == "ja"
    assert detect_source_lang("성해") == "ko"
    # Kana wins over kanji: a Japanese name is not read as Chinese.
    assert detect_source_lang("今汐の声骸") == "ja"
    # Hangul wins over anything else it could contain.
    assert detect_source_lang("성해 Echo") == "ko"
    # A kanji-only Japanese surface is indistinguishable from Chinese: this is
    # exactly why Core requires the caller to state the language.
    assert detect_source_lang("音骸") == "zh"


def test_official_four_language_entry_lists_every_surface_and_category():
    text, mode = format_kb_reply(
        "声骸",
        localized=(
            CoreLocalizedTerm(
                zh="声骸", en="Echo", ja="音骸", ko="성해", category="term"
            ),
        ),
        knowledge=CoreKnowledgeResult(available=True),
    )

    assert mode == "HTML"
    assert "官方收录" in text
    assert "四语" in text
    assert "日 音骸" in text and "韩 성해" in text
    assert "类别 <code>term</code>" in text
    assert "未收录" not in text


def test_official_bilingual_entry_comes_from_terms_when_localized_is_absent():
    text, _ = format_kb_reply(
        "Echo",
        terms=(CoreTermMatch(zh="声骸", en="Echo", reason="exact", category="term"),),
        knowledge=CoreKnowledgeResult(available=False),
    )

    assert "官方收录" in text
    assert "中/英" in text
    assert "知识库当前不可用" in text
    assert "未收录" not in text


def test_candidates_carry_their_match_reason_and_never_repeat_official_pairs():
    text, _ = format_kb_reply(
        "Echo",
        terms=(
            CoreTermMatch(zh="声骸", en="Echo", reason="exact"),
            CoreTermMatch(zh="残响", en="Echoing", reason="fuzzy"),
        ),
        knowledge=CoreKnowledgeResult(available=True),
    )

    candidates = text.split("检索候选", 1)[1]
    assert "残响" in candidates and "模糊匹配" in candidates
    assert "声骸" not in candidates  # already listed as official


def test_knowledge_hit_shows_gloss_source_context_and_relation():
    knowledge = CoreKnowledgeResult(
        available=True,
        hits=(
            CoreKnowledgeHit(
                zh="今汐",
                en="Jinhsi",
                entity_type="resonator",
                trust_tier="official",
                context_gloss="Spectro resonator from Jinzhou.",
                source_file="data/resonators.json",
                contexts=(
                    CoreKnowledgeContext(
                        kind="lore", zh="今州的令尹", en="Magistrate of Jinzhou"
                    ),
                ),
                relations=(
                    CoreKnowledgeRelation(
                        relation_type="member_of",
                        direction="outgoing",
                        zh="瑝珑",
                        en="Huanglong",
                    ),
                ),
            ),
        ),
    )

    text, _ = format_kb_reply("今汐", knowledge=knowledge)

    assert "相关知识" in text
    assert "今州的令尹 / Magistrate of Jinzhou" in text
    assert "<code>data/resonators.json</code>" in text
    assert "<code>member_of</code> → 瑝珑 / Huanglong" in text


def test_unavailable_knowledge_is_never_rendered_as_not_found():
    text, _ = format_kb_reply(
        "Echo",
        terms=(CoreTermMatch(zh="声骸", en="Echo", reason="exact"),),
        knowledge=CoreKnowledgeResult(available=False),
    )
    assert "未收录" not in text

    text, _ = format_kb_reply(
        "Echo",
        terms=(CoreTermMatch(zh="声骸", en="Echo", reason="exact"),),
        knowledge=None,  # the query itself failed
    )
    assert "未收录" not in text
    assert "知识库查询失败" in text


def test_failed_term_lookup_is_not_reported_as_not_found():
    text, _ = format_kb_reply(
        "Echo",
        knowledge=CoreKnowledgeResult(available=True),
        terms_failed=True,
    )
    assert "未收录" not in text
    assert "查询失败" in text


def test_over_long_query_says_the_dictionary_was_not_queried():
    text, _ = format_kb_reply(
        "x" * 201,
        knowledge=CoreKnowledgeResult(available=True),
        terms_checked=False,
    )
    assert "未查词典" in text
    assert "知识库未找到" in text
    assert "未收录" not in text  # the dictionary was never asked


@pytest.mark.parametrize(
    "terms_checked, knowledge, expected, forbidden",
    [
        # Dictionary checked fine, knowledge failed: claim only the dictionary.
        (
            True,
            None,
            ("词典中没有找到", "知识库查询失败"),
            ("未收录", "词典与知识库都没有找到", "知识库也没有相关条目"),
        ),
        # Dictionary checked fine, knowledge unavailable: same claim.
        (
            True,
            CoreKnowledgeResult(available=False),
            ("词典中没有找到", "知识库当前不可用"),
            ("未收录", "词典与知识库都没有找到", "知识库也没有相关条目"),
        ),
        # Dictionary skipped (>200 chars), knowledge failed: no "not found".
        (
            False,
            None,
            ("知识库查询失败",),
            ("未收录", "知识库也没有相关条目", "词典与知识库都没有找到"),
        ),
        # Dictionary skipped, knowledge unavailable: no "not found" either.
        (
            False,
            CoreKnowledgeResult(available=False),
            ("知识库当前不可用",),
            ("未收录", "知识库也没有相关条目", "词典与知识库都没有找到"),
        ),
    ],
)
def test_empty_result_states_exactly_what_was_checked(
    terms_checked, knowledge, expected, forbidden
):
    text, _ = format_kb_reply(
        "qqqqzzzz",
        knowledge=knowledge,
        terms_checked=terms_checked,
    )
    for fragment in expected:
        assert fragment in text
    for fragment in forbidden:
        assert fragment not in text


def test_full_sections_are_escaped_and_budgeted_under_one_message():
    long_text = "很长的一行" * 200
    text, _ = format_kb_reply(
        "<b>Echo</b>",
        localized=tuple(
            CoreLocalizedTerm(
                zh=f"官方<{i}> & 声骸",
                en=f"Official <{i}> & Echo",
                ja="音骸",
                ko="성해",
                category="<b>term</b>",
            )
            for i in range(5)
        )
        + tuple(
            CoreLocalizedTerm(
                zh=f"候选<{i}> & 残响",
                en=f"Candidate <{i}> & Echoing",
                category="term",
                match_kind="<bad>&x",
            )
            for i in range(5)
        ),
        terms=tuple(
            CoreTermMatch(
                zh=f"近似<{i}> & 词", en=f"Near <{i}> & Word", reason="<bad>&y"
            )
            for i in range(5)
        ),
        knowledge=CoreKnowledgeResult(
            available=True,
            hits=tuple(
                CoreKnowledgeHit(
                    zh=f"实体<{i}> & 名",
                    en=f"Entity <{i}> & Name",
                    entity_type="<type>&x",
                    trust_tier="official",
                    context_gloss=long_text,
                    source_file="f.json",
                    contexts=(
                        CoreKnowledgeContext(
                            kind="lore", zh=long_text, en=long_text, truncated=True
                        ),
                    ),
                    relations=(
                        CoreKnowledgeRelation(
                            relation_type="r",
                            direction="incoming",
                            zh=long_text,
                            en=long_text,
                        ),
                    ),
                )
                for i in range(5)
            ),
        ),
    )

    assert "<script>" not in text
    assert "&amp;" in text
    assert "<type>" not in text and "&lt;type&gt;&amp;x" in text
    assert "<bad>" not in text and "&lt;bad&gt;&amp;x" in text
    assert "<b>term</b>" not in text and "&lt;b&gt;term&lt;/b&gt;" in text
    assert "<b>Echo</b>" not in text  # even the query is escaped
    assert validate_telegram_html(text)
    assert telegram_text_units(text) <= TELEGRAM_TEXT_MESSAGE_LIMIT
    # All three sections were present before the budget cut anything.
    assert "官方收录" in text and "检索候选" in text and "相关知识" in text


def test_assembly_drops_overflowing_lines_and_keeps_the_status_line():
    from wuwaterm_telegram.term_lookup import _assemble

    text = _assemble(
        "header",
        [("<b>Section</b>", ["x" * 1500, "y" * 1500, "z" * 1500])],
        "status tail",
    )

    assert telegram_text_units(text) <= TELEGRAM_TEXT_MESSAGE_LIMIT
    assert validate_telegram_html(text)
    assert "status tail" in text
    assert "x" * 1500 in text
    assert "z" * 1500 not in text
