"""Telegram wrapper markers go; everything the author wrote stays."""
from __future__ import annotations

from wuwaterm_telegram.prose import strip_telegram_wrapper_noise


def test_wrapper_markers_are_stripped():
    cases = [
        ("[spolier] (WW 3.4) 这是一个测试。", "这是一个测试。"),
        ("[spoiler] 这是一个测试。", "这是一个测试。"),
        ("【剧透】这是一个测试。", "这是一个测试。"),
        ("(WW 3.4) 这是一个测试。", "这是一个测试。"),
        ("[Wuthering Waves 3.7]\n这是一个测试。", "这是一个测试。"),
        ("> 这是一个测试。", "这是一个测试。"),
        ("| 这是一个测试。", "这是一个测试。"),
        ("spoiler: hidden text", "hidden text"),
    ]
    for source, expected in cases:
        assert strip_telegram_wrapper_noise(source) == expected


def test_wrapper_strip_keeps_width_and_punctuation_as_written():
    assert (
        strip_telegram_wrapper_noise("[spoiler] 今汐？　ＡＢＣ")
        == "今汐？　ＡＢＣ"
    )


def test_wrapper_strip_is_idempotent():
    once = strip_telegram_wrapper_noise("[Wuthering Waves 3.7]\n[spoiler]\n> 今汐登场")
    assert once == "今汐登场"
    assert strip_telegram_wrapper_noise(once) == once


def test_wrapper_strip_preserves_blank_line_separators():
    wrapped = "(WW 3.4)\n[spoiler]\n> 第一段\n\n> 第二段"
    assert strip_telegram_wrapper_noise(wrapped) == "第一段\n\n第二段"


def test_prose_that_only_looks_like_a_marker_is_preserved():
    cases = [
        ">50% Energy Regen",
        "#spoilersafe Please do not reveal the ending.",
        "#spoiler-free guide for players",
        "#剧透警告 今汐",
        "Wuthering Waves 2.1 brings a new region.",
    ]
    for source in cases:
        assert strip_telegram_wrapper_noise(source) == source
