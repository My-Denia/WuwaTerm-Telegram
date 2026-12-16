from __future__ import annotations

from wuwaterm_telegram.translation_input import (
    command_body,
    parse_translation_body,
)


def test_command_body_keeps_paragraphs_and_repeated_spaces():
    body, start = command_body("/tr 第一段\n\n第二段  结束")
    assert body == "第一段\n\n第二段  结束"
    assert start == 4


def test_command_body_drops_the_first_token_including_the_bot_suffix():
    assert command_body("/tr@WuwaBot\n\n甲") == ("甲", 13)
    # No whitespace after the command token: Telegram's args are empty too.
    assert command_body("/tr你好") == ("", 5)


def test_command_body_without_text_is_empty():
    assert command_body("/tr") == ("", 3)
    assert command_body("/tr   ") == ("", 6)
    assert command_body(None) == ("", 0)


def test_body_keeps_paragraphs_tabs_and_repeated_words():
    parsed = parse_translation_body("第一段\n\n第二段\t声骸  声骸")
    assert parsed.text == "第一段\n\n第二段\t声骸  声骸"
    assert parsed.forced_to_chinese is None
    assert parsed.direction_error is False
    assert parsed.text_start == 0


def test_leading_direction_flag_is_parsed_once():
    parsed = parse_translation_body("--to en 你好")
    assert (parsed.text, parsed.forced_to_chinese) == ("你好", False)
    assert parsed.text_start == 8
    parsed = parse_translation_body("-to ZH\n\n甲\n乙")
    assert (parsed.text, parsed.forced_to_chinese) == ("甲\n乙", True)
    assert parsed.text_start == 8


def test_flag_only_leaves_an_empty_body():
    parsed = parse_translation_body("--to en")
    assert (parsed.text, parsed.forced_to_chinese) == ("", False)


def test_doubled_or_broken_direction_is_an_error():
    assert parse_translation_body("--to en --to zh 声骸").direction_error is True
    assert parse_translation_body("--to").direction_error is True
    assert parse_translation_body("--to jp x").direction_error is True
    assert parse_translation_body("--to en--to zh x").direction_error is True


def test_flag_after_prose_is_literal_text():
    parsed = parse_translation_body("how --to convert files")
    assert parsed.direction_error is False
    assert parsed.text == "how --to convert files"
    assert parsed.forced_to_chinese is None


def test_flag_is_case_sensitive_but_its_value_is_not():
    literal = parse_translation_body("--TO en x")
    assert literal.forced_to_chinese is None
    assert literal.text == "--TO en x"
    upper = parse_translation_body("--to EN x")
    assert (upper.text, upper.forced_to_chinese) == ("x", False)


def test_leading_space_is_skipped_and_reported():
    parsed = parse_translation_body("  \n 甲")
    assert (parsed.text, parsed.text_start) == ("甲", 4)
