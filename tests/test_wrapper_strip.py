"""Telegram wrapper cleanup and Core version-range compatibility checks."""
from __future__ import annotations

import importlib
import sqlite3

import pytest

from wuwaterm_telegram import core_compat
from wuwaterm_telegram.core_compat import (
    CoreCompatibilityError,
    is_compatible_core_version,
    probe_local_core_capabilities,
    strip_telegram_wrapper_noise,
    verify_core_compatibility,
    verify_dictionary,
    wrapper_strip_is_native,
)


def test_wrapper_markers_are_stripped():
    cases = [
        ("[spolier] (WW 3.4) 这是一个测试。", "这是一个测试。"),
        ("[spoiler] 这是一个测试。", "这是一个测试。"),
        ("【剧透】这是一个测试。", "这是一个测试。"),
        ("(WW 3.4) 这是一个测试。", "这是一个测试。"),
        ("[Wuthering Waves 3.7]\n这是一个测试。", "这是一个测试。"),
        ("[Wuthering Waves 3.7]\n\n这是一个测试。", "这是一个测试。"),
        ("> 这是一个测试。", "这是一个测试。"),
        ("| 这是一个测试。", "这是一个测试。"),
        ("spoiler: hidden text", "hidden text"),
    ]
    for source, expected in cases:
        assert strip_telegram_wrapper_noise(source) == expected


def test_wrapper_strip_is_idempotent():
    once = strip_telegram_wrapper_noise("[Wuthering Waves 3.7]\n[spoiler]\n> 今汐登场")
    assert once == "今汐登场"
    assert strip_telegram_wrapper_noise(once) == once


def test_wrapper_strip_preserves_blank_line_separators():
    wrapped = "(WW 3.4)\n[spoiler]\n> 第一段\n\n> 第二段"
    assert strip_telegram_wrapper_noise(wrapped) == "第一段\n\n第二段"


def test_missing_wrapper_strip_symbol_raises_instead_of_legacy_fallback(monkeypatch):
    """Pre-0.13.0 legacy fallback is gone; missing symbol fails loudly."""
    normalize = importlib.import_module("wuwaterm.normalize")
    monkeypatch.delattr(normalize, "strip_telegram_wrapper_noise", raising=False)
    assert not wrapper_strip_is_native()
    with pytest.raises(CoreCompatibilityError, match="strip_telegram_wrapper_noise"):
        strip_telegram_wrapper_noise("[spoiler] 今汐登场")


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


def test_semver_range_accepts_newer_compatible_core_and_rejects_out_of_range(monkeypatch):
    spec = core_compat.core_version_spec()

    for ok_ver in (
        "0.32.2",
        "0.32.2+local",
        "0.32.2+abc.1",
        "0.32.2.post1+g123",
        "0.99.9",
    ):
        assert is_compatible_core_version(ok_ver, spec=spec), ok_ver

    for bad_ver in (
        "0.32.1",
        "0.32.1+local",
        "0.32.1.post1",
        "0.31.2",
        "0.31.2+local",
        "0.31.2.post1",
        "0.31.1",
        "0.31.1+local",
        "0.31.1.post1",
        "0.31.0",
        "0.31.0+local",
        "0.31.0.post1",
        "0.28.0",
        "0.24.0",
        "0.24.0+local",
        "0.24.0.post1",
        "0.23.1",
        "0.23.1+local",
        "0.23.1.post1",
        "0.23.0",
        "0.22.1",
        "0.22.0",
        "0.22.0+local",
        "0.22.0.post1",
        "0.21.1",
        "0.21.0",
        "0.21.0+local",
        "0.21.0.post1",
        "0.20.9",
        "0.20.9+local",
        "0.16.0",
        "0.23.1rc1",
        "0.23.1rc1+local",
        "0.23.1.dev0",
        "0.23.1a1",
        "0.24.0rc1",
        "0.24.0rc1+local",
        "0.24.0.dev0",
        "0.24.0a1",
        "0.32.2rc1",
        "0.32.2rc1+local",
        "0.32.2.dev0",
        "0.32.2a1",
        "0.21.0rc1",
        "0.21.0rc1+local",
        "0.21.0.dev0",
        "0.21.0a1",
        "0.21.1a1",
        "0.32.2+bad!",
        "1.0.0rc1",
        "1.0.0",
        "1.0.0+local",
        "not-a-version",
    ):
        assert not is_compatible_core_version(bad_ver, spec=spec), bad_ver

    # A newer compatible 0.x Core passes runtime compatibility checks.
    monkeypatch.setattr(core_compat.metadata, "version", lambda _name: "0.32.3")
    verify_core_compatibility()

    # An older Core, pre-release, or breaking 1.0.0 Core is rejected.
    monkeypatch.setattr(core_compat.metadata, "version", lambda _name: "0.20.0")
    with pytest.raises(CoreCompatibilityError, match=">=0.32.2,<1.0"):
        verify_core_compatibility()

    monkeypatch.setattr(core_compat.metadata, "version", lambda _name: "0.32.2rc1")
    with pytest.raises(CoreCompatibilityError, match=">=0.32.2,<1.0"):
        verify_core_compatibility()

    monkeypatch.setattr(core_compat.metadata, "version", lambda _name: "1.0.0")
    with pytest.raises(CoreCompatibilityError, match=">=0.32.2,<1.0"):
        verify_core_compatibility()


def test_verify_dictionary_accepts_current_and_legacy_schema(tmp_path):
    def make_db(schema: str):
        path = tmp_path / f"terms-{schema}.db"
        conn = sqlite3.connect(path)
        try:
            conn.execute("CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            conn.execute("CREATE TABLE terms (id INTEGER PRIMARY KEY)")
            conn.execute(
                "INSERT INTO metadata(key, value) VALUES ('schema_version', ?)",
                (schema,),
            )
            conn.commit()
        finally:
            conn.close()
        return path

    verify_dictionary(make_db("3"))
    verify_dictionary(make_db("2"))
    with pytest.raises(CoreCompatibilityError, match="schema 2 or 3 is required"):
        verify_dictionary(make_db("4"))


def test_installed_core_ships_native_wrapper_strip_and_capabilities():
    assert wrapper_strip_is_native()
    verify_core_compatibility()
    caps = probe_local_core_capabilities()
    assert "translation-context-v1" in caps
    assert "structure-check-v1" in caps


def test_missing_wrapper_strip_symbol_fails_compatibility(monkeypatch):
    normalize = importlib.import_module("wuwaterm.normalize")
    monkeypatch.delattr(normalize, "strip_telegram_wrapper_noise")
    assert not wrapper_strip_is_native()
    with pytest.raises(CoreCompatibilityError) as raised:
        verify_core_compatibility()
    assert "strip_telegram_wrapper_noise" in str(raised.value.__cause__)
