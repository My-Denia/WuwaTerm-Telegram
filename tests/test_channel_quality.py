"""Pure-function tests for corpus gating, H3 name scoring, and chunking."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from channel_quality import chunk_source, h3_name_score, reference_gated_conflicts  # noqa: E402


def test_reference_gating_and_h3_name_score():
    findings = [
        {"verdict": "confirmed_conflict", "candidates": [["甲", "Alpha"]]},
        {"verdict": "confirmed_conflict", "candidates": [["乙", "Beta"]]},
        {"verdict": "verified_constraint", "candidates": [["丙", "Gamma"]]},
    ]
    reference = "Alpha and Gamma appear in the reference"
    omissions, disagreements = reference_gated_conflicts(findings, reference)
    assert (omissions, disagreements) == (1, 1)

    source = "甲和甲与乙"
    translation = "Alpha Alpha Alpha Beta"
    names = [
        {"zh": "甲", "en": ["Alpha", "Alfa"]},
        {"zh": "乙", "en": ["Beta"]},
    ]
    assert h3_name_score([(source, translation, names, "en")]) == (3, 3)
    # Spellings of one name merge by summing (not max): Alpha + Alfa = 2 hits for two source mentions.
    assert h3_name_score([("甲甲", "Alpha Alfa", names[:1], "en")]) == (2, 2)
    # Direction "zh" (en->zh) counts English forms in the source and the zh form in the translation.
    assert h3_name_score([("Alpha Alfa Beta", "甲乙", names, "zh")]) == (2, 3)


def test_chunk_source_preserves_paragraphs_within_limit():
    paragraphs = ["a" * 2000, "b" * 2000, "c" * 100, "d" * 5000, "e" * 10]
    chunks = chunk_source("\n\n".join(paragraphs), limit=400)
    assert all(len(chunk) <= 400 for chunk in chunks)
    for char, count in zip("abcde", [2000, 2000, 100, 5000, 10]):
        assert sum(chunk.count(char) for chunk in chunks) == count
    sentences = "甲" * 40 + "。" + "乙" * 40 + "。" + "丙" * 40 + "。"
    sentence_chunks = chunk_source(sentences, limit=100)
    assert "".join(sentence_chunks) == sentences
    assert all(chunk.endswith("。") for chunk in sentence_chunks)
    assert chunk_source("") == []
