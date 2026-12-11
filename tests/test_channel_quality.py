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
    assert h3_name_score([(source, translation, names)]) == (3, 3)


def test_chunk_source_preserves_paragraphs_within_limit():
    paragraphs = ["a" * 2000, "b" * 2000, "c" * 100, "d" * 5000, "e" * 10]
    chunks = chunk_source("\n\n".join(paragraphs))
    assert chunks
    assert all(len(chunk) <= 4096 for chunk in chunks)
    for paragraph in paragraphs[:3] + paragraphs[4:]:
        assert any(paragraph in chunk for chunk in chunks)
    assert sum(chunk.count("d") for chunk in chunks) == 5000
    assert chunk_source("") == []
