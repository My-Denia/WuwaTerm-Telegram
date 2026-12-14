"""Tests for corpus gating, H3 name scoring, chunking, and partial-round judge resume."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import channel_quality  # noqa: E402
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


def _write_samples(data_dir: Path, *samples: dict) -> None:
    (data_dir / "samples.jsonl").write_text(
        "".join(json.dumps(sample, ensure_ascii=False) + "\n" for sample in samples),
        encoding="utf-8",
    )


def _sample(sample_id: str, version: str = "2026-12-01T00:00:00Z") -> dict:
    return {
        "id": sample_id,
        "origin": "history",
        "delivered_at": version,
        "source": f"source-{sample_id}",
        "translation": f"translation-{sample_id}",
        "direction": "to_en",
        "official_terms": 0,
    }


def _read_rows(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _judge_args(data_dir: Path, rounds: int) -> list[str]:
    return ["--data-dir", str(data_dir), "judge", "--rounds", str(rounds), "--allow-peak"]


def _install_judge_fakes(monkeypatch, outcomes: dict[str, list[tuple[str, int]]]):
    import wuwaterm_telegram.review_backend as review_backend
    import wuwaterm_telegram.review_flow as review_flow
    from wuwaterm_telegram.review_model import ReviewReport

    queues = {source: list(script) for source, script in outcomes.items()}
    calls: list[str] = []

    class Backend:
        async def probe_capabilities(self):
            return SimpleNamespace(capabilities={"semantic-review-v1"}, service_version="test")

        async def aclose(self):
            return None

        def plan_pairs(self, source, target):
            return [SimpleNamespace(status="ready")]

    backend = Backend()

    async def fake_run_review(_review_backend, source, target, direction):
        calls.append(source)
        queue = queues.get(source) or []
        assert queue, f"unexpected review call for {source}"
        state, term_verified = queue.pop(0)
        return ReviewReport(
            source=source,
            target=target,
            direction=direction,
            explain_language="zh",
            semantic_state=state,
            term_matches_verified=term_verified,
        )

    monkeypatch.setattr(
        channel_quality,
        "make_backend",
        lambda _data_dir: (backend, SimpleNamespace(service=object())),
    )
    monkeypatch.setattr(review_backend, "LiveReviewBackend", lambda *_args: backend)
    monkeypatch.setattr(review_flow, "run_review", fake_run_review)
    return calls


def test_partial_round_rerun_runs_only_missing_rounds_until_all_done(monkeypatch, tmp_path):
    _write_samples(tmp_path, _sample("s1"))
    args = _judge_args(tmp_path, 3)
    calls = _install_judge_fakes(
        monkeypatch,
        {"source-s1": [("done", 10), ("partial", 20), ("done", 30)]},
    )
    assert channel_quality.main(args) == 1
    assert calls == ["source-s1"] * 3
    rows = _read_rows(tmp_path / "judgments.jsonl")
    assert [row["semantic_state"] for row in rows[-1]["rounds"]] == ["done", "partial", "done"]

    calls = _install_judge_fakes(monkeypatch, {"source-s1": [("done", 21)]})
    assert channel_quality.main(args) == 0
    assert calls == ["source-s1"]
    latest = _read_rows(tmp_path / "judgments.jsonl")[-1]
    assert [row["round"] for row in latest["rounds"]] == [0, 1, 2]
    assert [row["semantic_state"] for row in latest["rounds"]] == ["done", "done", "done"]
    assert [row["term_verified"] for row in latest["rounds"]] == [10, 21, 30]


def test_partial_round_rerun_stays_failed_until_missing_round_succeeds(monkeypatch, tmp_path):
    _write_samples(tmp_path, _sample("s1"))
    args = _judge_args(tmp_path, 3)
    _install_judge_fakes(
        monkeypatch,
        {"source-s1": [("done", 10), ("partial", 20), ("done", 30)]},
    )
    assert channel_quality.main(args) == 1

    calls = _install_judge_fakes(monkeypatch, {"source-s1": [("partial", 22)]})
    assert channel_quality.main(args) == 1
    assert calls == ["source-s1"]
    latest = _read_rows(tmp_path / "judgments.jsonl")[-1]
    assert [row["semantic_state"] for row in latest["rounds"]] == ["done", "partial", "done"]
    assert [row["term_verified"] for row in latest["rounds"]] == [10, 22, 30]

    calls = _install_judge_fakes(monkeypatch, {"source-s1": [("done", 23)]})
    assert channel_quality.main(args) == 0
    assert calls == ["source-s1"]
    latest = _read_rows(tmp_path / "judgments.jsonl")[-1]
    assert [row["semantic_state"] for row in latest["rounds"]] == ["done", "done", "done"]
    assert [row["term_verified"] for row in latest["rounds"]] == [10, 23, 30]


def test_judgment_completion_requires_matching_version_and_all_requested_rounds(
    monkeypatch, tmp_path
):
    _write_samples(tmp_path, _sample("s1", version="v2"))
    judged_path = tmp_path / "judgments.jsonl"
    old = {
        "id": "s1",
        "sample_version": "v1",
        "rounds": [{"round": n, "semantic_state": "done", "term_verified": n} for n in range(3)],
        "unreviewable": False,
    }
    current = {
        "id": "s1",
        "sample_version": "v2",
        "rounds": [
            {"round": 0, "semantic_state": "done", "term_verified": 40},
            {"round": 1, "semantic_state": "done", "term_verified": 50},
        ],
        "unreviewable": False,
    }
    judged_path.write_text(
        "\n".join(json.dumps(row) for row in (old, current)) + "\n",
        encoding="utf-8",
    )
    args = _judge_args(tmp_path, 3)
    calls = _install_judge_fakes(monkeypatch, {"source-s1": [("done", 60)]})
    assert channel_quality.main(args) == 0
    assert calls == ["source-s1"]
    latest = _read_rows(judged_path)[-1]
    assert [row["round"] for row in latest["rounds"]] == [0, 1, 2]
    assert [row["term_verified"] for row in latest["rounds"]] == [40, 50, 60]

    calls = _install_judge_fakes(monkeypatch, {})
    assert channel_quality.main(args) == 0
    assert calls == []


def test_report_stability_denominator_excludes_samples_with_too_few_completed_rounds(tmp_path):
    _write_samples(tmp_path, *(_sample(sample_id) for sample_id in ("a", "b", "c", "d")))

    def round_row(round_no: int, state: str = "done", issue: bool = False) -> dict:
        return {
            "round": round_no,
            "semantic_state": state,
            "semantic_issues": [{"category": "meaning_shift", "confidence": "high"}] if issue else [],
            "term_findings": [],
            "term_verified": 0,
        }

    judgments = [
        {
            "id": "a",
            "origin": "history",
            "sample_version": "2026-12-01T00:00:00Z",
            "unreviewable": False,
            "rounds": [round_row(0, issue=True), round_row(1, issue=True)],
        },
        {
            "id": "b",
            "origin": "history",
            "sample_version": "2026-12-01T00:00:00Z",
            "unreviewable": False,
            "rounds": [round_row(0), round_row(1)],
        },
        {
            "id": "c",
            "origin": "history",
            "sample_version": "2026-12-01T00:00:00Z",
            "unreviewable": False,
            "rounds": [round_row(0), round_row(1, state="partial")],
        },
        {
            "id": "d",
            "origin": "history",
            "sample_version": "2026-12-01T00:00:00Z",
            "unreviewable": False,
            "rounds": [round_row(0, issue=True), round_row(1, state="partial")],
        },
    ]
    (tmp_path / "judgments.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in judgments),
        encoding="utf-8",
    )
    assert channel_quality.main(["--data-dir", str(tmp_path), "report"]) == 0
    report = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "- Stable semantic issue rate (>= 2 completed rounds, n=2): 1/2 (50.0%)" in report
