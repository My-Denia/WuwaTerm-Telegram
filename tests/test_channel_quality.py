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


def _judgment(sample: dict, rounds: list[dict], **overrides) -> dict:
    return {
        "id": sample["id"],
        "origin": sample["origin"],
        "sample_version": sample["delivered_at"],
        "content_fingerprint": channel_quality._sample_identity(sample)[2],
        "unreviewable": False,
        "rounds": rounds,
        **overrides,
    }


def _read_rows(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def _judge_args(data_dir: Path, rounds: int) -> list[str]:
    return ["--data-dir", str(data_dir), "judge", "--rounds", str(rounds), "--allow-peak"]


def _install_judge_fakes(monkeypatch, outcomes: dict[str, list[tuple]]):
    from contextlib import asynccontextmanager
    import wuwaterm_telegram.core_backend as core_backend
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
        state, term_verified, *rest = queue.pop(0)
        return ReviewReport(
            source=source,
            target=target,
            direction=direction,
            explain_language="zh",
            semantic_state=state,
            term_matches_verified=term_verified,
            stopped_code=rest[0] if rest else None,
        )

    @asynccontextmanager
    async def make_backend(_data_dir):
        yield backend, None

    monkeypatch.setattr(channel_quality, "make_backend", make_backend)
    monkeypatch.setattr(core_backend, "HttpReviewBackend", lambda *_args: backend)
    monkeypatch.setattr(review_flow, "run_review", fake_run_review)
    return calls


def test_partial_round_rerun_resumes_only_missing_rounds_until_complete(monkeypatch, tmp_path):
    _write_samples(tmp_path, _sample("s1"))
    args = _judge_args(tmp_path, 3)
    calls = _install_judge_fakes(
        monkeypatch,
        {"source-s1": [("done", 10), ("partial", 20), ("done", 30)]},
    )
    assert channel_quality.main(args) == 1
    assert calls == ["source-s1"] * 3
    latest = _read_rows(tmp_path / "judgments.jsonl")[-1]
    assert [row["round"] for row in latest["rounds"]] == [0, 1, 2]
    assert [row["semantic_state"] for row in latest["rounds"]] == ["done", "partial", "done"]
    assert [row["term_verified"] for row in latest["rounds"]] == [10, 20, 30]

    calls = _install_judge_fakes(monkeypatch, {"source-s1": [("partial", 22)]})
    assert channel_quality.main(args) == 1
    assert calls == ["source-s1"]
    latest = _read_rows(tmp_path / "judgments.jsonl")[-1]
    assert [row["round"] for row in latest["rounds"]] == [0, 1, 2]
    assert [row["semantic_state"] for row in latest["rounds"]] == ["done", "partial", "done"]
    assert [row["term_verified"] for row in latest["rounds"]] == [10, 22, 30]

    calls = _install_judge_fakes(monkeypatch, {"source-s1": [("done", 23)]})
    assert channel_quality.main(args) == 0
    assert calls == ["source-s1"]
    latest = _read_rows(tmp_path / "judgments.jsonl")[-1]
    assert [row["round"] for row in latest["rounds"]] == [0, 1, 2]
    assert [row["semantic_state"] for row in latest["rounds"]] == ["done", "done", "done"]
    assert [row["term_verified"] for row in latest["rounds"]] == [10, 23, 30]


def test_three_to_two_to_three_rounds_preserves_completed_high_rounds(monkeypatch, tmp_path):
    _write_samples(tmp_path, _sample("s1"))
    calls = _install_judge_fakes(
        monkeypatch,
        {"source-s1": [("done", 10), ("partial", 20), ("done", 30)]},
    )
    assert channel_quality.main(_judge_args(tmp_path, 3)) == 1
    assert calls == ["source-s1"] * 3

    calls = _install_judge_fakes(monkeypatch, {"source-s1": [("done", 21)]})
    assert channel_quality.main(_judge_args(tmp_path, 2)) == 0
    assert calls == ["source-s1"]
    latest = _read_rows(tmp_path / "judgments.jsonl")[-1]
    assert [row["round"] for row in latest["rounds"]] == [0, 1, 2]
    assert [row["semantic_state"] for row in latest["rounds"]] == ["done", "done", "done"]
    assert [row["term_verified"] for row in latest["rounds"]] == [10, 21, 30]

    calls = _install_judge_fakes(monkeypatch, {})
    assert channel_quality.main(_judge_args(tmp_path, 3)) == 0
    assert calls == []


def test_judgment_completion_requires_matching_version_and_all_requested_rounds(
    monkeypatch, tmp_path
):
    sample = _sample("s1", version="v2")
    _write_samples(tmp_path, sample)
    judged_path = tmp_path / "judgments.jsonl"
    current = _judgment(
        sample,
        [
            {"round": 0, "semantic_state": "done", "term_verified": 40},
            {"round": 1, "semantic_state": "done", "term_verified": 50},
        ],
    )
    # The older version is deliberately last so ignoring sample_version would pick it and skip.
    old = _judgment(
        sample,
        [{"round": n, "semantic_state": "done", "term_verified": n} for n in range(3)],
        sample_version="v1",
    )
    judged_path.write_text(
        "\n".join(json.dumps(row) for row in (current, old)) + "\n",
        encoding="utf-8",
    )
    args = _judge_args(tmp_path, 3)
    calls = _install_judge_fakes(monkeypatch, {"source-s1": [("done", 60)]})
    assert channel_quality.main(args) == 0
    assert calls == ["source-s1"]
    latest = _read_rows(judged_path)[-1]
    assert latest["sample_version"] == "v2"
    assert [row["round"] for row in latest["rounds"]] == [0, 1, 2]
    assert [row["term_verified"] for row in latest["rounds"]] == [40, 50, 60]

    calls = _install_judge_fakes(monkeypatch, {})
    assert channel_quality.main(args) == 0
    assert calls == []


def test_content_fingerprint_change_and_missing_fingerprint_trigger_review(monkeypatch, tmp_path):
    old_sample = _sample("s1", version="v1")
    new_sample = _sample("s1", version="v1")
    new_sample["translation"] = "translation-s1-edited"
    legacy_sample = _sample("s2", version="v1")
    _write_samples(tmp_path, new_sample, legacy_sample)
    judged_path = tmp_path / "judgments.jsonl"
    stale = _judgment(
        old_sample,
        [{"round": n, "semantic_state": "done", "term_verified": n} for n in range(3)],
    )
    legacy = {
        "id": "s2",
        "origin": "history",
        "sample_version": "v1",
        "unreviewable": False,
        "rounds": [{"round": n, "semantic_state": "done", "term_verified": 4 + n} for n in range(3)],
    }
    judged_path.write_text(
        "\n".join(json.dumps(row) for row in (stale, legacy)) + "\n",
        encoding="utf-8",
    )
    assert channel_quality.main(["--data-dir", str(tmp_path), "report"]) == 0
    report = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "- Judged (paired): 0" in report

    calls = _install_judge_fakes(
        monkeypatch,
        {
            "source-s1": [("done", 90), ("done", 91), ("done", 92)],
            "source-s2": [("done", 93), ("done", 94), ("done", 95)],
        },
    )
    assert channel_quality.main(_judge_args(tmp_path, 3)) == 0
    assert calls.count("source-s1") == 3
    assert calls.count("source-s2") == 3
    by_id = {row["id"]: row for row in _read_rows(judged_path)}
    assert by_id["s1"]["content_fingerprint"] == channel_quality._sample_identity(new_sample)[2]
    assert [row["term_verified"] for row in by_id["s1"]["rounds"]] == [90, 91, 92]
    assert by_id["s2"]["content_fingerprint"] == channel_quality._sample_identity(legacy_sample)[2]
    assert [row["term_verified"] for row in by_id["s2"]["rounds"]] == [93, 94, 95]


def test_single_completed_round_after_quota_stop_is_excluded_from_stability(monkeypatch, tmp_path):
    _write_samples(tmp_path, _sample("s1"))
    calls = _install_judge_fakes(
        monkeypatch,
        {"source-s1": [("done", 10), ("stopped", 0, "rate_limited")]},
    )
    assert channel_quality.main(_judge_args(tmp_path, 3)) == 1
    assert calls == ["source-s1", "source-s1"]
    latest = _read_rows(tmp_path / "judgments.jsonl")[-1]
    assert [row["round"] for row in latest["rounds"]] == [0]
    assert [row["semantic_state"] for row in latest["rounds"]] == ["done"]

    assert channel_quality.main(["--data-dir", str(tmp_path), "report"]) == 0
    report = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "- Actually reviewed (semantic completed): 1" in report
    assert "- Stable semantic issue rate (>= 2 completed rounds, n=0): -" in report

    calls = _install_judge_fakes(monkeypatch, {"source-s1": [("done", 11), ("done", 12)]})
    assert channel_quality.main(_judge_args(tmp_path, 3)) == 0
    assert calls == ["source-s1", "source-s1"]
    latest = _read_rows(tmp_path / "judgments.jsonl")[-1]
    assert [row["round"] for row in latest["rounds"]] == [0, 1, 2]
    assert [row["term_verified"] for row in latest["rounds"]] == [10, 11, 12]


def test_report_stability_denominator_excludes_samples_with_too_few_completed_rounds(tmp_path):
    samples = {sample_id: _sample(sample_id) for sample_id in ("a", "b", "c", "d", "e")}
    _write_samples(tmp_path, *samples.values())

    def round_row(round_no: int, state: str = "done", issue: bool = False) -> dict:
        return {
            "round": round_no,
            "semantic_state": state,
            "semantic_issues": [{"category": "meaning_shift", "confidence": "high"}] if issue else [],
            "term_findings": [],
            "term_verified": 0,
        }

    judgments = [
        _judgment(samples["a"], [round_row(0, issue=True), round_row(1, issue=True)]),
        _judgment(samples["b"], [round_row(0), round_row(1)]),
        _judgment(samples["c"], [round_row(0), round_row(1, state="partial")]),
        _judgment(samples["d"], [round_row(0, issue=True), round_row(1, state="partial")]),
        # Duplicate round number entries count once: still a single completed round.
        _judgment(samples["e"], [round_row(0), round_row(0)]),
    ]
    (tmp_path / "judgments.jsonl").write_text(
        "".join(json.dumps(row) + "\n" for row in judgments),
        encoding="utf-8",
    )
    assert channel_quality.main(["--data-dir", str(tmp_path), "report"]) == 0
    report = (tmp_path / "report.md").read_text(encoding="utf-8")
    assert "- Stable semantic issue rate (>= 2 completed rounds, n=2): 1/2 (50.0%)" in report


def _delivery(sample_id: str, latency_ms, version: str = "2026-12-01T00:00:00Z") -> dict:
    sample = _sample(sample_id, version=version)
    sample.update({"origin": "production", "latency_ms": latency_ms})
    return sample


def _latency_section(report: str, header: str) -> list[str]:
    lines = report.splitlines()
    section: list[str] = []
    for line in lines[lines.index(header) + 1 :]:
        if not line.startswith("- "):
            break
        section.append(line)
    return section


def test_report_latency_is_independent_of_review_progress(tmp_path):
    deliveries = [
        _delivery("p1", 100),
        _delivery("p2", 200),
        _delivery("p3", None),
        _delivery("p4", 300, version="2026-12-01T00:00:00Z"),
        _delivery("p4", 400, version="2026-12-02T00:00:00Z"),
    ]
    _write_samples(tmp_path, *deliveries)
    latest = {row["id"]: row for row in channel_quality._latest_by_id(deliveries)}
    completed = {
        "round": 0,
        "semantic_state": "done",
        "semantic_issues": [],
        "term_findings": [],
        "term_verified": 0,
    }
    partial = [
        _judgment(latest["p1"], [completed]),
        _judgment(latest["p2"], [], unreviewable=True, unreviewable_reason="no ready pair"),
        _judgment(latest["p4"], [{"round": 0, "semantic_state": "partial"}]),
    ]
    all_reviewed = [_judgment(latest[sample_id], [completed]) for sample_id in ("p1", "p2", "p3", "p4")]
    delivery_header = "Latency ms, every delivery (independent of semantic review; production=delivery gap, history=translate time; missing = latency_ms null):"
    latest_header = "Latency ms, per-post latest version (the rows joined with judgments):"
    judged_path = tmp_path / "judgments.jsonl"
    for judgments in ([], partial, all_reviewed):
        judged_path.write_text(
            "".join(json.dumps(row) + "\n" for row in judgments), encoding="utf-8"
        )
        assert channel_quality.main(["--data-dir", str(tmp_path), "report"]) == 0
        report = (tmp_path / "report.md").read_text(encoding="utf-8")
        # Same deliveries, three review states: the delivery denominators (including the
        # unreviewable and unjudged rows) and percentiles must not move.
        assert _latency_section(report, delivery_header) == [
            "- production: n=4 p50=200 p90=400 p95=400 missing=1"
        ]
        assert _latency_section(report, latest_header) == [
            "- production: n=3 p50=200 p90=400 p95=400 missing=1"
        ]
