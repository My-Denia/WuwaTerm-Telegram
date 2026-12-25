from __future__ import annotations
from core_fakes import review_backend

import asyncio
import json

import httpx
import pytest

from wuwaterm.application import SentenceTranslator, TermService
from wuwaterm_telegram.review_backend import (
    ReviewBackendError,
    infer_direction,
)
from wuwaterm_telegram.review_flow import run_review
from wuwaterm_telegram.review_model import (
    PAIR_NEEDS_MANUAL_SPLIT,
    PAIR_READY,
    SEMANTIC_DONE,
    VERDICT_NOT_EVALUATED,
)


def live(sample_db, translator=None):
    return review_backend(sample_db, translator)


def configure(monkeypatch, *, enabled=True, model=True):
    for name in ("WUWATERM_OPENAI_BASE_URL", "WUWATERM_OPENAI_API_KEY", "WUWATERM_OPENAI_MODEL",
                 "WUWATERM_SEMANTIC_REVIEW_ENABLED", "WUWATERM_SEMANTIC_REVIEW_MODEL"):
        monkeypatch.delenv(name, raising=False)
    if model:
        monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
        monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
        monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
    if enabled:
        monkeypatch.setenv("WUWATERM_SEMANTIC_REVIEW_ENABLED", "1")


def test_pairing_is_by_paragraph_and_never_guesses(sample_db):
    backend = live(sample_db)
    ready = backend.plan_pairs("甲一\n\n乙二", "one\n\ntwo")
    assert [(p.status, p.source_len, p.target_len) for p in ready] == [(PAIR_READY, 6, 8)]  # merged
    # A line longer than the limit is never cut: nothing is sent for it.
    (stuck,) = backend.plan_pairs("甲" * 1000 + "，" + "乙" * 1000, "a" * 900 + ", " + "b" * 900)
    assert stuck.status == PAIR_NEEDS_MANUAL_SPLIT
    over = backend.plan_pairs("甲" * 2001 + "\n\n乙", "a\n\nb")
    assert [p.status for p in over] == [PAIR_NEEDS_MANUAL_SPLIT, PAIR_READY]
    # Long texts whose paragraphs match are grouped up to the limit.
    source = "甲" * 1000 + "\n\n" + "乙" * 1000
    grouped = backend.plan_pairs(source, "a" * 900 + "\n\n" + "b" * 900)
    assert [(p.status, p.source_len, p.target_len) for p in grouped] == [(PAIR_READY, 1000, 900)] * 2
    (unequal,) = backend.plan_pairs(source, "a" * 900)
    assert unequal.status == PAIR_NEEDS_MANUAL_SPLIT
    # An oversized paragraph is paired line by line when the lines correspond.
    source = "\n".join(ch * 700 for ch in "甲乙丙")
    target = "\n".join(ch * 600 for ch in "abc")
    by_line = backend.plan_pairs(source, target)
    assert [
        (p.status, source[p.source_core_start:p.source_core_end], target[p.target_core_start:p.target_core_end])
        for p in by_line
    ] == [
        (PAIR_READY, "甲" * 700 + "\n" + "乙" * 700, "a" * 600 + "\n" + "b" * 600),
        (PAIR_READY, "丙" * 700, "c" * 600),
    ]
    (uneven,) = backend.plan_pairs(source, target.replace("\n", " ", 1))
    assert uneven.status == PAIR_NEEDS_MANUAL_SPLIT
    (long_line,) = backend.plan_pairs("甲" * 2001 + "\n乙", "a\nb")
    assert long_line.status == PAIR_NEEDS_MANUAL_SPLIT


def test_the_dictionary_track_runs_on_the_real_core(sample_db):
    backend = live(sample_db)
    ok = asyncio.run(backend.term_review("今汐来了。", "Jinhsi arrives.", "en"))
    assert ok.verified == 1 and ok.findings == ()
    off = asyncio.run(backend.term_review("今汐来了。", "Someone arrives.", "en"))
    (finding,) = off.findings
    assert finding.verdict == "needs_review" and finding.candidates == (("今汐", "Jinhsi"),)
    assert (finding.source_span.start, finding.source_span.end) == (0, 2)


def test_real_core_not_evaluated_ambiguous_repeat_is_preserved(sample_db):
    from wuwaterm.application import project_review_report, review_pair
    from wuwaterm_telegram.core_backend import HttpCoreBackend

    def respond(request):
        assert request.headers["X-WuwaTerm-Review-Features"] == "reason-v1"
        body = json.loads(request.content)
        report = review_pair(
            TermService(sample_db), body["source"], body["target"], body["direction"],
            review_version=body["review_version"],
        )
        return httpx.Response(200, json=project_review_report(report, "test", include_reason=True))

    async def review():
        backend = HttpCoreBackend("https://core.invalid", transport=httpx.MockTransport(respond))
        try:
            return await backend.term_review("今汐和今汐都来了。", "Jinhsi arrived.", "en")
        finally:
            await backend.aclose()

    outcome = asyncio.run(review())
    assert outcome.verified == 0
    assert len(outcome.findings) == 2
    assert all(f.verdict == VERDICT_NOT_EVALUATED for f in outcome.findings)
    assert all(f.reason == "ambiguous_repeat" for f in outcome.findings)
    assert [f.source_span.text for f in outcome.findings] == ["今汐", "今汐"]
    assert outcome.truncated is False


def test_direction_is_the_language_of_the_translation():
    assert infer_direction("Jinhsi arrives") == "en"
    assert infer_direction("今汐来了") == "zh"
    assert infer_direction("12345") == "en"


def answer_with(issue):
    def handler(request: httpx.Request) -> httpx.Response:
        handler.requests.append(json.loads(request.content))
        return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps({"issues": [issue]}, ensure_ascii=False)}}]})
    handler.requests = []
    return handler


def real_backend(sample_db, handler):
    translator = SentenceTranslator(sample_db, llm_transport=httpx.MockTransport(handler))
    return live(sample_db, translator)


def test_real_core_engine_answer_flows_through_the_adapter(monkeypatch, sample_db):
    configure(monkeypatch)
    handler = answer_with({
        "category": "negation_change", "confidence": "high", "source_quote": "不会", "target_quote": "will",
        "rationale": "The negation is lost.", "suggestion": {"target_quote": "will", "replacement": "will not"},
        "alternative": None,
    })
    backend = real_backend(sample_db, handler)
    report = asyncio.run(run_review(backend, "他不会来。", "He will come.", "en"))
    assert report.semantic_state == SEMANTIC_DONE and len(handler.requests) == 1
    (issue,) = report.issues
    assert issue.category == "negation_change" and issue.suggestion.replacement == "will not"
    assert report.target[issue.suggestion.target_span.start:issue.suggestion.target_span.end] == "will"


def test_context_of_the_previous_segment_reaches_the_model(monkeypatch, sample_db):
    configure(monkeypatch)
    handler = answer_with({"category": "omission", "confidence": "low", "source_quote": "乙二", "target_quote": None,
                           "rationale": "x", "suggestion": None, "alternative": None})
    backend = real_backend(sample_db, handler)
    long_a, long_b = "甲" * 1500, "乙" * 1500
    asyncio.run(run_review(backend, f"{long_a}\n\n{long_b}", f"{'a' * 1500}\n\n{'b' * 1500}", "en"))
    assert len(handler.requests) == 2
    assert "a" * 400 in json.dumps(handler.requests[1], ensure_ascii=False)  # read-only context, tail of segment 1


def test_a_disabled_core_answers_unavailable_without_calling_the_model(monkeypatch, sample_db):
    configure(monkeypatch, enabled=False)
    handler = answer_with({})
    backend = real_backend(sample_db, handler)
    with pytest.raises(ReviewBackendError) as caught:
        asyncio.run(backend.semantic_review("他不会来。", "He will come.", direction="en", explain_language="zh", context_before=None))
    assert caught.value.code == "llm_unavailable" and handler.requests == []


def test_upstream_failure_is_reduced_to_a_code(monkeypatch, sample_db):
    configure(monkeypatch)
    backend = real_backend(sample_db, lambda request: httpx.Response(500, json={}))
    with pytest.raises(ReviewBackendError) as caught:
        asyncio.run(backend.semantic_review("他不会来。", "He will come.", direction="en", explain_language="zh", context_before=None))
    assert caught.value.code in {"llm_unavailable", "rate_limited", "llm_budget_exhausted", "internal"}


@pytest.mark.parametrize("kind, calls, code", [
    # Core 0.33.0 exposes a provider 429 as llm_unavailable. After one
    # success the same consecutive-failure cap as any outage applies.
    ("rate", 3, "llm_unavailable"),
    ("budget", 1, "llm_budget_exhausted"),
    ("upstream", 2, "internal"),  # two failed segments in a row end the run
])
def test_real_core_failures_stop_the_run_early(monkeypatch, sample_db, kind, calls, code):
    configure(monkeypatch)
    seen = []

    def respond(request):
        seen.append(request)
        if kind == "budget":
            return httpx.Response(429, json={"error": {"code": "insufficient_quota"}})
        if kind == "rate" and len(seen) > 1:
            return httpx.Response(429, json={})  # no structured body, as many gateways send
        if kind == "upstream":
            return httpx.Response(500, json={})
        return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps({"issues": []})}}]})

    backend = real_backend(sample_db, respond)
    source = "\n\n".join(["甲" * 1000] * 12)
    target = "\n\n".join(["a" * 1000] * 12)
    report = asyncio.run(run_review(backend, source, target, "en"))
    assert len(seen) == calls  # not one request per remaining segment
    assert report.semantic_state == "stopped" and report.segments_total == 12
    if kind != "upstream":
        assert report.stopped_code == code
