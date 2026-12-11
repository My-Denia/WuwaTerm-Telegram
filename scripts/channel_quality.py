#!/usr/bin/env python3
"""Offline channel-translation quality evaluation (operations tool). Two lines share production paths: production/seed samples (no reference) and corpus samples from a private directory outside every worktree (plus reference-gated deterministic checks). Samples and reports stay in ``--data-dir``; LLM config comes from ``WUWATERM_OPENAI_*``.
"""
from __future__ import annotations
import argparse
import asyncio
import json
import math
import os
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
SCHEMA = "channel-sample-v1"
DEFAULT_MIN_TERMS = 1
PEAK_WINDOWS = ((1, 4), (6, 10))  # UTC hours Mon-Fri, DeepSeek peak


def _limitations(sample_rows, judgment_rows) -> str:
    translate_models = sorted({str(r.get("model")) for r in sample_rows if r.get("model")})
    judge_models = sorted({str(r.get("model")) for r in judgment_rows if r.get("model")})
    return (f"Limitations: translate model(s): {', '.join(translate_models) or 'not recorded'}; judge model(s): {', '.join(judge_models) or 'not recorded'}; when both tracks use the same model, semantic review has a self-evaluation bias, and production may use a different gateway model.")


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _read_jsonl(path: Path) -> list[dict]:
    rows = path.read_text(encoding="utf-8").splitlines() if path.exists() else []
    return [json.loads(line) for line in rows if line.strip()]


def _append_jsonl(path: Path, row: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(row, ensure_ascii=False) + "\n")


def _guard_peak(allow_peak: bool) -> None:
    now = datetime.now(timezone.utc)
    if now.weekday() < 5 and any(lo <= now.hour < hi for lo, hi in PEAK_WINDOWS) and not allow_peak:
        raise SystemExit("DeepSeek peak (Mon-Fri 01:00-04:00, 06:00-10:00 UTC): refusing; use --allow-peak")


def _bot_version() -> str:
    try:
        return version("wuwaterm-telegram")
    except PackageNotFoundError:
        return "unknown"


def _ensure_src() -> None:
    src = Path(__file__).resolve().parent.parent / "src"
    if src.is_dir() and str(src) not in sys.path:
        sys.path.insert(0, str(src))


def chunk_source(source: str, limit: int = 4096) -> list[str]:
    """Greedily pack paragraphs into chunks of at most ``limit`` chars."""
    chunks: list[str] = []
    current = ""
    for paragraph in source.split("\n\n"):
        if not paragraph.strip():
            continue
        while len(paragraph) > limit:
            if current:
                chunks.append(current)
                current = ""
            chunks.append(paragraph[:limit])
            paragraph = paragraph[limit:]
        if not current:
            current = paragraph
        elif len(current) + 2 + len(paragraph) <= limit:
            current += "\n\n" + paragraph
        else:
            chunks.append(current)
            current = paragraph
    if current:
        chunks.append(current)
    return chunks


def reference_gated_conflicts(findings, reference: str, direction: str = "en") -> tuple[int, int]:
    """(omissions, disagreements): a conflict is an omission only when the official target form appears in the full reference; other verdicts never count."""
    omissions = disagreements = 0
    for finding in findings or []:
        if finding.get("verdict") != "confirmed_conflict":
            continue
        index = 0 if direction == "zh" else 1
        official = [str(c[index]) for c in finding.get("candidates") or [] if len(c) > index]
        if reference and any(form and form in reference for form in official):
            omissions += 1
        else:
            disagreements += 1
    return omissions, disagreements


def name_counts(source: str, translation: str, names) -> list[dict]:
    """Per-name source/translation counts; any official spelling counts."""
    details = []
    for name in names or []:
        zh = str(name.get("zh", ""))
        forms = name.get("en") or []
        forms = [forms] if isinstance(forms, str) else forms
        details.append({"zh": zh, "source": source.count(zh) if zh else 0, "translation": max((translation.count(str(f)) for f in forms if f), default=0)})
    return details


def h3_name_score(documents) -> tuple[int, int]:
    """(hits, total): per document and name, min(source count, translation count)."""
    hits = total = 0
    for source, translation, names in documents:
        for detail in name_counts(source, translation, names):
            hits += min(detail["source"], detail["translation"])
            total += detail["source"]
    return hits, total


def _official_hits(translator, text: str) -> set[tuple[str, str]]:
    locked = translator.lock_terms(text)
    return {(zh, en) for _, zh, en in locked.locks} | {(r.zh, r.en) for r in locked.references}


def make_backend(data_dir: Path):  # mirrors Core API's translator (terms.db + optional knowledge.db)
    _ensure_src()
    from wuwaterm.application import build_term_service, build_translator
    from wuwaterm_telegram.core_backend import LocalCoreBackend
    db_path = data_dir / "terms.db"
    if not db_path.exists():
        raise SystemExit(f"missing terms database: {db_path}")
    service = build_term_service(db_path)
    knowledge = data_dir / "knowledge.db"
    translator = build_translator(db_path, service=service, en_zh_protocol=True, knowledge_db_path=knowledge if knowledge.exists() else None)
    return LocalCoreBackend(service, translator), translator


def _classify_history_post(text: str):
    """Production preprocessing + classification via channel._classify_post."""
    _ensure_src()
    from types import SimpleNamespace
    from wuwaterm_telegram.bot import BotConfig
    from wuwaterm_telegram.channel import _classify_post
    config = BotConfig()
    state = SimpleNamespace(raw_plain=text, raw_html=None, had_raw_html=True, plain="", html_text=None, pipeline_plain="", to_chinese=False, direction="unknown", config=config, length_limit=config.channel_text_limit, event=lambda *a, **k: None, exit=lambda *a, **k: object())
    if _classify_post(state) is not None:
        return None
    return state.pipeline_plain, state.to_chinese, state.direction


def cmd_ingest(args) -> int:
    _ensure_src()
    from wuwaterm_telegram.bot import BotConfig
    files = sorted(args.corpus_dir.rglob("*.jsonl")) if args.corpus_dir.is_dir() else []
    if not files:
        raise SystemExit(f"no .jsonl corpus files under: {args.corpus_dir}")
    rows: list[dict] = []
    for path in files:
        for document in _read_jsonl(path):
            for index, chunk in enumerate(chunk_source(str(document.get("source", "")), BotConfig().channel_text_limit)):
                rows.append({"id": f"{document['id']}#{index}", "corpus_id": str(document["id"]), "set": document.get("set"), "level": document.get("level"), "source": chunk, "reference": document.get("reference"), "names": document.get("names")})
    out_path = args.data_dir / "corpus.jsonl"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    print(f"ingested documents={len({r['corpus_id'] for r in rows})} chunks={len(rows)} -> {out_path}")
    return 0


async def _filter_async(args) -> int:
    posts = _read_jsonl(args.data_dir / "posts.jsonl")
    backend, translator = make_backend(args.data_dir)
    kept, histogram = [], Counter()
    try:
        for post in posts:
            hits = _official_hits(translator, str(post.get("text", "")))
            histogram[min(len(hits), 9)] += 1
            if len(hits) >= DEFAULT_MIN_TERMS:
                kept.append(post)
    finally:
        await backend.aclose()
    kept_path = args.data_dir / "kept.jsonl"
    kept_path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in kept), encoding="utf-8")
    print(f"total={len(posts)} kept={len(kept)} rejected={len(posts) - len(kept)} min_terms={DEFAULT_MIN_TERMS}")
    print("hits histogram (9=>=9):", dict(sorted(histogram.items())))
    return 0


async def _translate_async(args) -> int:
    _ensure_src()
    _guard_peak(args.allow_peak)
    from wuwaterm.application import ERROR_RATE_LIMITED, LLMTranslationError, error_code_for_llm_reason
    from wuwaterm_telegram.channel import _translate_channel_input
    from wuwaterm_telegram.review_backend import STOP_CODES
    posts = _read_jsonl(args.data_dir / "kept.jsonl")
    corpus_rows = _read_jsonl(args.data_dir / "corpus.jsonl")
    out_path = args.data_dir / "samples.jsonl"
    done_ids = {str(r["id"]) for r in _read_jsonl(out_path) if r.get("id")}
    recent = sorted(posts, key=lambda r: int(r["post_id"]), reverse=True)
    recent = recent[:args.limit] if args.limit is not None else recent
    corpus_recent = corpus_rows[:args.limit] if args.limit is not None else corpus_rows
    todo = [{"id": f"post:{p['post_id']}", "origin": "history", "post_date": p.get("post_date"), "source_text": str(p.get("text", "")), "reference": None, "names": None, "corpus_id": None, "set": None, "level": None} for p in recent if f"post:{p['post_id']}" not in done_ids]
    todo += [{"id": str(c["id"]), "origin": "corpus", "post_date": None, "source_text": str(c.get("source", "")), "reference": c.get("reference"), "names": c.get("names"), "corpus_id": c.get("corpus_id"), "set": c.get("set"), "level": c.get("level")} for c in corpus_recent if str(c["id"]) not in done_ids]
    backend, _translator = make_backend(args.data_dir)
    translated = skipped = 0
    failed, stopped_at = Counter(), None
    try:
        meta = await backend.probe_capabilities()
        for item in todo:
            classified = _classify_history_post(item["source_text"])
            if classified is None:
                skipped += 1
                continue
            plain, to_chinese, direction = classified
            started = time.monotonic()
            try:
                translated_text, _parse_mode, mode = await _translate_channel_input(None, plain, None, to_chinese=to_chinese, before_llm_call=lambda: None, http_backend=backend)
            except LLMTranslationError as exc:
                reason = str(getattr(exc, "reason", "") or "unknown")
                failed[reason] += 1
                code = reason if reason in STOP_CODES else ERROR_RATE_LIMITED if reason == "rate_limit" else error_code_for_llm_reason(reason)
                if code in STOP_CODES:
                    stopped_at = item["id"]
                    print(f"quota stop at {stopped_at}: reason={reason}")
                    break
                continue
            _append_jsonl(out_path, {"schema": SCHEMA, "origin": item["origin"], "id": item["id"], "edit": False, "post_date": item["post_date"], "delivered_at": _now_iso(), "latency_ms": int((time.monotonic() - started) * 1000), "direction": direction, "mode": mode, "model": os.getenv("WUWATERM_OPENAI_MODEL") or None, "source": plain, "translation": translated_text, "reference": item["reference"], "names": item["names"], "corpus_id": item["corpus_id"], "set": item["set"], "level": item["level"], "core_version": meta.service_version, "bot_version": _bot_version()})
            translated += 1
    finally:
        await backend.aclose()
    print(f"translated={translated} skipped={skipped} failed={dict(failed)}" + (f" stopped_at={stopped_at}" if stopped_at else ""))
    return 0


def _latest_by_id(rows: list[dict]) -> list[dict]:
    latest: dict[str, tuple[tuple, dict]] = {}
    for index, row in enumerate(rows):
        row_id = str(row.get("id", ""))
        key = (str(row.get("delivered_at", "")), index)
        if row_id and (row_id not in latest or key > latest[row_id][0]):
            latest[row_id] = (key, row)
    return [row for _, row in sorted(latest.values(), key=lambda e: e[0][1])]


async def _judge_async(args) -> int:
    _ensure_src()
    _guard_peak(args.allow_peak)
    if args.rounds < 1:
        raise SystemExit("--rounds must be at least 1")
    from wuwaterm_telegram.core_backend import CAP_SEMANTIC_REVIEW
    from wuwaterm_telegram.review_backend import LiveReviewBackend, STOP_CODES
    from wuwaterm_telegram.review_flow import run_review
    samples = _latest_by_id(_read_jsonl(args.samples or (args.data_dir / "samples.jsonl")))
    judged_path = args.data_dir / "judgments.jsonl"
    judged_versions = {str(r["id"]): r.get("sample_version") for r in _read_jsonl(judged_path) if r.get("id") and any(x.get("semantic_state") == "done" for x in r.get("rounds") or [])}
    filtered_path = args.data_dir / "judge-filtered.jsonl"
    filtered_versions = {str(r["id"]): r.get("sample_version") for r in _read_jsonl(filtered_path) if r.get("id")}
    backend, translator = make_backend(args.data_dir)
    done = filtered_count = 0
    stopped_at, model = None, os.getenv("WUWATERM_OPENAI_MODEL") or None
    try:
        meta = await backend.probe_capabilities()
        if CAP_SEMANTIC_REVIEW not in meta.capabilities:
            raise SystemExit(f"semantic review capability {CAP_SEMANTIC_REVIEW} is not available; configure WUWATERM_SEMANTIC_REVIEW_ENABLED=1 and the LLM settings for the local judge backend")
        review_backend = LiveReviewBackend(translator.service, translator)
        for sample in samples:
            sample_id, source, target = str(sample["id"]), str(sample.get("source", "")), str(sample.get("translation", ""))
            version = sample.get("delivered_at")
            if judged_versions.get(sample_id) == version and sample_id in judged_versions:
                continue
            if filtered_versions.get(sample_id) == version and sample_id in filtered_versions:
                continue
            if done >= args.limit:
                break
            if sample.get("origin") != "corpus":
                hits = len(_official_hits(translator, source))
                if hits < DEFAULT_MIN_TERMS:
                    _append_jsonl(filtered_path, {"id": sample_id, "origin": sample.get("origin"), "sample_version": version, "hits": hits, "min_terms": DEFAULT_MIN_TERMS, "at": _now_iso()})
                    filtered_count += 1
                    continue
            direction = "zh" if sample.get("direction") == "to_zh" else "en"
            rounds, stop_code = [], None
            for round_no in range(args.rounds):
                started = time.monotonic()
                report = await run_review(review_backend, source, target, direction)
                rounds.append({"round": round_no, "model": model, "elapsed_ms": int((time.monotonic() - started) * 1000), "semantic_state": report.semantic_state, "stopped_code": report.stopped_code, "term_verified": report.term_matches_verified, "term_error": report.term_track_error, "term_findings": [{"verdict": f.verdict, "reason": f.reason, "candidates": [list(c) for c in f.candidates], "source_excerpt": f.source_span.text if f.source_span else None, "target_excerpt": f.target_span.text if f.target_span else None} for f in report.term_findings], "semantic_issues": [{"category": i.category, "confidence": i.confidence, "rationale": i.rationale, "source_excerpt": i.source_excerpt, "target_excerpt": i.target_excerpt} for i in report.issues]})
                if report.stopped_code in STOP_CODES:
                    stop_code = report.stopped_code
                    break
            omissions, disagreements, name_details = None, None, []
            if sample.get("origin") == "corpus":
                omissions, disagreements = reference_gated_conflicts(rounds[0]["term_findings"] if rounds else [], str(sample.get("reference") or ""), direction)
                name_details = name_counts(source, target, sample.get("names"))
            _append_jsonl(judged_path, {"id": sample_id, "origin": sample.get("origin"), "sample_version": version, "corpus_id": sample.get("corpus_id"), "set": sample.get("set"), "judged_at": _now_iso(), "direction": direction, "model": model, "rounds": rounds, "corpus_omissions": omissions, "corpus_dict_ref_disagreements": disagreements, "name_details": name_details})
            done += 1
            if stop_code:
                stopped_at = sample_id
                print(f"quota stop at {sample_id}: code={stop_code}")
                break
    finally:
        await backend.aclose()
    print(f"judged={done} filtered_out={filtered_count}" + (f" stopped_at={stopped_at}" if stopped_at else ""))
    return 0


def _percentile(values: list[int], pct: float) -> int | None:
    return sorted(values)[max(0, math.ceil(pct / 100 * len(values)) - 1)] if values else None


def _worst_score(round_row: dict) -> int:
    return (sum({"high": 3, "medium": 2, "low": 1}.get(str(i.get("confidence")), 1) for i in round_row.get("semantic_issues", [])) + 2 * sum(1 for f in round_row.get("term_findings", []) if f.get("verdict") == "confirmed_conflict"))


def cmd_report(args) -> int:
    sample_rows = _latest_by_id(_read_jsonl(args.samples or (args.data_dir / "samples.jsonl")))
    samples = {str(r["id"]): r for r in sample_rows}
    judgment_rows = _read_jsonl(args.data_dir / "judgments.jsonl")
    judgments = {str(r["id"]): r for r in judgment_rows if r.get("id") and str(r["id"]) in samples and r.get("sample_version") == samples[str(r["id"])].get("delivered_at")}
    joined = [(samples[k], judgments[k]) for k in judgments]
    filtered_ids = {rid for r in _read_jsonl(args.data_dir / "judge-filtered.jsonl") if (rid := str(r.get("id", ""))) in samples and r.get("sample_version") == samples[rid].get("delivered_at")}
    categories, verdicts, confidence_flagged, latencies = Counter(), Counter(), Counter(), {}
    max_rounds = max((len(r.get("rounds") or []) for _, r in joined), default=0)
    round_denom = [0] * max_rounds
    round_flagged = [0] * max_rounds
    stable_counts, ranked_scores = {}, {}
    name_groups: dict[tuple, list[int]] = {}
    verified_total = unknown_latency = completed = 0
    corpus_omissions = corpus_disagreements = 0
    for sample, row in joined:
        rounds = row.get("rounds") or []
        first = rounds[0] if rounds else {}
        done_rounds = [r for r in rounds if r.get("semantic_state") == "done"]
        completed += bool(done_rounds)
        reviewed = done_rounds[0] if done_rounds else first
        stable_counts[str(sample.get("id"))] = sum(1 for r in done_rounds if r.get("semantic_issues"))
        ranked_scores[str(sample.get("id"))] = _worst_score(reviewed)
        for index, round_row in enumerate(rounds):
            if round_row.get("semantic_state") == "done":
                round_denom[index] += 1
                round_flagged[index] += bool(round_row.get("semantic_issues"))
        for issue in reviewed.get("semantic_issues", []):
            categories[str(issue.get("category"))] += 1
        for confidence in {i.get("confidence") for i in reviewed.get("semantic_issues", [])}:
            confidence_flagged[str(confidence)] += 1
        for finding in first.get("term_findings", []):
            verdicts[str(finding.get("verdict"))] += 1
        verified_total += int(first.get("term_verified") or 0)
        if type(sample.get("latency_ms")) is int:
            latencies.setdefault(str(sample.get("origin")), []).append(sample["latency_ms"])
        else:
            unknown_latency += 1
        if sample.get("origin") == "corpus":
            corpus_omissions += int(row.get("corpus_omissions") or 0)
            corpus_disagreements += int(row.get("corpus_dict_ref_disagreements") or 0)
            for detail in row.get("name_details") or []:
                group = name_groups.setdefault((str(sample.get("corpus_id") or sample.get("id")), str(detail.get("zh"))), [0, 0])
                group[0] += int(detail.get("source") or 0)
                group[1] += int(detail.get("translation") or 0)
    stable_n = min(2, max_rounds) if max_rounds else 0
    stable = sum(1 for count in stable_counts.values() if stable_n and count >= stable_n)
    name_hits = sum(min(src, tgt) for src, tgt in name_groups.values())
    name_total = sum(src for src, _ in name_groups.values())
    round_rates = [f"round {i + 1}: {round_flagged[i]}/{round_denom[i]} ({round_flagged[i] / round_denom[i] * 100:.1f}%)" if round_denom[i] else f"round {i + 1}: -" for i in range(max_rounds)]
    ratios = {c: (f"{confidence_flagged[c]}/{completed} ({confidence_flagged[c] / completed * 100:.1f}%)" if completed else "-") for c in ("high", "medium", "low")}
    lines = ["# Channel translation quality report", "", f"- Samples total: {len(samples)}", f"- Filtered out (deterministic): {len(filtered_ids)}", f"- Judged (paired): {len(joined)} ({dict(Counter(str(s.get('origin')) for s, _ in joined)) or 'none'})", f"- Unprocessed: {len(samples) - len(filtered_ids) - len(joined)}", f"- Actually reviewed (semantic completed): {completed}", f"- Semantic issue rate by round: {'; '.join(round_rates) or '-'}", f"- Stable semantic issue rate (>= {stable_n} rounds): {stable}/{completed} ({stable / completed * 100:.1f}%)" if completed and stable_n else "-", f"- Posts with semantic issue by confidence: high {ratios['high']}, medium {ratios['medium']}, low {ratios['low']}", f"- Semantic issue categories: {dict(categories.most_common()) or 'none'}", f"- Term-review verdicts: {dict(verdicts.most_common()) or 'none'}; verified total: {verified_total}"]
    if any(s.get("origin") == "corpus" for s, _ in joined):
        lines.append(f"- Corpus deterministic: omissions={corpus_omissions}; dictionary-reference disagreements={corpus_disagreements} (not scored); H3 name score: {name_hits}/{name_total} ({name_hits / name_total * 100:.1f}%)" if name_total else f"- Corpus deterministic: omissions={corpus_omissions}; dictionary-reference disagreements={corpus_disagreements} (not scored); H3 name score: -")
    lines += ["", "Latency ms (sample `latency_ms`; production=delivery gap, history=translate time):"]
    for origin in sorted(latencies):
        lines.append(f"- {origin}: n={len(latencies[origin])} p50={_percentile(latencies[origin], 50)} p90={_percentile(latencies[origin], 90)}")
    lines.append(f"- unknown latency: {unknown_latency} (latency_ms null; excluded from percentiles)")
    lines += ["", "Worst examples:", ""]
    for sample, row in sorted(joined, key=lambda p: (stable_counts.get(str(p[0].get("id")), 0), ranked_scores.get(str(p[0].get("id")), 0)), reverse=True)[:8]:
        rounds = row.get("rounds") or []
        reviewed = next((r for r in rounds if r.get("semantic_state") == "done"), rounds[0] if rounds else {})
        if sample.get("origin") == "corpus":
            hits = sum(min(int(d.get("source") or 0), int(d.get("translation") or 0)) for d in row.get("name_details") or [])
            total = sum(int(d.get("source") or 0) for d in row.get("name_details") or [])
            lines.append(f"- `{sample.get('id')}` [corpus] omissions={row.get('corpus_omissions')} dictionary-reference disagreements={row.get('corpus_dict_ref_disagreements')} names={hits}/{total}")
            continue
        if not _worst_score(reviewed):
            continue
        labels = ", ".join(f"{i.get('category')}/{i.get('confidence')}" for i in reviewed.get("semantic_issues", [])) or "term conflict"
        lines.append(f"- `{sample.get('id')}` [{labels}]")
        lines.append(f"  - source: {' '.join(str(sample.get('source', '')).split())[:140]}")
        lines.append(f"  - translation: {' '.join(str(sample.get('translation', '')).split())[:140]}")
    lines += ["", _limitations(sample_rows, judgment_rows), "", f"Generated {_now_iso()} from the (uncommitted) data directory.", ""]
    out_path = args.output or (args.data_dir / "report.md")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"report written: {out_path}")
    print("\n".join(lines[:14]))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Channel translation quality sampling (offline ops tool)")
    parser.add_argument("--data-dir", type=Path, default=Path("data/channel-quality"))
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("filter").set_defaults(func=lambda a: asyncio.run(_filter_async(a)))
    p = sub.add_parser("ingest")
    p.add_argument("--corpus-dir", type=Path, required=True)
    p.set_defaults(func=cmd_ingest)
    p = sub.add_parser("translate")
    p.add_argument("--limit", type=int, default=None)
    p.add_argument("--allow-peak", action="store_true")
    p.set_defaults(func=lambda a: asyncio.run(_translate_async(a)))
    p = sub.add_parser("judge")
    p.add_argument("--samples", type=Path, default=None)
    p.add_argument("--limit", type=int, default=50)
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--allow-peak", action="store_true")
    p.set_defaults(func=lambda a: asyncio.run(_judge_async(a)))
    p = sub.add_parser("report")
    p.add_argument("--samples", type=Path, default=None)
    p.add_argument("--output", type=Path, default=None)
    p.set_defaults(func=cmd_report)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
