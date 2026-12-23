#!/usr/bin/env python3
"""Offline channel-translation quality evaluation (operations tool). Two lines share production paths: production/seed samples (no reference) and corpus samples from a private directory outside every worktree (plus reference-gated deterministic checks). Samples and reports stay in ``--data-dir``; LLM config comes from ``WUWATERM_OPENAI_*``."""

from __future__ import annotations
from contextlib import asynccontextmanager
import argparse
import asyncio
import hashlib
import json
import math
import os
import sys
import time
from collections import Counter
from datetime import datetime, timezone
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from wuwaterm.segmentation import SEGMENT_LIMIT, segment_text

SCHEMA = "channel-sample-v1"
PEAK_WINDOWS = ((1, 4), (6, 10))  # UTC hours Mon-Fri, DeepSeek peak
STABLE_MIN_ROUNDS = 2


def _limitations(sample_rows, judgment_rows) -> str:
    translate_models = sorted({str(r.get("model")) for r in sample_rows if r.get("model")})
    judge_models = sorted({str(r.get("model")) for r in judgment_rows if r.get("model")})
    return f"Limitations: translate model(s): {', '.join(translate_models) or 'not recorded'}; judge model(s): {', '.join(judge_models) or 'not recorded'}; when both tracks use the same model, semantic review has a self-evaluation bias, and production may use a different gateway model."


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


def chunk_source(source: str, limit: int = SEGMENT_LIMIT) -> list[str]:
    """Pack paragraphs/sentences into chunks of at most ``limit`` chars (Core segmentation cuts oversize paragraphs at sentence boundaries)."""
    return [chunk for chunk in (source[s.start : s.end].strip() for s in segment_text(source, limit)) if chunk]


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


def name_counts(source: str, translation: str, names, direction: str) -> list[dict]:
    """Per-name counts for one direction ("en" = zh->en, "zh" = en->zh); spellings of a name merge by summing."""
    details = []
    for name in names or []:
        zh = str(name.get("zh", ""))
        en_forms = name.get("en") or []
        en_forms = [str(f) for f in ([en_forms] if isinstance(en_forms, str) else en_forms) if f]
        if direction == "zh":
            src_forms, tgt_forms = en_forms, [zh] if zh else []
        else:
            src_forms, tgt_forms = [zh] if zh else [], en_forms
        details.append(
            {
                "zh": zh,
                "source": sum(source.count(f) for f in src_forms),
                "translation": sum(translation.count(f) for f in tgt_forms),
            }
        )
    return details


def h3_name_score(documents) -> tuple[int, int]:
    """(hits, total) over (source, translation, names, direction) documents: per name, min(source count, translation count)."""
    hits = total = 0
    for source, translation, names, direction in documents:
        for detail in name_counts(source, translation, names, direction):
            hits += min(detail["source"], detail["translation"])
            total += detail["source"]
    return hits, total


def _official_hits(translator, text: str) -> set[tuple[str, str]]:
    locked = translator.lock_terms(text)
    return {(zh, en) for _, zh, en in locked.locks}


@asynccontextmanager
async def make_backend(data_dir: Path):
    """Run the pinned HTTP API against the evaluation snapshot, without a socket."""
    import secrets
    from dataclasses import replace
    from tempfile import TemporaryDirectory

    import httpx
    from wuwaterm_api.app import create_app
    from wuwaterm_api.auth import DeviceStore, TOKEN_SCHEME
    from wuwaterm_api.settings import ApiSettings
    from wuwaterm_telegram.core_backend import HttpCoreBackend

    db_path = data_dir / "terms.db"
    if not db_path.is_file():
        raise SystemExit(f"missing terms database: {db_path}")
    with TemporaryDirectory() as tmp:
        settings = replace(
            ApiSettings.from_env(), db_path=db_path,
            knowledge_db_path=data_dir / "knowledge.db",
            device_db_path=Path(tmp) / "devices.db",
        )
        devices = DeviceStore(settings.device_db_path)
        devices.initialize()
        secret = secrets.token_hex(32)
        device = devices.issue("evaluation", ["meta", "translate"], secret=secret)
        app = create_app(settings, device_store=devices)
        async with app.router.lifespan_context(app):
            backend = HttpCoreBackend(
                "https://evaluation.invalid", transport=httpx.ASGITransport(app=app),
                api_token=f"{TOKEN_SCHEME}.{device.device_id}.{secret}",
                timeout_seconds=settings.request_timeout_seconds,
            )
            try:
                yield backend, app.state.translator
            finally:
                await backend.aclose()


def _classify_history_post(text: str, text_limit: int | None = None):
    """Production preprocessing + classification via channel._classify_post."""
    _ensure_src()
    from html import escape
    from types import SimpleNamespace
    from wuwaterm_telegram.bot import BotConfig
    from wuwaterm_telegram.channel import _classify_post
    from wuwaterm_telegram.telegram_html import normalize_telegram_html

    config = BotConfig() if text_limit is None else BotConfig(channel_text_limit=text_limit)
    state = SimpleNamespace(
        raw_plain=text,
        raw_html=normalize_telegram_html(escape(text)),
        had_raw_html=True,
        plain="",
        html_text=None,
        pipeline_plain="",
        to_chinese=False,
        direction="unknown",
        config=config,
        length_limit=config.channel_text_limit,
        event=lambda *a, **k: None,
        exit=lambda *a, **k: object(),
    )
    if _classify_post(state) is not None:
        return None
    runtime = SimpleNamespace(llm_calls_per_minute=config.channel_llm_calls_per_minute)
    return state.pipeline_plain, state.html_text, runtime, state.to_chinese, state.direction


def cmd_ingest(args) -> int:
    _ensure_src()
    out_path = args.data_dir / "corpus.jsonl"
    files = sorted(args.corpus_dir.rglob("*.jsonl")) if args.corpus_dir.is_dir() else []
    files = [p for p in files if p.resolve() != out_path.resolve()]
    if not files:
        raise SystemExit(f"no .jsonl corpus files under: {args.corpus_dir}")
    rows: list[dict] = []
    for path in files:
        for document in _read_jsonl(path):
            source = str(document.get("source", ""))
            # Size zh->en chunks so the translation fits SEGMENT_LIMIT (measurement in README); the length gate is lifted only to read the production direction of the whole document.
            classified = _classify_history_post(source, text_limit=len(source))
            limit = int(SEGMENT_LIMIT // 4.5) if classified and classified[4] == "to_en" else SEGMENT_LIMIT
            for index, chunk in enumerate(chunk_source(source, limit)):
                rows.append(
                    {
                        "id": f"{document['id']}#{index}",
                        "corpus_id": str(document["id"]),
                        "set": document.get("set"),
                        "level": document.get("level"),
                        "source": chunk,
                        "reference": document.get("reference"),
                        "names": document.get("names"),
                    }
                )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows), encoding="utf-8")
    print(f"ingested documents={len({r['corpus_id'] for r in rows})} chunks={len(rows)} -> {out_path}")
    return 0


async def _translate_like_production(backend, plain: str, html_text: str, runtime, to_chinese: bool):
    """Production path: plan via _plan_operation and call _translate_channel_input as in its call site."""
    from wuwaterm.application import OperationExecutionBudget
    from wuwaterm_telegram.channel import _plan_channel_calls, _translate_channel_input
    from wuwaterm_telegram.telegram_html import strip_telegram_html

    plan = _plan_channel_calls(runtime, plain, html_text)
    budget = OperationExecutionBudget(
        max_total_calls=plan.required_calls,
        max_corrective_calls=plan.max_corrective_calls,
        max_corrective_calls_per_segment=plan.max_corrective_per_segment,
    )
    with budget.activate():
        text, parse_mode, mode = await _translate_channel_input(
            plain,
            html_text,
            to_chinese=to_chinese,
            before_llm_call=lambda: None,
            allow_plain_fallback=plan.allow_plain_fallback,
            execution_budget=budget,
            planned_html_segments=plan.html_segments,
            planned_plain_segments=plan.plain_segments,
            http_backend=backend,
        )
    return (strip_telegram_html(text) if parse_mode == "HTML" else text), mode


async def _translate_async(args) -> int:
    _ensure_src()
    _guard_peak(args.allow_peak)
    from wuwaterm.application import LLMTranslationError
    from wuwaterm_telegram.review_backend import STOP_CODES

    posts = _read_jsonl(args.data_dir / "posts.jsonl")
    corpus_rows = _read_jsonl(args.data_dir / "corpus.jsonl")
    out_path = args.data_dir / "samples.jsonl"
    done_ids = {str(r["id"]) for r in _read_jsonl(out_path) if r.get("id")}
    recent = sorted(posts, key=lambda r: int(r["post_id"]), reverse=True)
    todo = [
        {
            "id": str(c["id"]),
            "origin": "corpus",
            "post_date": None,
            "source_text": str(c.get("source", "")),
            "reference": c.get("reference"),
            "names": c.get("names"),
            "corpus_id": c.get("corpus_id"),
            "set": c.get("set"),
            "level": c.get("level"),
        }
        for c in corpus_rows
        if str(c["id"]) not in done_ids
    ]
    todo += [
        {
            "id": f"post:{p['post_id']}",
            "origin": "history",
            "post_date": p.get("post_date"),
            "source_text": str(p.get("text", "")),
            "reference": None,
            "names": None,
            "corpus_id": None,
            "set": None,
            "level": None,
        }
        for p in recent
        if f"post:{p['post_id']}" not in done_ids
    ]
    todo = todo[: args.limit] if args.limit is not None else todo
    translated = skipped = 0
    failed, stopped_at, consec_failed = Counter(), None, 0
    async with make_backend(args.data_dir) as (backend, translator):
        meta = await backend.probe_capabilities()
        for item in todo:
            classified = _classify_history_post(item["source_text"])
            if classified is None:
                skipped += 1
                continue
            plain, html_text, runtime, to_chinese, direction = classified
            started = time.monotonic()
            try:
                translated_text, mode = await _translate_like_production(backend, plain, html_text, runtime, to_chinese)
            except LLMTranslationError as exc:
                reason = str(getattr(exc, "reason", "") or "unknown")
                failed[reason] += 1
                consec_failed += 1
                if reason in STOP_CODES:
                    stopped_at = item["id"]
                    print(f"quota stop at {stopped_at}: reason={reason}")
                    break
                if consec_failed >= 3:
                    stopped_at = item["id"]
                    print(f"consecutive failure stop at {stopped_at}: reason={reason}")
                    break
                continue
            _append_jsonl(
                out_path,
                {
                    "schema": SCHEMA,
                    "origin": item["origin"],
                    "id": item["id"],
                    "edit": False,
                    "post_date": item["post_date"],
                    "delivered_at": _now_iso(),
                    "latency_ms": int((time.monotonic() - started) * 1000),
                    "direction": direction,
                    "mode": mode,
                    "official_terms": len(_official_hits(translator, plain)),
                    "model": os.getenv("WUWATERM_OPENAI_MODEL") or None,
                    "source": plain,
                    "translation": translated_text,
                    "reference": item["reference"],
                    "names": item["names"],
                    "corpus_id": item["corpus_id"],
                    "set": item["set"],
                    "level": item["level"],
                    "core_version": meta.service_version,
                    "bot_version": _bot_version(),
                },
            )
            translated, consec_failed = translated + 1, 0
    print(
        f"translated={translated} skipped={skipped} failed={dict(failed)}"
        + (f" stopped_at={stopped_at}" if stopped_at else "")
    )
    return 1 if stopped_at or failed else 0


def _latest_by_id(rows: list[dict]) -> list[dict]:
    latest: dict[str, tuple[tuple, dict]] = {}
    for index, row in enumerate(rows):
        row_id = str(row.get("id", ""))
        key = (str(row.get("delivered_at", "")), index)
        if row_id and (row_id not in latest or key > latest[row_id][0]):
            latest[row_id] = (key, row)
    return [row for _, row in sorted(latest.values(), key=lambda e: e[0][1])]


def _round_is_done(round_row: dict | None) -> bool:
    return bool(round_row) and round_row.get("semantic_state") == "done"


def _rounds_by_index(rounds) -> dict[int, dict]:
    indexed: dict[int, dict] = {}
    for row in rounds or []:
        if isinstance(row, dict) and type(row.get("round")) is int and row["round"] >= 0:
            indexed[row["round"]] = row
    return indexed


def _merged_rounds(rounds, updates: dict[int, dict] | None = None) -> list[dict]:
    by_index = _rounds_by_index(rounds)
    if updates:
        by_index.update(updates)
    return [by_index[round_no] for round_no in sorted(by_index)]


def _content_fingerprint(source: str, target: str, direction: str) -> str:
    payload = json.dumps([source, target, direction], ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def _sample_identity(sample: dict) -> tuple[str, object, str]:
    direction = "zh" if sample.get("direction") == "to_zh" else "en"
    fingerprint = _content_fingerprint(
        str(sample.get("source", "")), str(sample.get("translation", "")), direction
    )
    return str(sample["id"]), sample.get("delivered_at"), fingerprint


def _judgment_index(rows: list[dict]) -> dict[tuple[str, object, str], dict]:
    index: dict[tuple[str, object, str], dict] = {}
    for row in rows:
        sample_id = row.get("id")
        fingerprint = row.get("content_fingerprint")
        if not sample_id or not isinstance(fingerprint, str) or not fingerprint:
            continue
        index[(str(sample_id), row.get("sample_version"), fingerprint)] = row
    return index


def _missing_round_numbers(row: dict | None, rounds_required: int) -> list[int]:
    if not row or row.get("unreviewable"):
        return []
    by_index = _rounds_by_index(row.get("rounds"))
    return [round_no for round_no in range(rounds_required) if not _round_is_done(by_index.get(round_no))]


def _judgment_complete(row: dict | None, rounds_required: int) -> bool:
    return bool(row) and (bool(row.get("unreviewable")) or not _missing_round_numbers(row, rounds_required))


def _record_judgment(
    judged_path: Path,
    sample: dict,
    *,
    sample_id: str,
    version,
    fingerprint: str,
    direction: str,
    official_terms: int | None,
    model: str | None,
    rounds: list[dict],
    unreviewable: bool,
    unreviewable_reason: str | None,
) -> None:
    omissions, disagreements = None, None
    if sample.get("origin") == "corpus":
        omissions, disagreements = reference_gated_conflicts(
            rounds[0]["term_findings"] if rounds else [], str(sample.get("reference") or ""), direction
        )
    _append_jsonl(
        judged_path,
        {
            "id": sample_id,
            "origin": sample.get("origin"),
            "sample_version": version,
            "content_fingerprint": fingerprint,
            "corpus_id": sample.get("corpus_id"),
            "set": sample.get("set"),
            "judged_at": _now_iso(),
            "direction": direction,
            "official_terms": official_terms,
            "model": model,
            "rounds": rounds,
            "corpus_omissions": omissions,
            "corpus_dict_ref_disagreements": disagreements,
            "unreviewable": unreviewable,
            "unreviewable_reason": unreviewable_reason,
        },
    )


async def _judge_async(args) -> int:
    _ensure_src()
    _guard_peak(args.allow_peak)
    if args.rounds < 1:
        raise SystemExit("--rounds must be at least 1")
    from wuwaterm_telegram.core_backend import CAP_SEMANTIC_REVIEW
    from wuwaterm_telegram.review_backend import STOP_CODES
    from wuwaterm_telegram.core_backend import HttpReviewBackend
    from wuwaterm_telegram.review_flow import MAX_REVIEW_PAIRS, run_review
    from wuwaterm_telegram.review_model import PAIR_READY

    samples = _latest_by_id(_read_jsonl(args.samples or (args.data_dir / "samples.jsonl")))
    judged_path = args.data_dir / "judgments.jsonl"
    judgment_index = _judgment_index(_read_jsonl(judged_path))
    done = failed = unreviewable_n = 0
    stopped_at, model = None, os.getenv("WUWATERM_OPENAI_MODEL") or None
    async with make_backend(args.data_dir) as (backend, translator):
        meta = await backend.probe_capabilities()
        if CAP_SEMANTIC_REVIEW not in meta.capabilities:
            raise SystemExit(
                f"semantic review capability {CAP_SEMANTIC_REVIEW} is not available; configure WUWATERM_SEMANTIC_REVIEW_ENABLED=1 and the LLM settings for the local judge backend"
            )
        review_backend = HttpReviewBackend(backend)
        for sample in samples:
            sample_id, source, target = (
                str(sample["id"]),
                str(sample.get("source", "")),
                str(sample.get("translation", "")),
            )
            version = sample.get("delivered_at")
            direction = "zh" if sample.get("direction") == "to_zh" else "en"
            fingerprint = _content_fingerprint(source, target, direction)
            existing = judgment_index.get((sample_id, version, fingerprint))
            if _judgment_complete(existing, args.rounds):
                continue
            if done >= args.limit:
                break
            recorded_terms = sample.get("official_terms")
            official_terms = recorded_terms if type(recorded_terms) is int else len(_official_hits(translator, source))
            ready = [p for p in review_backend.plan_pairs(source, target) if p.status == PAIR_READY]
            unreviewable_reason = (
                "no ready pair"
                if not ready
                else f"more than {MAX_REVIEW_PAIRS} ready pairs"
                if len(ready) > MAX_REVIEW_PAIRS
                else None
            )
            unreviewable = unreviewable_reason is not None
            existing_rounds = [] if unreviewable else ((existing or {}).get("rounds") or [])
            existing_by_index = _rounds_by_index(existing_rounds)
            pending = (
                []
                if unreviewable
                else [
                    round_no
                    for round_no in range(args.rounds)
                    if not _round_is_done(existing_by_index.get(round_no))
                ]
            )
            updates: dict[int, dict] = {}
            stop_code = None
            for round_no in pending:
                started = time.monotonic()
                report = await run_review(review_backend, source, target, direction)
                if report.stopped_code in STOP_CODES:
                    stop_code = report.stopped_code
                    break
                updates[round_no] = {
                    "round": round_no,
                    "model": model,
                    "elapsed_ms": int((time.monotonic() - started) * 1000),
                    "semantic_state": report.semantic_state,
                    "stopped_code": report.stopped_code,
                    "term_verified": report.term_matches_verified,
                    "term_error": report.term_track_error,
                    "term_findings": [
                        {
                            "verdict": f.verdict,
                            "reason": f.reason,
                            "candidates": [list(c) for c in f.candidates],
                            "source_excerpt": f.source_span.text if f.source_span else None,
                            "target_excerpt": f.target_span.text if f.target_span else None,
                        }
                        for f in report.term_findings
                    ],
                    "semantic_issues": [
                        {
                            "category": i.category,
                            "confidence": i.confidence,
                            "rationale": i.rationale,
                            "source_excerpt": i.source_excerpt,
                            "target_excerpt": i.target_excerpt,
                        }
                        for i in report.issues
                    ],
                }
            rounds = _merged_rounds(existing_rounds, updates)
            if stop_code:
                stopped_at = sample_id
                if updates:
                    _record_judgment(
                        judged_path,
                        sample,
                        sample_id=sample_id,
                        version=version,
                        fingerprint=fingerprint,
                        direction=direction,
                        official_terms=official_terms,
                        model=model,
                        rounds=rounds,
                        unreviewable=unreviewable,
                        unreviewable_reason=unreviewable_reason,
                    )
                print(f"quota stop at {sample_id}: code={stop_code}")
                break
            _record_judgment(
                judged_path,
                sample,
                sample_id=sample_id,
                version=version,
                fingerprint=fingerprint,
                direction=direction,
                official_terms=official_terms,
                model=model,
                rounds=rounds,
                unreviewable=unreviewable,
                unreviewable_reason=unreviewable_reason,
            )
            done += not unreviewable
            unreviewable_n += bool(unreviewable)
            merged_by_index = _rounds_by_index(rounds)
            failed += not unreviewable and any(
                not _round_is_done(merged_by_index.get(round_no)) for round_no in range(args.rounds)
            )
    print(f"judged={done} unreviewable={unreviewable_n} failed={failed}")
    return 1 if stopped_at or failed else 0


def _percentile(values: list[int], pct: float) -> int | None:
    return sorted(values)[max(0, math.ceil(pct / 100 * len(values)) - 1)] if values else None


def _rate(k: int, n: int) -> str:
    return f"{k}/{n} ({k / n * 100:.1f}%)" if n else "-"


def _latency_lines(title: str, rows: list[dict]) -> list[str]:
    """Latency lines by sample origin over ``rows`` alone: semantic review progress cannot shrink the denominator."""
    latencies: dict[str, list[int]] = {}
    missing: Counter = Counter()
    for row in rows:
        origin = str(row.get("origin") or "unknown")
        latency = row.get("latency_ms")
        if type(latency) is int:
            latencies.setdefault(origin, []).append(latency)
        else:
            missing[origin] += 1
    lines = [title]
    for origin in sorted(set(latencies) | set(missing)):
        values = latencies.get(origin, [])
        lines.append(
            f"- {origin}: n={len(values)} p50={_percentile(values, 50)} p90={_percentile(values, 90)} "
            f"p95={_percentile(values, 95)} missing={missing.get(origin, 0)}"
        )
    if len(lines) == 1:
        lines.append("- none")
    return lines


def _worst_score(round_row: dict) -> int:
    return sum(
        {"high": 3, "medium": 2, "low": 1}.get(str(i.get("confidence")), 1)
        for i in round_row.get("semantic_issues", [])
    ) + 2 * sum(1 for f in round_row.get("term_findings", []) if f.get("verdict") == "confirmed_conflict")


def cmd_report(args) -> int:
    delivery_rows = _read_jsonl(args.samples or (args.data_dir / "samples.jsonl"))
    sample_rows = _latest_by_id(delivery_rows)
    samples = {str(r["id"]): r for r in sample_rows}
    judgment_rows = _read_jsonl(args.data_dir / "judgments.jsonl")
    judgment_index = _judgment_index(judgment_rows)
    joined = []
    for sample in sample_rows:
        row = judgment_index.get(_sample_identity(sample))
        if row is not None:
            joined.append((sample, row))
    categories, confidence_flagged = Counter(), Counter()
    term_by_tag = {True: [Counter(), 0, 0], False: [Counter(), 0, 0], None: [Counter(), 0, 0]}
    max_rounds = max(
        (
            max((row["round"] + 1 for row in _merged_rounds(judgment.get("rounds"))), default=0)
            for _, judgment in joined
        ),
        default=0,
    )
    round_denom = [0] * max_rounds
    round_flagged = [0] * max_rounds
    stable_n = STABLE_MIN_ROUNDS
    stable_counts, done_round_counts, ranked_scores = {}, {}, {}
    name_docs = []
    completed = unreviewable = 0
    unreviewable_by_reason = Counter()
    corpus_omissions = corpus_disagreements = term_not_evaluable = corpus_term_rows = 0
    for sample, row in joined:
        if row.get("unreviewable"):
            unreviewable += 1
            unreviewable_by_reason[str(row.get("unreviewable_reason") or "unknown")] += 1
            continue
        rounds = _merged_rounds(row.get("rounds"))
        first = rounds[0] if rounds else {}
        done_rounds = [r for r in rounds if _round_is_done(r)]
        completed += bool(done_rounds)
        done_round_counts[str(sample.get("id"))] = len(done_rounds)
        reviewed = done_rounds[0] if done_rounds else {}
        stable_counts[str(sample.get("id"))] = sum(1 for r in done_rounds if r.get("semantic_issues"))
        ranked_scores[str(sample.get("id"))] = _worst_score(reviewed)
        for round_row in rounds:
            round_no = round_row["round"]
            if round_row.get("semantic_state") == "done" and 0 <= round_no < max_rounds:
                round_denom[round_no] += 1
                round_flagged[round_no] += bool(round_row.get("semantic_issues"))
        for issue in reviewed.get("semantic_issues", []):
            categories[str(issue.get("category"))] += 1
        for confidence in {i.get("confidence") for i in reviewed.get("semantic_issues", [])}:
            confidence_flagged[str(confidence)] += 1
        recorded_terms = row.get("official_terms")
        tag = term_by_tag[recorded_terms >= 1 if type(recorded_terms) is int else None]
        tag[1] += int(first.get("term_verified") or 0)
        tag[2] += 1
        for finding in first.get("term_findings", []):
            tag[0][(str(finding.get("verdict")), str(finding.get("reason")))] += 1
        term_evaluable = not (
            first.get("term_findings") and all(f.get("reason") == "no_target_region" for f in first["term_findings"])
        )
        term_not_evaluable += not term_evaluable
        if sample.get("origin") == "corpus":
            if term_evaluable:
                corpus_term_rows += 1
                corpus_omissions += int(row.get("corpus_omissions") or 0)
                corpus_disagreements += int(row.get("corpus_dict_ref_disagreements") or 0)
            src, tgt = str(sample.get("source", "")), str(sample.get("translation", ""))
            name_docs.append((src, tgt, sample.get("names"), "zh" if sample.get("direction") == "to_zh" else "en"))
    stable_eligible = sum(1 for count in done_round_counts.values() if count >= stable_n)
    stable = sum(
        1
        for sample_id, count in stable_counts.items()
        if done_round_counts.get(sample_id, 0) >= stable_n and count >= stable_n
    )
    name_hits, name_total = h3_name_score(name_docs)
    round_rates = [f"round {i + 1}: {_rate(round_flagged[i], round_denom[i])}" for i in range(max_rounds)]
    ratios = {c: _rate(confidence_flagged[c], completed) for c in ("high", "medium", "low")}
    lines = [
        "# Channel translation quality report",
        "",
        f"- Samples total: {len(samples)}",
        f"- Judged (paired): {len(joined)} ({dict(Counter(str(s.get('origin')) for s, _ in joined)) or 'none'})",
        f"- Unprocessed: {len(samples) - len(joined)}",
        f"- Actually reviewed (semantic completed): {completed}",
        f"- Unreviewable: {unreviewable} ({dict(unreviewable_by_reason.most_common()) or 'none'})",
        f"- Semantic issue rate by round: {'; '.join(round_rates) or '-'}",
        f"- Stable semantic issue rate (>= {stable_n} completed rounds, n={stable_eligible}): {_rate(stable, stable_eligible)}",
        f"- Posts with semantic issue by confidence (first completed round): high {ratios['high']}, medium {ratios['medium']}, low {ratios['low']}",
        f"- Semantic issue categories (first completed round): {dict(categories.most_common()) or 'none'}",
        f"- Term-review verdicts (official_terms >= 1, n={term_by_tag[True][2]}): {dict(term_by_tag[True][0].most_common()) or 'none'}; verified total: {term_by_tag[True][1]}",
        f"- Term-review verdicts (official_terms = 0, n={term_by_tag[False][2]}): {dict(term_by_tag[False][0].most_common()) or 'none'}; verified total: {term_by_tag[False][1]}",
        f"- Term-review verdicts (official_terms unknown, n={term_by_tag[None][2]}): {dict(term_by_tag[None][0].most_common()) or 'none'}; verified total: {term_by_tag[None][1]}",
        f"- Term-review evaluable findings (excluding not_evaluated findings): {sum(c for counter, _, _ in term_by_tag.values() for (v, _), c in counter.items() if v != 'not_evaluated')}",
        f"- Term-track not-evaluable rows (all findings no_target_region): {term_not_evaluable}",
    ]
    if any(s.get("origin") == "corpus" for s, _ in joined):
        lines.append(
            f"- Corpus deterministic: omissions={corpus_omissions} over {corpus_term_rows} term-evaluable corpus rows; dictionary-reference disagreements={corpus_disagreements} (not scored); H3 name score: {_rate(name_hits, name_total)}"
        )
    lines += [""]
    lines += _latency_lines(
        "Latency ms, every delivery (independent of semantic review; production=delivery gap, history=translate time; missing = latency_ms null):",
        delivery_rows,
    )
    lines += _latency_lines(
        "Latency ms, per-post latest version (the rows joined with judgments):",
        sample_rows,
    )
    lines += ["", "Worst examples:", ""]
    for sample, row in sorted(
        joined,
        key=lambda p: (stable_counts.get(str(p[0].get("id")), 0), ranked_scores.get(str(p[0].get("id")), 0)),
        reverse=True,
    )[:8]:
        rounds = row.get("rounds") or []
        reviewed = next((r for r in rounds if r.get("semantic_state") == "done"), {})
        if sample.get("origin") == "corpus":
            doc_direction = "zh" if sample.get("direction") == "to_zh" else "en"
            src, tgt = str(sample.get("source", "")), str(sample.get("translation", ""))
            hits, total = h3_name_score([(src, tgt, sample.get("names"), doc_direction)])
            lines.append(
                f"- `{sample.get('id')}` [corpus] omissions={row.get('corpus_omissions')} dictionary-reference disagreements={row.get('corpus_dict_ref_disagreements')} names={hits}/{total}"
            )
            continue
        if not _worst_score(reviewed):
            continue
        labels = (
            ", ".join(f"{i.get('category')}/{i.get('confidence')}" for i in reviewed.get("semantic_issues", []))
            or "term conflict"
        )
        lines.append(f"- `{sample.get('id')}` [{labels}]")
        lines.append(f"  - source: {' '.join(str(sample.get('source', '')).split())[:140]}")
        lines.append(f"  - translation: {' '.join(str(sample.get('translation', '')).split())[:140]}")
    lines += [
        "",
        _limitations(sample_rows, judgment_rows),
        "",
        f"Generated {_now_iso()} from the (uncommitted) data directory.",
        "",
    ]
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
