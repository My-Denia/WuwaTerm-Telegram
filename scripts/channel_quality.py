#!/usr/bin/env python3
"""Offline channel-translation quality sampling (operations tool).
Fetches a channel's web-preview history, keeps posts hitting enough distinct
official terms, translates them via the production ``CoreBackend`` path,
judges samples (term/structure checks + ``semantic_review``), and writes a
markdown report. Corpora stay in ``--data-dir``; the username is CLI-only.
Backend: ``LocalCoreBackend`` over a copied production DB — same protocol as
production HttpCoreBackend, without a second local API process. LLM config
comes from the environment only (``WUWATERM_OPENAI_*``; judge also needs
``WUWATERM_SEMANTIC_REVIEW_ENABLED=1``).
"""
from __future__ import annotations
import argparse
import asyncio
import json
import math
import os
import re
import sys
import time
import urllib.request
from collections import Counter
from datetime import datetime, timezone
from html.parser import HTMLParser
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
SCHEMA = "channel-sample-v1"
DEFAULT_MIN_TERMS = 2
PEAK_WINDOWS = ((1, 4), (6, 10))  # UTC hours Mon-Fri, DeepSeek peak
QUOTA_MARKERS = ("429", "rate_limit", "rate_limited", "usage", "quota", "budget_exhausted", "llm_budget")
_CJK_RE = re.compile(r"[\u3400-\u9fff\uf900-\ufaff]+")
_WORD_RE = re.compile(r"[A-Za-z][A-Za-z'\-]*")
_UA = "Mozilla/5.0 (X11; Linux x86_64) WuwaTerm-ChannelQuality/1.0"
def _limitations() -> str:
    model = os.getenv("WUWATERM_OPENAI_MODEL", "").strip() or "not configured (WUWATERM_OPENAI_MODEL unset)"
    return (
        f"Limitations: the model configured here (WUWATERM_OPENAI_MODEL={model}) serves both "
        "history translation and semantic review, while production uses the production "
        "gateway's model, which may differ; when both are DeepSeek models, semantic "
        "review has a self-evaluation bias.")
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
def _quota_like(exc: BaseException) -> bool:
    text = f"{getattr(exc, 'code', '')} {exc}".lower()
    return any(m in text for m in QUOTA_MARKERS)
def _cjk(text: str) -> int:
    return sum(1 for ch in text if "\u3400" <= ch <= "\u9fff" or "\uf900" <= ch <= "\ufaff")
def _target_lang(sample: dict) -> str:
    return "zh" if sample.get("direction") == "to_zh" else "en"
def _bot_version() -> str:
    try:
        return version("wuwaterm-telegram")
    except PackageNotFoundError:
        return "unknown"
def _summary(text: object, width: int = 90) -> str:
    return " ".join(str(text).split())[:width]
class _PreviewParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.posts: list[dict] = []
        self._stack: list[tuple[str, str]] = []
        self._post: dict | None = None
        self._parts: list[str] = []
    def _in_text(self) -> bool:
        return any(kind == "text" for _, kind in self._stack)
    def handle_starttag(self, tag, attrs):
        attr = dict(attrs)
        kind = "other"
        if tag == "div" and attr.get("data-post"):
            kind = "post"
            self._post = {"post_id": int(attr["data-post"].rsplit("/", 1)[-1]), "post_date": None}
            self._parts = []
        elif self._post is not None and "tgme_widget_message_text" in (attr.get("class") or "").split():
            kind = "text"
        if tag == "time" and self._post is not None and attr.get("datetime"):
            self._post["post_date"] = attr["datetime"]
        if self._in_text() and (tag == "br" or (tag in ("p", "div") and self._parts)):
            self._parts.append("\n")
        self._stack.append((tag, kind))
    def handle_endtag(self, tag):
        kind = next((k for t, k in reversed(self._stack) if t == tag), "other")
        for index in range(len(self._stack) - 1, -1, -1):
            if self._stack[index][0] == tag:
                del self._stack[index:]
                break
        if self._in_text() and tag in ("p", "div"):
            self._parts.append("\n")
        if kind in ("text", "post") and self._post is not None:
            if kind == "text":
                self._parts.append("\n")
            else:
                text = re.sub(r"\n{3,}", "\n\n", re.sub(r"[ \t]+\n", "\n", "".join(self._parts))).strip()
                if text:
                    self._post["text"] = text
                    self.posts.append(self._post)
                self._post, self._parts = None, []
    def handle_data(self, data):
        if self._in_text():
            self._parts.append(data)
def parse_posts_html(html: str) -> list[dict]:
    parser = _PreviewParser()
    parser.feed(html)
    return parser.posts
def _fetch_page(url: str) -> str:
    request = urllib.request.Request(url, headers={"User-Agent": _UA})
    with urllib.request.urlopen(request, timeout=30) as response:
        return response.read().decode("utf-8", "replace")
def _page_progress(page_ids, known, counts):
    """Fold one fetched page into known ids; return (fresh ids, next cursor).
    Pages repeat pinned posts, so ids seen on more than one page are excluded
    from the cursor candidates."""
    for pid in page_ids:
        counts[pid] += 1
    fresh = [pid for pid in page_ids if pid not in known]
    repeated = {pid for pid, c in counts.items() if c >= 2}
    candidates = [pid for pid in fresh if pid not in repeated]
    known.update(fresh)
    return fresh, (min(candidates) if candidates else None)
def cmd_fetch(args) -> int:
    out_path = args.data_dir / "posts.jsonl"
    known = {int(r["post_id"]) for r in _read_jsonl(out_path)}
    known_min = min(known) if known else None
    counts: Counter[int] = Counter()
    fresh: list[dict] = []
    before: int | None = None
    first = True
    while True:
        if not first:
            time.sleep(1.5)
        first = False
        url = f"https://t.me/s/{args.channel}" + (f"?before={before}" if before else "")
        page = parse_posts_html(_fetch_page(url))
        page_ids = [int(p["post_id"]) for p in page]
        if not page_ids:
            break
        fresh_ids, cursor = _page_progress(page_ids, known, counts)
        fresh.extend(p for p in page if int(p["post_id"]) in set(fresh_ids))
        if known_min is not None and min(page_ids) <= known_min:
            break
        if cursor is None:
            if before is None and known_min is not None and min(page_ids) > known_min:
                before = min(page_ids)
                continue
            break
        if cursor <= 1:
            break
        before = cursor
    for post in fresh:
        _append_jsonl(out_path, post)
    print(f"fetched {len(fresh)} new posts; total: {len(known)}")
    return 0
def make_backend(data_dir: Path):  # same construction as bot.py local mode
    src = Path(__file__).resolve().parent.parent / "src"
    if src.is_dir() and str(src) not in sys.path:
        sys.path.insert(0, str(src))
    from wuwaterm.application import build_term_service, build_translator
    from wuwaterm_telegram.core_backend import LocalCoreBackend
    db_path = data_dir / "terms.db"
    if not db_path.exists():
        raise SystemExit(f"missing terms database: {db_path}")
    service = build_term_service(db_path)
    knowledge = data_dir / "knowledge.db"
    translator = build_translator(db_path, service=service, knowledge_db_path=knowledge if knowledge.exists() else None)
    return LocalCoreBackend(service, translator)
def _candidates(text: str) -> set[str]:
    seen: set[str] = set()
    for run in _CJK_RE.findall(text):
        for size in (2, 3, 4, 5, 6):
            for i in range(len(run) - size + 1):
                seen.add(run[i:i + size].casefold())
    words = _WORD_RE.findall(text)
    seen.update(w.casefold() for w in words if len(w) >= 2)
    for size in (2, 3):
        for i in range(len(words) - size + 1):
            seen.add(" ".join(words[i:i + size]).casefold())
    return seen
async def _official_hits(backend, text: str, cache: dict) -> set[tuple[str, str]]:
    # lookup_exact (not lookup_terms): exact official form per candidate.
    # Distinct hits key on the (zh, en) pair reconstructed from the candidate.
    hits: set[tuple[str, str]] = set()
    for candidate in _candidates(text):
        if candidate not in cache:
            is_latin = not _cjk(candidate)
            official = await backend.lookup_exact(candidate, to_chinese=is_latin)
            key = ((official, candidate) if is_latin else (candidate, official.casefold())) if official else None
            cache[candidate] = frozenset({key}) if key else frozenset()
        hits.update(cache[candidate])
    return hits
async def _filter_async(args) -> int:
    posts = _read_jsonl(args.data_dir / "posts.jsonl")
    backend, cache = make_backend(args.data_dir), {}
    kept, kept_ex, rej_ex, histogram = [], [], [], Counter()
    try:
        for post in posts:
            hits = await _official_hits(backend, str(post.get("text", "")), cache)
            histogram[min(len(hits), 9)] += 1
            if len(hits) >= DEFAULT_MIN_TERMS:
                kept.append(post)
                if len(kept_ex) < 10:
                    kept_ex.append(_summary(post.get("text", "")))
            elif len(rej_ex) < 10:
                rej_ex.append(_summary(post.get("text", "")))
    finally:
        await backend.aclose()
    kept_path = args.data_dir / "kept.jsonl"
    kept_path.write_text("".join(json.dumps(r, ensure_ascii=False) + "\n" for r in kept), encoding="utf-8")
    print(f"total={len(posts)} kept={len(kept)} rejected={len(posts) - len(kept)} min_terms={DEFAULT_MIN_TERMS} lookups={len(cache)}")
    print("hits histogram (9=>=9):", dict(sorted(histogram.items())))
    print("kept examples:")
    for line in kept_ex:
        print(f"  + {line}")
    print("rejected examples:")
    for line in rej_ex:
        print(f"  - {line}")
    return 0
def _classify_history_post(text: str):
    """Production preprocessing + classification via channel._classify_post.
    Returns (pipeline_plain, to_chinese, direction), or None when production skips."""
    from types import SimpleNamespace
    from wuwaterm_telegram.bot import BotConfig
    from wuwaterm_telegram.channel import _classify_post
    config = BotConfig()
    state = SimpleNamespace(raw_plain=text, raw_html=None, had_raw_html=True, plain="", html_text=None,
        pipeline_plain="", to_chinese=False, direction="unknown", config=config,
        length_limit=config.channel_text_limit,
        event=lambda *a, **k: None, exit=lambda *a, **k: object())
    if _classify_post(state) is not None:
        return None
    return state.pipeline_plain, state.to_chinese, state.direction
async def _translate_async(args) -> int:
    _guard_peak(args.allow_peak)
    posts = _read_jsonl(args.data_dir / "kept.jsonl")
    out_path = args.data_dir / "samples.jsonl"
    done_ids = {str(r["id"]) for r in _read_jsonl(out_path) if r.get("origin") == "history"}
    recent = sorted(posts, key=lambda r: int(r["post_id"]), reverse=True)
    recent = recent[:args.limit] if args.limit is not None else recent
    todo = [p for p in recent if f"post:{p['post_id']}" not in done_ids]
    backend, translated, skipped, stopped_at = make_backend(args.data_dir), 0, 0, None
    try:
        meta = await backend.probe_capabilities()
        for post in todo:
            text = str(post.get("text", ""))
            classified = _classify_history_post(text)
            if classified is None:
                skipped += 1
                continue
            text, to_chinese, direction = classified
            started = time.monotonic()
            try:
                outcome = await backend.translate_text(text, to_chinese=to_chinese)
            except Exception as exc:  # noqa: BLE001
                if not _quota_like(exc):
                    raise
                stopped_at = f"post:{post['post_id']}"
                print(f"quota-like stop at {stopped_at}: code={getattr(exc, 'code', '')}")
                break
            if outcome.failed:
                skipped += 1
                if any(m in str(outcome.error_code).lower() for m in QUOTA_MARKERS):
                    stopped_at = f"post:{post['post_id']}"
                    print(f"quota-like stop at {stopped_at}: error_code={outcome.error_code}")
                    break
                continue
            _append_jsonl(out_path, {
                "schema": SCHEMA, "origin": "history", "id": f"post:{post['post_id']}",
                "edit": False, "post_date": post.get("post_date"), "delivered_at": _now_iso(),
                "latency_ms": int((time.monotonic() - started) * 1000),
                "direction": direction, "mode": "plain-no-html",
                "source": text, "translation": outcome.text,
                "core_version": meta.service_version, "bot_version": _bot_version()})
            translated += 1
            if translated % 10 == 0:
                print(f"translated {translated} ...")
    finally:
        await backend.aclose()
    print(f"translated={translated} skipped={skipped} already={len(recent) - len(todo)}"
          + (f" stopped_at={stopped_at}" if stopped_at else ""))
    return 0
def _span_text(span, text: str):
    if isinstance(span, dict):
        start, end = span.get("start"), span.get("end")
        if type(start) is int and type(end) is int and 0 <= start < end <= len(text):
            return text[start:end]
    return None
def _semantic_issue(issue: dict, source: str, target: str) -> dict:
    return {"category": issue.get("category"), "confidence": issue.get("confidence"),
            "rationale": issue.get("rationale"),
            "source_excerpt": _span_text(issue.get("source_span"), source),
            "target_excerpt": _span_text(issue.get("target_span"), target)}
def _latest_by_id(rows: list[dict]) -> list[dict]:
    latest: dict[str, tuple[tuple, dict]] = {}
    for index, row in enumerate(rows):
        row_id = str(row.get("id", ""))
        key = (str(row.get("delivered_at", "")), index)
        if row_id and (row_id not in latest or key > latest[row_id][0]):
            latest[row_id] = (key, row)
    return [row for _, row in sorted(latest.values(), key=lambda e: e[0][1])]
async def _judge_async(args) -> int:
    _guard_peak(args.allow_peak)
    samples = _latest_by_id(_read_jsonl(args.samples or (args.data_dir / "samples.jsonl")))
    judged_path = args.data_dir / "judgments.jsonl"
    judged_versions = {str(r["id"]): r.get("sample_version") for r in _read_jsonl(judged_path) if r.get("id")}
    filtered_path = args.data_dir / "judge-filtered.jsonl"
    filtered_versions = {str(r["id"]): r.get("sample_version") for r in _read_jsonl(filtered_path) if r.get("id")}
    already = len(set(judged_versions) | set(filtered_versions))
    backend, done, filtered_count, stopped_at = make_backend(args.data_dir), 0, 0, None
    cache: dict = {}
    try:
        if os.getenv("WUWATERM_SEMANTIC_REVIEW_ENABLED", "").strip().casefold() not in {"1", "true", "yes", "on"}:
            raise SystemExit("set WUWATERM_SEMANTIC_REVIEW_ENABLED=1 for the local judge backend")
        for sample in samples:
            sample_id, source, target = str(sample["id"]), str(sample.get("source", "")), str(sample.get("translation", ""))
            version = sample.get("delivered_at")
            if judged_versions.get(sample_id) == version and sample_id in judged_versions:
                continue
            if filtered_versions.get(sample_id) == version and sample_id in filtered_versions:
                continue
            if done >= args.limit:
                break
            hits = await _official_hits(backend, source, cache)
            if len(hits) < DEFAULT_MIN_TERMS:
                _append_jsonl(filtered_path, {"id": sample_id, "origin": sample.get("origin"),
                    "sample_version": version, "hits": len(hits), "min_terms": DEFAULT_MIN_TERMS, "at": _now_iso()})
                filtered_versions[sample_id] = version
                filtered_count += 1
                continue
            direction, started = _target_lang(sample), time.monotonic()
            try:
                review = await backend.term_review(source, target, _target_lang(sample))
                term_verified, term_error = int(review.verified), None
                term_findings = [{"verdict": f.verdict, "reason": getattr(f, "reason", None)} for f in review.findings]
            except Exception as exc:  # noqa: BLE001
                term_verified, term_error, term_findings = 0, str(getattr(exc, "code", "") or type(exc).__name__), []
            try:
                structure_rules = [rule for r in await backend.check_structure([(source, target)]) for rule in r.rule_ids]
            except Exception as exc:  # noqa: BLE001
                structure_rules = [f"error:{getattr(exc, 'code', type(exc).__name__)}"]
            issues, status, error = [], "complete", None
            try:
                body = await backend.semantic_review(source, target, direction=direction, explain_language="zh", context_before=None)
                body_status = body.get("status") if isinstance(body, dict) else None
                if body_status == "not_reviewed":
                    status = "not_reviewed"
                elif body_status == "complete":
                    issues = [_semantic_issue(i, source, target) for i in body.get("issues", []) if isinstance(i, dict)]
                else:
                    status, error = "error", "invalid_response"
            except Exception as exc:  # noqa: BLE001
                status, error = "error", str(getattr(exc, "code", "") or type(exc).__name__)
                if _quota_like(exc) or error in {"rate_limited", "llm_budget_exhausted"}:
                    stopped_at = sample_id
                    (args.data_dir / "judge-stop.json").write_text(json.dumps(
                        {"stopped_at": sample_id, "code": error, "at": _now_iso()}), encoding="utf-8")
                    print(f"quota-like stop at {sample_id}: code={error}")
                    break
            _append_jsonl(judged_path, {"id": sample_id, "origin": sample.get("origin"), "sample_version": version,
                "judged_at": _now_iso(), "elapsed_ms": int((time.monotonic() - started) * 1000), "direction": direction,
                "term_verified": term_verified, "term_findings": term_findings, "term_error": term_error,
                "structure_rules": structure_rules, "semantic_status": status, "semantic_error": error,
                "semantic_issues": issues})
            done += 1
    finally:
        await backend.aclose()
    print(f"judged={done} filtered_out={filtered_count} skipped_already={already}"
          + (f" stopped_at={stopped_at}" if stopped_at else ""))
    return 0
def _percentile(values: list[int], pct: float) -> int | None:
    ordered = sorted(values)
    return ordered[max(0, math.ceil(pct / 100 * len(ordered)) - 1)] if ordered else None
def _worst_score(row: dict) -> int:
    weights = {"high": 3, "medium": 2, "low": 1}
    return (sum(weights.get(str(i.get("confidence")), 1) for i in row.get("semantic_issues", []))
            + 2 * sum(1 for f in row.get("term_findings", []) if f.get("verdict") == "confirmed_conflict"))
def cmd_report(args) -> int:
    samples = {str(r["id"]): r for r in _latest_by_id(_read_jsonl(args.samples or (args.data_dir / "samples.jsonl")))}
    judgments = {str(r["id"]): r for r in _read_jsonl(args.data_dir / "judgments.jsonl") if r.get("id")}
    joined = [(samples[k], judgments[k]) for k in judgments if k in samples
              and judgments[k].get("sample_version") == samples[k].get("delivered_at") ]
    completed = [(s, r) for s, r in joined if r.get("semantic_status") == "complete"]
    by_origin = Counter(str(s.get("origin")) for s, _ in joined)
    categories, verdicts, rules = Counter(), Counter(), Counter()
    latencies: dict[str, list[int]] = {}
    for sample, row in joined:
        for i in row.get("semantic_issues", []):
            categories[str(i.get("category"))] += 1
        for f in row.get("term_findings", []):
            verdicts[str(f.get("verdict"))] += 1
        for rule in row.get("structure_rules", []):
            rules[str(rule)] += 1
        if type(sample.get("latency_ms")) is int:
            latencies.setdefault(str(sample.get("origin")), []).append(sample["latency_ms"])
    unknown_latency = sum(1 for sample, _ in joined if type(sample.get("latency_ms")) is not int)
    filtered_ids = set()
    for r in _read_jsonl(args.data_dir / "judge-filtered.jsonl"):
        rid = str(r.get("id", ""))
        if rid in samples and r.get("sample_version") == samples[rid].get("delivered_at"):
            filtered_ids.add(rid)
    ratios = {}
    for confidence in ("high", "medium", "low"):
        flagged = sum(1 for _, r in completed if any(i.get("confidence") == confidence for i in r.get("semantic_issues", [])))
        ratios[confidence] = f"{flagged}/{len(completed)} ({flagged / len(completed) * 100:.1f}%)" if completed else "-"
    lines = [
        "# Channel translation quality report", "",
        f"- Samples total: {len(samples)}",
        f"- Filtered out (deterministic): {len(filtered_ids)}",
        f"- Judged (paired): {len(joined)} ({dict(by_origin) or 'none'})",
        f"- Unprocessed: {len(samples) - len(filtered_ids) - len(joined)}",
        f"- Actually reviewed (semantic completed): {len(completed)}",
        f"- Posts with semantic issue by confidence: high {ratios['high']}, medium {ratios['medium']}, low {ratios['low']}",
        f"- Semantic issue categories: {dict(categories.most_common()) or 'none'}",
        f"- Term-review verdicts: {dict(verdicts.most_common()) or 'none'}; verified total: {sum(int(r.get('term_verified') or 0) for _, r in joined)}",
        f"- Structure-check rules: {dict(rules.most_common()) or 'none'}", "",
        "Latency ms (sample `latency_ms`; production=delivery gap, history=translate time):",
    ]
    for origin in sorted(latencies):
        v = latencies[origin]
        lines.append(f"- {origin}: n={len(v)} p50={_percentile(v, 50)} p90={_percentile(v, 90)}")
    lines.append(f"- 时间未知 {unknown_latency} 条 (latency_ms null; excluded from percentiles)")
    lines += ["", "Worst examples:", ""]
    for sample, row in sorted(joined, key=lambda p: _worst_score(p[1]), reverse=True)[:8]:
        if not _worst_score(row):
            continue
        labels = ", ".join(f"{i.get('category')}/{i.get('confidence')}" for i in row.get("semantic_issues", [])) or "term conflict"
        lines.append(f"- `{sample.get('id')}` [{labels}]")
        lines.append(f"  - source: {_summary(sample.get('source', ''), 140)}")
        lines.append(f"  - translation: {_summary(sample.get('translation', ''), 140)}")
    lines += ["", _limitations(), "", f"Generated {_now_iso()} from the (uncommitted) data directory.", ""]
    out_path = args.output or (args.data_dir / "report.md")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(lines), encoding="utf-8")
    print(f"report written: {out_path}")
    print("\n".join(lines[:12]))
    return 0
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Channel translation quality sampling (offline ops tool)")
    parser.add_argument("--data-dir", type=Path, default=Path("data/channel-quality"))
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("fetch")
    p.add_argument("--channel", required=True)
    p.set_defaults(func=cmd_fetch)
    p = sub.add_parser("filter")
    p.set_defaults(func=lambda a: asyncio.run(_filter_async(a)))
    p = sub.add_parser("translate")
    p.add_argument("--limit", type=int, default=None)
    p.add_argument("--allow-peak", action="store_true")
    p.set_defaults(func=lambda a: asyncio.run(_translate_async(a)))
    p = sub.add_parser("judge")
    p.add_argument("--samples", type=Path, default=None)
    p.add_argument("--limit", type=int, default=50)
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
