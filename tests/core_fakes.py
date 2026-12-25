"""Pinned Core fixtures. No outbound requests or running service."""
from __future__ import annotations

from contextlib import contextmanager
from unittest.mock import Mock

import httpx
from wuwaterm.application import (
    KIND_ERROR, KIND_LLM, LLMTranslationError, OperationExecutionBudget, SentenceTranslator,
    TermService, TranslationOutcome, llm_configured,
)
from wuwaterm.protected_text import ProtectedStructure, ProtectedText
from wuwaterm_telegram.core_backend import HttpCoreBackend, HttpReviewBackend
from wuwaterm_telegram.outcome import LLMTranslationError as BotTranslationError
from wuwaterm_telegram.telegram_html import (
    restore_telegram_html,
)


def api_backend(db, translator=None):
    """Run the actual API routes with a per-test device and fixture dictionary."""
    from wuwaterm_api.app import create_app
    from wuwaterm_api.auth import Device, DeviceStore
    from wuwaterm_api.settings import ApiSettings

    settings = ApiSettings(db_path=db, device_db_path=db.parent / "devices.db")
    # Keep credential derivation out of timing-sensitive handler tests.
    devices = Mock(spec=DeviceStore)
    devices.authenticate.return_value = Device(
        "fixture", "test", ("translate", "meta"), "", None, None,
    )
    devices.record_use.return_value = 1
    devices.is_active.return_value = True
    app = create_app(settings, device_store=devices, translator=translator)
    return HttpCoreBackend(
        "https://core.invalid", api_token="fixture",
        transport=httpx.ASGITransport(app=app),
    )


def review_backend(db, translator=None):
    return HttpReviewBackend(api_backend(db, translator))


@contextmanager
def server_budget(budget):
    """The model side's budget for one request: same cap, deadline and cancellation."""
    if budget is None:
        yield None
        return
    mirror = OperationExecutionBudget(
        max_total_calls=budget.max_total_calls,
        max_corrective_calls=0,
        max_corrective_calls_per_segment=0,
        timeout_seconds=budget.remaining_seconds(),
        clock=budget.clock,
    )
    remove = budget.add_cancel_callback(lambda: mirror.cancel(budget.cancel_reason))
    try:
        yield mirror
    finally:
        remove()


class ChannelCore:
    """Control model timing and failure stages independently of network scheduling."""

    timeout_seconds = 45
    cached_meta = None

    def __init__(self, db, translator=None, *, concurrency=4):
        self.db = db
        self.service = TermService(db)
        self.translator = translator or SentenceTranslator(db, llm_max_concurrency=concurrency)

    async def lookup_exact(self, query, *, to_chinese, execution_budget=None):
        result = self.service.lookup_exact(query)
        if result.exact and result.best:
            return result.best.entry.zh if to_chinese else result.best.entry.en
        return None

    async def llm_available(self, **kwargs):
        return llm_configured()

    def retry_after_seconds(self):
        return 0.0

    async def check_structure(self, segments):
        backend = api_backend(self.db)
        try:
            return await backend.check_structure(segments)
        finally:
            await backend.aclose()

    async def translate_text(self, text, **kwargs):
        from wuwaterm_telegram.channel import _run_coro_with_budget_cancel

        budget = kwargs.pop("execution_budget", None)
        try:
            with server_budget(budget) as model_budget:
                call = self.translator.translate_async(
                    text, propagate_errors=True, execution_budget=model_budget, **kwargs
                )
                result = await _run_coro_with_budget_cancel(call, budget) if budget else await call
        except (LLMTranslationError, BotTranslationError) as exc:
            # The guard passed as before_llm_call raises the bot's error.
            return TranslationOutcome(kind=KIND_ERROR, text=str(exc), error_code=exc.reason)
        return TranslationOutcome(kind=KIND_LLM, text=result, to_chinese=kwargs["to_chinese"])

    async def translate_document(self, doc, *, budget=None, before_request=None, **kwargs):
        if before_request:
            before_request()
        doc.used = 1
        if not doc.markup:
            return await self.translate_text(doc.source, to_chinese=doc.direction == "zh")
        # The server side builds its own protected text from the request.
        protected = ProtectedText(
            doc.markup.visible_segments,
            tuple(ProtectedStructure(markup) for markup in doc.markup.structures),
        )
        try:
            with server_budget(budget) as model_budget:
                result = await self.translator.translate_protected_async(
                    protected, to_chinese=doc.direction == "zh", execution_budget=model_budget
                )
        except LLMTranslationError as exc:
            return TranslationOutcome(kind=KIND_ERROR, text=str(exc), error_code=exc.reason)
        return TranslationOutcome(
            kind=KIND_LLM, text=restore_telegram_html(list(result.visible_segments), doc.markup),
            markup_used=True, to_chinese=doc.direction == "zh",
        )


def document_stream(body, translate, *, units=1, plain_fallback=False):
    """One checked SSE result for the fake HTTP servers."""
    import json

    source = body["source"]
    offsets = [0, *(item["at"] for item in body.get("structures", [])), len(source)]
    parts = [
        dict(index=i, lo=0, hi=b-a, text=translate(source[a:b]))
        for i, (a, b) in enumerate(zip(offsets, offsets[1:]))
    ]
    events = [("start", dict(direction=body.get("to") or "en", units=units))]
    for i in range(units):
        start, end = i * len(source) // units, (i + 1) * len(source) // units
        bounds = dict(start=start, core_start=start, end=end, core_end=end)
        events.append(("unit", bounds))
        if plain_fallback:
            events.append(("segment", dict(**bounds, text=translate(source), kind="llm", dictionary_miss=False)))
            continue
        events.append(("segment", dict(
            **bounds, text="".join(p["text"] for p in parts) if units == 1 else translate(source[start:end]),
            parts=parts if units == 1 else None, kind="llm", dictionary_miss=False,
        )))
    events.append(("complete", dict(status="done", usage=dict(model_calls=units))))
    return "".join(f"event: {event}\ndata: {json.dumps(data)}\n\n" for event, data in events)
