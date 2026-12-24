"""Pinned Core fixtures. No outbound requests or running service."""
from __future__ import annotations

from unittest.mock import Mock

import httpx
from wuwaterm.application import (
    KIND_ERROR, KIND_LLM, LLMTranslationError, SentenceTranslator, TermService, TranslationOutcome,
    TRANSLATION_UNAVAILABLE_NOTICE, llm_configured,
)
from wuwaterm_telegram.core_backend import HttpCoreBackend, HttpReviewBackend
from wuwaterm_telegram.telegram_html import (
    TelegramHTMLIntegrityError, protect_telegram_html, restore_telegram_html,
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


class ChannelCore:
    """Control model timing and failure stages independently of network scheduling."""

    timeout_seconds = 45
    cached_meta = None

    def __init__(self, db, translator=None, *, concurrency=4):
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

    async def translate_text(self, text, **kwargs):
        from wuwaterm_telegram.channel import _run_coro_with_budget_cancel

        call = self.translator.translate_async(text, propagate_errors=True, **kwargs)
        budget = kwargs.get("execution_budget")
        try:
            result = await _run_coro_with_budget_cancel(call, budget) if budget else await call
        except LLMTranslationError as exc:
            return TranslationOutcome(kind=KIND_ERROR, text=exc.user_message, error_code=exc.reason)
        return TranslationOutcome(kind=KIND_LLM, text=result, to_chinese=kwargs["to_chinese"])

    async def translate_protected_html(self, html, **kwargs):
        source = protect_telegram_html(html)
        try:
            result = await self.translator.translate_protected_async(source, **kwargs)
            return TranslationOutcome(
                kind=KIND_LLM, text=restore_telegram_html(list(result.visible_segments), source),
                markup_used=True, to_chinese=kwargs["to_chinese"],
            )
        except (TelegramHTMLIntegrityError, LLMTranslationError) as exc:
            if isinstance(exc, LLMTranslationError) and exc.reason != "protected_text_integrity":
                raise
            raise LLMTranslationError(TRANSLATION_UNAVAILABLE_NOTICE, reason="html_integrity") from exc
