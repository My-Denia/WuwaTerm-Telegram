"""Regressions for the Telegram adapter's preserve-source views.

The adapter strips Telegram wrapper furniture once with
``preserve_source=True`` and sends that source-faithful text to Core. The
folded NFKC view is only for local decisions: language classification,
dictionary side, markup direction and long-draft direction.
"""
from __future__ import annotations

import asyncio
import importlib
from types import SimpleNamespace

import httpx
import pytest

from wuwaterm.application import (
    EMPTY_INPUT_MESSAGE,
    KIND_LLM,
    LLMTranslationError,
    OperationExecutionBudget,
    TranslationOutcome,
)
from wuwaterm_telegram import bot as botmod
from wuwaterm_telegram import channel as channelmod
from wuwaterm_telegram import core_compat
from wuwaterm_telegram.bot import TranslationRequest
from wuwaterm_telegram.core_backend import HttpCoreBackend
from wuwaterm_telegram.core_compat import CoreCompatibilityError


def test_verify_core_compatibility_requires_preserve_source(monkeypatch):
    normalize = importlib.import_module("wuwaterm.normalize")
    original = normalize.strip_telegram_wrapper_noise

    def legacy_strip(value, *, keep_paragraphs=False):
        return original(value)

    monkeypatch.setattr(normalize, "strip_telegram_wrapper_noise", legacy_strip)
    with pytest.raises(CoreCompatibilityError) as raised:
        core_compat.verify_core_compatibility()
    assert "preserve_source" in str(raised.value.__cause__)


def test_preserve_source_keeps_the_written_form():
    assert (
        core_compat.strip_telegram_wrapper_noise(
            "[spoiler] 今汐？　ＡＢＣ", preserve_source=True
        )
        == "今汐？　ＡＢＣ"
    )


class _RecordingBackend:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, bool | None]] = []

    async def lookup_exact(self, query, *, to_chinese=False, **_kwargs):
        self.calls.append(("lookup", query, to_chinese))
        return None

    async def translate_text(self, text, *, to_chinese=None, **_kwargs):
        self.calls.append(("translate", text, to_chinese))
        return TranslationOutcome(
            kind=KIND_LLM, text=text, to_chinese=bool(to_chinese)
        )


def test_short_plain_http_auto_direction_sends_no_to():
    backend = _RecordingBackend()
    asyncio.run(
        botmod._http_translation_reply(
            backend, TranslationRequest(text="今汐？　ＡＢＣ")
        )
    )
    assert backend.calls == [("translate", "今汐？　ＡＢＣ", None)]


def test_whitespace_only_after_strip_makes_no_request():
    backend = _RecordingBackend()
    for text in ("[spoiler]\n\n", " " * 3000):
        reply = asyncio.run(
            botmod._http_translation_reply(backend, TranslationRequest(text=text))
        )
        assert reply.text == EMPTY_INPUT_MESSAGE
    assert backend.calls == []


def test_local_whitespace_only_makes_no_core_request(monkeypatch):
    def fail(*_args, **_kwargs):
        raise AssertionError("Core must not be called for whitespace-only input")

    monkeypatch.setattr(botmod, "translate_request_async", fail)
    reply = asyncio.run(
        botmod.telegram_translation_reply(
            None, None, TranslationRequest(text="[spoiler]\n\n")
        )
    )
    assert reply.text == EMPTY_INPUT_MESSAGE


def test_channel_lookup_strips_the_query_copy(monkeypatch):
    term_requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.path == "/v1/terms"
        term_requests.append(request)
        return httpx.Response(
            200,
            json={"matches": [{"zh": "声骸", "en": "Echo", "reason": "exact"}]},
        )

    backend = HttpCoreBackend(
        "http://core.invalid", transport=httpx.MockTransport(handler)
    )
    handed_over: list[str] = []
    original = backend.lookup_exact

    async def recording(query, **kwargs):
        handed_over.append(query)
        return await original(query, **kwargs)

    monkeypatch.setattr(backend, "lookup_exact", recording)
    state = SimpleNamespace(
        pipeline_plain="\n\n声骸\n\n",
        http_backend=backend,
        to_chinese=False,
        op_budget=None,
    )

    async def run():
        result, outcome = await channelmod._lookup_official(state)
        direct = await original("\n\n声骸\n\n", to_chinese=False)
        await backend.aclose()
        return result, outcome, direct

    result, outcome, direct = asyncio.run(run())
    assert (result, outcome) == ("Echo", None)
    # The channel path hands the query over stripped...
    assert handed_over == ["声骸"]
    # ...and the backend strips again before its own checks, so a direct call
    # with surrounding blank lines still issues one correct GET.
    assert direct == "Echo"
    assert [request.url.params["q"] for request in term_requests] == [
        "声骸",
        "声骸",
    ]


def test_long_html_fallback_never_translates_whitespace():
    calls: list[str] = []

    async def call_html(_html, **_kwargs):
        raise LLMTranslationError("broken", reason="invalid_response")

    async def call_plain(text, *, stage, **_kwargs):
        calls.append(text)
        return text

    budget = OperationExecutionBudget.for_segments(
        1, max_total_calls=2, max_corrective_calls=1
    )
    translated, parse_mode, mode = asyncio.run(
        channelmod._long_html_stage(
            call_html,
            call_plain,
            segments=[("", "[spoiler]\n\n[spoiler]", "")],
            allow_plain_fallback=True,
            budget=budget,
        )
    )
    assert calls == ["[spoiler]\n\n[spoiler]"]
    assert EMPTY_INPUT_MESSAGE not in translated
    assert (parse_mode, mode) == (None, "plain-http-degraded")
