"""Regressions for the Telegram adapter's preserve-source views.

The adapter strips Telegram wrapper markers once and sends that
source-faithful text to Core. The folded NFKC view is only for local decisions:
language classification, dictionary side, markup direction and long-draft
direction.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import httpx

from wuwaterm_telegram import bot as botmod
from wuwaterm_telegram import channel as channelmod
from wuwaterm_telegram.bot import TranslationRequest
from wuwaterm_telegram.core_backend import HttpCoreBackend
from wuwaterm_telegram.outcome import (
    EMPTY_INPUT_MESSAGE,
    KIND_LLM,
    TranslationOutcome,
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


def test_channel_lookup_strips_the_query_copy():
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
    state = SimpleNamespace(
        pipeline_plain="\n\n声骸\n\n",
        http_backend=backend,
        to_chinese=False,
        op_budget=None,
    )

    async def run():
        result, outcome = await channelmod._lookup_official(state)
        direct = await backend.lookup_exact("\n\n声骸\n\n", to_chinese=False)
        await backend.aclose()
        return result, outcome, direct

    result, outcome, direct = asyncio.run(run())
    assert (result, outcome) == ("Echo", None)
    assert state.pipeline_plain == "\n\n声骸\n\n"
    assert direct == "Echo"
    assert [request.url.params["q"] for request in term_requests] == [
        "声骸",
        "声骸",
    ]
