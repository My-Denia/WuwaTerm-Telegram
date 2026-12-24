"""Integration tests against the real pinned Core: execution budgets (since 0.12.0) & compat."""

from __future__ import annotations
from core_fakes import ChannelCore
from core_fakes import review_backend

import asyncio
import json
from types import SimpleNamespace

import httpx
import pytest

from wuwaterm.application import (
    OperationExecutionBudget,
    SentenceTranslator,
)
from wuwaterm_telegram.bot import (
    ADMIN_CACHE_KEY,
    CHANNEL_REPLY_INDEX_KEY,
    CHAT_SETTINGS_KEY,
    CONFIG_KEY,
    RATE_LIMITER_KEY,
    REJECT_LIMITER_KEY,
    CORE_BACKEND_KEY,
    AdminStatusCache,
    BotConfig,
    ChannelReplyIndex,
    PerChatRateLimiter,
)
from wuwaterm_telegram.channel import channel_post_handler
from wuwaterm_telegram.review_backend import (
    ReviewBackendError,
)
from wuwaterm_telegram.review_flow import ReviewAborted, run_review
from wuwaterm_telegram.review_model import PAIR_READY, PairInfo
from wuwaterm_telegram.settings import ChatSettings


def _configure_llm(monkeypatch: pytest.MonkeyPatch, *, review_enabled: bool = False) -> None:
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
    monkeypatch.setenv("WUWATERM_TRANSLATION_THINKING_EN_ZH", "auto")
    monkeypatch.setenv("WUWATERM_TRANSLATION_THINKING_ZH_EN", "disabled")
    if review_enabled:
        monkeypatch.setenv("WUWATERM_SEMANTIC_REVIEW_ENABLED", "1")
    else:
        monkeypatch.delenv("WUWATERM_SEMANTIC_REVIEW_ENABLED", raising=False)


class _DummyMessage:
    def __init__(
        self,
        *,
        message_id: int = 4001,
        text: str | None = None,
        text_html: str | None = None,
    ) -> None:
        self.message_id = message_id
        self.text = text
        self.caption = None
        self.text_html = text_html
        self.caption_html = None
        self.sender_chat = SimpleNamespace(id=-3001, type="channel")
        self.is_automatic_forward = True
        self.date = None
        self.edit_date = None
        self.replies: list[tuple[str, str | None, int | None]] = []

    async def reply_text(self, text: str, **kwargs):
        self.replies.append(
            (text, kwargs.get("parse_mode"), kwargs.get("reply_to_message_id"))
        )
        return SimpleNamespace(message_id=self.message_id + 1000 + len(self.replies))


class _DummyBot:
    def __init__(self) -> None:
        self.sent_messages: list[tuple[int | None, str | None]] = []

    async def get_chat_member(self, chat_id: int, user_id: int):
        return SimpleNamespace(status="administrator")

    async def send_message(self, chat_id=None, text=None, **kwargs):
        self.sent_messages.append((chat_id, text))
        return SimpleNamespace(message_id=1)


def _channel_update(*, text: str, text_html: str | None = None, message_id: int = 4001):
    message = _DummyMessage(
        message_id=message_id,
        text=text,
        text_html=text_html if text_html is not None else text,
    )
    update = SimpleNamespace(
        update_id=message_id,
        effective_message=message,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    return update, message


def _channel_context(
    sample_db,
    handler,
    *,
    calls_per_minute: int = 6,
):
    config = BotConfig(
        rate_limit_per_minute=10,
        owner_user_id=11,
        channel_llm_calls_per_minute=calls_per_minute,
    )
    chat_settings = ChatSettings(sample_db.parent / "chat_settings.json")
    chat_settings.allow(-2001)
    translator = SentenceTranslator(
        sample_db,
        llm_transport=httpx.MockTransport(handler),
        en_zh_protocol=True,
    )
    return SimpleNamespace(
        args=[],
        bot=_DummyBot(),
        application=SimpleNamespace(
            bot_data={
                CORE_BACKEND_KEY: ChannelCore(sample_db, translator),
                CONFIG_KEY: config,
                RATE_LIMITER_KEY: PerChatRateLimiter(limit=config.rate_limit_per_minute),
                REJECT_LIMITER_KEY: PerChatRateLimiter(limit=config.rate_limit_per_minute),
                ADMIN_CACHE_KEY: AdminStatusCache(),
                CHANNEL_REPLY_INDEX_KEY: ChannelReplyIndex(
                    ttl_seconds=config.channel_max_age_seconds
                ),
                CHAT_SETTINGS_KEY: chat_settings,
            }
        ),
    )


def _mock_chat_completion(content: str) -> httpx.Response:
    return httpx.Response(200, json={"choices": [{"message": {"content": content}}]})


def test_channel_plain_single_segment_auto_never_blows_admission(monkeypatch, sample_db) -> None:
    _configure_llm(monkeypatch)
    seen: list[dict] = []

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        seen.append(json.loads(request.content))
        # Under auto/low thinking (<4 locks, <25 paragraphs), Core normally retries timeout
        # with thinking=disabled; OperationExecutionBudget(max_total_calls=1, max_corrective=0)
        # must suppress that retry so ChannelRuntime.reserve(1) is never blown.
        raise httpx.ReadTimeout("timeout", request=request)

    update, message = _channel_update(text="Gorges of Spirits has strong Echo today.", text_html="")
    context = _channel_context(sample_db, timeout_handler, calls_per_minute=1)
    asyncio.run(channel_post_handler(update, context))

    assert len(seen) == 1
    assert seen[0].get("thinking") != {"type": "disabled"}
    assert message.replies == []

    # With a valid single response, calls_per_minute=1 translates cleanly.
    ok_seen: list[dict] = []

    def ok_handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        ok_seen.append(payload)
        return _mock_chat_completion("云陵谷今天有很强的声骸。")

    ok_update, ok_message = _channel_update(
        text="Gorges of Spirits has strong Echo today.",
        text_html="",
        message_id=4002,
    )
    ok_context = _channel_context(sample_db, ok_handler, calls_per_minute=1)
    asyncio.run(channel_post_handler(ok_update, ok_context))

    assert len(ok_seen) == 1
    assert ok_message.replies == [("云陵谷今天有很强的声骸。", None, 4002)]


def test_review_run_budget_and_cancellation_boundaries(monkeypatch, sample_db) -> None:
    _configure_llm(monkeypatch, review_enabled=True)
    seen: list[dict] = []

    def ok_review_handler(request: httpx.Request) -> httpx.Response:
        seen.append(json.loads(request.content))
        return _mock_chat_completion(json.dumps({"issues": []}))

    translator = SentenceTranslator(
        sample_db,
        llm_transport=httpx.MockTransport(ok_review_handler),
        en_zh_protocol=True,
    )
    backend = review_backend(sample_db, translator)

    # Pre-exhausted OperationExecutionBudget fails before any HTTP call.
    exhausted = OperationExecutionBudget(
        max_total_calls=1,
        max_corrective_calls=0,
        max_corrective_calls_per_segment=0,
    )
    with exhausted.call_attempt():
        pass
    assert exhausted.calls_used == 1
    assert exhausted.can_start_call is False
    with pytest.raises(ReviewBackendError) as caught_budget:
        asyncio.run(
            backend.semantic_review(
                "今汐来了。",
                "Jinhsi arrived.",
                direction="en",
                explain_language="zh",
                context_before=None,
                execution_budget=exhausted,
            )
        )
    assert caught_budget.value.code == "llm_budget_exhausted"
    assert seen == []

    # Pre-cancelled OperationExecutionBudget reduces to "aborted" without calling LLM.
    cancelled_budget = OperationExecutionBudget(
        max_total_calls=2,
        max_corrective_calls=0,
        max_corrective_calls_per_segment=0,
    )
    cancelled_budget.cancel("aborted")
    with pytest.raises(ReviewBackendError) as caught_abort:
        asyncio.run(
            backend.semantic_review(
                "今汐来了。",
                "Jinhsi arrived.",
                direction="en",
                explain_language="zh",
                context_before=None,
                execution_budget=cancelled_budget,
            )
        )
    assert caught_abort.value.code == "aborted"
    assert seen == []

    # Gate returning False on segment 2 cancels the run budget and raises ReviewAborted.
    captured_budgets: list[OperationExecutionBudget | None] = []

    class _AbortGateWrapper:
        def __init__(self, inner) -> None:
            self._inner = inner

        def semantic_available(self) -> bool:
            return self._inner.semantic_available()

        def plan_pairs(self, source: str, target: str) -> list[PairInfo]:
            return self._inner.plan_pairs(source, target)

        async def term_review(self, source: str, target: str, direction: str):
            return await self._inner.term_review(source, target, direction)

        async def semantic_review(
            self,
            source: str,
            target: str,
            *,
            direction: str,
            explain_language: str,
            context_before,
            execution_budget=None,
        ):
            captured_budgets.append(execution_budget)
            return await self._inner.semantic_review(
                source,
                target,
                direction=direction,
                explain_language=explain_language,
                context_before=context_before,
                execution_budget=execution_budget,
            )

    gate_calls = 0

    async def gate() -> bool:
        nonlocal gate_calls
        gate_calls += 1
        return gate_calls <= 3  # 2 term_review gates + segment 1 semantic gate -> abort on seg 2

    src = ("甲" * 1000) + "\n\n" + ("乙" * 1000)
    tgt = ("a" * 1000) + "\n\n" + ("b" * 1000)
    with pytest.raises(ReviewAborted):
        asyncio.run(run_review(_AbortGateWrapper(backend), src, tgt, "en", gate=gate))
    assert len(seen) == 1
    assert len(captured_budgets) == 1
    assert isinstance(captured_budgets[0], OperationExecutionBudget)
    assert captured_budgets[0].max_total_calls == 2
    assert captured_budgets[0].max_corrective_calls == 0
    assert captured_budgets[0].is_cancelled is True

    # asyncio.CancelledError also marks the run budget cancelled and propagates.
    cancel_budgets: list[OperationExecutionBudget | None] = []

    class _CancelledBackend:
        def semantic_available(self) -> bool:
            return True

        def plan_pairs(self, source: str, target: str) -> list[PairInfo]:
            return [PairInfo(0, PAIR_READY, False, 0, len(source), 0, len(source), 0, len(target), 0, len(target), 1800)]

        async def term_review(self, source: str, target: str, direction: str):
            return await backend.term_review(source, target, direction)

        async def semantic_review(
            self,
            source: str,
            target: str,
            *,
            direction: str,
            explain_language: str,
            context_before,
            execution_budget=None,
        ):
            cancel_budgets.append(execution_budget)
            raise asyncio.CancelledError()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(run_review(_CancelledBackend(), "甲", "a", "en"))
    assert len(cancel_budgets) == 1
    assert isinstance(cancel_budgets[0], OperationExecutionBudget)
    assert cancel_budgets[0].is_cancelled is True
