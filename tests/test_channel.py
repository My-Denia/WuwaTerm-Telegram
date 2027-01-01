from __future__ import annotations
from core_fakes import ChannelCore, api_backend

import asyncio
import inspect
import json
import logging
import threading
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import httpx
import pytest
from telegram.error import BadRequest, NetworkError, RetryAfter, TelegramError

from bot_fakes import html_with_segments, placeholder_for
from wuwaterm_telegram.redaction import REDACTION_SECRET_ENV, redact_id
from wuwaterm_telegram.bot import (
    ADMIN_CACHE_KEY,
    CHANNEL_REPLY_INDEX_KEY,
    CHANNEL_RUNTIME_KEY,
    CHAT_SETTINGS_KEY,
    CONFIG_KEY,
    RATE_LIMITER_KEY,
    REJECT_LIMITER_KEY,
    CORE_BACKEND_KEY,
    TELEGRAM_TEXT_MESSAGE_LIMIT,
    AdminStatusCache,
    BotConfig,
    ChannelReplyIndex,
    PerChatRateLimiter,
    status_command,
    term_command,
)
from wuwaterm_telegram.channel import (
    CapacitySkipNotifier,
    channel_post_handler,
    count_cjk,
    send_with_flood_retry,
    strip_telegram_html,
    validate_telegram_html,
)
from wuwaterm_telegram.runtime_keys import CHANNEL_CAPACITY_NOTIFIER_KEY
from wuwaterm.llm_transport import llm_error_from_response
from wuwaterm.sentence import (
    DEFAULT_LLM_TIMEOUT_SECONDS,
    LLMTranslationError,
)
from wuwaterm_telegram.settings import ChatSettings


CN_TEXT = "这是一段需要翻译的频道文本"
CN_TEXT_HTML = (
    '<b>这是一段</b><a href="https://example.com">需要翻译</a>的频道'
    "<tg-spoiler>文本</tg-spoiler>"
)
CN_LOCK_TEXT = "今汐说声骸很强"
CN_LOCK_TEXT_HTML = (
    '<b>今汐</b>说<a href="https://example.com">声骸</a>很'
    "<tg-spoiler>强</tg-spoiler>"
)


pytestmark = pytest.mark.usefixtures("core_url")

def telegram_text_units(text: str) -> int:
    return len(text.encode("utf-16-le")) // 2


class FakeMessage:
    def __init__(
        self,
        *,
        message_id: int,
        text: str | None = None,
        caption: str | None = None,
        text_html: str | None = None,
        caption_html: str | None = None,
        sender_chat=None,
        is_automatic_forward: bool = False,
        date: datetime | None = None,
        edit_date: datetime | None = None,
    ):
        self.message_id = message_id
        self.text = text
        self.caption = caption
        self.text_html = text_html
        self.caption_html = caption_html
        self.sender_chat = sender_chat
        self.is_automatic_forward = is_automatic_forward
        self.date = date
        self.edit_date = edit_date
        self.replies: list[tuple[str, str | None, int | None]] = []
        self._reply_count = 0

    async def reply_text(self, text: str, **kwargs):
        if telegram_text_units(text) > TELEGRAM_TEXT_MESSAGE_LIMIT:
            raise BadRequest("Message is too long")
        self._reply_count += 1
        self.replies.append(
            (text, kwargs.get("parse_mode"), kwargs.get("reply_to_message_id"))
        )
        base_offset = 1001 if self.edit_date is not None else 1000
        return SimpleNamespace(
            message_id=self.message_id + base_offset + self._reply_count - 1
        )


class FakeBot:
    def __init__(
        self,
        default_status: str = "administrator",
        edit_raises=None,
        delete_raises=None,
        send_raises=None,
    ):
        self.default_status = default_status
        self.member_calls: list[tuple[int, int]] = []
        self.edits: list[tuple[str, str | None, int | None, int | None]] = []
        self.edit_attempts: list[tuple[str, str | None, int | None, int | None]] = []
        self.deleted_messages: list[tuple[int | None, int | None]] = []
        self.sent_messages: list[tuple[int | None, str | None]] = []
        # edit_raises(text, parse_mode, chat_id, message_id) -> Exception | None
        self._edit_raises = edit_raises
        # delete_raises(chat_id, message_id) -> Exception | None
        self._delete_raises = delete_raises
        # send_raises: exception instance raised by send_message
        self._send_raises = send_raises

    async def get_chat_member(self, chat_id: int, user_id: int):
        self.member_calls.append((chat_id, user_id))
        return SimpleNamespace(status=self.default_status)

    async def send_message(self, chat_id=None, text=None, **kwargs):
        if self._send_raises is not None:
            raise self._send_raises
        self.sent_messages.append((chat_id, text))
        return SimpleNamespace(message_id=1)

    async def edit_message_text(self, text=None, chat_id=None, message_id=None, **kwargs):
        parse_mode = kwargs.get("parse_mode")
        self.edit_attempts.append((text, parse_mode, chat_id, message_id))
        if text is not None and telegram_text_units(text) > TELEGRAM_TEXT_MESSAGE_LIMIT:
            raise BadRequest("Message is too long")
        if self._edit_raises is not None:
            exc = self._edit_raises(text, parse_mode, chat_id, message_id)
            if exc is not None:
                raise exc
        self.edits.append((text, parse_mode, chat_id, message_id))
        return SimpleNamespace(message_id=message_id)

    async def delete_message(self, chat_id=None, message_id=None):
        self.deleted_messages.append((chat_id, message_id))
        if self._delete_raises is not None:
            exc = self._delete_raises(chat_id, message_id)
            if exc is not None:
                raise exc
        return True


def channel_update(
    *,
    text: str | None = None,
    caption: str | None = None,
    text_html: str | None = None,
    caption_html: str | None = None,
    chat_id: int = -2001,
    message_id: int = 4001,
    update_id: int | None = None,
    date: datetime | None = None,
    edit_date: datetime | None = None,
):
    message = FakeMessage(
        message_id=message_id,
        text=text,
        caption=caption,
        text_html=text_html if text_html is not None else text,
        caption_html=caption_html if caption_html is not None else caption,
        sender_chat=SimpleNamespace(id=-3001, type="channel"),
        is_automatic_forward=True,
        date=date,
        edit_date=edit_date,
    )
    update = SimpleNamespace(
        update_id=update_id,
        effective_message=message,
        effective_chat=SimpleNamespace(id=chat_id, type="supergroup"),
        effective_user=None,
    )
    return update, message


def command_update(*, chat_id: int = -2001, message_id: int = 4101, user_id: int = 11):
    message = FakeMessage(message_id=message_id)
    update = SimpleNamespace(
        effective_message=message,
        effective_chat=SimpleNamespace(id=chat_id, type="supergroup"),
        effective_user=SimpleNamespace(id=user_id),
    )
    return update, message


def make_context(sample_db, *, config=None, args=(), bot=None, allowlist=(-2001,)):
    config = config or BotConfig(rate_limit_per_minute=10, owner_user_id=11)
    chat_settings = ChatSettings(sample_db.parent / "chat_settings.json")
    for cid in allowlist:
        chat_settings.allow(cid)
    return SimpleNamespace(
        args=list(args),
        bot=bot or FakeBot(),
        application=SimpleNamespace(
            bot_data={
                CORE_BACKEND_KEY: ChannelCore(sample_db, concurrency=config.llm_max_concurrency),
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


def enable_mock_llm(monkeypatch, calls, response_factory):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def fake_call(
        locked_text,
        locks,
        html_mode=False,
        to_chinese=False,
        timeout_seconds=30.0,
        transport=None,
        references=(),
        **_kwargs,
    ):
        calls.append((locked_text, locks, html_mode))
        if len(inspect.signature(response_factory).parameters) >= 3:
            return response_factory(locked_text, locks, references)
        return response_factory(locked_text, locks)

    monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)


def test_channel_emit_log_redacts_text_ids_and_endpoint(monkeypatch, sample_db, caplog):
    monkeypatch.setenv(REDACTION_SECRET_ENV, "channel-redaction-secret")
    calls = []
    reply_text = "SECRET_CHANNEL_REPLY"
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: reply_text)
    update, message = channel_update(
        text=CN_TEXT,
        chat_id=-99112233,
        message_id=456789,
    )
    context = make_context(sample_db, allowlist=(-99112233,))

    with caplog.at_level(logging.INFO, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(update, context))

    assert message.replies == [(reply_text, None, 456789)]
    assert calls
    log_text = caplog.text
    assert reply_text not in log_text
    assert "-99112233" not in log_text
    assert "456789" not in log_text
    assert "457789" not in log_text
    assert "-3001" not in log_text
    assert "127.0.0.1:4000" not in log_text
    assert "channel-redaction-secret" not in log_text
    assert redact_id(456789) in log_text
    assert redact_id(457789) in log_text
    assert "mode=plain" in log_text
    assert "text_len=20" in log_text


def disable_llm(monkeypatch):
    monkeypatch.delenv("WUWATERM_OPENAI_BASE_URL", raising=False)
    monkeypatch.delenv("WUWATERM_OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("WUWATERM_OPENAI_MODEL", raising=False)


def forbid_llm_call(monkeypatch):
    calls = []

    async def fake_call(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("LLM client should not be called")

    monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
    return calls


def test_cn_formatted_post_gets_html_reply_with_tags_and_locks(monkeypatch, sample_db):
    calls = []

    def response(locked_text, locks, references):
        jinhsi = placeholder_for(locks, "Jinhsi", references, to_chinese=False)
        echo = placeholder_for(locks, "Echo", references, to_chinese=False)
        return html_with_segments(
            locked_text,
            "",
            jinhsi,
            " says ",
            echo,
            " is ",
            "strong",
            "",
        )

    enable_mock_llm(monkeypatch, calls, response)
    update, message = channel_update(text=CN_LOCK_TEXT, text_html=CN_LOCK_TEXT_HTML, message_id=4001)
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    assert len(calls) == 1
    locked_text, locks, html_mode = calls[0]
    assert html_mode is True
    # Chinese source: terms stay visible as references for the model.
    assert "今汐" in locked_text
    assert "声骸" in locked_text
    assert locks == ()
    assert message.replies == [
        (
            '<b>Jinhsi</b> says <a href="https://example.com">Echo</a>'
            " is <tg-spoiler>strong</tg-spoiler>",
            "HTML",
            4001,
        )
    ]


def test_channel_autotranslate_uses_default_llm_timeout(monkeypatch, sample_db):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
    seen: list[float] = []

    async def fake_call(
        locked_text,
        _locks,
        html_mode=False,
        to_chinese=False,
        timeout_seconds=30.0,
        transport=None,
        **_kwargs,
    ):
        seen.append(timeout_seconds)
        return html_with_segments(
            locked_text, "", "translated", "", "", "", "", ""
        )

    monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
    update, message = channel_update(text=CN_TEXT, text_html=CN_TEXT_HTML)
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    assert seen == [DEFAULT_LLM_TIMEOUT_SECONDS]
    assert DEFAULT_LLM_TIMEOUT_SECONDS == 45.0
    assert message.replies == [
        (
            '<b>translated</b><a href="https://example.com"></a>'
            "<tg-spoiler></tg-spoiler>",
            "HTML",
            4001,
        )
    ]


def test_non_translatable_post_is_silent_and_consumes_no_throttle(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(
        sample_db, config=BotConfig(rate_limit_per_minute=1, owner_user_id=11)
    )
    # No Chinese and no Latin letters -> nothing worth translating -> silent,
    # and the gate returns before any throttle slot is consumed.
    noise_update, noise_message = channel_update(
        text="🔥🔥🔥 123 !!!", message_id=4010
    )

    asyncio.run(channel_post_handler(noise_update, context))

    assert noise_message.replies == []
    assert calls == []

    cn_update, cn_message = channel_update(text=CN_TEXT, message_id=4011)
    asyncio.run(channel_post_handler(cn_update, context))

    assert cn_message.replies == [("translated", None, 4011)]
    assert len(calls) == 1


def test_english_post_translates_to_chinese_html(monkeypatch, sample_db):
    calls = []

    def response(locked_text, locks, references):
        jinhsi = placeholder_for(locks, "Jinhsi", references)
        echo = placeholder_for(locks, "Echo", references)
        return html_with_segments(
            locked_text, "", jinhsi, "装备了", echo, ""
        )

    enable_mock_llm(monkeypatch, calls, response)
    update, message = channel_update(
        text="Jinhsi equips Echo",
        text_html="<b>Jinhsi</b> equips <tg-spoiler>Echo</tg-spoiler>",
        message_id=4012,
    )
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    assert message.replies == [
        ("<b>今汐</b>装备了<tg-spoiler>声骸</tg-spoiler>", "HTML", 4012)
    ]
    assert len(calls) == 1
    assert calls[0][2] is True  # HTML pipeline used


def test_english_exact_term_post_emits_official_chinese(monkeypatch, sample_db):
    disable_llm(monkeypatch)
    llm_calls = forbid_llm_call(monkeypatch)
    update, message = channel_update(text="Echo", text_html="Echo", message_id=4013)
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    # Dictionary-first, zero LLM: English term -> official Chinese, plain.
    assert message.replies == [("声骸", None, 4013)]
    assert llm_calls == []


class FloodingFakeMessage(FakeMessage):
    """FakeMessage whose reply_text raises RetryAfter on chosen attempts."""

    def __init__(self, *args, flood_attempts=(), **kwargs):
        super().__init__(*args, **kwargs)
        self.flood_attempts = set(flood_attempts)
        self.attempts = 0

    async def reply_text(self, text: str, **kwargs):
        self.attempts += 1
        if self.attempts in self.flood_attempts:
            raise RetryAfter(0)
        return await super().reply_text(text, **kwargs)


@pytest.mark.parametrize("recovers", [True, False])
def test_channel_tag_loss_uses_bounded_recovery(monkeypatch, sample_db, recovers):
    from wuwaterm_telegram.channel import _handle_channel_post, execute_queued_channel_task
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    calls = []
    # Dropping a paired inline tag is a defect Core 0.33.0 still corrects.
    bad = "她出现在洞穴里。"
    good = "<b>今汐</b>出现在洞穴里。"
    answers = iter([bad, bad, good if recovers else bad])
    enable_mock_llm(monkeypatch, calls, lambda _text, _locks: next(answers))
    update, message = channel_update(
        text="<b>Jinhsi</b> appears in the cave.", text_html=""
    )
    context = make_context(sample_db)
    app = context.application
    app.bot = context.bot
    queue = ChannelTaskQueue(max_attempts=2, base_backoff_seconds=0)
    app.bot_data[CHANNEL_QUEUE_KEY] = queue

    async def replay(task):
        return await execute_queued_channel_task(app, task)

    async def run():
        outcome = await _handle_channel_post(update, context)
        assert outcome.reason == "operation_budget"
        assert outcome.kind == "retryable_failure"
        assert len(calls) == 1
        assert await queue.process_once(replay)
        task = queue.get(-2001, message.message_id)
        assert task is not None and task.attempts == 1
        assert task.last_reason == "operation_budget"
        assert not context.bot.sent_messages
        assert await queue.process_once(replay)
        assert not await queue.process_once(replay)

    asyncio.run(run())
    assert len(calls) == 3
    assert message.replies == []
    assert context.bot.sent_messages == ([(-2001, good)] if recovers else [])
    assert queue.get(-2001, message.message_id) is None
    assert queue.stats().failed == (0 if recovers else 1)


def _failed_send(cause: Exception) -> NetworkError:
    """A `NetworkError` shaped like python-telegram-bot's `raise ... from err`."""
    error = NetworkError(f"httpx.{type(cause).__name__}: {cause}")
    error.__cause__ = cause
    return error


def _queued_app(context):
    from wuwaterm_telegram.channel import execute_queued_channel_task
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    app = context.application
    app.bot = context.bot
    queue = ChannelTaskQueue(base_backoff_seconds=0)
    app.bot_data[CHANNEL_QUEUE_KEY] = queue

    async def replay(task):
        return await execute_queued_channel_task(app, task)

    return queue, replay


@pytest.mark.parametrize(
    ("cause", "never_left"),
    [(httpx.ConnectError("refused"), True), (httpx.ReadError("reset"), False)],
)
def test_only_a_post_that_never_left_is_queued_again(monkeypatch, sample_db, cause, never_left):
    from wuwaterm_telegram.channel import _handle_channel_post

    enable_mock_llm(monkeypatch, [], lambda _text, _locks: "translated")
    update, message = channel_update(text=CN_TEXT)
    context = make_context(sample_db)
    queue, replay = _queued_app(context)
    index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]

    async def failing_reply(*_args, **_kwargs):
        raise _failed_send(cause)

    message.reply_text = failing_reply

    async def run():
        outcome = await _handle_channel_post(update, context)
        assert [row["outcome"] for row in index.missed_posts()] == ["delivery"]
        assert queue.has_delivery_unknown(-2001, message.message_id) is not never_left
        assert (queue.get(-2001, message.message_id) is not None) is never_left
        assert await queue.process_once(replay) is never_left
        return outcome

    outcome = asyncio.run(run())
    assert outcome.kind == ("retryable_failure" if never_left else "uncertain_delivery")
    assert context.bot.sent_messages == ([(-2001, "translated")] if never_left else [])
    assert len(index.missed_posts()) == (0 if never_left else 1)


def test_a_retry_after_a_later_part_never_left_does_not_repeat_the_first(monkeypatch, sample_db):
    from wuwaterm_telegram.channel import _handle_channel_post

    translated = "A" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 17)
    enable_mock_llm(monkeypatch, [], lambda _text, _locks: translated)
    update, message = channel_update(text=CN_TEXT)
    context = make_context(sample_db)
    queue, replay = _queued_app(context)
    send = message.reply_text

    async def second_part_never_leaves(text, **kwargs):
        if message.replies:
            raise _failed_send(httpx.ConnectError("refused"))
        return await send(text, **kwargs)

    message.reply_text = second_part_never_leaves

    async def run():
        await _handle_channel_post(update, context)
        assert await queue.process_once(replay)

    asyncio.run(run())
    first, second = message.replies[0][0], context.bot.sent_messages[0][1]
    assert first + second == translated and len(message.replies) == 1
    assert len(context.bot.sent_messages) == 1
    # The first part is edited in place under its own id, not posted again.
    assert [(text, reply_id) for text, _, _, reply_id in context.bot.edits] == [
        (first, message.message_id + 1000)
    ]
    assert not queue.has_delivery_unknown(-2001, message.message_id)


def test_channel_no_html_falls_back_to_plain_pipeline(monkeypatch, sample_db, caplog):
    calls = []
    enable_mock_llm(
        monkeypatch, calls, lambda _t, _l: "This channel text needs translating."
    )
    update, message = channel_update(text=CN_TEXT, text_html="", message_id=4025)
    context = make_context(sample_db)

    with caplog.at_level(logging.INFO, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(update, context))

    assert "reason=no_html_plain_fallback" in caplog.text
    assert [html_mode for _t, _l, html_mode in calls] == [False]
    assert message.replies == [
        ("This channel text needs translating.", None, 4025)
    ]
    runtime = context.application.bot_data[CHANNEL_RUNTIME_KEY]
    # Plain route reserves exactly one call token; the consumed token stays
    # in the rolling budget window.
    assert len(runtime._budget_tokens) == 1


def _capture_llm(monkeypatch, *, answer=None):
    """Record the direction and input text of every mocked model call."""
    seen: list[tuple[str, bool, bool]] = []

    async def fake_call(
        locked_text,
        locks,
        html_mode=False,
        to_chinese=False,
        timeout_seconds=30.0,
        transport=None,
        references=(),
        **_kwargs,
    ):
        del locks, timeout_seconds, transport, references
        seen.append((locked_text, html_mode, to_chinese))
        return answer if answer is not None else locked_text

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
    monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
    return seen


def test_channel_plain_post_strips_wrapper_markers_before_translation(
    monkeypatch, sample_db, caplog
):
    caplog.set_level(logging.INFO, logger="wuwaterm_telegram.channel")
    seen = _capture_llm(monkeypatch)
    update, message = channel_update(
        text="[Wuthering Waves 3.7]\n[spoiler]\n> 今汐登场", text_html="", message_id=4030
    )
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    assert [html_mode for _t, html_mode, _d in seen] == [False]
    locked_text = seen[0][0]
    assert "Wuthering Waves" not in locked_text
    assert "spoiler" not in locked_text.casefold()
    assert not locked_text.lstrip().startswith(">")
    assert "Wuthering Waves" not in message.replies[0][0]
    assert "wrapper_marker_left" not in caplog.text

    # Full-width letters are no longer recognised; the log says one stayed in.
    update, _ = channel_update(
        text="［ｓｐｏｉｌｅｒ］\n今汐登场", text_html="", message_id=4031
    )
    asyncio.run(channel_post_handler(update, context))

    assert caplog.text.count("wrapper_marker_left") == 1


def test_mixed_language_posts_follow_the_shared_core_direction(
    monkeypatch, sample_db
):
    # Direction is Core's shared rule on the stripped text, not script
    # presence: an English sentence carrying one Chinese term goes to
    # Chinese, and a Chinese sentence carrying one English name goes to
    # English.
    cases = [
        (
            "Jinhsi 今汐 gains 20 percent damage after using this skill.",
            True,
            "今汐使用该技能后伤害提高20%。",
        ),
        ("今汐 Jinhsi 释放共鸣技能。", False, "Jinhsi uses her Resonance Skill."),
    ]
    for index, (text, to_chinese, answer) in enumerate(cases):
        seen = _capture_llm(monkeypatch, answer=answer)
        update, message = channel_update(text=text, message_id=4065 + index)
        context = make_context(sample_db)

        asyncio.run(channel_post_handler(update, context))

        assert [(html_mode, direction) for _t, html_mode, direction in seen] == [
            (False, to_chinese)
        ], text
        assert message.replies == [(answer, None, 4065 + index)], text


def test_channel_spoiler_label_does_not_flip_english_content_to_to_en(
    monkeypatch, sample_db
):
    # The classifier gates on the stripped text, so the CJK label must not
    # flip English content: stripped, the post is pure English and the
    # shared direction sends it to Chinese.
    for index, text in enumerate(("【剧透】Rover meets Jinhsi", "#剧透 Rover meets Jinhsi")):
        seen = _capture_llm(monkeypatch, answer="漂泊者遇见今汐。")
        update, message = channel_update(text=text, message_id=4040 + index)
        context = make_context(sample_db)

        asyncio.run(channel_post_handler(update, context))

        assert [(html_mode, to_chinese) for _t, html_mode, to_chinese in seen] == [
            (False, True)
        ]
        assert message.replies == [("漂泊者遇见今汐。", None, 4040 + index)]


def test_channel_version_tag_without_content_is_skipped(
    monkeypatch, sample_db, caplog
):
    # 14 Latin letters in the version tag are enough for the to_zh branch, so
    # the raw post would buy an LLM call; stripped there is nothing to
    # translate and the post is skipped for free.
    llm_calls = forbid_llm_call(monkeypatch)
    update, message = channel_update(text="[Wuthering Waves 3.7] 🎉", message_id=4042)
    context = make_context(sample_db)

    with caplog.at_level(logging.INFO, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(update, context))

    assert llm_calls == []
    assert message.replies == []
    assert "reason=language_threshold" in caplog.text


def test_channel_dictionary_hit_ignores_a_wrapper_prefix_with_rendered_html(
    monkeypatch, sample_db
):
    # The default (non-empty) text_html is what production always has, so the
    # lookup must not depend on the "no rendered HTML" fallback branch.
    disable_llm(monkeypatch)
    llm_calls = forbid_llm_call(monkeypatch)
    update, message = channel_update(
        text="[spoiler]\n声骸", text_html="<b>[spoiler]</b>\n声骸", message_id=4045
    )
    samples = sample_db.parent / "channel_samples.jsonl"
    context = make_context(
        sample_db,
        config=BotConfig(
            rate_limit_per_minute=10,
            owner_user_id=11,
            channel_samples_path=str(samples),
        ),
    )

    asyncio.run(channel_post_handler(update, context))

    assert message.replies == [("Echo", None, 4045)]
    assert llm_calls == []
    assert json.loads(samples.read_text(encoding="utf-8"))["source"] == "声骸"


def test_channel_html_post_keeps_wrapper_markup_but_translates_to_english(
    monkeypatch, sample_db
):
    seen = _capture_llm(monkeypatch)
    update, message = channel_update(
        text="[Wuthering Waves 3.7]\n\n今汐登场",
        text_html="<b>[Wuthering Waves 3.7]</b>\n\n今汐登场",
        message_id=4032,
    )
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    # The HTML payload is translated as written; only the direction check and
    # the plain route work from the stripped text.
    assert [(html_mode, to_chinese) for _t, html_mode, to_chinese in seen] == [
        (True, False)
    ]
    assert "Wuthering Waves 3.7" in message.replies[0][0]


def test_channel_formatted_edit_sample_records_the_text_sent(
    monkeypatch, sample_db, tmp_path
):
    samples = tmp_path / "channel_samples.jsonl"
    enable_mock_llm(
        monkeypatch,
        [],
        lambda locked_text, _locks: html_with_segments(
            locked_text, "", "[Wuthering Waves 3.7]", "\nThe update is ready"
        ),
    )
    context = make_context(
        sample_db,
        config=BotConfig(
            rate_limit_per_minute=10,
            owner_user_id=11,
            channel_samples_path=str(samples),
        ),
    )
    now = datetime.now(timezone.utc)

    for body, edit_date in (
        ("版本内容已经更新完毕", None),
        ("版本内容已经更新完毕\nXYZ", now),
    ):
        update, message = channel_update(
            text=f"[Wuthering Waves 3.7]\n{body}",
            text_html=f"<b>[Wuthering Waves 3.7]</b>\n{body}",
            message_id=4033,
            date=now,
            edit_date=edit_date,
        )
        asyncio.run(channel_post_handler(update, context))

    record = json.loads(samples.read_text(encoding="utf-8").splitlines()[-1])
    assert record["edit"] is True
    assert record["source"] == message.text


def test_channel_no_html_dictionary_hit_still_exact(monkeypatch, sample_db):
    disable_llm(monkeypatch)
    llm_calls = forbid_llm_call(monkeypatch)
    update, message = channel_update(text="声骸", text_html="", message_id=4026)
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    assert message.replies == [("Echo", None, 4026)]
    assert llm_calls == []


def test_channel_send_retries_once_after_flood_wait(monkeypatch, sample_db, caplog):
    calls = []

    def response(locked_text, _locks):
        return html_with_segments(locked_text, "", "Translated text", "")

    enable_mock_llm(monkeypatch, calls, response)
    message = FloodingFakeMessage(
        message_id=4027,
        text=CN_TEXT,
        text_html="<b>这是一段需要翻译的频道文本</b>",
        sender_chat=SimpleNamespace(id=-3001, type="channel"),
        is_automatic_forward=True,
        flood_attempts={1},
    )
    update = SimpleNamespace(
        update_id=None,
        effective_message=message,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    context = make_context(sample_db)

    with caplog.at_level(logging.WARNING, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(update, context))

    assert "flood wait" in caplog.text
    assert message.replies == [("<b>Translated text</b>", "HTML", 4027)]


def test_channel_multichunk_flood_wait_never_duplicates(monkeypatch, sample_db):
    calls = []
    long_visible = "x" * 5000

    def response(locked_text, _locks):
        return html_with_segments(locked_text, "", long_visible, "")

    enable_mock_llm(monkeypatch, calls, response)
    # Flood on the SECOND chunk send: the retry must resend only chunk 2.
    message = FloodingFakeMessage(
        message_id=4028,
        text=CN_TEXT,
        text_html="<b>这是一段需要翻译的频道文本</b>",
        sender_chat=SimpleNamespace(id=-3001, type="channel"),
        is_automatic_forward=True,
        flood_attempts={2},
    )
    update = SimpleNamespace(
        update_id=None,
        effective_message=message,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    # Long HTML output splits into balanced HTML chunks; each chunk sent once.
    assert len(message.replies) == 2
    assert all(mode == "HTML" for _text, mode, _reply_to in message.replies)
    delivered = [text for text, _mode, _reply_to in message.replies]
    assert all(validate_telegram_html(chunk) for chunk in delivered)
    assert "".join(strip_telegram_html(chunk) for chunk in delivered) == long_visible
    assert message.attempts == 3  # chunk1 ok, chunk2 flood, chunk2 retry


def test_invalid_api_response_does_not_trigger_plain_fallback(
    monkeypatch, sample_db, caplog
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
    calls = []

    async def fake_call(_locked_text, _locks, html_mode=False, **_kwargs):
        calls.append(html_mode)
        raise LLMTranslationError(
            "unavailable", reason="invalid_api_response"
        )

    monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
    update, message = channel_update(
        text=CN_TEXT, text_html=CN_TEXT_HTML, message_id=4042
    )
    context = make_context(sample_db)

    with caplog.at_level(logging.WARNING, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(update, context))

    # A gateway/schema outage would fail the plain retry identically; do not
    # burn the second call.
    assert calls == [True]
    assert message.replies == []
    assert "reason=invalid_api_response" in caplog.text


def test_flood_retry_aborts_when_authorization_revoked_during_wait(
    monkeypatch, sample_db, caplog
):
    calls = []

    def response(locked_text, _locks):
        return html_with_segments(locked_text, "", "Translated", "")

    enable_mock_llm(monkeypatch, calls, response)
    context = make_context(sample_db)
    settings = context.application.bot_data[CHAT_SETTINGS_KEY]

    class RevokingFloodMessage(FakeMessage):
        async def reply_text(self, text: str, **kwargs):
            if not self.replies and settings.is_allowed(-2001):
                # First attempt: flood-wait AND the chat gets revoked while
                # the sender sleeps it out.
                settings.disallow(-2001)
                raise RetryAfter(0)
            return await super().reply_text(text, **kwargs)

    message = RevokingFloodMessage(
        message_id=4043,
        text=CN_TEXT,
        text_html="<b>这是一段需要翻译的频道文本</b>",
        sender_chat=SimpleNamespace(id=-3001, type="channel"),
        is_automatic_forward=True,
    )
    update = SimpleNamespace(
        update_id=None,
        effective_message=message,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )

    with caplog.at_level(logging.WARNING, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(update, context))

    assert message.replies == []
    assert "flood-wait retry aborted: delivery gate closed" in caplog.text


def test_edit_flood_retry_rechecks_authorization(monkeypatch, sample_db):
    def revoke_on_first_edit(*_args):
        settings.disallow(-2001)
        return RetryAfter(0)

    enable_mock_llm(monkeypatch, [], lambda *_: "Updated translation")
    bot = FakeBot(edit_raises=revoke_on_first_edit)
    context = make_context(sample_db, bot=bot)
    settings = context.application.bot_data[CHAT_SETTINGS_KEY]
    context.application.bot_data[CHANNEL_REPLY_INDEX_KEY].remember(-2001, 4044, 5044)
    update, message = channel_update(
        text=CN_TEXT, message_id=4044, edit_date=datetime.now(timezone.utc)
    )

    asyncio.run(channel_post_handler(update, context))

    assert len(bot.edit_attempts) == 1
    assert bot.edits == message.replies == []


def test_flood_retry_accepts_timedelta_retry_after(monkeypatch):
    # PTB >= 23 reports retry_after as datetime.timedelta (opt in early with
    # PTB_TIMEDELTA=1); the flood retry must treat both shapes identically.
    # A zero delay keeps the test instant.
    monkeypatch.setenv("PTB_TIMEDELTA", "1")
    attempts = []

    async def send():
        attempts.append(1)
        if len(attempts) == 1:
            raise RetryAfter(timedelta(seconds=0))
        return "sent"

    assert asyncio.run(send_with_flood_retry(send)) == "sent"
    assert len(attempts) == 2


@pytest.mark.parametrize("reason", ["timeout", "upstream", "connect", "request"])
def test_html_transport_failure_queues_without_plain_retry(
    monkeypatch, sample_db, caplog, reason
):
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
    calls = []

    async def fake_call(_locked_text, _locks, html_mode=False, **_kwargs):
        calls.append(html_mode)
        raise LLMTranslationError("unavailable", reason=reason)

    monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
    update, message = channel_update(
        text=CN_TEXT, text_html=CN_TEXT_HTML, message_id=4023
    )
    context = make_context(sample_db)

    with caplog.at_level(logging.WARNING, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(update, context))

    # Transport-shaped failures would fail again immediately; no plain retry.
    assert calls == [True]
    assert message.replies == []
    assert "mode=none" in caplog.text
    assert context.application.bot_data[CHANNEL_QUEUE_KEY].stats().pending == 1


def test_invalid_html_result_is_delivered_as_plain(monkeypatch, sample_db):
    calls = []

    def response(locked_text, _locks):
        return html_with_segments(locked_text, "", "Translated channel text", "")

    enable_mock_llm(monkeypatch, calls, response)
    # Force the post-restore validation to reject the (otherwise valid) HTML
    # to exercise the belt-and-suspenders branch.
    monkeypatch.setattr(
        "wuwaterm_telegram.channel.validate_telegram_html", lambda _html: False
    )
    update, message = channel_update(
        text=CN_TEXT,
        text_html="<b>这是一段需要翻译的频道文本</b>",
        message_id=4024,
    )
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    assert len(calls) == 1
    assert message.replies == [("Translated channel text", None, 4024)]


def test_caption_post_uses_same_html_pipeline(monkeypatch, sample_db):
    calls = []

    def response(locked_text, locks, references):
        jinhsi = placeholder_for(locks, "Jinhsi", references, to_chinese=False)
        return html_with_segments(locked_text, "", jinhsi, " arrives")

    enable_mock_llm(monkeypatch, calls, response)
    update, message = channel_update(
        caption="今汐登场", caption_html="<b>今汐</b>登场", message_id=4030
    )
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    assert len(calls) == 1
    assert calls[0][2] is True
    assert message.replies == [("<b>Jinhsi</b> arrives", "HTML", 4030)]


def test_channel_autotranslate_bypasses_public_command_throttle(
    monkeypatch, sample_db
):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(
        sample_db,
        config=BotConfig(rate_limit_per_minute=1, owner_user_id=11),
        args=["声骸"],
    )

    for idx, text in enumerate([CN_TEXT, f"{CN_TEXT}。", CN_TEXT]):
        update, message = channel_update(text=text, message_id=4040 + idx)
        asyncio.run(channel_post_handler(update, context))
        # Every post translates: no throttle, full HTML reply, cumulative calls.
        assert message.replies == [("translated", None, 4040 + idx)]
        assert len(calls) == idx + 1

    context.application.bot_data[CORE_BACKEND_KEY] = api_backend(sample_db)
    tr_update, tr_message = command_update(message_id=4050, user_id=42)
    context.application.bot_data[CHAT_SETTINGS_KEY].set_public(-2001, True)
    asyncio.run(term_command(tr_update, context))

    assert tr_message.replies == [("Echo", None, 4050)]


def test_channel_post_skipped_when_chat_not_allowlisted(monkeypatch, sample_db):
    # Finding B: the linked-channel auto-translate path is also gated on the
    # allowlist, so an unauthorized or revoked group (e.g. one where leave_chat
    # failed) cannot keep getting posts translated and burning LLM budget.
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(sample_db, allowlist=())  # -2001 NOT allowlisted
    update, message = channel_update(text=CN_TEXT, message_id=4600)

    asyncio.run(channel_post_handler(update, context))

    assert message.replies == []  # nothing translated/posted
    assert calls == []  # zero LLM calls


def test_channel_reply_is_skipped_if_chat_revoked_during_llm(monkeypatch, sample_db):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def run():
        started = asyncio.Event()
        release = asyncio.Event()
        calls = 0

        async def fake_call(
            _locked_text,
            _locks,
            html_mode=False,
            to_chinese=False,
            timeout_seconds=30.0,
            transport=None,
            **_kwargs,
        ):
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            return "translated"

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(sample_db)
        update, message = channel_update(text=CN_TEXT, message_id=4601)
        task = asyncio.create_task(channel_post_handler(update, context))
        await asyncio.wait_for(started.wait(), timeout=5)

        settings = context.application.bot_data[CHAT_SETTINGS_KEY]
        settings.disallow(-2001)
        release.set()
        await asyncio.wait_for(task, timeout=5)

        assert calls == 1
        assert message.replies == []

    asyncio.run(run())


def test_budget_exhaustion_is_silent_with_one_clean_warning(
    monkeypatch, sample_db, caplog
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def fake_call(
        _locked_text,
        _locks,
        html_mode=False,
        to_chinese=False,
        timeout_seconds=30.0,
        transport=None,
        **_kwargs,
    ):
        raise llm_error_from_response(
            httpx.Response(429, text='{"error":"max_budget exceeded"}')
        )

    monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
    update, message = channel_update(text=CN_TEXT, message_id=4060)
    context = make_context(sample_db)

    with caplog.at_level(logging.WARNING, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(update, context))

    assert message.replies == []
    warnings = [
        record
        for record in caplog.records
        if record.levelno == logging.WARNING and record.name == "wuwaterm_telegram.channel"
    ]
    assert len(warnings) == 1
    warning_text = warnings[0].getMessage()
    assert "max_budget" not in warning_text
    assert "429" not in warning_text
    assert CN_TEXT not in warning_text
    assert "127.0.0.1" not in warning_text
    assert "test-key" not in warning_text
    assert "stage=llm" in warning_text


def test_channel_llm_burst_is_bounded_and_queue_full_is_observable(
    monkeypatch, sample_db
):
    async def run() -> None:
        monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "https://gateway.example/v1")
        monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
        monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
        release = asyncio.Event()
        started = 0

        async def fake_call(*_args, **_kwargs):
            nonlocal started
            started += 1
            await release.wait()
            return "translated"

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        config = BotConfig(
            owner_user_id=11,
            llm_max_concurrency=1,
            channel_max_pending=1,
            channel_llm_calls_per_minute=10,
        )
        context = make_context(sample_db, config=config)
        updates = [channel_update(text=CN_TEXT, message_id=4700 + index) for index in range(3)]
        tasks = [
            asyncio.create_task(channel_post_handler(update, context))
            for update, _message in updates
        ]
        await asyncio.sleep(0)
        await asyncio.sleep(0)

        runtime = context.application.bot_data[CHANNEL_RUNTIME_KEY]
        snapshot = runtime.snapshot()
        assert started == 1
        assert snapshot.active == 1
        assert snapshot.pending == 1
        assert snapshot.outcomes["skipped:queue_full"] == 1

        release.set()
        await asyncio.gather(*tasks)
        assert started == 2
        assert updates[2][1].replies == []
        assert runtime.snapshot().active == 0
        assert runtime.snapshot().pending == 0

    asyncio.run(run())


def test_edit_yields_to_new_posts_near_budget_exhaustion(monkeypatch, sample_db):
    async def run() -> None:
        calls = []
        enable_mock_llm(monkeypatch, calls, lambda _t, _l: "translated")
        context = make_context(
            sample_db,
            config=BotConfig(owner_user_id=11, channel_llm_calls_per_minute=3),
        )
        now = datetime.now(timezone.utc)

        original, original_message = channel_update(
            text=CN_TEXT, message_id=4760, date=now
        )
        await channel_post_handler(original, context)
        assert original_message.replies == [("translated", None, 4760)]
        # The original consumed 1 started call of the 3/min budget. An edit
        # needing 1 call would leave less than the new-post headroom.
        edit, edit_message = channel_update(
            text=f"{CN_TEXT}更新",
            message_id=4760,
            update_id=300,
            date=now,
            edit_date=now,
        )
        await channel_post_handler(edit, context)
        runtime = context.application.bot_data[CHANNEL_RUNTIME_KEY]
        assert runtime.snapshot().outcomes["skipped:edit_yield"] == 1
        assert context.bot.edits == []
        assert edit_message.replies == []

        # A new post may still spend what the edit was not allowed to.
        fresh, fresh_message = channel_update(
            text=CN_TEXT, message_id=4761, date=now
        )
        await channel_post_handler(fresh, context)
        assert fresh_message.replies == [("translated", None, 4761)]

    asyncio.run(run())


def test_capacity_skip_dm_reaches_owner_once_per_cooldown(monkeypatch, sample_db):
    async def run() -> None:
        calls = []
        enable_mock_llm(monkeypatch, calls, lambda _t, _l: "translated")
        bot = FakeBot()
        context = make_context(
            sample_db,
            config=BotConfig(owner_user_id=11, channel_llm_calls_per_minute=1),
            bot=bot,
        )
        now = datetime.now(timezone.utc)
        first, first_message = channel_update(
            text=CN_TEXT, message_id=4770, date=now
        )
        await channel_post_handler(first, context)
        assert first_message.replies == [("translated", None, 4770)]

        second, second_message = channel_update(
            text=CN_TEXT, message_id=4771, date=now
        )
        await channel_post_handler(second, context)
        assert second_message.replies == []
        assert len(bot.sent_messages) == 1
        chat_id, text = bot.sent_messages[0]
        assert chat_id == 11
        assert "llm_budget" in text
        # The notice must never carry channel content.
        assert CN_TEXT not in text

        # Cooldown: a further skip within the window is counted, not sent.
        third, third_message = channel_update(
            text=CN_TEXT, message_id=4772, date=now
        )
        await channel_post_handler(third, context)
        assert third_message.replies == []
        assert len(bot.sent_messages) == 1

    asyncio.run(run())


def test_capacity_notice_failure_stays_silent(monkeypatch, sample_db):
    async def run() -> None:
        calls = []
        enable_mock_llm(monkeypatch, calls, lambda _t, _l: "translated")
        bot = FakeBot(send_raises=TelegramError("owner blocked the bot"))
        context = make_context(
            sample_db,
            config=BotConfig(owner_user_id=11, channel_llm_calls_per_minute=1),
            bot=bot,
        )
        now = datetime.now(timezone.utc)
        first, _first_message = channel_update(
            text=CN_TEXT, message_id=4780, date=now
        )
        await channel_post_handler(first, context)
        second, second_message = channel_update(
            text=CN_TEXT, message_id=4781, date=now
        )
        # A rejected post whose owner notice fails must not raise or reply.
        await channel_post_handler(second, context)
        assert second_message.replies == []

    asyncio.run(run())


def test_capacity_notice_failure_retries_and_preserves_count(monkeypatch, sample_db):
    async def run() -> None:
        calls = []
        enable_mock_llm(monkeypatch, calls, lambda _t, _l: "translated")
        bot = FakeBot(send_raises=TelegramError("transient network error"))
        context = make_context(
            sample_db,
            config=BotConfig(owner_user_id=11, channel_llm_calls_per_minute=1),
            bot=bot,
        )
        # Controllable clock so the short failure-retry window can be crossed.
        now = [1000.0]
        context.application.bot_data[CHANNEL_CAPACITY_NOTIFIER_KEY] = (
            CapacitySkipNotifier(clock=lambda: now[0])
        )
        stamp = datetime.now(timezone.utc)
        first, _ = channel_update(text=CN_TEXT, message_id=4790, date=stamp)
        await channel_post_handler(first, context)

        # First rejection: the DM attempt fails; the failed count is kept.
        second, _ = channel_update(text=CN_TEXT, message_id=4791, date=stamp)
        await channel_post_handler(second, context)
        assert bot.sent_messages == []

        # Inside the failure retry window the next skip is aggregated, not sent.
        third, _ = channel_update(text=CN_TEXT, message_id=4792, date=stamp)
        await channel_post_handler(third, context)
        assert bot.sent_messages == []

        # Past the retry window the alert goes out with all three skips folded in.
        bot._send_raises = None
        now[0] += 61.0
        fourth, _ = channel_update(text=CN_TEXT, message_id=4793, date=stamp)
        await channel_post_handler(fourth, context)
        assert len(bot.sent_messages) == 1
        chat_id, text = bot.sent_messages[0]
        assert chat_id == 11
        assert "3" in text
        assert CN_TEXT not in text

    asyncio.run(run())


def test_channel_multichunk_budget_rejects_before_first_llm_call(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "https://gateway.example/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
    calls = []

    async def fake_call(*_args, **_kwargs):
        calls.append(True)
        return "translated"

    monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
    context = make_context(
        sample_db,
        config=BotConfig(
            owner_user_id=11,
            channel_text_limit=4096,
            channel_llm_calls_per_minute=2,
        ),
    )
    update, message = channel_update(text="中" * 4096, message_id=4710)

    asyncio.run(channel_post_handler(update, context))

    assert calls == []
    assert message.replies == []
    runtime = context.application.bot_data[CHANNEL_RUNTIME_KEY]
    assert runtime.snapshot().outcomes["skipped:llm_budget"] == 1


def test_channel_rechecks_freshness_after_waiting_for_llm_slot(
    monkeypatch, sample_db
):
    async def run() -> None:
        monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "https://gateway.example/v1")
        monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
        monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
        current = datetime(2026, 1, 1, tzinfo=timezone.utc)

        class FakeDateTime:
            @classmethod
            def now(cls, _tz=None):
                return current

        monkeypatch.setattr("wuwaterm_telegram.channel.datetime", FakeDateTime)
        release = asyncio.Event()
        calls = 0

        async def fake_call(*_args, **_kwargs):
            nonlocal calls
            calls += 1
            await release.wait()
            return "translated"

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(
            sample_db,
            config=BotConfig(
                owner_user_id=11,
                llm_max_concurrency=1,
                channel_max_pending=1,
                channel_max_age_seconds=1,
            ),
        )
        first, _ = channel_update(text=CN_TEXT, message_id=4720, date=current)
        second, second_message = channel_update(
            text=CN_TEXT, message_id=4721, date=current
        )
        first_task = asyncio.create_task(channel_post_handler(first, context))
        await asyncio.sleep(0)
        second_task = asyncio.create_task(channel_post_handler(second, context))
        await asyncio.sleep(0)
        current += timedelta(seconds=2)
        release.set()
        await asyncio.gather(first_task, second_task)

        assert calls == 1
        assert second_message.replies == []
        runtime = context.application.bot_data[CHANNEL_RUNTIME_KEY]
        assert runtime.snapshot().outcomes["skipped:stale_after_wait"] == 1

    asyncio.run(run())


@pytest.mark.parametrize(
    ("policy_change", "expected_reason"),
    (
        ("stale", "stale_before_llm"),
        ("revoked", "authorization_changed_before_llm"),
    ),
)
def test_channel_rechecks_policy_after_shared_llm_semaphore_wait(
    monkeypatch, sample_db, policy_change, expected_reason
):
    async def run() -> None:
        monkeypatch.setenv(
            "WUWATERM_OPENAI_BASE_URL", "https://gateway.example/v1"
        )
        monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
        monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
        current = datetime(2026, 1, 1, tzinfo=timezone.utc)

        class FakeDateTime:
            @classmethod
            def now(cls, _tz=None):
                return current

        monkeypatch.setattr("wuwaterm_telegram.channel.datetime", FakeDateTime)
        command_entered = asyncio.Event()
        release_command = asyncio.Event()
        calls: list[str] = []

        async def fake_call(locked_text, *_args, **_kwargs):
            calls.append(locked_text)
            if len(calls) == 1:
                command_entered.set()
                await release_command.wait()
            return "translated"

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(
            sample_db,
            config=BotConfig(
                owner_user_id=11,
                llm_max_concurrency=1,
                channel_max_age_seconds=1,
            ),
        )
        translator = context.application.bot_data[CORE_BACKEND_KEY].translator
        command_task = asyncio.create_task(
            translator.translate_async("命令翻译占用共享并发槽", propagate_errors=True)
        )
        await asyncio.wait_for(command_entered.wait(), timeout=5)

        update, message = channel_update(
            text=CN_TEXT, message_id=4722, date=current
        )
        channel_task = asyncio.create_task(channel_post_handler(update, context))
        await asyncio.sleep(0)
        assert not channel_task.done()

        if policy_change == "stale":
            current += timedelta(seconds=2)
        else:
            context.application.bot_data[CHAT_SETTINGS_KEY].disallow(-2001)
        release_command.set()
        await asyncio.gather(command_task, channel_task)

        assert len(calls) == 1
        assert message.replies == []
        runtime = context.application.bot_data[CHANNEL_RUNTIME_KEY]
        snapshot = runtime.snapshot()
        assert snapshot.outcomes[f"skipped:{expected_reason}"] == 1
        assert snapshot.outcomes.get("llm:started", 0) == 0
        assert snapshot.active == 0
        assert snapshot.pending == 0

    asyncio.run(run())


def test_channel_rechecks_freshness_after_slow_llm_before_delivery(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "https://gateway.example/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
    current = datetime(2026, 1, 1, tzinfo=timezone.utc)

    class FakeDateTime:
        @classmethod
        def now(cls, _tz=None):
            return current

    monkeypatch.setattr("wuwaterm_telegram.channel.datetime", FakeDateTime)
    calls = 0

    async def slow_call(*_args, **_kwargs):
        nonlocal calls, current
        calls += 1
        current += timedelta(seconds=2)
        return "translated"

    monkeypatch.setattr("wuwaterm.sentence._call_llm_async", slow_call)
    context = make_context(
        sample_db,
        config=BotConfig(owner_user_id=11, channel_max_age_seconds=1),
    )
    update, message = channel_update(text=CN_TEXT, message_id=4725, date=current)

    asyncio.run(channel_post_handler(update, context))

    assert calls == 1
    assert message.replies == []
    runtime = context.application.bot_data[CHANNEL_RUNTIME_KEY]
    assert runtime.snapshot().outcomes["skipped:stale_before_delivery"] == 1


def test_queued_edit_rechecks_freshness_after_delivery_lock(
    monkeypatch, sample_db
):
    async def run() -> None:
        monkeypatch.setenv(
            "WUWATERM_OPENAI_BASE_URL", "https://gateway.example/v1"
        )
        monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
        monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
        current = datetime(2026, 1, 1, tzinfo=timezone.utc)

        class FakeDateTime:
            @classmethod
            def now(cls, _tz=None):
                return current

        monkeypatch.setattr("wuwaterm_telegram.channel.datetime", FakeDateTime)
        llm_completed = asyncio.Event()

        async def fake_call(*_args, **_kwargs):
            llm_completed.set()
            return "translated"

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(
            sample_db,
            config=BotConfig(owner_user_id=11, channel_max_age_seconds=1),
        )
        original, original_message = channel_update(
            text=CN_TEXT, message_id=4726, date=current
        )
        await channel_post_handler(original, context)
        assert original_message.replies == [("translated", None, 4726)]

        reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
        lock = reply_index.edit_delivery_lock(-2001, 4726)
        await lock.acquire()
        llm_completed.clear()
        edit, edit_message = channel_update(
            text=f"{CN_TEXT}更新",
            message_id=4726,
            update_id=200,
            date=current,
            edit_date=current,
        )
        task = asyncio.create_task(channel_post_handler(edit, context))
        await asyncio.wait_for(llm_completed.wait(), timeout=5)
        await asyncio.sleep(0)
        assert not task.done()

        current += timedelta(seconds=2)
        lock.release()
        await asyncio.wait_for(task, timeout=5)

        assert edit_message.replies == []
        assert context.bot.edits == []
        runtime = context.application.bot_data[CHANNEL_RUNTIME_KEY]
        assert runtime.snapshot().outcomes["skipped:stale_before_delivery"] == 1

    asyncio.run(run())


def test_channel_delivery_failure_is_safe_and_observable(monkeypatch, sample_db, caplog):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(sample_db)
    update, message = channel_update(text=CN_TEXT, message_id=4730)

    async def fail_delivery(_text: str, **_kwargs):
        raise TelegramError("sensitive upstream detail")

    message.reply_text = fail_delivery
    with caplog.at_level(logging.WARNING, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(update, context))

    runtime = context.application.bot_data[CHANNEL_RUNTIME_KEY]
    outcomes = runtime.snapshot().outcomes
    assert outcomes["delivery:TelegramError"] == 1
    assert "sensitive upstream detail" not in caplog.text
    assert CN_TEXT not in caplog.text


def test_kill_switch_disables_listener_without_llm(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "should not run")
    update, message = channel_update(text=CN_TEXT, message_id=4070)
    context = make_context(
        sample_db,
        config=BotConfig(
            rate_limit_per_minute=10, owner_user_id=11, channel_autotranslate=False
        ),
    )

    asyncio.run(channel_post_handler(update, context))

    assert message.replies == []
    assert calls == []


def test_min_cjk_threshold_gates_short_posts(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(
        sample_db,
        config=BotConfig(rate_limit_per_minute=10, owner_user_id=11, channel_min_cjk=2),
    )

    one_update, one_message = channel_update(text="强! New patch", message_id=4080)
    asyncio.run(channel_post_handler(one_update, context))

    assert one_message.replies == []
    assert calls == []

    two_update, two_message = channel_update(text="很强! New patch", message_id=4081)
    asyncio.run(channel_post_handler(two_update, context))

    assert two_message.replies == [("translated", None, 4081)]
    assert len(calls) == 1


def test_exact_dictionary_hit_replies_official_plain_with_zero_llm(
    monkeypatch, sample_db
):
    disable_llm(monkeypatch)
    llm_calls = forbid_llm_call(monkeypatch)
    update, message = channel_update(text="声骸", message_id=4090)
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    assert message.replies == [("Echo", None, 4090)]
    assert llm_calls == []


def test_non_exact_channel_post_skips_without_llm_config(monkeypatch, sample_db):
    disable_llm(monkeypatch)
    llm_calls = forbid_llm_call(monkeypatch)
    update, message = channel_update(text=CN_TEXT, message_id=4095)
    context = make_context(
        sample_db,
        config=BotConfig(rate_limit_per_minute=1, owner_user_id=11),
        args=["声骸"],
    )

    asyncio.run(channel_post_handler(update, context))

    assert message.replies == []
    assert context.bot.edits == []
    assert llm_calls == []

    context.application.bot_data[CORE_BACKEND_KEY] = api_backend(sample_db)
    tr_update, tr_message = command_update(message_id=4096)
    asyncio.run(term_command(tr_update, context))

    assert tr_message.replies == [("Echo", None, 4096)]


def test_stale_post_is_silent_with_zero_llm_and_zero_throttle(monkeypatch, sample_db):
    """Replayed history (restart backlog, admin-promotion replay) must never
    be translated: a post older than channel_max_age_seconds is skipped
    before the throttle, so a follow-up fresh post still translates."""
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(
        sample_db, config=BotConfig(rate_limit_per_minute=1, owner_user_id=11)
    )
    stale_update, stale_message = channel_update(
        text=CN_TEXT,
        message_id=4100,
        date=datetime.now(timezone.utc) - timedelta(days=2),
    )

    asyncio.run(channel_post_handler(stale_update, context))

    assert stale_message.replies == []
    assert calls == []

    fresh_update, fresh_message = channel_update(
        text=CN_TEXT, message_id=4101, date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(fresh_update, context))

    assert fresh_message.replies == [("translated", None, 4101)]
    assert len(calls) == 1


def test_default_channel_age_allows_delayed_channel_posts(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(
        sample_db, config=BotConfig(rate_limit_per_minute=10, owner_user_id=11)
    )

    delayed_update, delayed_message = channel_update(
        text=CN_TEXT,
        message_id=4102,
        date=datetime.now(timezone.utc) - timedelta(hours=2),
    )

    asyncio.run(channel_post_handler(delayed_update, context))

    assert delayed_message.replies == [("translated", None, 4102)]
    assert len(calls) == 1


def test_post_age_boundary_respects_configured_max_age(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(
        sample_db,
        config=BotConfig(
            rate_limit_per_minute=10, owner_user_id=11, channel_max_age_seconds=60
        ),
    )

    old_update, old_message = channel_update(
        text=CN_TEXT,
        message_id=4110,
        date=datetime.now(timezone.utc) - timedelta(seconds=120),
    )
    asyncio.run(channel_post_handler(old_update, context))

    assert old_message.replies == []
    assert calls == []

    recent_update, recent_message = channel_update(
        text=CN_TEXT,
        message_id=4111,
        date=datetime.now(timezone.utc) - timedelta(seconds=10),
    )
    asyncio.run(channel_post_handler(recent_update, context))

    assert recent_message.replies == [("translated", None, 4111)]
    assert len(calls) == 1


def test_missing_date_is_treated_as_fresh(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    update, message = channel_update(text=CN_TEXT, message_id=4120, date=None)
    context = make_context(sample_db)

    asyncio.run(channel_post_handler(update, context))

    assert message.replies == [("translated", None, 4120)]
    assert len(calls) == 1


def test_from_env_parses_channel_max_age_seconds(monkeypatch):
    monkeypatch.setenv("OWNER_USER_ID", "11")
    monkeypatch.setenv("WUWATERM_CHANNEL_MAX_AGE_SECONDS", "60")

    config = BotConfig.from_env()

    assert config.channel_max_age_seconds == 60


def test_count_cjk_counts_ideographs_only():
    assert count_cjk("今汐说声骸很强") == 7
    assert count_cjk("Patch notes are live now!") == 0
    assert count_cjk("强! New patch") == 1


@pytest.mark.parametrize(
    "snippet",
    [
        "<b>x</b>",
        "<strong>x</strong>",
        "<i>x</i>",
        "<em>x</em>",
        "<u>x</u>",
        "<ins>x</ins>",
        "<s>x</s>",
        "<strike>x</strike>",
        "<del>x</del>",
        '<a href="https://example.com">x</a>',
        "<code>x</code>",
        '<code class="language-python">x</code>',
        "<pre>x</pre>",
        "<blockquote>x</blockquote>",
        "<blockquote expandable>x</blockquote>",
        '<span class="tg-spoiler">x</span>',
        "<tg-spoiler>x</tg-spoiler>",
        '<tg-emoji emoji-id="5368324170671202286">x</tg-emoji>',
        "plain text with &amp; entity",
        "<b>nested <i>tags</i></b>",
    ],
)
def test_validator_accepts_telegram_subset(snippet):
    assert validate_telegram_html(snippet)


@pytest.mark.parametrize(
    "snippet",
    [
        "<div>x</div>",  # disallowed tag
        '<b class="x">y</b>',  # attribute not allowed on b
        "<a>x</a>",  # missing required href
        '<a href="">x</a>',  # empty href
        '<a href="https://example.com" onclick="x">y</a>',  # extra attribute
        '<span class="other">x</span>',  # wrong span class
        "<tg-emoji>x</tg-emoji>",  # missing emoji-id
        '<code class="python">x</code>',  # class without language- prefix
        "<b><i>x</b></i>",  # mismatched nesting
        "<b>x",  # unclosed tag
        "x</b>",  # stray close tag
        "<b/>",  # self-closing (no void tags in the subset)
        "<!-- c -->",  # comment
    ],
)
def test_validator_rejects_invalid_html(snippet):
    assert not validate_telegram_html(snippet)


def test_strip_telegram_html_unescapes_and_never_raises():
    assert strip_telegram_html("<b>Jinhsi</b> &amp; <i>Echo</i>") == "Jinhsi & Echo"
    assert strip_telegram_html("&lt;b&gt;") == "<b>"
    for nasty in ("<b>x", "<<<>>>", "<a href='x", "", "<![CDATA[x]]>", "&#x4e00;"):
        assert isinstance(strip_telegram_html(nasty), str)


# --- channel-post edit dedup (Option B: edit-in-place, update-only) ---
#
# FakeMessage.reply_text returns message_id + 1000, so the bot's reply to a
# post with id N is tracked as reply id N + 1000.


def test_edit_updates_existing_reply_in_place(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(sample_db)

    # New post -> normal in-thread HTML reply, remembered.
    new_update, new_message = channel_update(text=CN_TEXT, message_id=4200)
    asyncio.run(channel_post_handler(new_update, context))
    assert new_message.replies == [("translated", None, 4200)]

    # Same post edited (same message_id, edit_date set) arrives as its own
    # update -> the tracked reply (5200) is edited in place; no new reply.
    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4200, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert edit_message.replies == []
    assert context.bot.edits == [("translated", None, -2001, 5200)]
    assert len(calls) == 2  # the edit re-translated


def test_concurrent_duplicate_original_has_one_producer(monkeypatch, sample_db):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def run():
        started = asyncio.Event()
        release = asyncio.Event()
        calls = 0

        async def fake_call(*_args, **_kwargs):
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            return "translated once"

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(sample_db)
        first_update, first_message = channel_update(text=CN_TEXT, message_id=4190)
        second_update, second_message = channel_update(text=CN_TEXT, message_id=4190)

        producer = asyncio.create_task(channel_post_handler(first_update, context))
        await asyncio.wait_for(started.wait(), timeout=5)
        waiter = asyncio.create_task(channel_post_handler(second_update, context))
        await asyncio.sleep(0)
        assert not waiter.done()

        release.set()
        await asyncio.wait_for(producer, timeout=5)
        await asyncio.wait_for(waiter, timeout=5)

        assert calls == 1
        assert first_message.replies == [("translated once", None, 4190)]
        assert second_message.replies == []

    asyncio.run(run())


def test_sequential_duplicate_original_is_done_without_translation(
    monkeypatch, sample_db
):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(sample_db)

    first_update, first_message = channel_update(text=CN_TEXT, message_id=4191)
    second_update, second_message = channel_update(text=CN_TEXT, message_id=4191)
    asyncio.run(channel_post_handler(first_update, context))
    asyncio.run(channel_post_handler(second_update, context))

    assert len(calls) == 1
    assert first_message.replies == [("translated", None, 4191)]
    assert second_message.replies == []


def test_duplicate_waiter_released_when_producer_translation_fails(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def run():
        started = asyncio.Event()
        release = asyncio.Event()
        calls = 0

        async def fake_call(*_args, **_kwargs):
            nonlocal calls
            calls += 1
            started.set()
            await release.wait()
            raise LLMTranslationError("unavailable")

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(sample_db)
        first_update, first_message = channel_update(text=CN_TEXT, message_id=4192)
        second_update, second_message = channel_update(text=CN_TEXT, message_id=4192)

        producer = asyncio.create_task(channel_post_handler(first_update, context))
        await asyncio.wait_for(started.wait(), timeout=5)
        waiter = asyncio.create_task(channel_post_handler(second_update, context))
        await asyncio.sleep(0)
        release.set()

        await asyncio.wait_for(producer, timeout=5)
        await asyncio.wait_for(waiter, timeout=5)
        reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]

        assert calls == 1
        assert first_message.replies == []
        assert second_message.replies == []
        assert reply_index.was_observed_without_reply(-2001, 4192) is True

    asyncio.run(run())


def test_cancelled_producer_releases_waiter_and_fresh_edit_can_resume(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def run():
        started = asyncio.Event()
        never_release = asyncio.Event()
        calls = 0

        async def fake_call(*_args, **_kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                started.set()
                await never_release.wait()
            return "resumed translation"

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(sample_db)
        first_update, first_message = channel_update(text=CN_TEXT, message_id=4193)
        second_update, second_message = channel_update(text=CN_TEXT, message_id=4193)

        producer = asyncio.create_task(channel_post_handler(first_update, context))
        await asyncio.wait_for(started.wait(), timeout=5)
        waiter = asyncio.create_task(channel_post_handler(second_update, context))
        await asyncio.sleep(0)

        producer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await producer
        await asyncio.wait_for(waiter, timeout=5)

        reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
        assert first_message.replies == []
        assert second_message.replies == []
        assert reply_index.was_observed_without_reply(-2001, 4193) is True

        now = datetime.now(timezone.utc)
        edit_update, edit_message = channel_update(
            text=CN_TEXT,
            message_id=4193,
            date=now,
            edit_date=now,
        )
        await asyncio.wait_for(channel_post_handler(edit_update, context), timeout=5)

        assert calls == 2
        assert edit_message.replies == [("resumed translation", None, 4193)]

    asyncio.run(run())


def test_edit_waits_for_original_inflight_reply(monkeypatch, sample_db):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def run():
        first_started = asyncio.Event()
        release_first = asyncio.Event()
        calls = 0

        async def fake_call(
            _locked_text,
            _locks,
            html_mode=False,
            to_chinese=False,
            timeout_seconds=30.0,
            transport=None,
            **_kwargs,
        ):
            nonlocal calls
            calls += 1
            if calls == 1:
                first_started.set()
                await release_first.wait()
                return "original translation"
            return "edited translation"

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(sample_db)
        new_update, new_message = channel_update(text=CN_TEXT, message_id=4205)
        new_task = asyncio.create_task(channel_post_handler(new_update, context))
        edit_update, edit_message = channel_update(
            text=CN_TEXT, message_id=4205, edit_date=datetime.now(timezone.utc)
        )
        edit_task = asyncio.create_task(channel_post_handler(edit_update, context))
        await asyncio.wait_for(first_started.wait(), timeout=5)
        await asyncio.sleep(0)
        assert not edit_task.done()
        assert edit_message.replies == []

        release_first.set()
        await asyncio.wait_for(new_task, timeout=5)
        await asyncio.wait_for(edit_task, timeout=5)

        assert new_message.replies == [("original translation", None, 4205)]
        assert edit_message.replies == []
        assert context.bot.edits == [("edited translation", None, -2001, 5205)]
        assert calls == 2

    asyncio.run(run())


def test_concurrent_edits_do_not_overwrite_newer_translation(monkeypatch, sample_db):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def run():
        first_edit_started = asyncio.Event()
        release_first_edit = asyncio.Event()
        calls = 0

        async def fake_call(
            _locked_text,
            _locks,
            html_mode=False,
            to_chinese=False,
            timeout_seconds=30.0,
            transport=None,
            **_kwargs,
        ):
            nonlocal calls
            calls += 1
            if calls == 1:
                return "original translation"
            if calls == 2:
                first_edit_started.set()
                await release_first_edit.wait()
                return "older edit translation"
            return "newer edit translation"

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(sample_db)
        new_update, new_message = channel_update(
            text=CN_TEXT, message_id=4215, update_id=100
        )
        await channel_post_handler(new_update, context)
        assert new_message.replies == [("original translation", None, 4215)]

        older_update, _ = channel_update(
            text=f"{CN_TEXT}旧",
            message_id=4215,
            update_id=101,
            edit_date=datetime.now(timezone.utc),
        )
        newer_update, _ = channel_update(
            text=f"{CN_TEXT}新",
            message_id=4215,
            update_id=102,
            edit_date=datetime.now(timezone.utc),
        )
        older_task = asyncio.create_task(channel_post_handler(older_update, context))
        await asyncio.wait_for(first_edit_started.wait(), timeout=5)

        newer_task = asyncio.create_task(channel_post_handler(newer_update, context))
        await asyncio.wait_for(newer_task, timeout=5)
        assert context.bot.edits == [
            ("newer edit translation", None, -2001, 5215)
        ]

        release_first_edit.set()
        await asyncio.wait_for(older_task, timeout=5)

        assert context.bot.edits == [
            ("newer edit translation", None, -2001, 5215)
        ]
        assert calls == 3

    asyncio.run(run())


def test_yielded_edit_does_not_supersede_admitted_edit(monkeypatch, sample_db):
    async def run() -> None:
        edit_started = asyncio.Event()
        release_edit = asyncio.Event()
        calls = 0

        async def fake_call(
            _locked_text,
            _locks,
            html_mode=False,
            to_chinese=False,
            timeout_seconds=30.0,
            transport=None,
            **_kwargs,
        ):
            nonlocal calls
            calls += 1
            if calls == 2:
                edit_started.set()
                await release_edit.wait()
                return "admitted edit translation"
            return "original translation"

        monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
        monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
        monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(
            sample_db,
            config=BotConfig(owner_user_id=11, channel_llm_calls_per_minute=4),
        )
        now = datetime.now(timezone.utc)
        original, original_message = channel_update(
            text=CN_TEXT, message_id=4225, date=now
        )
        await channel_post_handler(original, context)
        assert original_message.replies == [("original translation", None, 4225)]

        # Edit A is admitted (remaining 4 >= required 2 + headroom 2) and
        # blocks inside its LLM call; it reserves 2, leaving 2.
        edit_a, _ = channel_update(
            text=CN_TEXT + "（第一次编辑）",
            message_id=4225,
            update_id=201,
            date=now,
            edit_date=now,
        )
        task_a = asyncio.create_task(channel_post_handler(edit_a, context))
        await asyncio.wait_for(edit_started.wait(), timeout=5)

        # Edit B arrives while A is in flight: remaining 2 < required 2 +
        # headroom 2, so B yields - and must not supersede A's edit token.
        edit_b, _ = channel_update(
            text=CN_TEXT + "（第二次编辑）",
            message_id=4225,
            update_id=202,
            date=now,
            edit_date=now,
        )
        await channel_post_handler(edit_b, context)
        assert calls == 2
        assert context.bot.edits == []

        release_edit.set()
        await asyncio.wait_for(task_a, timeout=5)
        # A's completed translation is delivered; with the old early
        # begin_edit, B's token superseded A's and A was dropped as stale.
        assert context.bot.edits == [
            ("admitted edit translation", None, -2001, 5225)
        ]
        assert calls == 2

    asyncio.run(run())


def test_queue_rejected_edit_does_not_supersede_admitted_edit(monkeypatch, sample_db):
    async def run() -> None:
        edit_started = asyncio.Event()
        release_edit = asyncio.Event()
        calls = 0

        async def fake_call(
            _locked_text,
            _locks,
            html_mode=False,
            to_chinese=False,
            timeout_seconds=30.0,
            transport=None,
            **_kwargs,
        ):
            nonlocal calls
            calls += 1
            if calls == 2:
                edit_started.set()
                await release_edit.wait()
                return "admitted edit translation"
            return "original translation"

        monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
        monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
        monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        # One active slot, no pending: edit B passes the budget-yield check
        # (plenty of budget) but loses reserve() to queue_full.
        context = make_context(
            sample_db,
            config=BotConfig(
                owner_user_id=11,
                llm_max_concurrency=1,
                channel_max_pending=0,
                channel_llm_calls_per_minute=10,
            ),
        )
        now = datetime.now(timezone.utc)
        original, original_message = channel_update(
            text=CN_TEXT, message_id=4235, date=now
        )
        await channel_post_handler(original, context)
        assert original_message.replies == [("original translation", None, 4235)]

        edit_a, _ = channel_update(
            text=CN_TEXT + "（第一次编辑）",
            message_id=4235,
            update_id=301,
            date=now,
            edit_date=now,
        )
        task_a = asyncio.create_task(channel_post_handler(edit_a, context))
        await asyncio.wait_for(edit_started.wait(), timeout=5)

        # Without update_id, edit B cannot abort translating edit A and loses
        # reserve() to queue_full — it must not supersede A's edit token.
        edit_b, _ = channel_update(
            text=CN_TEXT + "（第二次编辑）",
            message_id=4235,
            update_id=None,
            date=now,
            edit_date=now,
        )
        await channel_post_handler(edit_b, context)
        assert calls == 2

        release_edit.set()
        await asyncio.wait_for(task_a, timeout=5)
        # queue_full rejection must not have superseded A's edit token.
        assert context.bot.edits == [
            ("admitted edit translation", None, -2001, 5235)
        ]
        assert calls == 2

    asyncio.run(run())


def test_capacity_notifier_keeps_skips_arriving_during_send():
    now = [100.0]
    notifier = CapacitySkipNotifier(clock=lambda: now[0])
    should, counts = notifier.note_skip("llm_budget")
    assert (should, counts) == (True, {"llm_budget": 1})
    # A skip lands while the first DM is still in flight.
    should, counts = notifier.note_skip("llm_budget")
    assert should is False and counts == {"llm_budget": 2}
    notifier.mark_result(True, counted={"llm_budget": 1})
    # Only the count captured by the sent DM is cleared; the concurrent skip
    # is carried into the next window's notice.
    now[0] += 601.0
    should, counts = notifier.note_skip("llm_budget")
    assert (should, counts) == (True, {"llm_budget": 2})


def test_capacity_notifier_reports_mixed_reasons_separately():
    now = [100.0]
    notifier = CapacitySkipNotifier(clock=lambda: now[0])
    should, counts = notifier.note_skip("queue_full")
    assert (should, counts) == (True, {"queue_full": 1})
    notifier.mark_result(True, counted=counts)
    # queue_full and llm_budget skips accumulate together under cooldown...
    notifier.note_skip("queue_full")
    notifier.note_skip("llm_budget")
    now[0] += 601.0
    should, counts = notifier.note_skip("llm_budget")
    # ...and the next notice attributes each count to its own reason.
    assert should is True
    assert counts == {"queue_full": 1, "llm_budget": 2}


def test_edit_with_no_tracked_reply_and_no_date_is_silent(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(sample_db)

    # An edit with nothing remembered and no message date cannot be bounded by
    # the stale-post gate, so it remains a safe silent skip.
    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4210, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert edit_message.replies == []
    assert context.bot.edits == []
    assert calls == []


def test_edit_of_never_seen_post_translates_once_then_edits_that_reply(
    monkeypatch, sample_db, caplog
):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(sample_db)
    now = datetime.now(timezone.utc)

    first_update, first_message = channel_update(
        text=CN_TEXT, message_id=4210, date=now, edit_date=now
    )
    first_update.edited_message = first_message
    with caplog.at_level(logging.INFO, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(first_update, context))
    assert first_message.replies == [("translated", None, 4210)]
    assert "update=edited_message" in caplog.text

    again_update, again_message = channel_update(
        text=CN_TEXT + "又改了一次。", message_id=4210, date=now, edit_date=now
    )
    asyncio.run(channel_post_handler(again_update, context))
    assert again_message.replies == []
    assert len(context.bot.edits) == 1
    assert len(calls) == 2


def test_edit_after_uncertain_delivery_stays_silent_even_once_discarded(
    monkeypatch, sample_db
):
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(sample_db)
    now = datetime.now(timezone.utc)

    async def failing_reply(*_args, **_kwargs):
        raise TelegramError("transient send failure")

    async def edit():
        update, message = channel_update(
            text=CN_TEXT, message_id=4211, date=now, edit_date=now
        )
        await channel_post_handler(update, context)
        assert message.replies == []

    async def run():
        update, message = channel_update(text=CN_TEXT, message_id=4211, date=now)
        message.reply_text = failing_reply
        await channel_post_handler(update, context)
        await edit()
        # Discarding the record removes the last trace except the claim.
        queue = context.application.bot_data[CHANNEL_QUEUE_KEY]
        assert queue.discard_delivery_unknown(-2001, 4211) == (True, "discarded")
        await edit()
        assert len(calls) == 1

    asyncio.run(run())


def test_fresh_edit_for_observed_untranslated_post_translates_once(
    monkeypatch, sample_db
):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(sample_db)
    now = datetime.now(timezone.utc)

    original_update, original_message = channel_update(message_id=4210, date=now)
    asyncio.run(channel_post_handler(original_update, context))
    assert original_message.replies == []

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4210, date=now, edit_date=now
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert edit_message.replies == [("translated", None, 4210)]
    assert context.bot.edits == []
    assert len(calls) == 1
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get(-2001, 4210) == 5211


def test_media_caption_added_by_fresh_edit_gets_first_reply(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(
        monkeypatch, calls, lambda _locked_text, _locks: "New loading screen"
    )
    context = make_context(sample_db)
    now = datetime.now(timezone.utc)

    original_update, original_message = channel_update(message_id=4211, date=now)
    asyncio.run(channel_post_handler(original_update, context))
    assert original_message.replies == []
    assert calls == []

    edit_update, edit_message = channel_update(
        caption="新加载图",
        caption_html="新加载图",
        message_id=4211,
        date=now,
        edit_date=now,
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert edit_message.replies == [("New loading screen", None, 4211)]
    assert context.bot.edits == []
    assert len(calls) == 1


def test_channel_edit_bypasses_public_command_throttle(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(
        sample_db, config=BotConfig(rate_limit_per_minute=1, owner_user_id=11)
    )

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4220)
    asyncio.run(channel_post_handler(new_update, context))
    assert new_message.replies == [("translated", None, 4220)]

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4220, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))
    assert context.bot.edits == [("translated", None, -2001, 5220)]
    assert len(calls) == 2

    third_update, third_message = channel_update(text=CN_TEXT, message_id=4221)
    asyncio.run(channel_post_handler(third_update, context))
    assert third_message.replies == [("translated", None, 4221)]
    assert len(calls) == 3


def test_edit_dictionary_hit_updates_reply_in_place(monkeypatch, sample_db):
    # An exact-dictionary post replies with the official term and is remembered;
    # editing it updates that same reply in place, without requiring LLM config.
    disable_llm(monkeypatch)
    llm_calls = forbid_llm_call(monkeypatch)
    context = make_context(sample_db)

    new_update, new_message = channel_update(text="声骸", message_id=4270)
    asyncio.run(channel_post_handler(new_update, context))
    assert new_message.replies == [("Echo", None, 4270)]

    edit_update, edit_message = channel_update(
        text="声骸", message_id=4270, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert edit_message.replies == []
    assert context.bot.edits == [("Echo", None, -2001, 5270)]
    assert llm_calls == []


def test_edit_from_non_exact_to_exact_updates_dictionary_reply_without_llm_config(
    monkeypatch, sample_db
):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "old translation")
    context = make_context(sample_db)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4275)
    asyncio.run(channel_post_handler(new_update, context))
    assert new_message.replies == [("old translation", None, 4275)]
    assert len(calls) == 1

    disable_llm(monkeypatch)
    llm_calls = forbid_llm_call(monkeypatch)
    edit_update, edit_message = channel_update(
        text="声骸", message_id=4275, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert edit_message.replies == []
    assert context.bot.edits == [("Echo", None, -2001, 5275)]
    assert llm_calls == []


def test_long_channel_html_reply_is_split_to_plain_chunks(monkeypatch, sample_db, tmp_path):
    calls = []
    long_visible_text = "A" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 17)
    enable_mock_llm(
        monkeypatch,
        calls,
        lambda _locked_text, _locks: long_visible_text,
    )
    context = make_context(sample_db)
    path = tmp_path / "replies.json"
    index = ChannelReplyIndex(storage_path=path)
    context.application.bot_data[CHANNEL_REPLY_INDEX_KEY] = index
    update, message = channel_update(text=CN_TEXT, message_id=4280)

    async def deliver():
        await channel_post_handler(update, context)
        await index.aflush()

    asyncio.run(deliver())

    assert len(message.replies) == 2
    assert all(len(text) <= TELEGRAM_TEXT_MESSAGE_LIMIT for text, _, _ in message.replies)
    assert [parse_mode for _text, parse_mode, _reply_to in message.replies] == [
        None,
        None,
    ]
    assert [reply_to for _text, _parse_mode, reply_to in message.replies] == [
        4280,
        4280,
    ]
    assert "".join(text for text, _parse_mode, _reply_to in message.replies) == (
        long_visible_text
    )
    reply_index = ChannelReplyIndex(storage_path=path)
    assert not reply_index.is_partial_delivery(-2001, 4280)
    assert reply_index.get_many(-2001, 4280) == (5280, 5281)
    restarted = make_context(sample_db)
    restarted.application.bot_data[CHANNEL_REPLY_INDEX_KEY] = reply_index
    replay, duplicate = channel_update(text=CN_TEXT, message_id=4280)
    asyncio.run(channel_post_handler(replay, restarted))
    assert duplicate.replies == []
    assert len(calls) == 1


def test_long_channel_emoji_reply_is_split_by_telegram_utf16_units(
    monkeypatch, sample_db
):
    calls = []
    long_visible_text = "😀" * (TELEGRAM_TEXT_MESSAGE_LIMIT // 2 + 1)
    enable_mock_llm(
        monkeypatch,
        calls,
        lambda _locked_text, _locks: long_visible_text,
    )
    context = make_context(sample_db)
    update, message = channel_update(text=CN_TEXT, message_id=4285)

    asyncio.run(channel_post_handler(update, context))

    assert len(message.replies) == 2
    assert all(
        telegram_text_units(text) <= TELEGRAM_TEXT_MESSAGE_LIMIT
        for text, _parse_mode, _reply_to in message.replies
    )
    assert [parse_mode for _text, parse_mode, _reply_to in message.replies] == [
        None,
        None,
    ]
    assert "".join(text for text, _parse_mode, _reply_to in message.replies) == (
        long_visible_text
    )
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4285) == (5285, 5286)
    assert len(calls) == 1


def test_long_channel_reply_remembers_sent_chunks_after_mid_send_failure(
    monkeypatch, sample_db
):
    calls = []
    long_visible_text = "E" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 12)
    enable_mock_llm(
        monkeypatch,
        calls,
        lambda _locked_text, _locks: long_visible_text,
    )
    context = make_context(sample_db)
    update, message = channel_update(text=CN_TEXT, message_id=4288)

    original_reply_text = message.reply_text
    send_attempts = []

    async def flaky_reply_text(text: str, **kwargs):
        send_attempts.append(text)
        if len(send_attempts) == 2:
            raise BadRequest("temporary send failed")
        return await original_reply_text(text, **kwargs)

    message.reply_text = flaky_reply_text

    asyncio.run(channel_post_handler(update, context))

    assert len(message.replies) == 1
    assert send_attempts == ["E" * TELEGRAM_TEXT_MESSAGE_LIMIT, "E" * 12]
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4288) == (5288,)
    assert len(calls) == 1


def test_long_channel_edit_adds_tracked_continuation_chunks(monkeypatch, sample_db):
    calls = []
    responses = iter(["short translation", "B" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 9)])
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: next(responses))
    context = make_context(sample_db)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4290)
    asyncio.run(channel_post_handler(new_update, context))
    assert new_message.replies == [("short translation", None, 4290)]

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4290, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert context.bot.edits == [
        ("B" * TELEGRAM_TEXT_MESSAGE_LIMIT, None, -2001, 5290)
    ]
    assert edit_message.replies == [("B" * 9, None, 4290)]
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4290) == (5290, 5291)
    assert len(calls) == 2


def test_long_channel_edit_remembers_continuations_after_mid_send_failure(
    monkeypatch, sample_db
):
    calls = []
    long_visible_text = "F" * (TELEGRAM_TEXT_MESSAGE_LIMIT * 2 + 7)
    responses = iter(["short translation", long_visible_text])
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: next(responses))
    context = make_context(sample_db)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4291)
    asyncio.run(channel_post_handler(new_update, context))
    assert new_message.replies == [("short translation", None, 4291)]

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4291, edit_date=datetime.now(timezone.utc)
    )
    original_reply_text = edit_message.reply_text

    async def flaky_reply_text(text: str, **kwargs):
        if len(edit_message.replies) == 1:
            raise BadRequest("temporary continuation send failed")
        return await original_reply_text(text, **kwargs)

    edit_message.reply_text = flaky_reply_text

    asyncio.run(channel_post_handler(edit_update, context))

    assert context.bot.edits == [
        ("F" * TELEGRAM_TEXT_MESSAGE_LIMIT, None, -2001, 5291)
    ]
    assert edit_message.replies == [("F" * TELEGRAM_TEXT_MESSAGE_LIMIT, None, 4291)]
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4291) == (5291, 5292)
    assert len(calls) == 2


def test_channel_edit_reloads_tracked_chunks_after_waiting_for_delivery_lock(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def run():
        responses = iter(
            [
                "original translation",
                "A" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 5),
                "newer short translation",
            ]
        )

        async def fake_call(
            _locked_text,
            _locks,
            html_mode=False,
            to_chinese=False,
            timeout_seconds=30.0,
            transport=None,
            **_kwargs,
        ):
            return next(responses)

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(sample_db)

        new_update, new_message = channel_update(
            text=CN_TEXT, message_id=4292, update_id=100
        )
        await channel_post_handler(new_update, context)
        assert new_message.replies == [("original translation", None, 4292)]

        original_edit_message_text = context.bot.edit_message_text
        first_edit_started = asyncio.Event()
        release_first_edit = asyncio.Event()
        edit_calls = 0

        async def blocking_edit_message_text(*args, **kwargs):
            nonlocal edit_calls
            edit_calls += 1
            if edit_calls == 1:
                first_edit_started.set()
                await release_first_edit.wait()
            return await original_edit_message_text(*args, **kwargs)

        context.bot.edit_message_text = blocking_edit_message_text

        older_update, older_message = channel_update(
            text=f"{CN_TEXT}旧",
            message_id=4292,
            update_id=101,
            edit_date=datetime.now(timezone.utc),
        )
        newer_update, _ = channel_update(
            text=f"{CN_TEXT}新",
            message_id=4292,
            update_id=102,
            edit_date=datetime.now(timezone.utc),
        )
        older_task = asyncio.create_task(channel_post_handler(older_update, context))
        await asyncio.wait_for(first_edit_started.wait(), timeout=5)

        newer_task = asyncio.create_task(channel_post_handler(newer_update, context))
        await asyncio.sleep(0.05)

        release_first_edit.set()
        await asyncio.wait_for(older_task, timeout=5)
        await asyncio.wait_for(newer_task, timeout=5)

        assert older_message.replies == [("A" * 5, None, 4292)]
        assert context.bot.deleted_messages == [(-2001, 5293)]
        reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
        assert reply_index.get_many(-2001, 4292) == (5292,)

    asyncio.run(run())


def test_channel_edit_deletes_stale_extra_chunks_when_translation_shrinks(
    monkeypatch, sample_db
):
    calls = []
    responses = iter(["C" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 11), "shorter translation"])
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: next(responses))
    context = make_context(sample_db)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4295)
    asyncio.run(channel_post_handler(new_update, context))
    assert len(new_message.replies) == 2

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4295, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert edit_message.replies == []
    assert context.bot.edits == [("shorter translation", None, -2001, 5295)]
    assert context.bot.deleted_messages == [(-2001, 5296)]
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4295) == (5295,)
    assert len(calls) == 2


def test_long_channel_edit_reply_gone_does_not_send_continuation_chunks(
    monkeypatch, sample_db
):
    calls = []
    responses = iter(["short translation", "D" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 13)])
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: next(responses))
    bot = FakeBot(edit_raises=lambda *_: BadRequest("Message to edit not found"))
    context = make_context(sample_db, bot=bot)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4298)
    asyncio.run(channel_post_handler(new_update, context))
    assert new_message.replies == [("short translation", None, 4298)]

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4298, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert edit_message.replies == []
    assert bot.edits == []
    assert len(bot.edit_attempts) == 1
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4298) == ()
    outcomes = context.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot().outcomes
    assert outcomes["delivery:edit_target_unavailable"] == 1
    assert outcomes["delivery:success"] == 1  # original delivery only
    assert len(calls) == 2


def test_channel_edit_reply_gone_prunes_tracked_continuation_chunks(
    monkeypatch, sample_db
):
    calls = []
    responses = iter(["H" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 6), "shorter translation"])
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: next(responses))
    bot = FakeBot(edit_raises=lambda *_: BadRequest("Message to edit not found"))
    context = make_context(sample_db, bot=bot)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4299)
    asyncio.run(channel_post_handler(new_update, context))
    assert len(new_message.replies) == 2

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4299, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert edit_message.replies == []
    assert bot.edits == []
    assert bot.deleted_messages == [(-2001, 5300)]
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4299) == ()
    assert len(calls) == 2


def test_channel_edit_uneditable_reply_is_deleted_not_orphaned(
    monkeypatch, sample_db
):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _t, _l: "translated")
    bot = FakeBot(edit_raises=lambda *_: BadRequest("Message can't be edited"))
    context = make_context(sample_db, bot=bot)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4300)
    asyncio.run(channel_post_handler(new_update, context))
    assert new_message.replies == [("translated", None, 4300)]
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    tracked = reply_index.get_many(-2001, 4300)
    assert len(tracked) == 1

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4300, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    # The uneditable reply is deleted rather than left as an untracked orphan,
    # and the index forgets the post (a fresh edit starts clean).
    assert context.bot.deleted_messages == [(-2001, tracked[0])]
    assert reply_index.get_many(-2001, 4300) == ()
    assert edit_message.replies == []
    outcomes = context.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot().outcomes
    assert outcomes["delivery:edit_target_unavailable"] == 1


def test_channel_edit_uneditable_later_chunk_is_deleted_not_orphaned(
    monkeypatch, sample_db
):
    calls = []
    responses = iter(
        [
            "I" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 4),  # original: 2 chunks
            "J" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 6),  # edit: 2 chunks
        ]
    )
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: next(responses))
    # Chunk 1 edits fine; the second tracked reply rejects edits.
    bot = FakeBot(
        edit_raises=lambda _text, _parse_mode, _chat_id, message_id: (
            BadRequest("Message can't be edited") if message_id == 5297 else None
        )
    )
    context = make_context(sample_db, bot=bot)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4296)
    asyncio.run(channel_post_handler(new_update, context))
    assert len(new_message.replies) == 2
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4296) == (5296, 5297)

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4296, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    # Chunk 1 applied in place; the uneditable chunk-2 reply is deleted
    # rather than dropped from the rebuilt index while staying visible, and
    # its replacement chunk goes out as a new reply (the fake reuses the id).
    assert [edit[3] for edit in bot.edits] == [5296]
    assert bot.deleted_messages == [(-2001, 5297)]
    assert len(edit_message.replies) == 1
    assert reply_index.get_many(-2001, 4296) == (5296, 5297)


def test_channel_edit_failed_later_chunk_delete_is_tracked_as_stale_extra(
    monkeypatch, sample_db
):
    from wuwaterm_telegram.channel import _handle_channel_post
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    calls = []
    responses = iter(
        [
            "I" * (TELEGRAM_TEXT_MESSAGE_LIMIT * 2 + 8),  # original: 3 chunks
            "J" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 6),  # edit: 2 chunks
        ]
    )
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: next(responses))
    # Chunk 2's tracked reply rejects edits, and Telegram explicitly refuses
    # deletion (BadRequest, non-"not found"): the message is definitely still
    # present, so track it as a stale extra and continue editing chunk 3.
    bot = FakeBot(
        edit_raises=lambda _text, _parse_mode, _chat_id, message_id: (
            BadRequest("Message can't be edited") if message_id == 5306 else None
        ),
        delete_raises=lambda _chat_id, message_id: (
            BadRequest("Message can't be deleted") if message_id == 5306 else None
        ),
    )
    context = make_context(sample_db, bot=bot)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4305)
    asyncio.run(channel_post_handler(new_update, context))
    assert len(new_message.replies) == 3
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4305) == (5305, 5306, 5307)

    edit_update, _ = channel_update(
        text=CN_TEXT, message_id=4305, edit_date=datetime.now(timezone.utc)
    )
    outcome = asyncio.run(_handle_channel_post(edit_update, context))
    assert outcome.kind == "delivered"
    assert outcome.reason == "stale_chunks_retained"

    # Chunk 2 lands on the third tracked reply; the stale uneditable reply
    # whose delete was explicitly rejected is appended as an extra, NOT at the
    # chunk position it failed at - otherwise the next edit would map chunk 2 onto it.
    assert [edit[3] for edit in bot.edits] == [5305, 5307]
    assert reply_index.get_many(-2001, 4305) == (5305, 5307, 5306)
    outcomes = context.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot().outcomes
    assert outcomes["delivery:stale_chunks_retained"] == 1
    queue = context.application.bot_data[CHANNEL_QUEUE_KEY]
    assert queue.has_delivery_unknown(-2001, 4305) is False


@pytest.mark.parametrize(
    "delete_exc_factory,expected_reason",
    [
        (lambda: __import__("telegram.error", fromlist=["TimedOut"]).TimedOut("delete timed out"), "TimedOut"),
        (lambda: TelegramError("transient delete failure"), "TelegramError"),
    ],
)
def test_channel_edit_uncertain_later_chunk_delete_aborts_and_marks_delivery_unknown(
    monkeypatch, sample_db, delete_exc_factory, expected_reason
):
    from wuwaterm_telegram.channel import _handle_channel_post
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    calls = []
    responses = iter(
        [
            "I" * (TELEGRAM_TEXT_MESSAGE_LIMIT * 2 + 8),  # original: 3 chunks
            "J" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 6),  # edit: 2 chunks
        ]
    )
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: next(responses))
    # Chunk 2 rejects edits, and deleting it hits TimedOut / generic TelegramError:
    # delete outcome is unknown -> mark DELIVERY_UNKNOWN, abort editing chunk 3,
    # and never report delivered.
    bot = FakeBot(
        edit_raises=lambda _text, _parse_mode, _chat_id, message_id: (
            BadRequest("Message can't be edited") if message_id == 5306 else None
        ),
        delete_raises=lambda _chat_id, message_id: (
            delete_exc_factory() if message_id == 5306 else None
        ),
    )
    context = make_context(sample_db, bot=bot)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4305)
    assert asyncio.run(_handle_channel_post(new_update, context)).kind == "delivered"
    assert len(new_message.replies) == 3
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4305) == (5305, 5306, 5307)

    edit_update, _ = channel_update(
        text=CN_TEXT, message_id=4305, edit_date=datetime.now(timezone.utc)
    )
    outcome = asyncio.run(_handle_channel_post(edit_update, context))

    assert outcome.kind == "uncertain_delivery"
    assert [edit[3] for edit in bot.edits] == [5305]
    assert reply_index.get_many(-2001, 4305) == (5305, 5306, 5307)
    queue = context.application.bot_data[CHANNEL_QUEUE_KEY]
    assert queue.has_delivery_unknown(-2001, 4305) is True
    assert queue.get_delivery_unknown(-2001, 4305).reason == expected_reason


def test_edit_admitted_on_fresh_window_under_low_budget(monkeypatch, sample_db):
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _t, _l: "translated")
    context = make_context(
        sample_db,
        config=BotConfig(owner_user_id=11, channel_llm_calls_per_minute=1),
    )
    # A dictionary exact-hit original: a tracked reply without spending budget.
    original, original_message = channel_update(
        text="Echo", text_html="Echo", message_id=4320
    )
    asyncio.run(channel_post_handler(original, context))
    assert original_message.replies == [("声骸", None, 4320)]
    assert calls == []

    edit_update, _ = channel_update(
        text=CN_TEXT, message_id=4320, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))

    # Capacity 1: required(1) + headroom(2) is unreachable, but a completely
    # unused window must still admit one edit instead of yielding forever.
    assert context.bot.edits == [("translated", None, -2001, 5320)]
    assert len(calls) == 1


def test_channel_reply_index_edit_tokens_expire_with_ttl():
    now = 500.0
    index = ChannelReplyIndex(ttl_seconds=30.0, clock=lambda: now)
    token = index.begin_edit(1, 1, update_id=10)
    assert index.is_latest_edit(1, 1, token) is True

    now = 531.0
    assert index.is_latest_edit(1, 1, token) is False
    # After expiry a fresh edit for the same post is admitted again.
    new_token = index.begin_edit(1, 1, update_id=11)
    assert index.is_latest_edit(1, 1, new_token) is True


def test_channel_reply_index_save_offloaded_still_persists(tmp_path):
    async def run() -> None:
        path = tmp_path / "channel_replies.json"
        index = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)
        index.remember_many(-2001, 4001, (5001, 5002))
        # The write is offloaded on a running loop; flush it before asserting.
        task = index._save_task
        assert task is not None
        await task
        reloaded = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)
        assert reloaded.get_many(-2001, 4001) == (5001, 5002)

    asyncio.run(run())


def test_channel_update_timestamp_rides_on_reply_and_shutdown_snapshots(tmp_path):
    path = tmp_path / "channel_replies.json"
    index = ChannelReplyIndex(storage_path=path)
    first, second, third = (f"2026-01-01T00:00:0{i}+00:00" for i in range(3))
    index.note_channel_update(first)
    index.note_channel_update(second)
    assert index.last_channel_update == second
    assert not path.exists()

    index.remember_many(-2001, 4001, (5001,))
    assert ChannelReplyIndex(storage_path=path).last_channel_update == second
    index.note_channel_update(third)
    assert ChannelReplyIndex(storage_path=path).last_channel_update == second
    asyncio.run(index.aflush())
    reloaded = ChannelReplyIndex(storage_path=path)
    assert reloaded.last_channel_update == third
    assert reloaded.get_many(-2001, 4001) == (5001,)


def test_channel_reply_index_aflush_drains_queued_snapshot(tmp_path):
    async def run() -> None:
        path = tmp_path / "channel_replies.json"
        index = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)
        write_started = threading.Event()
        release_write = threading.Event()
        original_write = index._write_payload_recording

        def blocking_write(payload):
            write_started.set()
            release_write.wait(timeout=5)
            original_write(payload)

        index._write_payload_recording = blocking_write
        index.remember_many(-2001, 4001, (5001,))
        while not write_started.is_set():
            await asyncio.sleep(0.001)
        # A second remember lands while the executor holds the first write:
        # its payload sits queued in _pending_save_payload.
        index.remember_many(-2001, 4002, (5002,))
        release_write.set()

        await index.aflush()

        reloaded = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)
        assert reloaded.get_many(-2001, 4001) == (5001,)
        assert reloaded.get_many(-2001, 4002) == (5002,)

    asyncio.run(run())


def test_channel_reply_index_aflush_survives_cancelled_save_task(tmp_path):
    async def run() -> None:
        path = tmp_path / "channel_replies.json"
        index = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)
        index.remember_many(-2001, 4001, (5001,))
        task = index._save_task
        assert task is not None
        # Shutdown tears the loop down before the offloaded write completes.
        task.cancel()

        await index.aflush()

        reloaded = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)
        assert reloaded.get_many(-2001, 4001) == (5001,)

    asyncio.run(run())


def test_channel_reply_index_aflush_outlives_cancelled_executor_write(tmp_path):
    async def run() -> None:
        path = tmp_path / "channel_replies.json"
        index = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)
        write_started = threading.Event()
        release_write = threading.Event()
        original_write = index._write_payload_recording

        def blocking_write(payload):
            write_started.set()
            release_write.wait(timeout=5)
            original_write(payload)

        index._write_payload_recording = blocking_write
        index.remember_many(-2001, 4001, (5001,))
        while not write_started.is_set():
            await asyncio.sleep(0.001)
        # A newer remember queues behind the blocked write; teardown then
        # cancels the save task, but the executor thread keeps running.
        index.remember_many(-2001, 4002, (5002,))
        task = index._save_task
        assert task is not None
        task.cancel()

        flusher = asyncio.create_task(index.aflush())
        await asyncio.sleep(0.05)  # let aflush reach the in-flight wait
        release_write.set()  # the stale snapshot completes first
        await flusher  # then the final inline write must land after it

        reloaded = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)
        assert reloaded.get_many(-2001, 4001) == (5001,)
        assert reloaded.get_many(-2001, 4002) == (5002,)

    asyncio.run(run())


def test_channel_edit_missing_continuation_chunk_replaces_and_drops_bad_id(
    monkeypatch, sample_db
):
    calls = []
    responses = iter(
        [
            "I" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 4),
            "J" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 6),
        ]
    )
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: next(responses))
    bot = FakeBot(
        edit_raises=lambda _text, _parse_mode, _chat_id, message_id: (
            BadRequest("Message to edit not found") if message_id == 5302 else None
        )
    )
    context = make_context(sample_db, bot=bot)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4301)
    asyncio.run(channel_post_handler(new_update, context))
    assert len(new_message.replies) == 2

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4301, edit_date=datetime.now(timezone.utc)
    )

    async def replacement_reply_text(text: str, **kwargs):
        edit_message.replies.append(
            (text, kwargs.get("parse_mode"), kwargs.get("reply_to_message_id"))
        )
        return SimpleNamespace(message_id=6302)

    edit_message.reply_text = replacement_reply_text
    asyncio.run(channel_post_handler(edit_update, context))

    assert bot.edits == [("J" * TELEGRAM_TEXT_MESSAGE_LIMIT, None, -2001, 5301)]
    assert bot.edit_attempts == [
        ("J" * TELEGRAM_TEXT_MESSAGE_LIMIT, None, -2001, 5301),
        ("J" * 6, None, -2001, 5302),
    ]
    assert edit_message.replies == [("J" * 6, None, 4301)]
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get_many(-2001, 4301) == (5301, 6302)
    assert len(calls) == 2


def test_channel_edit_keeps_failed_delete_tracked_for_retry(
    monkeypatch, sample_db
):
    calls = []
    responses = iter(
        ["K" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 8), "short one", "short two"]
    )
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: next(responses))
    failed_once = True

    def delete_raises(_chat_id, message_id):
        nonlocal failed_once
        if message_id == 5304 and failed_once:
            failed_once = False
            return TelegramError("temporary delete failed")
        return None

    bot = FakeBot(delete_raises=delete_raises)
    context = make_context(sample_db, bot=bot)

    new_update, new_message = channel_update(text=CN_TEXT, message_id=4303)
    asyncio.run(channel_post_handler(new_update, context))
    assert len(new_message.replies) == 2

    first_edit_update, _ = channel_update(
        text=CN_TEXT, message_id=4303, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(first_edit_update, context))

    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert bot.deleted_messages == [(-2001, 5304)]
    assert reply_index.get_many(-2001, 4303) == (5303, 5304)
    outcomes = context.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot().outcomes
    assert outcomes["delivery:stale_chunks_retained"] == 1

    second_edit_update, _ = channel_update(
        text=CN_TEXT, message_id=4303, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(second_edit_update, context))

    assert bot.deleted_messages == [(-2001, 5304), (-2001, 5304)]
    assert reply_index.get_many(-2001, 4303) == (5303,)
    assert len(calls) == 3


def test_edit_waits_for_long_original_delivery_after_first_chunk_remembered(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def run():
        calls = []

        async def fake_call(
            _locked_text,
            _locks,
            html_mode=False,
            to_chinese=False,
            timeout_seconds=30.0,
            transport=None,
            **_kwargs,
        ):
            calls.append(len(calls) + 1)
            if len(calls) == 1:
                return "G" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 5)
            return "edited short translation"

        monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
        context = make_context(sample_db)
        new_update, new_message = channel_update(text=CN_TEXT, message_id=4300)

        second_chunk_started = asyncio.Event()
        release_second_chunk = asyncio.Event()
        original_reply_text = new_message.reply_text

        async def blocking_reply_text(text: str, **kwargs):
            if len(new_message.replies) == 1:
                second_chunk_started.set()
                await release_second_chunk.wait()
            return await original_reply_text(text, **kwargs)

        new_message.reply_text = blocking_reply_text
        new_task = asyncio.create_task(channel_post_handler(new_update, context))
        await asyncio.wait_for(second_chunk_started.wait(), timeout=5)

        reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
        assert reply_index.get_many(-2001, 4300) == (5300,)

        edit_update, edit_message = channel_update(
            text=f"{CN_TEXT}新",
            message_id=4300,
            update_id=102,
            edit_date=datetime.now(timezone.utc),
        )
        edit_task = asyncio.create_task(channel_post_handler(edit_update, context))
        await asyncio.sleep(0.05)

        assert not edit_task.done()
        assert calls == [1]

        release_second_chunk.set()
        await asyncio.wait_for(new_task, timeout=5)
        await asyncio.wait_for(edit_task, timeout=5)

        assert edit_message.replies == []
        assert context.bot.edits == [
            ("edited short translation", None, -2001, 5300)
        ]
        assert context.bot.deleted_messages == [(-2001, 5301)]
        assert reply_index.get_many(-2001, 4300) == (5300,)
        assert calls == [1, 2]

    asyncio.run(run())


def test_edit_identical_translation_is_silent_noop(monkeypatch, sample_db):
    # Telegram rejects an unchanged edit with "message is not modified"; that is
    # the dedup ideal and must be a silent no-op, never a crash.
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    bot = FakeBot(edit_raises=lambda *_: BadRequest("Message is not modified"))
    context = make_context(sample_db, bot=bot)

    new_update, _ = channel_update(text=CN_TEXT, message_id=4230)
    asyncio.run(channel_post_handler(new_update, context))

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4230, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))  # must not raise

    assert edit_message.replies == []
    assert len(bot.edit_attempts) == 1  # attempted then swallowed
    assert bot.edits == []  # nothing recorded as applied


def test_edit_invalid_html_falls_back_to_plain_edit(monkeypatch, sample_db):
    # An HTML edit Telegram rejects re-raises into the plain-edit fallback,
    # mirroring the new-post fallback — formatting never fails the update.
    def response(locked_text, locks, references):
        jinhsi = placeholder_for(locks, "Jinhsi", references, to_chinese=False)
        echo = placeholder_for(locks, "Echo", references, to_chinese=False)
        return html_with_segments(
            locked_text, "", jinhsi, " says ", echo, " is strong", "", ""
        )

    calls = []
    enable_mock_llm(monkeypatch, calls, response)

    def raise_on_html(text, parse_mode, chat_id, message_id):
        return BadRequest("Can't parse entities: bad") if parse_mode == "HTML" else None

    bot = FakeBot(edit_raises=raise_on_html)
    context = make_context(sample_db, bot=bot)

    new_update, _ = channel_update(
        text=CN_LOCK_TEXT, text_html=CN_LOCK_TEXT_HTML, message_id=4240
    )
    asyncio.run(channel_post_handler(new_update, context))

    edit_update, edit_message = channel_update(
        text=CN_LOCK_TEXT,
        text_html=CN_LOCK_TEXT_HTML,
        message_id=4240,
        edit_date=datetime.now(timezone.utc),
    )
    asyncio.run(channel_post_handler(edit_update, context))

    assert edit_message.replies == []
    assert bot.edit_attempts[0][1] == "HTML"  # HTML attempted first
    assert bot.edits == [("Jinhsi says Echo is strong", None, -2001, 5240)]


def test_edit_reply_gone_is_skipped_silently(monkeypatch, sample_db):
    # If the tracked reply was deleted, the edit fails ("not found"); swallow it
    # — never crash the listener, never post a new reply.
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    bot = FakeBot(edit_raises=lambda *_: BadRequest("Message to edit not found"))
    context = make_context(sample_db, bot=bot)

    new_update, _ = channel_update(text=CN_TEXT, message_id=4250)
    asyncio.run(channel_post_handler(new_update, context))

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4250, edit_date=datetime.now(timezone.utc)
    )
    asyncio.run(channel_post_handler(edit_update, context))  # must not raise

    assert edit_message.replies == []
    assert bot.edits == []
    assert len(bot.edit_attempts) >= 1


def test_observed_without_reply_survives_restart_so_caption_edit_translates(
    monkeypatch, sample_db, tmp_path
):
    # Telegram can deliver a media post before its caption exists. The sentinel
    # that lets the later caption edit translate must survive a restart, or the
    # edit is dropped as untracked and the post is never translated.
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(sample_db)
    path = tmp_path / "channel_replies.json"
    ttl = 24 * 60 * 60.0
    now = datetime.now(timezone.utc)

    async def run():
        context.application.bot_data[CHANNEL_REPLY_INDEX_KEY] = ChannelReplyIndex(
            ttl_seconds=ttl, storage_path=path
        )
        original_update, original_message = channel_update(message_id=4262, date=now)
        await channel_post_handler(original_update, context)
        assert original_message.replies == []
        index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
        await index.aflush()
        assert json.loads(path.read_text(encoding="utf-8"))["observed"]

        # Restart: a fresh instance loads the same state file.
        context.application.bot_data[CHANNEL_REPLY_INDEX_KEY] = ChannelReplyIndex(
            ttl_seconds=ttl, storage_path=path
        )
        edit_update, edit_message = channel_update(
            text=CN_TEXT, message_id=4262, date=now, edit_date=now
        )
        await channel_post_handler(edit_update, context)
        assert edit_message.replies == [("translated", None, 4262)]
        assert len(calls) == 1

        # A post published before this restart may already have had an uncertain
        # delivery, so an edit of one with no record stays untracked.
        untracked_update, untracked_message = channel_update(
            text=CN_TEXT, message_id=4263, date=now, edit_date=now
        )
        await channel_post_handler(untracked_update, context)
        assert untracked_message.replies == []
        assert len(calls) == 1

    asyncio.run(run())


def test_uncertain_delivery_forgets_observed_sentinel_before_restart(
    monkeypatch, sample_db, tmp_path
):
    # DELIVERY_UNKNOWN is memory-only with the default queue settings, so a
    # restart loses it. A kept observed sentinel would then make the next edit
    # look like a first translatable version and send a duplicate reply.
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    path = tmp_path / "channel_replies.json"
    ttl = 24 * 60 * 60.0
    now = datetime.now(timezone.utc)

    async def failing_reply(*_args, **_kwargs):
        raise TelegramError("transient send failure")

    async def run():
        context = make_context(sample_db)
        context.application.bot_data[CHANNEL_REPLY_INDEX_KEY] = ChannelReplyIndex(
            ttl_seconds=ttl, storage_path=path
        )
        # A media post without a caption is observed and persisted.
        original_update, _ = channel_update(message_id=4270, date=now)
        await channel_post_handler(original_update, context)
        index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
        await index.aflush()
        assert index.was_observed_without_reply(-2001, 4270) is True

        # The caption edit times out while sending: delivery is uncertain.
        edit_update, edit_message = channel_update(
            text=CN_TEXT, message_id=4270, date=now, edit_date=now
        )
        edit_message.reply_text = failing_reply
        await channel_post_handler(edit_update, context)
        queue = context.application.bot_data[CHANNEL_QUEUE_KEY]
        assert queue.has_delivery_unknown(-2001, 4270) is True
        assert index.was_observed_without_reply(-2001, 4270) is False
        await index.aflush()
        assert "observed" not in json.loads(path.read_text(encoding="utf-8"))

        # A text post whose very first send is uncertain is not remembered either.
        text_update, text_message = channel_update(text=CN_TEXT, message_id=4271, date=now)
        text_message.reply_text = failing_reply
        await channel_post_handler(text_update, context)
        assert index.was_observed_without_reply(-2001, 4271) is False

        # Restart with the default queue: the tombstone is gone, and the edit is
        # untracked instead of resending the post.
        restarted = make_context(sample_db)
        restarted.application.bot_data[CHANNEL_REPLY_INDEX_KEY] = ChannelReplyIndex(
            ttl_seconds=ttl, storage_path=path
        )
        next_update, next_message = channel_update(
            text=CN_TEXT, message_id=4270, date=now, edit_date=now
        )
        await channel_post_handler(next_update, restarted)
        assert next_message.replies == []
        assert len(calls) == 2  # only the two uncertain attempts translated

    asyncio.run(run())


def test_fresh_edit_with_no_tracked_reply_bypasses_public_command_throttle(
    monkeypatch, sample_db
):
    # A fresh edit for a post this process already observed without replying is
    # treated as the first translatable version of the trusted channel post.
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    context = make_context(
        sample_db, config=BotConfig(rate_limit_per_minute=1, owner_user_id=11)
    )
    now = datetime.now(timezone.utc)

    original_update, original_message = channel_update(message_id=4260, date=now)
    asyncio.run(channel_post_handler(original_update, context))
    assert original_message.replies == []

    edit_update, edit_message = channel_update(
        text=CN_TEXT, message_id=4260, date=now, edit_date=now
    )
    asyncio.run(channel_post_handler(edit_update, context))
    assert edit_message.replies == [("translated", None, 4260)]
    assert context.bot.edits == []
    assert len(calls) == 1

    fresh_update, fresh_message = channel_update(text=CN_TEXT, message_id=4261)
    asyncio.run(channel_post_handler(fresh_update, context))
    assert fresh_message.replies == [("translated", None, 4261)]
    assert len(calls) == 2


def test_channel_reply_index_remembers_gets_and_expires():
    index = ChannelReplyIndex(ttl_seconds=300.0)
    index.remember(-2001, 4001, 5001, now=0.0)

    assert index.get(-2001, 4001, now=299.9) == 5001
    assert index.get(-2001, 4001, now=300.0) is None  # expired at TTL
    assert index.get(-2001, 9999, now=0.0) is None  # unknown key


def test_channel_reply_index_observed_without_reply_expires():
    index = ChannelReplyIndex(ttl_seconds=300.0)
    index.remember_observed_without_reply(-2001, 4001, now=0.0)

    assert index.was_observed_without_reply(-2001, 4001, now=299.9) is True
    assert index.was_observed_without_reply(-2001, 4001, now=300.0) is False


def test_channel_reply_index_enforces_stable_capacity_for_entries_and_sentinels():
    index = ChannelReplyIndex(ttl_seconds=10.0, max_entries=2)
    index.remember(2, 1, 201, now=0.0)
    index.remember(1, 2, 102, now=0.0)
    index.remember(3, 1, 301, now=0.0)

    assert index.entry_count(now=0.0) == 2
    assert index.get(1, 2, now=0.0) is None
    assert index.get(2, 1, now=0.0) == 201
    assert index.get(3, 1, now=0.0) == 301

    index.remember_observed_without_reply(2, 1, now=0.0)
    index.remember_observed_without_reply(1, 2, now=0.0)
    index.remember_observed_without_reply(3, 1, now=0.0)

    assert index.observed_count(now=0.0) == 2
    assert index.was_observed_without_reply(1, 2, now=0.0) is False
    assert index.was_observed_without_reply(2, 1, now=0.0) is True
    assert index.was_observed_without_reply(3, 1, now=0.0) is True


def test_channel_reply_index_observed_sentinels_persist_trim_and_load_legacy(
    tmp_path,
):
    now = 1000.0
    path = tmp_path / "channel_replies.json"
    # A state file written before sentinels were persisted has no observed list.
    path.write_text(json.dumps({"version": 1, "entries": []}), encoding="utf-8")
    index = ChannelReplyIndex(
        ttl_seconds=60.0,
        storage_path=path,
        clock=lambda: now,
        max_entries=2,
    )
    assert index.observed_count() == 0

    index.remember_observed_without_reply(-2001, 4001)
    index.remember_observed_without_reply(-2001, 4002)
    index.remember_observed_without_reply(-2001, 4003)
    persisted = json.loads(path.read_text(encoding="utf-8"))
    # Capped like the reply entries, oldest first, so the file cannot grow forever.
    assert {row["message_id"] for row in persisted["observed"]} == {4002, 4003}

    # Re-observing an unexpired post changes nothing, so it does not rewrite:
    # even with the clock advanced, the stored expiry is not refreshed.
    before = path.read_text(encoding="utf-8")
    writes = []
    original_write = index._write_payload

    def counting_write(payload):
        writes.append(payload)
        original_write(payload)

    index._write_payload = counting_write
    now = 1010.0
    index.remember_observed_without_reply(-2001, 4002)
    assert writes == []
    assert path.read_text(encoding="utf-8") == before
    assert [row["expires_at"] for row in json.loads(before)["observed"]] == [
        1060.0,
        1060.0,
    ]

    now = 1060.0
    reloaded = ChannelReplyIndex(
        ttl_seconds=60.0, storage_path=path, clock=lambda: now
    )
    assert reloaded.observed_count() == 0


def test_channel_reply_index_trims_loaded_state_and_persists_survivors(tmp_path):
    path = tmp_path / "channel_replies.json"
    payload = {
        "version": 1,
        "entries": [
            {
                "chat_id": chat_id,
                "message_id": 1,
                "expires_at": 1100.0,
                "reply_message_ids": [chat_id + 100],
            }
            for chat_id in (1, 2, 3)
        ],
    }
    path.write_text(json.dumps(payload), encoding="utf-8")

    index = ChannelReplyIndex(
        ttl_seconds=60.0,
        storage_path=path,
        clock=lambda: 1000.0,
        max_entries=2,
    )

    assert index.entry_count() == 2
    assert index.get_many(1, 1) == ()
    assert index.get_many(2, 1) == (102,)
    assert index.get_many(3, 1) == (103,)
    persisted = json.loads(path.read_text(encoding="utf-8"))
    assert {row["chat_id"] for row in persisted["entries"]} == {2, 3}


def test_channel_reply_index_active_edit_eviction_fails_closed_and_cleans_lock():
    async def exercise():
        index = ChannelReplyIndex(ttl_seconds=10.0, max_entries=1)
        index.remember(1, 1, 101, now=0.0)
        token = index.begin_edit(1, 1, update_id=10)
        lock = index.edit_delivery_lock(1, 1)

        async with lock:
            index.remember(2, 1, 201, now=1.0)
            assert index.is_latest_edit(1, 1, token) is False
            assert (1, 1) in index._edit_delivery_locks

        index.prune(now=1.0)
        assert (1, 1) not in index._edit_delivery_locks

    asyncio.run(exercise())


def test_channel_reply_index_persists_and_loads_with_wall_clock_ttl(tmp_path):
    now = 1000.0

    def clock():
        return now

    path = tmp_path / "channel_replies.json"
    index = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path, clock=clock)
    index.remember_many(-2001, 4001, (5001, 5002))

    reloaded = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path, clock=clock)
    assert reloaded.get_many(-2001, 4001) == (5001, 5002)

    now = 1060.0
    assert reloaded.get_many(-2001, 4001) == ()

    expired = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path, clock=clock)
    assert expired.get_many(-2001, 4001) == ()


def test_channel_reply_index_expired_read_does_not_rewrite_storage(tmp_path):
    now = 1000.0

    def clock():
        return now

    path = tmp_path / "channel_replies.json"
    index = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path, clock=clock)
    index.remember_many(-2001, 4001, (5001,))
    persisted = path.read_text(encoding="utf-8")

    now = 1060.0
    assert index.get_many(-2001, 4001) == ()
    assert path.read_text(encoding="utf-8") == persisted


@pytest.mark.parametrize("contents", [b"{not json", b"\xff", b"\xf0\x9f\x8c"])
def test_channel_reply_index_ignores_corrupt_persistence_file(tmp_path, caplog, contents):
    path = tmp_path / "channel_replies.json"
    path.write_bytes(contents)

    with caplog.at_level(logging.WARNING):
        index = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)

    assert index.entry_count() == 0
    assert index.persistence_enabled() is True
    assert index.load_failure_count() == 1
    assert index.last_load_succeeded() is False
    assert "channel reply index unreadable" in caplog.text
    assert str(tmp_path) not in caplog.text
    assert "-2001" not in caplog.text
    assert "JSONDecodeError" not in caplog.text
    assert "Expecting" not in caplog.text
    assert path.read_bytes() == contents


@pytest.mark.parametrize(
    "payload",
    [
        "[]",
        '{"entries": {}}',
    ],
)
def test_channel_reply_index_counts_malformed_persistence_payload(
    tmp_path, caplog, payload
):
    path = tmp_path / "channel_replies.json"
    path.write_text(payload, encoding="utf-8")

    with caplog.at_level(logging.WARNING):
        index = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)

    assert index.entry_count() == 0
    assert index.persistence_enabled() is True
    assert index.load_failure_count() == 1
    assert index.last_load_succeeded() is False
    assert "channel reply index unreadable" in caplog.text
    assert str(tmp_path) not in caplog.text
    assert "entries" not in caplog.text


@pytest.mark.parametrize(
    "malformed_row",
    [
        [],
        {"chat_id": -2001, "message_id": 4002, "expires_at": 1100.0},
        {
            "chat_id": -2001,
            "message_id": 4002,
            "expires_at": 1100.0,
            "reply_message_ids": None,
        },
        {
            "chat_id": -2001,
            "message_id": 4002,
            "expires_at": 1100.0,
            "reply_message_ids": [],
        },
    ],
)
def test_channel_reply_index_counts_partially_malformed_rows(
    tmp_path, caplog, malformed_row
):
    path = tmp_path / "channel_replies.json"
    payload = {
        "version": 1,
        "entries": [
            {
                "chat_id": -2001,
                "message_id": 4001,
                "expires_at": 1100.0,
                "reply_message_ids": [5001, 5002],
            },
            malformed_row,
        ],
    }
    path.write_text(json.dumps(payload), encoding="utf-8")

    with caplog.at_level(logging.WARNING):
        index = ChannelReplyIndex(
            ttl_seconds=60.0, storage_path=path, clock=lambda: 1000.0
        )

    assert index.get_many(-2001, 4001) == (5001, 5002)
    assert index.load_failure_count() == 1
    assert index.last_load_succeeded() is False
    assert "channel reply index contained malformed rows" in caplog.text
    assert str(tmp_path) not in caplog.text
    assert "-2001" not in caplog.text
    assert "4002" not in caplog.text
    assert "reply_message_ids" not in caplog.text


def test_channel_reply_index_counts_unreadable_persistence_path(tmp_path, caplog):
    path = tmp_path / "channel_replies.json"
    path.mkdir()

    with caplog.at_level(logging.WARNING):
        index = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)

    assert index.entry_count() == 0
    assert index.persistence_enabled() is True
    assert index.load_failure_count() == 1
    assert index.last_load_succeeded() is False
    assert "channel reply index unreadable" in caplog.text
    assert str(tmp_path) not in caplog.text
    assert "IsADirectoryError" not in caplog.text


def test_channel_reply_index_save_failure_does_not_block_memory(tmp_path, caplog):
    blocked_parent = tmp_path / "not-a-directory"
    blocked_parent.write_text("x", encoding="utf-8")
    path = blocked_parent / "channel_replies.json"
    index = ChannelReplyIndex(ttl_seconds=60.0, storage_path=path)

    with caplog.at_level(logging.WARNING):
        index.remember_many(-2001, 4001, (5001,))

    assert index.get_many(-2001, 4001) == (5001,)
    assert index.persistence_enabled() is True
    assert index.save_failure_count() == 1
    assert index.last_save_succeeded() is False
    assert "channel reply index save failed" in caplog.text
    assert "-2001" not in caplog.text


def test_channel_full_wrapper_post_returns_early_without_reserving_llm_budget(
    monkeypatch, sample_db, caplog
):
    from wuwaterm_telegram.channel import _channel_runtime

    llm_calls = forbid_llm_call(monkeypatch)
    # Use a 1-call/min budget and verify the full-wrapper post does not touch it
    # even when channel_min_cjk/channel_min_latin are zeroed in Python config.
    config = BotConfig(
        rate_limit_per_minute=10,
        owner_user_id=11,
        channel_llm_calls_per_minute=1,
        channel_min_cjk=0,
        channel_min_latin=0,
    )
    update, message = channel_update(
        text="[Wuthering Waves 3.7]\n[spoiler]\n【剧透】\n> \n| ",
        text_html="<b>[Wuthering Waves 3.7]</b>\n[spoiler]\n【剧透】\n&gt; \n| ",
        message_id=4999,
    )
    context = make_context(sample_db, config=config)
    runtime = _channel_runtime(context, config)
    before_remaining = runtime.budget_remaining()

    with caplog.at_level(logging.INFO, logger="wuwaterm_telegram.channel"):
        asyncio.run(channel_post_handler(update, context))

    assert llm_calls == []
    assert message.replies == []
    assert runtime.budget_remaining() == before_remaining
    assert "reason=language_threshold" in caplog.text


# ---------------------------------------------------------------------------
# T1: ChannelOperationRegistry, whole-post budget/deadline & edit superseding
# ---------------------------------------------------------------------------


def test_channel_operation_registry_identity_release_phase_and_abort_rules():
    from wuwaterm_telegram.limits import OperationExecutionBudget
    from wuwaterm_telegram.channel_operations import (
        ChannelOperation,
        ChannelOperationRegistry,
        compute_content_key,
        new_operation_id,
    )

    registry = ChannelOperationRegistry()
    key = (-2001, 5001)
    k1 = compute_content_key("原文一", "<b>原文一</b>")
    k2 = compute_content_key("原文二", "<b>原文二</b>")
    assert k1 != k2
    assert k1 == compute_content_key("原文一", "<b>原文一</b>")

    b1 = OperationExecutionBudget(max_total_calls=2)
    op1 = ChannelOperation(
        operation_id=new_operation_id(),
        post_key=key,
        update_id=10,
        kind="original",
        content_key=k1,
        budget=b1,
    )
    registry.register(op1)

    # Non-abort cases: same content, older/same update_id, None update_id, empty content.
    assert registry.abort_superseded(key, new_update_id=11, new_content_key=k1) == []
    assert registry.abort_superseded(key, new_update_id=10, new_content_key=k2) == []
    assert registry.abort_superseded(key, new_update_id=9, new_content_key=k2) == []
    assert registry.abort_superseded(key, new_update_id=None, new_content_key=k2) == []
    assert registry.abort_superseded(key, new_update_id=11, new_content_key="") == []
    assert b1.is_cancelled is False

    # Newer update_id with different non-empty content aborts translating op1.
    aborted = registry.abort_superseded(key, new_update_id=11, new_content_key=k2)
    assert aborted == [op1]
    assert b1.is_cancelled is True
    assert b1.cancel_reason == "superseded_by_edit"
    # Cancelled op cannot enter delivering phase.
    assert registry.enter_delivering(op1) is False
    assert op1.phase == "translating"

    # Registering op2 before op1 releases: releasing op1 must NOT remove op2.
    b2 = OperationExecutionBudget(max_total_calls=2)
    op2 = ChannelOperation(
        operation_id=new_operation_id(),
        post_key=key,
        update_id=11,
        kind="edit",
        content_key=k2,
        budget=b2,
    )
    registry.register(op2)
    registry.release(op1)
    assert registry.get_active(key) == [op2]

    # Once op2 enters delivering, newer edit cannot abort it.
    assert registry.enter_delivering(op2) is True
    assert op2.phase == "delivering"
    k3 = compute_content_key("原文三", "<b>原文三</b>")
    assert registry.abort_superseded(key, new_update_id=12, new_content_key=k3) == []
    assert b2.is_cancelled is False
    registry.release(op2)
    assert registry.active_count() == 0

    # Resume with partial chunks is never aborted.
    b_res = OperationExecutionBudget(max_total_calls=2)
    op_res = ChannelOperation(
        operation_id=new_operation_id(),
        post_key=key,
        update_id=12,
        kind="resume",
        content_key=k1,
        budget=b_res,
    )
    registry.register(op_res)
    assert registry.abort_superseded(key, new_update_id=13, new_content_key=k3) == []
    assert b_res.is_cancelled is False
    registry.release(op_res)


def _make_http_channel_context(
    sample_db,
    transport: httpx.AsyncBaseTransport,
    *,
    config: BotConfig | None = None,
    clock=None,
    queue=None,
):
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue
    from wuwaterm_telegram.core_backend import HttpCoreBackend
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY, CORE_BACKEND_KEY

    cfg = config or BotConfig(
        rate_limit_per_minute=10,
        owner_user_id=11,
        channel_llm_calls_per_minute=20,
        core_mode="http",
        core_api_url="http://127.0.0.1:8788",
        core_api_timeout_seconds=30.0,
    )
    ctx = make_context(sample_db, config=cfg)
    ctx.application.bot = ctx.bot
    kwargs = {"transport": transport, "timeout_seconds": cfg.core_api_timeout_seconds}
    if clock is not None:
        kwargs["clock"] = clock
    backend = HttpCoreBackend("http://127.0.0.1:8788", **kwargs)
    ctx.application.bot_data[CORE_BACKEND_KEY] = backend
    ctx.application.bot_data[CHANNEL_QUEUE_KEY] = queue or ChannelTaskQueue(
        max_size=16,
        ttl_seconds=3600.0,
        post_max_age_seconds=float(cfg.channel_max_age_seconds),
    )
    return ctx, backend


def test_channel_edit_cancels_inflight_original_and_takes_over_once_in_http_mode(
    sample_db,
):
    from wuwaterm_telegram.channel import _handle_channel_post
    from wuwaterm_telegram.channel_operations import CHANNEL_OPERATIONS_KEY
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    first_started = asyncio.Event()
    first_cancelled = asyncio.Event()
    seen_texts: list[str] = []

    class _Transport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                return httpx.Response(
                    200,
                    json={
                        "service_version": "0.16.0",
                        "api_version": "v1",
                        "term_count": 10,
                        "llm_configured": True,
                    },
                )
            if request.url.path == "/v1/capabilities":
                return httpx.Response(
                    200, json={"api_version": "v1", "capabilities": []}
                )
            if request.url.path == "/v1/terms":
                return httpx.Response(200, json={"query": "x", "matches": []})
            if request.url.path == "/v1/translations":
                body = json.loads(request.content)
                seen_texts.append(body["text"])
                if len(seen_texts) == 1:
                    first_started.set()
                    try:
                        await asyncio.sleep(30.0)
                    except asyncio.CancelledError:
                        first_cancelled.set()
                        raise
                return httpx.Response(
                    200,
                    json={
                        "kind": "llm",
                        "text": "Translated updated post.",
                        "direction": "en",
                        "dictionary_miss": False,
                    },
                )
            raise AssertionError(f"unexpected path: {request.url.path}")

    async def run():
        # Slot cap = 1, pending = 0: edit must abort original BEFORE needing a slot!
        cfg = BotConfig(
            owner_user_id=11,
            llm_max_concurrency=1,
            channel_max_pending=0,
            channel_llm_calls_per_minute=20,
            core_mode="http",
            core_api_url="http://127.0.0.1:8788",
        )
        ctx, backend = _make_http_channel_context(sample_db, _Transport(), config=cfg)
        try:
            now = datetime.now(timezone.utc)
            orig_u, orig_m = channel_update(
                text="旧版本公告内容需要翻译",
                message_id=6101,
                update_id=100,
                date=now,
            )
            dup_u, dup_m = channel_update(
                text="旧版本公告内容需要翻译",
                message_id=6101,
                update_id=101,
                date=now,
            )
            edit_u, edit_m = channel_update(
                text="新版本公告内容已更正",
                message_id=6101,
                update_id=102,
                date=now,
                edit_date=now,
            )

            orig_task = asyncio.create_task(_handle_channel_post(orig_u, ctx))
            await asyncio.wait_for(first_started.wait(), timeout=5)
            # Duplicate non-edit waiter must NOT take over when original is aborted.
            dup_task = asyncio.create_task(_handle_channel_post(dup_u, ctx))
            await asyncio.sleep(0)

            edit_task = asyncio.create_task(_handle_channel_post(edit_u, ctx))
            await asyncio.wait_for(first_cancelled.wait(), timeout=5)

            orig_outcome = await asyncio.wait_for(orig_task, timeout=5)
            dup_outcome = await asyncio.wait_for(dup_task, timeout=5)
            edit_outcome = await asyncio.wait_for(edit_task, timeout=5)

            assert orig_outcome.kind == "already_handled"
            assert orig_outcome.reason == "superseded_by_edit"
            assert dup_outcome.kind == "already_handled"
            assert dup_outcome.reason == "duplicate_in_flight"
            assert edit_outcome.kind == "delivered"

            assert orig_m.replies == []
            assert dup_m.replies == []
            assert edit_m.replies == [("Translated updated post.", None, 6101)]
            assert len(seen_texts) == 2
            assert seen_texts[1] == "新版本公告内容已更正"

            # Zero leftover queue tasks, active/pending slots, or active registry ops.
            queue = ctx.application.bot_data[CHANNEL_QUEUE_KEY]
            assert queue.stats().pending == 0
            runtime = ctx.application.bot_data[CHANNEL_RUNTIME_KEY]
            snap = runtime.snapshot()
            assert snap.active == 0 and snap.pending == 0
            registry = ctx.application.bot_data[CHANNEL_OPERATIONS_KEY]
            assert registry.active_count() == 0
        finally:
            await backend.aclose()

    asyncio.run(run())


def test_channel_takeover_edit_retryable_failure_enqueues_as_new_post_and_recovers_once(
    sample_db,
):
    from wuwaterm_telegram.channel import _handle_channel_post, execute_queued_channel_task
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    first_started = asyncio.Event()
    calls = [0]

    class _Transport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                return httpx.Response(
                    200,
                    json={
                        "service_version": "0.16.0",
                        "api_version": "v1",
                        "term_count": 10,
                        "llm_configured": True,
                    },
                )
            if request.url.path == "/v1/capabilities":
                return httpx.Response(
                    200, json={"api_version": "v1", "capabilities": []}
                )
            if request.url.path == "/v1/terms":
                return httpx.Response(200, json={"query": "x", "matches": []})
            if request.url.path == "/v1/translations":
                calls[0] += 1
                if calls[0] == 1:
                    first_started.set()
                    await asyncio.sleep(30.0)
                if calls[0] == 2:
                    # Takeover edit hits transient 503 -> must enqueue with is_edit=False.
                    return httpx.Response(503, json={"error": {"code": "llm_unavailable"}})
                return httpx.Response(
                    200,
                    json={
                        "kind": "llm",
                        "text": "Recovered takeover translation.",
                        "direction": "en",
                        "dictionary_miss": False,
                    },
                )
            raise AssertionError(f"unexpected path: {request.url.path}")

    async def run():
        ctx, backend = _make_http_channel_context(sample_db, _Transport())
        try:
            now = datetime.now(timezone.utc)
            orig_u, orig_m = channel_update(
                text="原帖旧内容", message_id=6102, update_id=200, date=now
            )
            edit_u, edit_m = channel_update(
                text="原帖新内容",
                message_id=6102,
                update_id=201,
                date=now,
                edit_date=now,
            )
            orig_task = asyncio.create_task(_handle_channel_post(orig_u, ctx))
            await asyncio.wait_for(first_started.wait(), timeout=5)
            edit_outcome = await asyncio.wait_for(
                _handle_channel_post(edit_u, ctx), timeout=5
            )
            orig_outcome = await asyncio.wait_for(orig_task, timeout=5)

            assert orig_outcome.kind == "already_handled"
            assert orig_outcome.reason == "superseded_by_edit"
            assert edit_outcome.kind == "retryable_failure"

            queue = ctx.application.bot_data[CHANNEL_QUEUE_KEY]
            queued = queue.get(-2001, 6102)
            assert queued is not None
            assert queued.is_edit is False
            assert queued.plain == "原帖新内容"

            # Replaying the queued task sends the new content exactly once.
            replay = await execute_queued_channel_task(ctx.application, queued)
            assert replay.status == "completed"
            assert len(ctx.bot.sent_messages) == 1
            assert ctx.bot.sent_messages[0] == (-2001, "Recovered takeover translation.")
            assert orig_m.replies == []
            assert edit_m.replies == []
        finally:
            await backend.aclose()

    asyncio.run(run())


def test_channel_takeover_edit_revoked_or_expired_sends_neither_and_records_both_reasons(
    sample_db,
):
    from wuwaterm_telegram.channel import _handle_channel_post

    first_started = asyncio.Event()
    allow_cleanup = asyncio.Event()

    class _Transport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                return httpx.Response(
                    200,
                    json={
                        "service_version": "0.16.0",
                        "api_version": "v1",
                        "term_count": 10,
                        "llm_configured": True,
                    },
                )
            if request.url.path == "/v1/capabilities":
                return httpx.Response(
                    200, json={"api_version": "v1", "capabilities": []}
                )
            if request.url.path == "/v1/terms":
                return httpx.Response(200, json={"query": "x", "matches": []})
            if request.url.path == "/v1/translations":
                first_started.set()
                try:
                    await asyncio.sleep(30.0)
                finally:
                    await allow_cleanup.wait()
                return httpx.Response(200, json={"kind": "llm", "text": "x", "direction": "en"})
            raise AssertionError(f"unexpected path: {request.url.path}")

    async def run():
        ctx, backend = _make_http_channel_context(sample_db, _Transport())
        try:
            now = datetime.now(timezone.utc)
            orig_u, orig_m = channel_update(
                text="即将撤销授权的原帖", message_id=6103, update_id=300, date=now
            )
            edit_u, edit_m = channel_update(
                text="即将撤销授权的新编辑",
                message_id=6103,
                update_id=301,
                date=now,
                edit_date=now,
            )
            orig_task = asyncio.create_task(_handle_channel_post(orig_u, ctx))
            await asyncio.wait_for(first_started.wait(), timeout=5)
            edit_task = asyncio.create_task(_handle_channel_post(edit_u, ctx))
            await asyncio.sleep(0)
            # Revoke chat authorization while edit is waiting for aborted original to finish.
            ctx.application.bot_data[CHAT_SETTINGS_KEY].disallow(-2001)
            allow_cleanup.set()

            orig_outcome = await asyncio.wait_for(orig_task, timeout=5)
            edit_outcome = await asyncio.wait_for(edit_task, timeout=5)

            assert orig_outcome.kind == "already_handled"
            assert orig_outcome.reason == "superseded_by_edit"
            assert edit_outcome.kind == "expired"
            assert edit_outcome.reason == "authorization_changed_after_wait"
            assert orig_m.replies == []
            assert edit_m.replies == []
            outcomes = ctx.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot().outcomes
            assert outcomes.get("skipped:superseded_by_edit") == 1
            assert outcomes.get("skipped:authorization_changed_after_wait") == 1

            # Also verify takeover edit expiring while waiting sends neither and records both.
            ctx.application.bot_data[CHAT_SETTINGS_KEY].allow(-2001)
            first_started.clear()
            allow_cleanup.clear()
            queue_now = [1_700_000_000.0]
            orig_u2, orig_m2 = channel_update(
                text="即将过期的原帖", message_id=6104, update_id=310, date=now
            )
            edit_u2, edit_m2 = channel_update(
                text="即将过期的新编辑",
                message_id=6104,
                update_id=311,
                date=now,
                edit_date=now,
            )
            edit_ctx = SimpleNamespace(
                args=[],
                bot=ctx.bot,
                application=ctx.application,
                _queue_expires_at=queue_now[0] + 10.0,
                _queue_clock=lambda: queue_now[0],
            )
            orig_task2 = asyncio.create_task(_handle_channel_post(orig_u2, ctx))
            await asyncio.wait_for(first_started.wait(), timeout=5)
            edit_task2 = asyncio.create_task(_handle_channel_post(edit_u2, edit_ctx))
            await asyncio.sleep(0)
            queue_now[0] += 20.0  # Expires while waiting for original to finish.
            allow_cleanup.set()

            orig_outcome2 = await asyncio.wait_for(orig_task2, timeout=5)
            edit_outcome2 = await asyncio.wait_for(edit_task2, timeout=5)
            assert orig_outcome2.kind == "already_handled"
            assert orig_outcome2.reason == "superseded_by_edit"
            assert edit_outcome2.kind == "expired"
            assert edit_outcome2.reason == "stale_after_wait"
            assert orig_m2.replies == [] and edit_m2.replies == []
            outcomes2 = ctx.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot().outcomes
            assert outcomes2.get("skipped:superseded_by_edit") == 2
            assert outcomes2.get("skipped:stale_after_wait") == 1
        finally:
            allow_cleanup.set()
            await backend.aclose()

    asyncio.run(run())


def test_channel_deadline_converts_wall_clock_to_monotonic_and_picks_earliest():
    from wuwaterm_telegram.channel import _compute_channel_operation_timeout_seconds

    cfg = BotConfig(
        core_api_timeout_seconds=45.0,
        channel_operation_max_seconds=200.0,
        channel_max_age_seconds=100,
    )
    # Wall clock is around 1_700_000_000 while monotonic is arbitrary; only deltas matter.
    wall_now = 1_700_000_000.0
    # 1. Base cap = min(45 * 2, 200) = 90s; post age has 80s left; queue has 30s left -> 30s wins.
    msg = SimpleNamespace(date=datetime.fromtimestamp(wall_now - 20.0, tz=timezone.utc))
    ctx = SimpleNamespace(_queue_expires_at=wall_now + 30.0, _queue_clock=lambda: wall_now)
    assert _compute_channel_operation_timeout_seconds(
        ctx, cfg, msg, planned_calls=2, per_call_timeout=45.0
    ) == pytest.approx(30.0)

    # 2. Without queue deadline, post age (80s) < base cap (90s) -> 80s wins.
    ctx_no_q = SimpleNamespace(_queue_clock=lambda: wall_now)
    assert _compute_channel_operation_timeout_seconds(
        ctx_no_q, cfg, msg, planned_calls=2, per_call_timeout=45.0
    ) == pytest.approx(80.0)

    # 3. With fresh post (99s left) and 10 planned calls (450s), configured op cap (200s) wins -> 99s vs 200s -> 99s;
    #    with channel_max_age_seconds=1000, op cap 200s wins!
    cfg_long_age = BotConfig(
        core_api_timeout_seconds=45.0,
        channel_operation_max_seconds=200.0,
        channel_max_age_seconds=1000,
    )
    assert _compute_channel_operation_timeout_seconds(
        ctx_no_q, cfg_long_age, msg, planned_calls=10, per_call_timeout=45.0
    ) == pytest.approx(200.0)


def test_channel_newer_edit_cancels_inflight_edit_before_slot_and_leaves_no_leaks(
    sample_db,
):
    from wuwaterm_telegram.channel import _handle_channel_post
    from wuwaterm_telegram.channel_operations import CHANNEL_OPERATIONS_KEY
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    edit_a_started = asyncio.Event()
    edit_a_cancelled = asyncio.Event()
    seen_texts: list[str] = []

    class _Transport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                return httpx.Response(
                    200,
                    json={
                        "service_version": "0.16.0",
                        "api_version": "v1",
                        "term_count": 10,
                        "llm_configured": True,
                    },
                )
            if request.url.path == "/v1/capabilities":
                return httpx.Response(
                    200, json={"api_version": "v1", "capabilities": []}
                )
            if request.url.path == "/v1/terms":
                return httpx.Response(200, json={"query": "x", "matches": []})
            if request.url.path == "/v1/translations":
                body = json.loads(request.content)
                seen_texts.append(body["text"])
                if len(seen_texts) == 2:
                    edit_a_started.set()
                    try:
                        await asyncio.sleep(30.0)
                    except asyncio.CancelledError:
                        edit_a_cancelled.set()
                        raise
                return httpx.Response(
                    200,
                    json={
                        "kind": "llm",
                        "text": f"tr-{len(seen_texts)}",
                        "direction": "en",
                        "dictionary_miss": False,
                    },
                )
            raise AssertionError(f"unexpected path: {request.url.path}")

    async def run():
        cfg = BotConfig(
            owner_user_id=11,
            llm_max_concurrency=1,
            channel_max_pending=0,
            channel_llm_calls_per_minute=20,
            core_mode="http",
            core_api_url="http://127.0.0.1:8788",
        )
        ctx, backend = _make_http_channel_context(sample_db, _Transport(), config=cfg)
        try:
            now = datetime.now(timezone.utc)
            orig_u, _ = channel_update(
                text="初始原帖内容", message_id=6110, update_id=400, date=now
            )
            assert (await _handle_channel_post(orig_u, ctx)).kind == "delivered"

            edit_a_u, _ = channel_update(
                text="第一次编辑内容",
                message_id=6110,
                update_id=401,
                date=now,
                edit_date=now,
            )
            edit_b_u, _ = channel_update(
                text="第二次编辑内容",
                message_id=6110,
                update_id=402,
                date=now,
                edit_date=now,
            )
            task_a = asyncio.create_task(_handle_channel_post(edit_a_u, ctx))
            await asyncio.wait_for(edit_a_started.wait(), timeout=5)
            registry = ctx.application.bot_data[CHANNEL_OPERATIONS_KEY]
            op_a = registry.get_active((-2001, 6110))[0]

            # Edit B arrives with max_active=1, max_pending=0: aborts Edit A before slot,
            # waits for A's slot release, translates and delivers B once.
            outcome_b = await asyncio.wait_for(
                _handle_channel_post(edit_b_u, ctx), timeout=5
            )
            await asyncio.wait_for(edit_a_cancelled.wait(), timeout=5)
            outcome_a = await asyncio.wait_for(task_a, timeout=5)

            assert outcome_a.kind == "already_handled"
            assert outcome_a.reason == "superseded_by_edit"
            assert outcome_b.kind == "delivered"
            assert ctx.bot.edits == [("tr-3", None, -2001, 7110)]
            assert op_a.budget.cancel_callback_count == 0
            assert registry.active_count() == 0
            assert ctx.application.bot_data[CHANNEL_QUEUE_KEY].stats().pending == 0
            snap = ctx.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot()
            assert snap.active == 0 and snap.pending == 0
        finally:
            await backend.aclose()

    asyncio.run(run())


def test_channel_takeover_edit_capacity_expiry_and_non_retryable_outcomes(
    sample_db,
):
    from wuwaterm_telegram.channel import _handle_channel_post, execute_queued_channel_task
    from wuwaterm_telegram.channel_runtime import ChannelRuntime
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    started = asyncio.Event()
    release_blocker = asyncio.Event()
    allow_cleanup = asyncio.Event()

    class _Transport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                return httpx.Response(
                    200,
                    json={
                        "service_version": "0.16.0",
                        "api_version": "v1",
                        "term_count": 10,
                        "llm_configured": True,
                    },
                )
            if request.url.path == "/v1/capabilities":
                return httpx.Response(
                    200, json={"api_version": "v1", "capabilities": []}
                )
            if request.url.path == "/v1/terms":
                return httpx.Response(200, json={"query": "x", "matches": []})
            if request.url.path == "/v1/translations":
                body = json.loads(request.content)
                if body["text"] == "占位帖子":
                    started.set()
                    await release_blocker.wait()
                elif body["text"].startswith("将被中止"):
                    started.set()
                    try:
                        await asyncio.sleep(30.0)
                    finally:
                        await allow_cleanup.wait()
                return httpx.Response(
                    200,
                    json={
                        "kind": "llm",
                        "text": f"ok:{body['text']}",
                        "direction": "en",
                        "dictionary_miss": False,
                    },
                )
            raise AssertionError(f"unexpected path: {request.url.path}")

    async def run():
        # 1. Takeover edit hits llm_budget (calls_per_minute=1 spent by aborted original)
        #    -> enqueued with is_edit=False and new content.
        cfg_budget = BotConfig(
            owner_user_id=11,
            channel_llm_calls_per_minute=1,
            core_mode="http",
            core_api_url="http://127.0.0.1:8788",
        )
        ctx1, backend1 = _make_http_channel_context(
            sample_db, _Transport(), config=cfg_budget
        )
        try:
            allow_cleanup.set()
            now = datetime.now(timezone.utc)
            orig_u, _ = channel_update(
                text="将被中止的原帖预算测试",
                text_html=None,
                message_id=6120,
                update_id=500,
                date=now,
            )
            edit_u, _ = channel_update(
                text="接手但预算不足的新编辑",
                text_html=None,
                message_id=6120,
                update_id=501,
                date=now,
                edit_date=now,
            )
            orig_task = asyncio.create_task(_handle_channel_post(orig_u, ctx1))
            await asyncio.wait_for(started.wait(), timeout=5)
            edit_outcome = await asyncio.wait_for(
                _handle_channel_post(edit_u, ctx1), timeout=5
            )
            orig_outcome = await asyncio.wait_for(orig_task, timeout=5)
            assert orig_outcome.reason == "superseded_by_edit"
            assert edit_outcome.kind == "retryable_failure"
            assert edit_outcome.reason == "llm_budget"
            q1 = ctx1.application.bot_data[CHANNEL_QUEUE_KEY]
            queued = q1.get(-2001, 6120)
            assert queued is not None
            assert queued.is_edit is False
            assert queued.plain == "接手但预算不足的新编辑"
            # Once budget window recovers (reset runtime), replay sends once.
            ctx1.application.bot_data[CHANNEL_RUNTIME_KEY] = ChannelRuntime(
                max_active=4, max_pending=16, llm_calls_per_minute=10
            )
            replay = await execute_queued_channel_task(ctx1.application, queued)
            assert replay.status == "completed"
            channel_sends = [m for m in ctx1.bot.sent_messages if m[0] == -2001]
            assert channel_sends == [(-2001, "ok:接手但预算不足的新编辑")]
        finally:
            await backend1.aclose()

        # 2. Takeover edit hits non-retryable failure (too_long) -> explicit permanent_skip,
        #    nothing silently dropped and nothing enqueued.
        started.clear()
        cfg_short = BotConfig(
            owner_user_id=11,
            channel_text_limit=20,
            channel_llm_calls_per_minute=10,
            core_mode="http",
            core_api_url="http://127.0.0.1:8788",
        )
        ctx2, backend2 = _make_http_channel_context(
            sample_db, _Transport(), config=cfg_short
        )
        try:
            now = datetime.now(timezone.utc)
            orig_u2, orig_m2 = channel_update(
                text="将被中止的短帖",
                text_html=None,
                message_id=6121,
                update_id=510,
                date=now,
            )
            edit_u2, edit_m2 = channel_update(
                text="超长接手编辑" * 10,
                text_html=None,
                message_id=6121,
                update_id=511,
                date=now,
                edit_date=now,
            )
            orig_task2 = asyncio.create_task(_handle_channel_post(orig_u2, ctx2))
            await asyncio.wait_for(started.wait(), timeout=5)
            edit_outcome2 = await asyncio.wait_for(
                _handle_channel_post(edit_u2, ctx2), timeout=5
            )
            orig_outcome2 = await asyncio.wait_for(orig_task2, timeout=5)
            assert orig_outcome2.reason == "superseded_by_edit"
            assert edit_outcome2.kind == "permanent_skip"
            assert edit_outcome2.reason == "too_long"
            assert orig_m2.replies == [] and edit_m2.replies == []
            assert ctx2.application.bot_data[CHANNEL_QUEUE_KEY].stats().pending == 0
        finally:
            release_blocker.set()
            await backend2.aclose()

    asyncio.run(run())


def test_channel_non_abort_conditions_and_external_cancel_preserve_invariants(
    sample_db,
):
    from wuwaterm_telegram.channel import _handle_channel_post, execute_queued_channel_task
    from wuwaterm_telegram.channel_operations import CHANNEL_OPERATIONS_KEY
    from wuwaterm_telegram.channel_queue import ChannelTask, ChannelTaskState

    started = asyncio.Event()
    release_tr = asyncio.Event()
    delivering_started = asyncio.Event()
    release_delivery = asyncio.Event()

    class _Transport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                return httpx.Response(
                    200,
                    json={
                        "service_version": "0.16.0",
                        "api_version": "v1",
                        "term_count": 10,
                        "llm_configured": True,
                    },
                )
            if request.url.path == "/v1/capabilities":
                return httpx.Response(
                    200, json={"api_version": "v1", "capabilities": []}
                )
            if request.url.path == "/v1/terms":
                return httpx.Response(200, json={"query": "x", "matches": []})
            if request.url.path == "/v1/translations":
                started.set()
                await release_tr.wait()
                return httpx.Response(
                    200,
                    json={
                        "kind": "llm",
                        "text": "Translated body.",
                        "direction": "en",
                        "dictionary_miss": False,
                    },
                )
            raise AssertionError(f"unexpected path: {request.url.path}")

    async def run():
        ctx, backend = _make_http_channel_context(sample_db, _Transport())
        try:
            now = datetime.now(timezone.utc)
            # 1. Partial-chunk resume (kind="resume") must NOT be aborted by a newer edit.
            reply_index = ctx.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
            reply_index.remember_many(
                -2001, 6130, (9101,), complete=False, expected_chunks=2
            )
            resume_task_item = ChannelTask(
                task_id="t-res",
                chat_id=-2001,
                message_id=6130,
                chat_type="supergroup",
                plain="部分分片续发原文",
                html=None,
                is_edit=False,
                update_id=600,
                message_date_ts=now.timestamp(),
                length_limit=4096,
                state=ChannelTaskState.TRANSLATING,
                attempts=1,
                created_at=now.timestamp(),
                updated_at=now.timestamp(),
                next_attempt_at=now.timestamp(),
                expires_at=now.timestamp() + 3600.0,
            )
            resume_coro = asyncio.create_task(
                execute_queued_channel_task(ctx.application, resume_task_item)
            )
            await asyncio.wait_for(started.wait(), timeout=5)
            registry = ctx.application.bot_data[CHANNEL_OPERATIONS_KEY]
            res_ops = registry.get_active((-2001, 6130))
            assert len(res_ops) == 1 and res_ops[0].kind == "resume"

            # Newer edit arrives while resume is translating -> must NOT cancel resume.
            edit_during_resume, _ = channel_update(
                text="续发期间的新编辑",
                message_id=6130,
                update_id=601,
                date=now,
                edit_date=now,
            )
            edit_waiter = asyncio.create_task(
                _handle_channel_post(edit_during_resume, ctx)
            )
            await asyncio.sleep(0)
            assert res_ops[0].budget.is_cancelled is False
            release_tr.set()
            res_outcome = await asyncio.wait_for(resume_coro, timeout=5)
            assert res_outcome.status == "completed"
            await asyncio.wait_for(edit_waiter, timeout=5)

            # 2. Delivering phase must NOT be aborted by a newer edit.
            started.clear()
            orig_u, orig_m = channel_update(
                text="正在发送阶段的帖子",
                text_html=None,
                message_id=6131,
                update_id=700,
                date=now,
            )
            orig_reply_text = orig_m.reply_text

            async def slow_reply_text(text: str, **kwargs):
                delivering_started.set()
                await release_delivery.wait()
                return await orig_reply_text(text, **kwargs)

            orig_m.reply_text = slow_reply_text
            orig_task = asyncio.create_task(_handle_channel_post(orig_u, ctx))
            await asyncio.wait_for(delivering_started.wait(), timeout=5)
            deliv_ops = registry.get_active((-2001, 6131))
            assert len(deliv_ops) == 1 and deliv_ops[0].phase == "delivering"

            edit_during_delivery, _ = channel_update(
                text="发送后到达的新编辑",
                text_html=None,
                message_id=6131,
                update_id=701,
                date=now,
                edit_date=now,
            )
            edit_deliv_task = asyncio.create_task(
                _handle_channel_post(edit_during_delivery, ctx)
            )
            await asyncio.sleep(0)
            assert deliv_ops[0].budget.is_cancelled is False
            release_delivery.set()
            orig_res = await asyncio.wait_for(orig_task, timeout=5)
            assert orig_res.kind == "delivered"
            await asyncio.wait_for(edit_deliv_task, timeout=5)

            # 3. External task cancellation propagates CancelledError (NOT superseded_by_edit).
            started.clear()
            release_tr.clear()
            ext_u, _ = channel_update(
                text="将被外部取消的帖子",
                text_html=None,
                message_id=6132,
                update_id=800,
                date=now,
            )
            ext_task = asyncio.create_task(_handle_channel_post(ext_u, ctx))
            await asyncio.wait_for(started.wait(), timeout=5)
            ext_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(ext_task, timeout=5)
            outcomes = ctx.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot().outcomes
            assert outcomes.get("skipped:superseded_by_edit", 0) == 0
            assert registry.active_count() == 0
            snap = ctx.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot()
            assert snap.active == 0 and snap.pending == 0
        finally:
            release_tr.set()
            release_delivery.set()
            await backend.aclose()

    asyncio.run(run())


def test_channel_multiple_edits_waiting_on_original_deliver_newest_edit(sample_db):
    from wuwaterm_telegram.channel import _handle_channel_post
    from wuwaterm_telegram.channel_operations import CHANNEL_OPERATIONS_KEY

    orig_started = asyncio.Event()
    allow_orig_cleanup = asyncio.Event()
    edit_a_started = asyncio.Event()
    edit_a_cancelled = asyncio.Event()
    seen_texts: list[str] = []

    class _Transport(httpx.AsyncBaseTransport):
        async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v1/meta":
                return httpx.Response(
                    200,
                    json={
                        "service_version": "0.16.0",
                        "api_version": "v1",
                        "term_count": 10,
                        "llm_configured": True,
                    },
                )
            if request.url.path == "/v1/capabilities":
                return httpx.Response(
                    200, json={"api_version": "v1", "capabilities": []}
                )
            if request.url.path == "/v1/terms":
                return httpx.Response(200, json={"query": "x", "matches": []})
            if request.url.path == "/v1/translations":
                body = json.loads(request.content)
                text = body["text"]
                seen_texts.append(text)
                if text.startswith("原帖"):
                    orig_started.set()
                    try:
                        await asyncio.sleep(30.0)
                    finally:
                        await allow_orig_cleanup.wait()
                elif text == "多编辑第一版":
                    edit_a_started.set()
                    try:
                        await asyncio.sleep(30.0)
                    except asyncio.CancelledError:
                        edit_a_cancelled.set()
                        raise
                return httpx.Response(
                    200,
                    json={
                        "kind": "llm",
                        "text": f"ok:{text}",
                        "direction": "en",
                        "dictionary_miss": False,
                    },
                )
            raise AssertionError(f"unexpected path: {request.url.path}")

    async def run():
        # Scenario A: Edit A (901) wakes first and wins takeover; Edit B (902)
        # sees claim.role == "waiter", loops back, aborts Edit A, and delivers B.
        ctx, backend = _make_http_channel_context(sample_db, _Transport())
        try:
            now = datetime.now(timezone.utc)
            orig_u, orig_m = channel_update(
                text="原帖等待多编辑测试",
                text_html=None,
                message_id=6201,
                update_id=900,
                date=now,
            )
            edit_a_u, edit_a_m = channel_update(
                text="多编辑第一版",
                text_html=None,
                message_id=6201,
                update_id=901,
                date=now,
                edit_date=now,
            )
            edit_b_u, edit_b_m = channel_update(
                text="多编辑最终第二版",
                text_html=None,
                message_id=6201,
                update_id=902,
                date=now,
                edit_date=now,
            )
            orig_task = asyncio.create_task(_handle_channel_post(orig_u, ctx))
            await asyncio.wait_for(orig_started.wait(), timeout=5)

            task_a = asyncio.create_task(_handle_channel_post(edit_a_u, ctx))
            await asyncio.sleep(0)
            task_b = asyncio.create_task(_handle_channel_post(edit_b_u, ctx))
            await asyncio.sleep(0)

            allow_orig_cleanup.set()
            outcome_orig, outcome_a, outcome_b = await asyncio.wait_for(
                asyncio.gather(orig_task, task_a, task_b), timeout=5
            )

            assert outcome_orig.kind == "already_handled"
            assert outcome_orig.reason == "superseded_by_edit"
            assert outcome_b.kind == "delivered"
            assert orig_m.replies == []
            assert edit_a_m.replies == []
            assert edit_b_m.replies == [("ok:多编辑最终第二版", None, 6201)]
            assert ctx.bot.edits == []
            if edit_a_started.is_set():
                assert edit_a_cancelled.is_set()
                assert outcome_a.reason == "superseded_by_edit"
            registry = ctx.application.bot_data[CHANNEL_OPERATIONS_KEY]
            assert registry.active_count() == 0
            snap = ctx.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot()
            assert snap.active == 0 and snap.pending == 0
        finally:
            allow_orig_cleanup.set()
            await backend.aclose()

        # Scenario B: Newer Edit B (912) wakes first and delivers as takeover;
        # older Edit A (911) waking afterwards must never overwrite Edit B.
        orig_started.clear()
        allow_orig_cleanup.clear()
        ctx2, backend2 = _make_http_channel_context(sample_db, _Transport())
        try:
            now = datetime.now(timezone.utc)
            orig_u2, orig_m2 = channel_update(
                text="原帖乱序唤醒测试",
                text_html=None,
                message_id=6202,
                update_id=910,
                date=now,
            )
            edit_b_u2, edit_b_m2 = channel_update(
                text="最新接手版本",
                text_html=None,
                message_id=6202,
                update_id=912,
                date=now,
                edit_date=now,
            )
            edit_a_u2, edit_a_m2 = channel_update(
                text="较旧迟到版本",
                text_html=None,
                message_id=6202,
                update_id=911,
                date=now,
                edit_date=now,
            )
            orig_task2 = asyncio.create_task(_handle_channel_post(orig_u2, ctx2))
            await asyncio.wait_for(orig_started.wait(), timeout=5)

            # Start B before A so B wakes from wait_in_flight first.
            task_b2 = asyncio.create_task(_handle_channel_post(edit_b_u2, ctx2))
            await asyncio.sleep(0)
            task_a2 = asyncio.create_task(_handle_channel_post(edit_a_u2, ctx2))
            await asyncio.sleep(0)

            allow_orig_cleanup.set()
            outcome_orig2, outcome_b2, outcome_a2 = await asyncio.wait_for(
                asyncio.gather(orig_task2, task_b2, task_a2), timeout=5
            )
            assert outcome_orig2.reason == "superseded_by_edit"
            assert outcome_b2.kind == "delivered"
            assert orig_m2.replies == []
            assert edit_a_m2.replies == []
            assert edit_b_m2.replies == [("ok:最新接手版本", None, 6202)]
            assert ctx2.bot.edits == []
            assert outcome_a2.kind == "already_handled"
            registry2 = ctx2.application.bot_data[CHANNEL_OPERATIONS_KEY]
            assert registry2.active_count() == 0
            snap2 = ctx2.application.bot_data[CHANNEL_RUNTIME_KEY].snapshot()
            assert snap2.active == 0 and snap2.pending == 0
        finally:
            allow_orig_cleanup.set()
            await backend2.aclose()

    asyncio.run(run())


def test_channel_budget_expired_or_cancelled_after_reserve_releases_pending_and_tokens(
    sample_db,
):
    from wuwaterm_telegram.outcome import LLMTranslationError
    from wuwaterm_telegram.limits import OperationExecutionBudget
    from wuwaterm_telegram.channel import (
        _enter_admission_with_budget,
        _handle_channel_post,
    )
    from wuwaterm_telegram.channel_operations import CHANNEL_OPERATIONS_KEY
    from wuwaterm_telegram.channel_runtime import ChannelRuntime

    async def run():
        # 1. Pre-cancelled budget after runtime.reserve() must release pending & tokens.
        rt = ChannelRuntime(max_active=1, max_pending=2, llm_calls_per_minute=5)
        adm_cancel, rej = rt.reserve(2)
        assert adm_cancel is not None and rej is None
        assert rt.snapshot().pending == 1
        assert rt.budget_remaining() == 3
        cancelled_budget = OperationExecutionBudget(
            max_total_calls=2,
        )
        cancelled_budget.cancel("superseded_by_edit")
        with pytest.raises(LLMTranslationError) as caught_cancel:
            await _enter_admission_with_budget(adm_cancel, cancelled_budget)
        assert caught_cancel.value.reason == "cancelled"
        assert rt.snapshot().active == 0 and rt.snapshot().pending == 0
        assert rt.budget_remaining() == 5

        # 2. Pre-expired budget after runtime.reserve() must release pending & tokens.
        now = [100.0]
        adm_exp, rej2 = rt.reserve(3)
        assert adm_exp is not None and rej2 is None
        assert rt.snapshot().pending == 1
        assert rt.budget_remaining() == 2
        expired_budget = OperationExecutionBudget(
            max_total_calls=3,
            timeout_seconds=1.0,
            clock=lambda: now[0],
        )
        now[0] = 105.0
        with pytest.raises(LLMTranslationError) as caught_exp:
            await _enter_admission_with_budget(adm_exp, expired_budget)
        assert caught_exp.value.reason == "timeout"
        assert rt.snapshot().active == 0 and rt.snapshot().pending == 0
        assert rt.budget_remaining() == 5

        # 3. Cancelled while waiting on contended semaphore releases pending & tokens.
        holder, _ = rt.reserve(1)
        assert holder is not None
        async with holder:
            waiter_adm, _ = rt.reserve(2)
            assert waiter_adm is not None
            assert rt.snapshot().active == 1 and rt.snapshot().pending == 1
            assert rt.budget_remaining() == 2
            wait_budget = OperationExecutionBudget(
                max_total_calls=2,
                timeout_seconds=30.0,
            )
            wait_task = asyncio.create_task(
                _enter_admission_with_budget(waiter_adm, wait_budget)
            )
            await asyncio.sleep(0)
            wait_budget.cancel("superseded_by_edit")
            with pytest.raises(LLMTranslationError) as caught_wait:
                await asyncio.wait_for(wait_task, timeout=5)
            assert caught_wait.value.reason == "cancelled"
            assert rt.snapshot().active == 1 and rt.snapshot().pending == 0
            assert rt.budget_remaining() == 4
        assert rt.snapshot().active == 0 and rt.snapshot().pending == 0
        assert rt.budget_remaining() == 5

    async def run_all():
        await run()

        # 4. End-to-end _handle_channel_post: budget expires right as reserve() returns
        #    -> no pending slot leak and reserved tokens are refunded.
        clock_now = [1000.0]

        class _FastTransport(httpx.AsyncBaseTransport):
            async def handle_async_request(
                self, request: httpx.Request
            ) -> httpx.Response:
                if request.url.path == "/v1/meta":
                    return httpx.Response(
                        200,
                        json={
                            "service_version": "0.16.0",
                            "api_version": "v1",
                            "term_count": 10,
                            "llm_configured": True,
                        },
                    )
                if request.url.path == "/v1/capabilities":
                    return httpx.Response(
                        200, json={"api_version": "v1", "capabilities": []}
                    )
                if request.url.path == "/v1/terms":
                    return httpx.Response(200, json={"query": "x", "matches": []})
                raise AssertionError(f"unexpected path: {request.url.path}")

        cfg = BotConfig(
            owner_user_id=11,
            llm_max_concurrency=1,
            channel_max_pending=1,
            channel_llm_calls_per_minute=4,
            core_mode="http",
            core_api_url="http://127.0.0.1:8788",
        )
        ctx, backend = _make_http_channel_context(
            sample_db, _FastTransport(), config=cfg
        )
        try:
            from wuwaterm_telegram.channel_operations import ChannelOperationRegistry

            ctx.application.bot_data[CHANNEL_OPERATIONS_KEY] = (
                ChannelOperationRegistry(clock=lambda: clock_now[0])
            )
            rt2 = ChannelRuntime(
                max_active=1, max_pending=1, llm_calls_per_minute=4
            )
            ctx.application.bot_data[CHANNEL_RUNTIME_KEY] = rt2
            orig_reserve = rt2.reserve

            def _expiring_reserve(calls: int):
                res = orig_reserve(calls)
                # Advance monotonic clock right after reserve() so op_budget is
                # already expired when _enter_admission_with_budget() runs.
                clock_now[0] += 5000.0
                return res

            rt2.reserve = _expiring_reserve
            u, m = channel_update(
                text="预约后立刻超时释放测试",
                text_html=None,
                message_id=6210,
                update_id=950,
            )
            outcome = await _handle_channel_post(u, ctx)
            assert outcome.kind == "retryable_failure"
            assert outcome.reason == "timeout"
            assert m.replies == []
            assert rt2.snapshot().active == 0
            assert rt2.snapshot().pending == 0
            assert rt2.budget_remaining() == 4
            assert (
                ctx.application.bot_data[CHANNEL_OPERATIONS_KEY].active_count() == 0
            )
        finally:
            await backend.aclose()

    asyncio.run(run_all())


def test_channel_operation_budget_cancel_invokes_callback_strictly_once():
    from wuwaterm_telegram.limits import OperationExecutionBudget

    # Pinned Core natively owns _cancel_callbacks and dispatches them
    # from cancel(); the budget must still fire each callback
    # strictly once and honor unsubscribe.
    budget = OperationExecutionBudget(
        max_total_calls=2,
    )
    hits = [0]

    def _cb() -> None:
        hits[0] += 1

    unsub = budget.add_cancel_callback(_cb)
    assert budget.cancel_callback_count == 1
    budget.cancel("superseded_by_edit")
    budget.cancel("superseded_by_edit")
    assert hits[0] == 1
    unsub()
    assert budget.cancel_callback_count == 0


def test_t2_direct_cancel_during_delivering_records_unknown_before_finally(
    monkeypatch, sample_db
):
    from wuwaterm_telegram.channel import _handle_channel_post
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _t, _l: "Translated.")
    started_send = asyncio.Event()

    class _HangingReplyMessage(FakeMessage):
        async def reply_text(self, text: str, **kwargs):
            started_send.set()
            await asyncio.sleep(10.0)
            return SimpleNamespace(message_id=9999)

    async def exercise():
        queue = ChannelTaskQueue(post_max_age_seconds=86400.0)
        ctx = make_context(sample_db)
        ctx.application.bot_data[CHANNEL_QUEUE_KEY] = queue
        now = datetime.now(timezone.utc)
        msg = _HangingReplyMessage(message_id=8200, text=CN_TEXT, date=now)
        upd = SimpleNamespace(
            update_id=8200,
            effective_message=msg,
            effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
            effective_user=None,
        )
        orig_task = asyncio.create_task(_handle_channel_post(upd, ctx))
        await asyncio.wait_for(started_send.wait(), timeout=5)

        # An edit waits on reply_index.wait_in_flight while original is DELIVERING.
        edit_upd, edit_msg = channel_update(
            text="今汐编辑后的新版本内容",
            message_id=8200,
            update_id=8201,
            date=now,
            edit_date=now,
        )
        edit_task = asyncio.create_task(_handle_channel_post(edit_upd, ctx))
        await asyncio.sleep(0.05)

        orig_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await orig_task

        edit_outcome = await asyncio.wait_for(edit_task, timeout=5)
        assert queue.has_delivery_unknown(-2001, 8200) is True
        assert edit_outcome.kind == "uncertain_delivery"
        assert edit_outcome.reason == "delivery_unknown_blocked"
        assert edit_msg.replies == []

    asyncio.run(exercise())


def test_t2_unified_pre_send_hook_enforces_lease_and_delete_gate(
    monkeypatch, sample_db
):
    import time
    from wuwaterm_telegram.channel import _delete_reply_chunks, execute_queued_channel_task
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _t, _l: "Translated.")

    # 1. Lease invalidated before Bot API call -> 0 sends.
    now = [time.time()]
    queue = ChannelTaskQueue(
        base_backoff_seconds=0.0,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        clock=lambda: now[0],
    )
    bot = FakeBot()
    ctx = make_context(sample_db, bot=bot)
    ctx.application.bot = bot
    ctx.application.bot_data[CHANNEL_QUEUE_KEY] = queue
    task = queue.enqueue(
        chat_id=-2001,
        message_id=8210,
        chat_type="supergroup",
        plain=CN_TEXT,
        html=None,
        is_edit=False,
        update_id=8210,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )
    assert task is not None
    leased = queue.lease_due(now=now[0])
    assert leased is task
    # Invalidate lease before delivery starts: caller holds stale lease_id while
    # queue moved on to a newer lease.
    from dataclasses import replace as dc_replace

    stale_task = dc_replace(leased, lease_id=(leased.lease_id or 0) + 999)
    outcome = asyncio.run(execute_queued_channel_task(ctx.application, stale_task))
    assert outcome.status == "expired"
    assert outcome.reason == "lease_invalid"
    assert bot.sent_messages == []

    # 2. _delete_reply_chunks goes through the same unified pre-send hook (unknown cap blocks delete).
    cap_queue = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        unknown_max_size=1,
        clock=lambda: now[0],
    )
    cap_queue.mark_delivery_unknown(
        -2001, 8299, reason="TimedOut", message_date_ts=now[0], now=now[0]
    )
    ctx.application.bot_data[CHANNEL_QUEUE_KEY] = cap_queue
    msg_del = FakeMessage(message_id=8211, text=CN_TEXT, date=datetime.now(timezone.utc))
    failed_ids = asyncio.run(
        _delete_reply_chunks(
            ctx,
            message=msg_del,
            chat_id=-2001,
            reply_message_ids=(9501, 9502),
        )
    )
    assert failed_ids == (9501, 9502)
    assert bot.deleted_messages == []


def test_t2_stale_chunk_delete_timeout_marks_delivery_unknown_not_delivered(
    monkeypatch, sample_db
):
    from telegram.error import RetryAfter, TimedOut
    from wuwaterm_telegram.channel import _handle_channel_post, execute_queued_channel_task
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    responses = iter(
        [
            "K" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 8),  # original: 2 chunks
            "short edited translation",  # edit 1: 1 chunk -> delete chunk 2 times out
            "K" * (TELEGRAM_TEXT_MESSAGE_LIMIT + 8),  # original for post 2: 2 chunks
            "short edited translation 2",  # edit 2: delete chunk 2 gets explicit 429
        ]
    )
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _t, _l: next(responses))

    # 1. Timeout on stale extra-chunk delete MUST record DELIVERY_UNKNOWN, never delivered.
    bot1 = FakeBot(delete_raises=lambda _c, _m: TimedOut("delete timed out"))
    queue1 = ChannelTaskQueue(post_max_age_seconds=86400.0)
    ctx1 = make_context(sample_db, bot=bot1)
    ctx1.application.bot = bot1
    ctx1.application.bot_data[CHANNEL_QUEUE_KEY] = queue1

    orig_upd, orig_msg = channel_update(text=CN_TEXT, message_id=8301)
    assert asyncio.run(_handle_channel_post(orig_upd, ctx1)).kind == "delivered"
    assert len(orig_msg.replies) == 2

    edit_upd, _ = channel_update(
        text=f"{CN_TEXT}缩短",
        message_id=8301,
        update_id=8302,
        edit_date=datetime.now(timezone.utc),
    )
    edit_outcome = asyncio.run(_handle_channel_post(edit_upd, ctx1))
    assert edit_outcome.kind == "uncertain_delivery"
    assert edit_outcome.reason == "stale_chunks_retained"
    assert queue1.has_delivery_unknown(-2001, 8301) is True
    assert queue1.get_delivery_unknown(-2001, 8301).reason == "TimedOut"

    # Also verify queued edit maps stale-chunk delete timeout to delivery_unknown (not completed).
    bot_q = FakeBot(delete_raises=lambda _c, _m: TimedOut("delete timed out"))
    queue_q = ChannelTaskQueue(base_backoff_seconds=0.0, post_max_age_seconds=86400.0)
    ctx_q = make_context(sample_db, bot=bot_q)
    ctx_q.application.bot = bot_q
    ctx_q.application.bot_data[CHANNEL_QUEUE_KEY] = queue_q
    ctx_q.application.bot_data[CHANNEL_REPLY_INDEX_KEY].remember_many(
        -2001, 8305, (9305, 9306), complete=True, expected_chunks=2
    )
    enable_mock_llm(monkeypatch, calls, lambda _t, _l: "short queued edit")
    queue_q.enqueue(
        chat_id=-2001,
        message_id=8305,
        chat_type="supergroup",
        plain=CN_TEXT,
        html=None,
        is_edit=True,
        update_id=8306,
        message_date_ts=datetime.now(timezone.utc).timestamp(),
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )
    asyncio.run(
        queue_q.process_once(lambda t: execute_queued_channel_task(ctx_q.application, t))
    )
    assert queue_q.stats().completed == 0
    assert queue_q.has_delivery_unknown(-2001, 8305) is True

    # 2. Explicit RetryAfter (429) on extra-chunk delete is NOT uncertain (request not executed).
    enable_mock_llm(monkeypatch, calls, lambda _t, _l: next(responses))
    bot2 = FakeBot(delete_raises=lambda _c, _m: RetryAfter(0.0))
    queue2 = ChannelTaskQueue(post_max_age_seconds=86400.0)
    ctx2 = make_context(sample_db, bot=bot2)
    ctx2.application.bot_data[CHANNEL_QUEUE_KEY] = queue2
    orig_upd2, _ = channel_update(text=CN_TEXT, message_id=8302)
    assert asyncio.run(_handle_channel_post(orig_upd2, ctx2)).kind == "delivered"
    edit_upd2, _ = channel_update(
        text=f"{CN_TEXT}缩短2",
        message_id=8302,
        update_id=8303,
        edit_date=datetime.now(timezone.utc),
    )
    edit_outcome2 = asyncio.run(_handle_channel_post(edit_upd2, ctx2))
    assert edit_outcome2.kind == "delivered"
    assert edit_outcome2.reason == "stale_chunks_retained"
    assert queue2.has_delivery_unknown(-2001, 8302) is False


def test_channel_samples_record_delivered_post_only_when_enabled(
    monkeypatch, sample_db, tmp_path
):
    samples = tmp_path / "channel_samples.jsonl"
    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "translated")
    post_date = datetime.now(timezone.utc) - timedelta(seconds=2)

    update, _message = channel_update(text=CN_TEXT, message_id=4091, date=post_date)
    asyncio.run(channel_post_handler(update, make_context(sample_db)))
    assert not samples.exists()

    def response(locked_text, _locks):
        return html_with_segments(locked_text, "", "translated", " & x")

    enable_mock_llm(monkeypatch, calls, response)
    context = make_context(
        sample_db,
        config=BotConfig(
            rate_limit_per_minute=10,
            owner_user_id=11,
            channel_samples_path=str(samples),
        ),
    )
    update, message = channel_update(
        text=CN_TEXT,
        text_html=f"<b>{CN_TEXT}</b> &amp; x",
        message_id=4092,
        date=post_date,
    )
    asyncio.run(channel_post_handler(update, context))

    assert message.replies == [("<b>translated</b> &amp; x", "HTML", 4092)]
    [line] = samples.read_text(encoding="utf-8").splitlines()
    record = json.loads(line)
    assert record["schema"] == "channel-sample-v1"
    assert record["origin"] == "production"
    assert record["id"] == f"{redact_id(-2001)}:4092"
    assert record["edit"] is False
    assert record["post_date"] == post_date.isoformat()
    assert record["latency_ms"] >= 0
    assert record["direction"] == "to_en"
    assert record["mode"] == "HTML"
    assert record["source"] == f"{CN_TEXT} & x"
    assert record["translation"] == "translated & x"
    assert record["core_version"] and record["bot_version"]
    assert samples.stat().st_mode & 0o777 == 0o600


def test_skip_reason_is_still_in_status_after_restart(sample_db, tmp_path):
    path = tmp_path / "channel_replies.json"

    def started():
        context = make_context(sample_db)
        context.application.bot_data[CHANNEL_REPLY_INDEX_KEY] = ChannelReplyIndex(
            storage_path=path
        )
        return context

    async def run() -> str:
        context = started()
        update, _message = channel_update(text="！！！", date=datetime.now(timezone.utc))
        await channel_post_handler(update, context)
        await context.application.bot_data[CHANNEL_REPLY_INDEX_KEY].aflush()
        command, message = command_update()
        await status_command(command, started())
        return "".join(reply[0] for reply in message.replies)

    status = asyncio.run(run())

    assert "按规则不翻 1（中文或英文字数太少 1）" in status
    assert "最近一次收到频道更新：" in status
    assert "最近一次收到频道更新：还没有记录" not in status


def test_missed_post_record_holds_no_text_or_ids(sample_db, tmp_path):
    path = tmp_path / "channel_replies.json"
    context = make_context(sample_db)
    index = ChannelReplyIndex(storage_path=path)
    context.application.bot_data[CHANNEL_REPLY_INDEX_KEY] = index
    update, _message = channel_update(
        text="好 https://example.com/post",
        message_id=987654,
        date=datetime.now(timezone.utc).replace(microsecond=0),
    )

    async def run() -> None:
        await channel_post_handler(update, context)
        await index.aflush()

    asyncio.run(run())

    [row] = json.loads(path.read_text(encoding="utf-8"))["missed_posts"]
    assert set(row) == {"at", "outcome", "reason", "length", "edit", "media"}
    stored = json.dumps(row, ensure_ascii=False)
    for private in ("好", "example.com", "987654", "-2001"):
        assert private not in stored


def test_post_rate_limited_by_core_waits_retry_after_and_is_delivered_once(sample_db):
    import time
    from wuwaterm_telegram.channel import _handle_channel_post, execute_queued_channel_task
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue

    clock = [time.time()]
    retry_afters = ["30", "90"]

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json={"llm_configured": True})
        if request.url.path == "/v1/capabilities":
            return httpx.Response(200, json={"capabilities": []})
        if request.url.path == "/v1/terms":
            return httpx.Response(200, json={"matches": []})
        if retry_afters:
            return httpx.Response(
                429,
                headers={"Retry-After": retry_afters.pop(0)},
                json={"error": {"code": "rate_limited"}},
            )
        return httpx.Response(
            200, json={"kind": "llm", "text": "Translated.", "direction": "en"}
        )

    async def run():
        queue = ChannelTaskQueue(clock=lambda: clock[0])
        context, backend = _make_http_channel_context(
            sample_db,
            httpx.MockTransport(handler),
            clock=lambda: clock[0],
            queue=queue,
        )

        async def replay(task):
            return await execute_queued_channel_task(context.application, task)

        update, message = channel_update(
            text="今天的版本更新带来了很多新内容，欢迎大家体验。",
            message_id=6201,
            date=datetime.now(timezone.utc),
        )
        try:
            await _handle_channel_post(update, context)
            assert queue.get(-2001, 6201) is not None

            clock[0] += 29
            assert not await queue.process_once(replay)
            clock[0] += 2
            assert await queue.process_once(replay)  # limited again, for 90s
            clock[0] += 89
            assert not await queue.process_once(replay)
            clock[0] += 2
            assert await queue.process_once(replay)

            await _handle_channel_post(update, context)
            assert context.bot.sent_messages == [(-2001, "Translated.")]
            assert message.replies == []
        finally:
            await backend.aclose()

    asyncio.run(run())


@pytest.mark.parametrize("failure", ["eof", "early-done", "empty", "duplicate", "cut"])
def test_document_retry_replays_only_the_checked_prefix(sample_db, failure):
    from wuwaterm_telegram.channel import _handle_channel_post, execute_queued_channel_task
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue

    source = "风" * 1200 + "\n\n" + "雨" * 1200
    requests = []

    def frame(event, **data):
        return f"event: {event}\ndata: {json.dumps(data)}\n\n"

    def handler(request):
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json={"llm_configured": True})
        if request.url.path == "/v1/capabilities":
            return httpx.Response(200, json={"capabilities": ["document-translation-v1"]})
        assert request.url.path == "/v1/documents/translations"
        body = json.loads(request.content)
        requests.append(body)
        assert body["source"] == source and body["max_model_calls"] == 3
        assert body["structures"] == [{"at": 0, "hint": ""}, {"at": len(source), "hint": ""}]
        assert "example.org" not in request.content.decode()
        stream = ": keepalive\n\n" + frame("start", direction="en", units=2, remaining=2 - len(body["done"]))
        first = dict(start=0, end=1202, core_start=0, core_end=1200)
        last = dict(start=1202, end=len(source), core_start=1202, core_end=len(source))
        if len(requests) == 1:
            assert body["done"] == []
            stream += frame("unit", **first)
            stream += frame("segment", **first, text="Wind.", kind="llm", dictionary_miss=False,
                            parts=[dict(index=0, lo=0, hi=0, text=""),
                                   dict(index=1, lo=0, hi=1200, text="Wind.")])
            if failure == "eof":
                stream += frame("draft", start=1202, text="discard me")
            else:
                if failure != "early-done":
                    span = first if failure == "duplicate" else last
                    if failure == "cut":
                        span = dict(span, core_start=1203)
                    stream += frame("unit", **span)
                    stream += frame("segment", **span, text="  " if failure == "empty" else "wrong",
                                    kind="llm", dictionary_miss=False)
                stream += frame("complete", status="done", usage=dict(model_calls=1))
        else:
            assert body["done"] == [dict(start=0, end=1202, origin="machine", target="Wind.", refs=[])]
            stream += frame("unit", **last)
            stream += frame("segment", **last, text="Rain.", kind="llm", dictionary_miss=False,
                            parts=[dict(index=1, lo=1202, hi=len(source), text="Rain."),
                                   dict(index=2, lo=0, hi=0, text="")])
            stream += frame("complete", status="done", usage=dict(model_calls=1))
        return httpx.Response(200, text=stream)

    async def run():
        queue = ChannelTaskQueue(base_backoff_seconds=0)
        ctx, backend = _make_http_channel_context(sample_db, httpx.MockTransport(handler), queue=queue)
        update, message = channel_update(
            text=source, text_html=f'<a href="https://example.org/">{source}</a>',
            date=datetime.now(timezone.utc), update_id=1,
        )
        try:
            failed = await _handle_channel_post(update, ctx)
            assert failed.kind == "retryable_failure"
            assert failed.reason == ("request" if failure == "eof" else "translation_incomplete")
            assert not message.replies and not ctx.bot.sent_messages
            runtime = ctx.application.bot_data[CHANNEL_RUNTIME_KEY]
            # Only a received usage frame releases the unused reservation.
            from wuwaterm_telegram.bot import _missed_post_lines
            index = ctx.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
            if failure != "eof":
                assert "1 条未收到完整译文" in _missed_post_lines(index)
            left = 19 if failure == "early-done" else 17
            assert runtime.budget_remaining() == left
            assert await queue.process_once(lambda task: execute_queued_channel_task(ctx.application, task))
            await _handle_channel_post(update, ctx)
            assert len(requests) == 2 and runtime.budget_remaining() == left - 1
            assert not index.missed_posts()
            assert ctx.bot.sent_messages == [(-2001, '<a href="https://example.org/">Wind.\n\nRain.</a>')]
            assert not message.replies
        finally:
            await backend.aclose()

    asyncio.run(run())


def test_document_time_limit_before_first_segment_is_retried_and_delivered_once(sample_db):
    from wuwaterm_telegram.channel import _handle_channel_post, execute_queued_channel_task
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue

    source = "风" * 2400
    span = dict(start=0, end=2400, core_start=0, core_end=2400)
    requests = []

    def frame(event, **data):
        return f"event: {event}\ndata: {json.dumps(data)}\n\n"

    def handler(request):
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json={"llm_configured": True})
        if request.url.path == "/v1/capabilities":
            return httpx.Response(200, json={"capabilities": ["document-translation-v1"]})
        assert request.url.path == "/v1/documents/translations"
        requests.append(request)
        stream = frame("start", direction="en", units=1) + frame("unit", **span)
        if len(requests) == 1:
            stream += frame("complete", status="partial", reason="time_limit", usage=dict(model_calls=1))
        else:
            stream += frame("segment", **span, text="Wind.", kind="llm", dictionary_miss=False)
            stream += frame("complete", status="done", usage=dict(model_calls=1))
        return httpx.Response(200, text=stream)

    async def run():
        queue = ChannelTaskQueue(base_backoff_seconds=0)
        ctx, backend = _make_http_channel_context(sample_db, httpx.MockTransport(handler), queue=queue)
        update, message = channel_update(text=source, date=datetime.now(timezone.utc), update_id=1)
        try:
            first = await _handle_channel_post(update, ctx)
            assert (first.kind, first.reason) == ("retryable_failure", "timeout")
            assert not message.replies and not ctx.bot.sent_messages
            assert await queue.process_once(lambda task: execute_queued_channel_task(ctx.application, task))
            await _handle_channel_post(update, ctx)
            assert len(requests) == 2
            # Each attempt is charged the calls Core reported, not the whole reservation.
            assert ctx.application.bot_data[CHANNEL_RUNTIME_KEY].budget_remaining() == 18
            assert ctx.bot.sent_messages == [(-2001, "Wind.")]
            assert not message.replies
        finally:
            await backend.aclose()

    asyncio.run(run())


def test_unsupported_document_waits_until_edit_removes_translatable_text(sample_db):
    from wuwaterm_telegram.bot import _missed_post_lines
    from wuwaterm_telegram.channel import _handle_channel_post
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue

    def handler(request):
        assert request.method == "GET"
        return httpx.Response(200, json={"capabilities": [], "llm_configured": True})

    async def run():
        queue = ChannelTaskQueue()
        ctx, backend = _make_http_channel_context(sample_db, httpx.MockTransport(handler), queue=queue)
        now = datetime.now(timezone.utc)
        try:
            post, original = channel_update(text="风" * 2100, date=now, update_id=1)
            await _handle_channel_post(post, ctx)
            assert queue.stats().pending == 1
            assert "Core 不支持文档翻译" in _missed_post_lines(ctx.application.bot_data[CHANNEL_REPLY_INDEX_KEY])
            edit, changed = channel_update(text="！！！", date=now, edit_date=now, update_id=2)
            await _handle_channel_post(edit, ctx)
            assert queue.stats().pending == 0
            assert not original.replies and not changed.replies
        finally:
            await backend.aclose()

    asyncio.run(run())


def test_yielded_edit_replaces_rate_limited_update(monkeypatch, sample_db):
    from wuwaterm_telegram.channel import _handle_channel_post, execute_queued_channel_task
    from wuwaterm_telegram.channel_queue import ChannelTaskQueue
    from wuwaterm_telegram.channel_runtime import ChannelRuntime
    from wuwaterm_telegram.runtime_keys import CHANNEL_QUEUE_KEY

    calls = []

    def translate(text, _locks):
        if len(calls) == 1:
            return "Original translation."
        if len(calls) == 2:
            raise LLMTranslationError("busy", reason="rate_limited")
        assert text == CN_TEXT + "最新正文"
        return "Latest translation."

    enable_mock_llm(monkeypatch, calls, translate)
    ctx = make_context(sample_db)
    ctx.application.bot = ctx.bot
    data = ctx.application.bot_data
    clock = [0.0]
    data[CHANNEL_RUNTIME_KEY] = ChannelRuntime(
        max_active=1, max_pending=1, llm_calls_per_minute=4, clock=lambda: clock[0]
    )
    queue = data[CHANNEL_QUEUE_KEY] = ChannelTaskQueue(base_backoff_seconds=0)
    now = datetime.now(timezone.utc)

    async def replay(task):
        return await execute_queued_channel_task(ctx.application, task)

    async def run():
        original, message = channel_update(text=CN_TEXT, date=now, update_id=1)
        assert (await _handle_channel_post(original, ctx)).kind == "delivered"
        for version, suffix, reason in [(2, "更新", "rate_limited"), (3, "最新正文", "edit_yield")]:
            edit, _ = channel_update(text=CN_TEXT + suffix, date=now, edit_date=now, update_id=version)
            assert (await _handle_channel_post(edit, ctx)).reason == reason
            pending = queue.get(-2001, 4001)
            assert pending is not None and pending.update_id == version
            assert pending.plain == CN_TEXT + suffix

        assert await queue.process_once(replay)
        assert queue.stats().pending == 1 and not ctx.bot.edits
        rows = data[CHANNEL_REPLY_INDEX_KEY].missed_posts()
        assert [row["reason"] for row in rows] == ["edit_yield"]
        clock[0] += 61
        assert await queue.process_once(replay)
        assert ctx.bot.edits == [("Latest translation.", None, -2001, 5001)]
        assert len(message.replies) == 1 and not ctx.bot.sent_messages
        assert not data[CHANNEL_REPLY_INDEX_KEY].missed_posts()

    asyncio.run(run())


def test_plain_document_fallback_keeps_visible_url_and_ampersand(sample_db):
    from core_fakes import document_stream

    source = "详情见https://example.org，欢迎大家参加 A&B"
    target = "See https://example.org, join us for A&B"

    def handler(request):
        if request.url.path == "/v1/meta":
            return httpx.Response(200, json={"llm_configured": True})
        if request.url.path == "/v1/capabilities":
            return httpx.Response(200, json={"capabilities": ["document-translation-v1"]})
        if request.url.path == "/v1/terms":
            return httpx.Response(200, json={"matches": []})
        assert request.url.path == "/v1/documents/translations"
        body = json.loads(request.content)
        assert body["source"] == source and body["fallback_to_plain"]
        return httpx.Response(200, text=document_stream(body, lambda _: target, plain_fallback=True))

    async def run():
        ctx, backend = _make_http_channel_context(sample_db, httpx.MockTransport(handler))
        update, message = channel_update(text=source, text_html="<b>" + source.replace("&", "&amp;") + "</b>")
        try:
            await channel_post_handler(update, ctx)
            assert message.replies == [(target, None, 4001)]
        finally:
            await backend.aclose()

    asyncio.run(run())
