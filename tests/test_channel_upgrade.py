"""Targeted tests for channel P0 upgrades: rich HTML, context, checks, queue, flood delete."""

from __future__ import annotations
from core_fakes import ChannelCore

import asyncio
from datetime import datetime, timezone
import logging
import os
from pathlib import Path
import stat
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from telegram.error import BadRequest, RetryAfter

from wuwaterm.application import (
    LLMTranslationError,
    SentenceTranslator,
)
from wuwaterm_telegram.bot import (
    ADMIN_CACHE_KEY,
    CHANNEL_QUEUE_KEY,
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
)
from wuwaterm_telegram.channel import (
    channel_post_handler,
    execute_queued_channel_task,
    resend_unknown_channel_post,
)
from wuwaterm_telegram.channel_checks import check_channel_translation
from wuwaterm_telegram.channel_queue import (
    ChannelTaskQueue,
    ChannelTaskState,
    TaskExecutionOutcome,
)
from wuwaterm_telegram.settings import ChatSettings
from wuwaterm_telegram.telegram_html import (
    split_telegram_html,
    strip_telegram_html,
    validate_telegram_html,
)
from wuwaterm_telegram.telegram_text import telegram_text_units


# ---------------------------------------------------------------------------
# 1. PTB 22.8 / Bot API 10.0 rich HTML validation & balanced HTML splitting
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "snippet",
    [
        '<tg-time unix="1700000000" format="r">tomorrow</tg-time>',
        '<tg-time unix="1700000000" format="w">Mon</tg-time>',
        '<tg-time unix="1700000000" format="d">1/1</tg-time>',
        '<tg-time unix="1700000000" format="D">Jan 1</tg-time>',
        '<tg-time unix="1700000000" format="t">12:00</tg-time>',
        '<tg-time unix="1700000000" format="T">12:00:00</tg-time>',
        '<tg-time unix="1700000000" format="wDT">Monday</tg-time>',
        '<tg-time unix="1700000000" format="dt">12:00</tg-time>',
        '<tg-time unix="1700000000" format="wT">Mon 12:00:00</tg-time>',
        '<tg-time unix="1700000000" format="">12:00</tg-time>',
        '<tg-time unix="1700000000">12:00</tg-time>',
        '<pre><code class="python">print(1)</code></pre>',
        '<pre><code class="language-python">print(1)</code></pre>',
        '<pre><code class="c++">int x = 1;</code></pre>',
        '<blockquote expandable><b>今汐</b> <tg-emoji emoji-id="5368324170671202286">✨</tg-emoji></blockquote>',
    ],
)
def test_ptb_228_rich_html_tags_validate(snippet):
    assert validate_telegram_html(snippet)


@pytest.mark.parametrize(
    "snippet",
    [
        "<tg-time>missing unix</tg-time>",
        '<tg-time unix="not-a-number">x</tg-time>',
        '<tg-time unix="1700000000" format="invalid!">x</tg-time>',
        '<tg-time unix="1700000000" format="dd">x</tg-time>',
        '<tg-time unix="1700000000" format="dD">x</tg-time>',
        '<tg-time unix="1700000000" format="tt">x</tg-time>',
        '<tg-time unix="1700000000" format="tT">x</tg-time>',
        '<tg-time unix="1700000000" format="ww">x</tg-time>',
        '<tg-time unix="1700000000" format="rw">x</tg-time>',
        '<tg-time unix="1700000000" format="wr">x</tg-time>',
        '<tg-time unix="1700000000" format="Tw">x</tg-time>',
        '<tg-time unix="1700000000" format="td">x</tg-time>',
        '<tg-time unix="1700000000" format="dw">x</tg-time>',
        '<tg-time unix="1700000000" onclick="evil">x</tg-time>',
        '<code class="python">bare class outside pre</code>',
        '<pre><code class="">empty lang</code></pre>',
        '<pre><code class="bad lang!">x</code></pre>',
    ],
)
def test_ptb_228_invalid_rich_html_rejected(snippet):
    assert not validate_telegram_html(snippet)


def test_ptb_228_pre_code_class_and_date_time_round_trip():
    from telegram import Chat, Message, MessageEntity

    from wuwaterm_telegram.telegram_html import (
        normalize_telegram_html,
        protect_telegram_html,
    )

    chat = Chat(id=-2001, type="supergroup")
    code_msg = Message(
        message_id=1,
        date=datetime.now(timezone.utc),
        chat=chat,
        text="print(1)",
        entities=(
            MessageEntity(
                type=MessageEntity.PRE, offset=0, length=8, language="python"
            ),
        ),
    )
    assert code_msg.text_html == '<pre><code class="python">print(1)</code></pre>'
    normalized = normalize_telegram_html(code_msg.text_html)
    assert normalized == '<pre><code class="language-python">print(1)</code></pre>'
    protected = protect_telegram_html(code_msg.text_html)
    assert protected is not None
    restored = protected.render()
    assert restored == '<pre><code class="language-python">print(1)</code></pre>'
    assert validate_telegram_html(restored)

    dt_msg = Message(
        message_id=2,
        date=datetime.now(timezone.utc),
        chat=chat,
        text="Monday",
        entities=(
            MessageEntity(
                type=MessageEntity.DATE_TIME,
                offset=0,
                length=6,
                unix_time=1700000000,
                date_time_format="wDT",
            ),
        ),
    )
    assert dt_msg.text_html is not None
    assert validate_telegram_html(dt_msg.text_html)


def test_split_telegram_html_preserves_paragraphs_and_balances_tags():
    p1 = '<b>第一段标题</b>\n<a href="https://example.com">详情链接</a> ' + ("甲" * 60)
    p2 = (
        '<blockquote expandable>第二段引用 '
        '<tg-emoji emoji-id="5368324170671202286">✨</tg-emoji> '
        '<tg-time unix="1700000000" format="r">明天</tg-time> '
        + ("乙" * 60)
        + "</blockquote>"
    )
    html = f"{p1}\n\n{p2}"
    chunks = split_telegram_html(html, limit=95, unit_counter=telegram_text_units)
    assert chunks is not None
    assert len(chunks) >= 2
    for chunk in chunks:
        assert validate_telegram_html(chunk)
        assert telegram_text_units(strip_telegram_html(chunk)) <= 95
    assert "".join(strip_telegram_html(c) for c in chunks) == strip_telegram_html(html)
    assert any('emoji-id="5368324170671202286"' in c for c in chunks)
    assert any('unix="1700000000"' in c for c in chunks)
    assert any('<a href="https://example.com">' in c for c in chunks)


def test_split_telegram_html_balances_single_long_bold_block():
    html = "<b>" + ("Hello world! " * 20) + "</b>"
    chunks = split_telegram_html(html, limit=60, unit_counter=telegram_text_units)
    assert chunks is not None
    assert len(chunks) >= 3
    for chunk in chunks:
        assert chunk.startswith("<b>") and chunk.endswith("</b>")
        assert validate_telegram_html(chunk)
        assert telegram_text_units(strip_telegram_html(chunk)) <= 60
    assert "".join(strip_telegram_html(c) for c in chunks) == strip_telegram_html(html)


# ---------------------------------------------------------------------------
# 2. Zero-cost deterministic output checks
# ---------------------------------------------------------------------------


def test_output_checks_detect_ok_warning_and_critical_blocks():
    ok = check_channel_translation(
        "攻击力提升 20%\n\n冷却时间 5 秒",
        "ATK increases by 20%.\n\nCooldown is 5s.",
        to_chinese=False,
    )
    assert ok.passed is True
    assert ok.severity == "ok"
    assert ok.action == "deliver"

    truncated = check_channel_translation("今汐登场" * 30, "Jinhsi.", to_chinese=False)
    assert truncated.passed is True
    assert truncated.severity == "warning"
    assert truncated.action == "deliver_with_warning"
    assert truncated.rule_counts == {"severe_truncation": 1}

    empty_block = check_channel_translation("今汐登场", "   ", to_chinese=False)
    assert empty_block.passed is False
    assert empty_block.severity == "critical"
    assert empty_block.action == "block"
    assert "empty_target" in empty_block.rule_counts

    leaked_block = check_channel_translation(
        "今汐说声骸很强",
        "__WUWA_TERM_0123456789abcdef_0001__ says Echo is strong.",
        to_chinese=False,
    )
    assert leaked_block.passed is False
    assert leaked_block.severity == "critical"
    assert leaked_block.action == "block"
    assert "leaked_internal_placeholder" in leaked_block.rule_counts


# ---------------------------------------------------------------------------
# 3. Channel long-post context, rich HTML delivery, output check & queue
# ---------------------------------------------------------------------------


class _FakeMessage:
    def __init__(self, message_id: int, text: str, text_html: str | None = None):
        self.message_id = message_id
        self.text = text
        self.caption = None
        self.text_html = text_html if text_html is not None else text
        self.caption_html = None
        self.date = datetime.now(timezone.utc)
        self.edit_date = None
        self.replies: list[tuple[str, str | None, int | None]] = []

    async def reply_text(self, text: str, **kwargs):
        self.replies.append(
            (text, kwargs.get("parse_mode"), kwargs.get("reply_to_message_id"))
        )
        return SimpleNamespace(message_id=self.message_id + 1000 + len(self.replies))


class _FakeBot:
    def __init__(self, *, delete_retry_once: bool = False):
        self.sent: list[tuple[int, str, str | None, int | None]] = []
        self.edits: list[tuple[str, str | None, int, int]] = []
        self.deleted: list[tuple[int, int]] = []
        self._delete_retry_once = delete_retry_once
        self._delete_calls = 0

    async def send_message(self, chat_id: int, text: str, **kwargs):
        self.sent.append(
            (chat_id, text, kwargs.get("parse_mode"), kwargs.get("reply_to_message_id"))
        )
        return SimpleNamespace(message_id=9000 + len(self.sent))

    async def edit_message_text(self, text: str, chat_id: int, message_id: int, **kwargs):
        self.edits.append((text, kwargs.get("parse_mode"), chat_id, message_id))
        return SimpleNamespace(message_id=message_id)

    async def delete_message(self, chat_id: int, message_id: int):
        self._delete_calls += 1
        if self._delete_retry_once and self._delete_calls == 1:
            raise RetryAfter(0.0)
        self.deleted.append((chat_id, message_id))
        return True


def _make_context(sample_db, *, config=None, bot=None, queue=None):
    config = config or BotConfig(owner_user_id=11, channel_llm_calls_per_minute=20)
    settings = ChatSettings(sample_db.parent / "chat_settings.json")
    settings.allow(-2001)
    bot_data = {
        CORE_BACKEND_KEY: ChannelCore(sample_db),
        CONFIG_KEY: config,
        RATE_LIMITER_KEY: PerChatRateLimiter(limit=10),
        REJECT_LIMITER_KEY: PerChatRateLimiter(limit=10),
        ADMIN_CACHE_KEY: AdminStatusCache(),
        CHANNEL_REPLY_INDEX_KEY: ChannelReplyIndex(ttl_seconds=3600.0),
        CHAT_SETTINGS_KEY: settings,
    }
    if queue is not None:
        bot_data[CHANNEL_QUEUE_KEY] = queue
    return SimpleNamespace(
        args=[],
        bot=bot or _FakeBot(),
        application=SimpleNamespace(bot_data=bot_data),
    )


PARTIAL_DELIVERY_OUTPUT = ("A" * 3000) + "\n\n" + ("B" * 3000)


def _install_partial_delivery_translator(monkeypatch):
    """Two-chunk output shared by the partial-delivery scenarios.

    Each test keeps its own queue, bot and restart setup; only the identical
    translator (which still runs ``before_llm_call()``) is shared here.
    """
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def fake_translate_async(
        self,
        text,
        *,
        to_chinese=False,
        before_llm_call=None,
        propagate_errors=False,
        context=None,
        execution_budget=None,
    ):
        if before_llm_call is not None:
            before_llm_call()
        return PARTIAL_DELIVERY_OUTPUT

    monkeypatch.setattr(SentenceTranslator, "translate_async", fake_translate_async)


def test_long_html_output_preserves_balanced_html_across_multiple_chunks(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    part1 = "First translated section. " * 100
    part2 = "Second translated section. " * 100

    async def fake_translate_protected_async(
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None, context=None
    ):
        if before_llm_call is not None:
            before_llm_call()
        # Preserve structures verbatim, replace visible text with >4096 UTF-16 output.
        new_segments = list(protected.visible_segments)
        assert len(new_segments) >= 5
        new_segments[1] = part1
        new_segments[3] = part2
        return type(protected)(tuple(new_segments), protected.structures)

    monkeypatch.setattr(
        SentenceTranslator, "translate_protected_async", fake_translate_protected_async
    )
    msg = _FakeMessage(
        5002,
        text="第一段\n\n第二段",
        text_html="<b>第一段</b>\n\n<i>第二段</i>",
    )
    update = SimpleNamespace(
        update_id=5002,
        effective_message=msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    context = _make_context(sample_db)
    asyncio.run(channel_post_handler(update, context))

    assert len(msg.replies) >= 2
    assert all(mode == "HTML" for _text, mode, _reply in msg.replies)
    for text, _mode, _reply in msg.replies:
        assert validate_telegram_html(text)
        assert telegram_text_units(strip_telegram_html(text)) <= TELEGRAM_TEXT_MESSAGE_LIMIT
    assert any("<b>" in text for text, _, _ in msg.replies)
    assert any("<i>" in text for text, _, _ in msg.replies)


def test_channel_blocks_leaked_placeholder_and_enqueues_for_recovery(
    monkeypatch, sample_db, caplog
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def fake_translate_async(
        self, text, *, before_llm_call=None, **kwargs
    ):
        if before_llm_call is not None:
            before_llm_call()
        # Simulate a leaked internal token inside visible output.
        return "__WUWA_TERM_0123456789abcdef_0001__ leaked."

    monkeypatch.setattr(
        SentenceTranslator, "translate_async", fake_translate_async
    )
    queue = ChannelTaskQueue(base_backoff_seconds=1.0)
    msg = _FakeMessage(5003, "机密频道原帖内容今汐")
    update = SimpleNamespace(
        update_id=5003,
        effective_message=msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    context = _make_context(sample_db, queue=queue)

    with caplog.at_level(logging.INFO, logger="wuwaterm_telegram"):
        asyncio.run(channel_post_handler(update, context))

    assert msg.replies == []
    assert queue.stats().pending == 1
    runtime = context.application.bot_data[CHANNEL_RUNTIME_KEY]
    assert runtime.snapshot().outcomes["output_check:critical"] == 1
    assert "机密频道原帖内容今汐" not in caplog.text


def test_delete_reply_chunks_uses_flood_retry(monkeypatch, sample_db):
    from wuwaterm_telegram.channel import _delete_reply_chunks

    bot = _FakeBot(delete_retry_once=True)
    context = _make_context(sample_db, bot=bot)
    msg = _FakeMessage(5010, "今汐")

    failed = asyncio.run(
        _delete_reply_chunks(
            context,
            message=msg,
            chat_id=-2001,
            reply_message_ids=(6001,),
        )
    )
    assert failed == ()
    assert bot._delete_calls == 2
    assert bot.deleted == [(-2001, 6001)]


# ---------------------------------------------------------------------------
# 4. Bounded recoverable ChannelTaskQueue + privacy persistence + /status
# ---------------------------------------------------------------------------


def _queue_disk_bytes(db_path: Path) -> bytes:
    for suffix in ("-journal", "-wal", "-shm"):
        assert not Path(f"{db_path}{suffix}").exists()
    return db_path.read_bytes()


def test_channel_queue_state_machine_backoff_supersede_and_disk_privacy(
    tmp_path, caplog
):
    now = [1000.0]
    storage = tmp_path / "channel_queue.db"
    queue = ChannelTaskQueue(
        max_size=2,
        ttl_seconds=300.0,
        max_attempts=3,
        base_backoff_seconds=5.0,
        max_backoff_seconds=30.0,
        storage_path=storage,
        clock=lambda: now[0],
    )
    secret_v1 = "PRIVATE_CHANNEL_BODY_V1"
    secret_v2 = "PRIVATE_CHANNEL_BODY_V2"

    with caplog.at_level(logging.INFO, logger="wuwaterm_telegram.channel_queue"):
        t1 = queue.enqueue(
            chat_id=-2001,
            message_id=7001,
            chat_type="supergroup",
            plain=secret_v1,
            html=f"<b>{secret_v1}</b>",
            is_edit=False,
            update_id=1,
            message_date_ts=now[0],
            length_limit=4096,
            reason="llm_budget",
        )
        assert t1 is not None
        assert t1.state == ChannelTaskState.PENDING

        # Disk persistence enforces 0600 permissions.
        if os.name == "posix":
            assert stat.S_IMODE(storage.stat().st_mode) == 0o600

        # Newer edit supersedes pending task for the same post key.
        t1_edit = queue.enqueue(
            chat_id=-2001,
            message_id=7001,
            chat_type="supergroup",
            plain=secret_v2,
            html=f"<b>{secret_v2}</b>",
            is_edit=True,
            update_id=2,
            message_date_ts=now[0],
            length_limit=4096,
            reason="queue_full",
        )
        assert t1_edit is t1
        assert t1.plain == secret_v2
        assert queue.stats().superseded == 1
        assert queue.stats().pending == 1

        # Second post fills queue to max_size=2; third drops with overflow.
        t2 = queue.enqueue(
            chat_id=-2001,
            message_id=7002,
            chat_type="supergroup",
            plain="second",
            html=None,
            is_edit=False,
            update_id=3,
            message_date_ts=now[0],
            length_limit=4096,
            reason="timeout",
        )
        assert t2 is not None
        t3 = queue.enqueue(
            chat_id=-2001,
            message_id=7003,
            chat_type="supergroup",
            plain="overflow",
            html=None,
            is_edit=False,
            update_id=4,
            message_date_ts=now[0],
            length_limit=4096,
            reason="timeout",
        )
        assert t3 is None
        assert queue.stats().dropped_overflow == 1

        # Reloading from disk recovers persisted tasks.
        reloaded = ChannelTaskQueue(
            max_size=2,
            ttl_seconds=300.0,
            max_attempts=3,
            base_backoff_seconds=5.0,
            max_backoff_seconds=30.0,
            storage_path=storage,
            clock=lambda: now[0],
        )
        assert reloaded.stats().pending == 2

        # Before backoff elapses, nothing is due.
        assert reloaded.lease_due() is None

        # Advance past first backoff (5s) -> retryable failure triggers exponential backoff.
        now[0] += 6.0
        async def fail_then_succeed(task):
            if task.attempts == 1:
                return TaskExecutionOutcome("retry", "timeout")
            return TaskExecutionOutcome("completed", "delivered")

        assert asyncio.run(reloaded.process_once(fail_then_succeed)) is True
        task_after_first = reloaded.get(-2001, 7001)
        assert task_after_first is not None
        assert task_after_first.state == ChannelTaskState.PENDING
        assert task_after_first.attempts == 1
        # Advance past backoff: 7002 (earlier next_attempt_at=1005) runs first,
        # then 7001 (next_attempt_at=1011) runs its 2nd attempt -> completes and wipes text.
        now[0] += 10.0
        assert asyncio.run(reloaded.process_once(fail_then_succeed)) is True
        assert asyncio.run(reloaded.process_once(fail_then_succeed)) is True
        assert reloaded.get(-2001, 7001) is None
        assert reloaded.stats().completed == 1
        persisted_bytes = _queue_disk_bytes(storage)
        assert secret_v1.encode("utf-8") not in persisted_bytes
        assert secret_v2.encode("utf-8") not in persisted_bytes

        # Advance past TTL -> remaining task expires and wipes text from disk.
        now[0] += 400.0
        assert reloaded.prune_expired() == 1
        assert reloaded.stats().expired == 1
        assert b"second" not in _queue_disk_bytes(storage)

    # Never log post body text.
    assert secret_v1 not in caplog.text
    assert secret_v2 not in caplog.text


def test_channel_queue_recovers_post_after_transient_llm_failure_and_reports_status(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    attempts = [0]

    async def flaky_translate(
        self, text, *, before_llm_call=None, **kwargs
    ):
        if before_llm_call is not None:
            before_llm_call()
        attempts[0] += 1
        if attempts[0] == 1:
            raise LLMTranslationError("unavailable", reason="timeout")
        return "Recovered translation."

    monkeypatch.setattr(
        SentenceTranslator, "translate_async", flaky_translate
    )
    now = [2000.0]
    queue = ChannelTaskQueue(base_backoff_seconds=2.0, clock=lambda: now[0])
    bot = _FakeBot()
    context = _make_context(sample_db, bot=bot, queue=queue)

    msg = _FakeMessage(5100, "今汐技能说明文本")
    update = SimpleNamespace(
        update_id=5100,
        effective_message=msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    asyncio.run(channel_post_handler(update, context))
    assert msg.replies == []
    assert queue.stats().pending == 1

    # Advance past backoff and drain queued task via execute_queued_channel_task.
    now[0] += 3.0
    context.application.bot = bot
    processed = asyncio.run(
        queue.process_once(
            lambda task: execute_queued_channel_task(context.application, task)
        )
    )
    assert processed is True
    assert queue.stats().pending == 0
    assert queue.stats().completed == 1
    assert any("Recovered translation." in text for _, text, _, _ in bot.sent)

    # /status reports sanitized queue counts without leaking message text.
    status_msg = _FakeMessage(5101, "/status")
    status_update = SimpleNamespace(
        effective_message=status_msg,
        effective_chat=SimpleNamespace(id=11, type="private"),
        effective_user=SimpleNamespace(id=11),
    )
    asyncio.run(status_command(status_update, context))
    reply = status_msg.replies[0][0]
    assert "Core backend: http" in reply
    assert "Channel queue persistence: off" in reply
    assert "Channel queue pending: 0" in reply
    assert "Channel queue completed: 1" in reply
    assert "今汐技能说明文本" not in reply


# ---------------------------------------------------------------------------
# 5. Review regressions: outcomes, queue ordering/TTL, HTML fallback & gate
# ---------------------------------------------------------------------------


def test_queued_task_timed_out_marks_failed_never_completed_even_with_concurrent_delivery(
    monkeypatch, sample_db
):
    from telegram.error import TimedOut

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def fake_translate_async(
        self,
        text,
        *,
        to_chinese=False,
        before_llm_call=None,
        propagate_errors=False,
        context=None,
        execution_budget=None,
    ):
        if before_llm_call is not None:
            before_llm_call()
        return "Translated."

    monkeypatch.setattr(SentenceTranslator, "translate_async", fake_translate_async)

    now = [time.time()]
    queue = ChannelTaskQueue(
        base_backoff_seconds=1.0,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        clock=lambda: now[0],
    )

    class _TimeoutBot(_FakeBot):
        async def send_message(self, chat_id: int, text: str, **kwargs):
            # Simulate a concurrent delivery of another post bumping global runtime counters
            # while THIS post hits TimedOut.
            runtime = context.application.bot_data.get(CHANNEL_RUNTIME_KEY)
            if runtime is not None:
                runtime.record("delivered", "delivered")
            raise TimedOut("gateway timeout")

    bot = _TimeoutBot()
    context = _make_context(sample_db, bot=bot, queue=queue)
    context.application.bot = bot

    task = queue.enqueue(
        chat_id=-2001,
        message_id=5201,
        chat_type="supergroup",
        plain="今汐超时交付测试",
        html=None,
        is_edit=False,
        update_id=10,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
    )
    assert task is not None
    now[0] += 2.0
    processed = asyncio.run(
        queue.process_once(
            lambda t: execute_queued_channel_task(context.application, t)
        )
    )
    assert processed is True
    assert queue.stats().completed == 0
    assert queue.stats().delivery_unknown == 1
    assert queue.has_delivery_unknown(-2001, 5201) is True
    assert queue.stats().pending == 0
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index.get(-2001, 5201) is None


def test_channel_queue_rejects_stale_update_id_and_retains_inflight_supersede(
    tmp_path,
):
    now = [1000.0]
    storage = tmp_path / "queue_supersede.db"
    queue = ChannelTaskQueue(
        max_size=4,
        ttl_seconds=600.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=2.0,
        storage_path=storage,
        clock=lambda: now[0],
    )

    t20 = queue.enqueue(
        chat_id=-2001,
        message_id=7100,
        chat_type="supergroup",
        plain="v20",
        html=None,
        is_edit=False,
        update_id=20,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
    )
    assert t20 is not None
    retry_at = t20.next_attempt_at
    for update_id in (19, 20):
        stale = queue.enqueue(
            chat_id=-2001,
            message_id=7100,
            chat_type="supergroup",
            plain=f"replayed v{update_id}",
            html=None,
            is_edit=True,
            update_id=update_id,
            message_date_ts=now[0],
            length_limit=4096,
            reason="timeout",
            initial_delay_seconds=60.0,
        )
        assert stale is t20
        assert t20.plain == "v20"
        assert t20.update_id == 20
        assert t20.next_attempt_at == retry_at

    # Run v20 at its original retry time, then enqueue v19 and v21 mid-flight.
    now[0] = retry_at
    seen_order: list[tuple[int | None, str]] = []

    async def runner(task):
        seen_order.append((task.update_id, task.plain))
        if task.update_id == 20:
            # Older update ignored while IN_FLIGHT.
            queue.enqueue(
                chat_id=-2001,
                message_id=7100,
                chat_type="supergroup",
                plain="v19-late",
                html=None,
                is_edit=True,
                update_id=19,
                message_date_ts=now[0],
                length_limit=4096,
                reason="timeout",
            )
            # Newer edit retained in pending supersede buffer and persisted with 0600.
            queue.enqueue(
                chat_id=-2001,
                message_id=7100,
                chat_type="supergroup",
                plain="v21",
                html=None,
                is_edit=True,
                update_id=21,
                message_date_ts=now[0],
                length_limit=4096,
                reason="timeout",
            )
            if os.name == "posix":
                assert stat.S_IMODE(storage.stat().st_mode) == 0o600
        return TaskExecutionOutcome("completed", "delivered")

    assert asyncio.run(queue.process_once(runner)) is True
    # After v20 finishes, v21 must immediately be promoted to PENDING (not dropped).
    promoted = queue.get(-2001, 7100)
    assert promoted is not None
    assert promoted.state == ChannelTaskState.PENDING
    assert promoted.update_id == 21
    assert promoted.plain == "v21"

    now[0] += 5.0
    assert asyncio.run(queue.process_once(runner)) is True
    assert seen_order == [(20, "v20"), (21, "v21")]
    assert queue.get(-2001, 7100) is None


def test_channel_queue_separates_post_max_age_from_queue_ttl_and_enforces_inflight_deadline(
    monkeypatch, sample_db, tmp_path
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    now = [time.time()]
    storage = tmp_path / "ttl_queue.db"
    queue = ChannelTaskQueue(
        max_size=4,
        ttl_seconds=3600.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=5.0,
        storage_path=storage,
        clock=lambda: now[0],
    )
    # Post published 2 hours ago (within 24h post_max_age_seconds, older than 1h queue TTL).
    post_ts = now[0] - 7200.0
    task = queue.enqueue(
        chat_id=-2001,
        message_id=5400,
        chat_type="supergroup",
        plain="两小时前发布的今汐帖子",
        html=None,
        is_edit=False,
        update_id=100,
        message_date_ts=post_ts,
        length_limit=4096,
        reason="timeout",
    )
    assert task is not None
    assert task.expires_at == pytest.approx(now[0] + 3600.0)
    assert queue.prune_expired() == 0

    # Advance past backoff, lease TRANSLATING, then advance past queue TTL while active.
    now[0] += 6.0
    leased = queue.lease_due()
    assert leased is task
    assert leased.state == ChannelTaskState.TRANSLATING
    now[0] += 4000.0
    pruned = queue.prune_expired()
    assert pruned == 1
    assert leased.plain == ""
    assert leased.html is None
    assert "两小时前发布的今汐帖子".encode("utf-8") not in _queue_disk_bytes(storage)

    # End-to-end delivery gate aborts if queue deadline crosses during in-flight LLM call.
    now[0] = time.time()
    queue2 = ChannelTaskQueue(
        max_size=4,
        ttl_seconds=60.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=1.0,
        clock=lambda: now[0],
    )

    async def slow_translate_async(
        self,
        text,
        *,
        to_chinese=False,
        before_llm_call=None,
        propagate_errors=False,
        context=None,
        execution_budget=None,
    ):
        if before_llm_call is not None:
            before_llm_call()
        # Simulate queue TTL expiring mid-flight before send_message runs.
        now[0] += 120.0
        return "Late translation."

    monkeypatch.setattr(SentenceTranslator, "translate_async", slow_translate_async)
    bot = _FakeBot()
    context = _make_context(sample_db, bot=bot, queue=queue2)
    context.application.bot = bot
    task2 = queue2.enqueue(
        chat_id=-2001,
        message_id=5401,
        chat_type="supergroup",
        plain="今汐在途超时测试",
        html=None,
        is_edit=False,
        update_id=101,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
    )
    assert task2 is not None
    now[0] += 2.0
    asyncio.run(
        queue2.process_once(
            lambda t: execute_queued_channel_task(context.application, t)
        )
    )
    assert bot.sent == []
    assert queue2.stats().completed == 0
    assert queue2.stats().expired >= 1


def test_subsequent_html_chunk_badrequest_rechecks_delivery_gate_before_plain_fallback(
    monkeypatch, sample_db
):
    from telegram.error import BadRequest

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    part1 = "Chunk one text. " * 140
    part2 = "Chunk two text. " * 140

    async def fake_protected(
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None, context=None
    ):
        if before_llm_call is not None:
            before_llm_call()
        new_segments = list(protected.visible_segments)
        new_segments[1] = part1
        new_segments[3] = part2
        return type(protected)(tuple(new_segments), protected.structures)

    monkeypatch.setattr(SentenceTranslator, "translate_protected_async", fake_protected)

    context = _make_context(sample_db)
    settings = context.application.bot_data[CHAT_SETTINGS_KEY]

    class _RevokeOnSecondChunkMsg(_FakeMessage):
        async def reply_text(self, text: str, **kwargs):
            parse_mode = kwargs.get("parse_mode")
            if len(self.replies) == 0:
                return await super().reply_text(text, **kwargs)
            if parse_mode == "HTML":
                # Authorization revoked while chunk 2 HTML request was in flight.
                settings.disallow(-2001)
                raise BadRequest("Can't parse entities")
            # Plain fallback must never execute once authorization is revoked!
            return await super().reply_text(text, **kwargs)

    msg = _RevokeOnSecondChunkMsg(
        5600,
        text="第一段\n\n第二段",
        text_html="<b>第一段</b>\n\n<i>第二段</i>",
    )
    update = SimpleNamespace(
        update_id=5600,
        effective_message=msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    asyncio.run(channel_post_handler(update, context))

    assert len(msg.replies) == 1
    assert msg.replies[0][1] == "HTML"


def test_partial_multichunk_delivery_never_marks_completed_and_recovers_remaining_chunk(
    monkeypatch, sample_db
):
    _install_partial_delivery_translator(monkeypatch)

    # Part A: Chunk 0 sends (9001), Chunk 1 persistently hits RetryAfter across all attempts.
    # Replay must NEVER falsely mark completed=1 when chunk 1 was not delivered.
    now = [time.time()]
    queue_a = ChannelTaskQueue(
        max_attempts=2,
        base_backoff_seconds=1.0,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        clock=lambda: now[0],
    )

    class _AlwaysFailChunk2Bot(_FakeBot):
        async def send_message(self, chat_id: int, text: str, **kwargs):
            if text.startswith("B"):
                raise RetryAfter(0.0)
            return await super().send_message(chat_id, text, **kwargs)

    bot_a = _AlwaysFailChunk2Bot()
    ctx_a = _make_context(sample_db, bot=bot_a, queue=queue_a)
    ctx_a.application.bot = bot_a
    queue_a.enqueue(
        chat_id=-2001,
        message_id=5701,
        chat_type="supergroup",
        plain="今汐多块投递部分失败测试",
        html=None,
        is_edit=False,
        update_id=301,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
    )
    now[0] += 2.0
    asyncio.run(
        queue_a.process_once(
            lambda t: execute_queued_channel_task(ctx_a.application, t)
        )
    )
    reply_index_a = ctx_a.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index_a.is_partial_delivery(-2001, 5701) is True
    assert reply_index_a.claim_original(-2001, 5701).role == "partial"
    assert queue_a.stats().completed == 0
    assert queue_a.stats().pending == 1

    # Second attempt still fails chunk 1 -> ends in failed, NEVER completed!
    now[0] += 5.0
    asyncio.run(
        queue_a.process_once(
            lambda t: execute_queued_channel_task(ctx_a.application, t)
        )
    )
    assert queue_a.stats().completed == 0
    assert queue_a.stats().failed == 1
    assert reply_index_a.is_partial_delivery(-2001, 5701) is True

    # Part B: Chunk 1 hits RetryAfter on attempt 1, then succeeds on attempt 2.
    # Attempt 2 edits chunk 0 in place (no duplicate!) and delivers chunk 1, then marks completed.
    queue_b = ChannelTaskQueue(
        max_attempts=3,
        base_backoff_seconds=1.0,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        clock=lambda: now[0],
    )

    class _RecoverChunk2Bot(_FakeBot):
        def __init__(self):
            super().__init__()
            self.chunk2_attempts = 0

        async def send_message(self, chat_id: int, text: str, **kwargs):
            if text.startswith("B"):
                self.chunk2_attempts += 1
                if self.chunk2_attempts <= 2:  # initial + flood retry on attempt 1
                    raise RetryAfter(0.0)
            return await super().send_message(chat_id, text, **kwargs)

    bot_b = _RecoverChunk2Bot()
    ctx_b = _make_context(sample_db, bot=bot_b, queue=queue_b)
    ctx_b.application.bot = bot_b
    queue_b.enqueue(
        chat_id=-2001,
        message_id=5702,
        chat_type="supergroup",
        plain="今汐多块投递恢复测试",
        html=None,
        is_edit=False,
        update_id=302,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
    )
    now[0] += 2.0
    asyncio.run(
        queue_b.process_once(
            lambda t: execute_queued_channel_task(ctx_b.application, t)
        )
    )
    reply_index_b = ctx_b.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    assert reply_index_b.is_partial_delivery(-2001, 5702) is True
    assert queue_b.stats().completed == 0

    now[0] += 5.0
    asyncio.run(
        queue_b.process_once(
            lambda t: execute_queued_channel_task(ctx_b.application, t)
        )
    )
    assert queue_b.stats().completed == 1
    assert reply_index_b.is_partial_delivery(-2001, 5702) is False
    assert len(bot_b.sent) == 2  # Chunk 0 once + Chunk 1 once (no duplicate chunk 0)
    assert len(bot_b.edits) == 1  # Chunk 0 updated in place
    assert len(reply_index_b.get_many(-2001, 5702)) == 2


async def _wait_for_queue_removal(queue, message_id):
    # get() only reads the row. stats() or stop() would prune it here.
    async with asyncio.timeout(5):
        while queue.get(-2001, message_id) is not None:
            await asyncio.sleep(0.01)


def test_channel_queue_worker_proactively_wakes_on_ttl_and_wipes_expired_text(tmp_path):
    storage = tmp_path / "proactive_ttl.db"
    secret = "PROACTIVE_TTL_SECRET_BODY"

    async def exercise() -> None:
        now = time.time()
        queue = ChannelTaskQueue(
            max_size=4,
            ttl_seconds=0.08,
            base_backoff_seconds=30.0,  # next attempt far beyond TTL
            storage_path=storage,
            clock=lambda: now,
        )
        queue.enqueue(
            chat_id=-2001,
            message_id=5800,
            chat_type="supergroup",
            plain=secret,
            html=f"<b>{secret}</b>",
            is_edit=False,
            update_id=401,
            message_date_ts=time.time(),
            length_limit=4096,
            reason="timeout",
        )
        assert secret.encode("utf-8") in _queue_disk_bytes(storage)

        executor = AsyncMock(return_value=TaskExecutionOutcome("completed", "unexpected"))
        # Large default poll_interval_seconds verifies wakeup is driven by expires_at.
        queue.start(executor, poll_interval_seconds=60.0)
        try:
            await asyncio.sleep(0)  # Let the worker and sweeper schedule their waits.
            now += queue.ttl_seconds
            await _wait_for_queue_removal(queue, 5800)
            assert secret.encode("utf-8") not in _queue_disk_bytes(storage)
        finally:
            await queue.stop()
        executor.assert_not_called()

    asyncio.run(exercise())


def test_channel_queue_lease_id_prevents_old_cancelled_task_from_expiring_promoted_edit(
    tmp_path,
):
    now = [1000.0]
    storage = tmp_path / "lease_isolation.db"
    queue = ChannelTaskQueue(
        max_size=4,
        ttl_seconds=10.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=1.0,
        storage_path=storage,
        clock=lambda: now[0],
    )
    queue.enqueue(
        chat_id=-2001,
        message_id=5801,
        chat_type="supergroup",
        plain="v1-old-body",
        html=None,
        is_edit=False,
        update_id=10,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
    )

    async def exercise() -> None:
        now[0] = 1002.0
        started = asyncio.Event()

        async def slow_v1(task):
            started.set()
            await asyncio.sleep(10.0)
            return TaskExecutionOutcome("completed", "done")

        runner_task = asyncio.create_task(queue.process_once(slow_v1))
        await started.wait()

        # Newer edit v2 arrives while v1 is IN_FLIGHT, with a fresh TTL (1005 + 10 = 1015).
        now[0] = 1005.0
        queue.enqueue(
            chat_id=-2001,
            message_id=5801,
            chat_type="supergroup",
            plain="v2-newer-edit",
            html=None,
            is_edit=True,
            update_id=11,
            message_date_ts=now[0],
            length_limit=4096,
            reason="timeout",
        )

        # Clock passes v1's expires_at (1010) while v2 is still valid (1015).
        now[0] = 1011.0
        queue.prune_expired(now=now[0])
        promoted = queue.get(-2001, 5801)
        assert promoted is not None
        assert promoted.update_id == 11
        assert promoted.plain == "v2-newer-edit"

        # Cancelling the stale v1 coroutine MUST NOT expire or delete promoted v2!
        runner_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await runner_task

        still_there = queue.get(-2001, 5801)
        assert still_there is promoted
        assert still_there.state == ChannelTaskState.PENDING
        assert still_there.update_id == 11
        assert still_there.plain == "v2-newer-edit"
        assert b"v2-newer-edit" in _queue_disk_bytes(storage)

    asyncio.run(exercise())


def test_partial_delivery_persists_across_restart_and_completes_only_after_remaining_chunk(
    monkeypatch, sample_db, tmp_path
):
    import json

    _install_partial_delivery_translator(monkeypatch)

    now = [time.time()]
    reply_path = tmp_path / "channel_replies.json"
    queue_path = tmp_path / "channel_queue.db"

    # Legacy file without expected_chunks loads as complete (backward compatibility).
    reply_path.write_text(
        json.dumps(
            {
                "version": 1,
                "entries": [
                    {
                        "chat_id": -2001,
                        "message_id": 5949,
                        "expires_at": now[0] + 3600.0,
                        "reply_message_ids": [8999],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    legacy_idx = ChannelReplyIndex(
        ttl_seconds=3600.0, storage_path=reply_path, clock=lambda: now[0]
    )
    assert legacy_idx.is_partial_delivery(-2001, 5949) is False
    assert legacy_idx.claim_original(-2001, 5949).role == "done"

    # Process 1: Chunk 0 sends (9001), chunk 1 raises RetryAfter -> flush to disk.
    class _Chunk2ControlledBot(_FakeBot):
        def __init__(self, allow_chunk2: bool):
            super().__init__()
            self.allow_chunk2 = allow_chunk2

        async def send_message(self, chat_id: int, text: str, **kwargs):
            if text.startswith("B") and not self.allow_chunk2:
                raise RetryAfter(0.0)
            return await super().send_message(chat_id, text, **kwargs)

    queue1 = ChannelTaskQueue(
        max_attempts=4,
        base_backoff_seconds=1.0,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        storage_path=queue_path,
        clock=lambda: now[0],
    )
    bot1 = _Chunk2ControlledBot(allow_chunk2=False)
    ctx1 = _make_context(sample_db, bot=bot1, queue=queue1)
    ctx1.application.bot = bot1
    ctx1.application.bot_data[CHANNEL_REPLY_INDEX_KEY] = legacy_idx

    queue1.enqueue(
        chat_id=-2001,
        message_id=5950,
        chat_type="supergroup",
        plain="今汐重启后多块投递测试",
        html=None,
        is_edit=False,
        update_id=501,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
    )
    now[0] += 2.0
    asyncio.run(
        queue1.process_once(
            lambda t: execute_queued_channel_task(ctx1.application, t)
        )
    )
    asyncio.run(legacy_idx.aflush())
    assert legacy_idx.is_partial_delivery(-2001, 5950) is True
    assert queue1.stats().completed == 0

    # Process 2 (simulated restart): fresh instances loaded from disk.
    reloaded_idx = ChannelReplyIndex(
        ttl_seconds=3600.0, storage_path=reply_path, clock=lambda: now[0]
    )
    reloaded_queue = ChannelTaskQueue(
        max_attempts=4,
        base_backoff_seconds=1.0,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        storage_path=queue_path,
        clock=lambda: now[0],
    )
    assert reloaded_idx.is_partial_delivery(-2001, 5950) is True
    assert reloaded_idx.claim_original(-2001, 5950).role == "partial"

    # Replay 1 after restart with chunk 2 still failing -> MUST NOT mark completed.
    bot2 = _Chunk2ControlledBot(allow_chunk2=False)
    ctx2 = _make_context(sample_db, bot=bot2, queue=reloaded_queue)
    ctx2.application.bot = bot2
    ctx2.application.bot_data[CHANNEL_REPLY_INDEX_KEY] = reloaded_idx
    now[0] += 5.0
    asyncio.run(
        reloaded_queue.process_once(
            lambda t: execute_queued_channel_task(ctx2.application, t)
        )
    )
    assert reloaded_queue.stats().completed == 0
    assert reloaded_idx.is_partial_delivery(-2001, 5950) is True

    # Replay 2 after restart with chunk 2 succeeding -> edits chunk 0, sends chunk 1, marks completed.
    bot2.allow_chunk2 = True
    now[0] += 10.0
    asyncio.run(
        reloaded_queue.process_once(
            lambda t: execute_queued_channel_task(ctx2.application, t)
        )
    )
    asyncio.run(reloaded_idx.aflush())
    assert reloaded_queue.stats().completed == 1
    assert reloaded_idx.is_partial_delivery(-2001, 5950) is False
    assert len(bot2.edits) == 2  # once on replay 1, once on replay 2
    assert len(bot2.sent) == 1  # chunk 1 sent once (no duplicate chunk 0)

    # Process 3: persisted snapshot reflects completion (no longer partial).
    final_idx = ChannelReplyIndex(
        ttl_seconds=3600.0, storage_path=reply_path, clock=lambda: now[0]
    )
    assert final_idx.is_partial_delivery(-2001, 5950) is False
    assert final_idx.claim_original(-2001, 5950).role == "done"
    assert len(final_idx.get_many(-2001, 5950)) == 2


def test_channel_queue_sweeper_wipes_inflight_and_pending_text_while_executor_blocks(
    tmp_path,
):
    storage = tmp_path / "sweeper_busy.db"
    inflight_secret = "INFLIGHT_BLOCKED_SECRET_BODY"
    pending_secret = "PENDING_QUEUED_SECRET_BODY"

    async def exercise() -> None:
        now = time.time()
        queue = ChannelTaskQueue(
            max_size=4,
            ttl_seconds=0.08,
            base_backoff_seconds=0.0,
            storage_path=storage,
            clock=lambda: now,
        )
        t_inflight = queue.enqueue(
            chat_id=-2001,
            message_id=5960,
            chat_type="supergroup",
            plain=inflight_secret,
            html=f"<b>{inflight_secret}</b>",
            is_edit=False,
            update_id=601,
            message_date_ts=time.time(),
            length_limit=4096,
            reason="timeout",
            initial_delay_seconds=0.0,
        )
        t_pending = queue.enqueue(
            chat_id=-2001,
            message_id=5961,
            chat_type="supergroup",
            plain=pending_secret,
            html=f"<b>{pending_secret}</b>",
            is_edit=False,
            update_id=602,
            message_date_ts=time.time(),
            length_limit=4096,
            reason="timeout",
            initial_delay_seconds=30.0,
        )
        assert t_inflight is not None and t_pending is not None

        started = asyncio.Event()
        release = asyncio.Event()

        async def blocking_executor(task):
            started.set()
            await release.wait()
            return TaskExecutionOutcome("completed", "late")

        queue.start(blocking_executor, poll_interval_seconds=60.0)
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
            # Expire both tasks only once the executor is blocked on task 1.
            now += queue.ttl_seconds
            await _wait_for_queue_removal(queue, 5961)
            assert queue.get(-2001, 5960) is None
            assert t_inflight.plain == "" and t_inflight.html is None
            assert t_pending.plain == "" and t_pending.html is None
            persisted = _queue_disk_bytes(storage)
            assert inflight_secret.encode("utf-8") not in persisted
            assert pending_secret.encode("utf-8") not in persisted
        finally:
            release.set()
            await queue.stop()

    asyncio.run(exercise())


# ---------------------------------------------------------------------------
# 6. T2: Five-stage delivery state machine, crash recovery & unknown controls
# ---------------------------------------------------------------------------


def test_t2_five_stage_state_enum_and_write_ahead_delivering_schema(tmp_path):
    import sqlite3

    assert {s.value for s in ChannelTaskState} == {
        "pending",
        "translating",
        "delivering",
        "completed",
        "delivery_unknown",
        "failed",
        "expired",
    }

    now = [1000.0]
    storage = tmp_path / "queue_t2.db"
    queue = ChannelTaskQueue(
        max_size=4,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=0.0,
        storage_path=storage,
        clock=lambda: now[0],
    )
    secret = "T2_SECRET_POST_BODY"
    task = queue.enqueue(
        chat_id=-2001,
        message_id=6100,
        chat_type="supergroup",
        plain=secret,
        html=f"<b>{secret}</b>",
        is_edit=False,
        update_id=10,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )
    assert task is not None
    assert task.state == ChannelTaskState.PENDING

    leased = queue.lease_due(now=now[0])
    assert leased is task
    assert leased.state == ChannelTaskState.TRANSLATING

    started = queue.begin_delivery(
        chat_id=-2001,
        message_id=6100,
        is_edit=False,
        update_id=10,
        message_date_ts=now[0],
        expected_chunks=1,
        lease_id=leased.lease_id,
        source="queue",
        now=now[0],
    )
    assert started.ok is True
    assert leased.state == ChannelTaskState.DELIVERING

    with sqlite3.connect(storage) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 1
        task_rows = conn.execute("SELECT state, plain, html FROM queue_tasks").fetchall()
        assert task_rows == [("delivering", "", None)]
        del_rows = conn.execute("SELECT state FROM delivery_records").fetchall()
        assert del_rows == [("delivering",)]
    assert secret.encode("utf-8") not in _queue_disk_bytes(storage)


def test_t2_direct_path_unknown_blocks_edit_as_new_post(monkeypatch, sample_db):
    from telegram.error import TimedOut

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def fake_translate_async(
        self,
        text,
        *,
        to_chinese=False,
        before_llm_call=None,
        propagate_errors=False,
        context=None,
        execution_budget=None,
    ):
        if before_llm_call is not None:
            before_llm_call()
        return f"Translated: {text}"

    monkeypatch.setattr(SentenceTranslator, "translate_async", fake_translate_async)

    class _TimeoutOnceMsg(_FakeMessage):
        async def reply_text(self, text: str, **kwargs):
            raise TimedOut("gateway timeout after send")

    queue = ChannelTaskQueue(base_backoff_seconds=1.0, post_max_age_seconds=86400.0)
    context = _make_context(sample_db, queue=queue)

    orig_msg = _TimeoutOnceMsg(6200, "今汐原帖正文")
    orig_msg.text_html = None
    orig_update = SimpleNamespace(
        update_id=100,
        effective_message=orig_msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    asyncio.run(channel_post_handler(orig_update, context))
    assert queue.has_delivery_unknown(-2001, 6200) is True

    edit_msg = _FakeMessage(6200, "今汐编辑后的正文")
    edit_msg.text_html = None
    edit_msg.edit_date = datetime.now(timezone.utc)
    edit_update = SimpleNamespace(
        update_id=101,
        effective_message=edit_msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    asyncio.run(channel_post_handler(edit_update, context))
    assert edit_msg.replies == []


@pytest.mark.parametrize("prior_is_edit", [True, False])
def test_failed_explicit_resend_restores_unknown_kind(sample_db, prior_is_edit):
    queue = ChannelTaskQueue()
    context = _make_context(sample_db, queue=queue)
    message = _FakeMessage(6201, "今汐")
    assert queue.mark_delivery_unknown(-2001, 6201, reason="TimedOut", is_edit=prior_is_edit)

    # A tracked reply makes the resend an edit. Force the opposite of the original.
    rejected = AsyncMock(side_effect=BadRequest("reply rejected"))
    if prior_is_edit:
        message.reply_text = rejected
    else:
        context.application.bot_data[CHANNEL_REPLY_INDEX_KEY].remember(-2001, 6201, 9100)
        context.bot.edit_message_text = rejected

    outcome = asyncio.run(resend_unknown_channel_post(
        context, chat_id=-2001, chat_type="supergroup", target_message=message,
    ))
    rejected.assert_awaited_once()
    assert outcome.kind == "permanent_skip"
    restored = queue.get_delivery_unknown(-2001, 6201)
    assert restored is not None and restored.reason == "TimedOut"
    assert restored.is_edit is prior_is_edit


def test_t2_persist_failure_blocks_all_delivery_paths_without_calling_bot_api(
    monkeypatch, sample_db, tmp_path
):
    from telegram.error import BadRequest

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def fake_translate_async(
        self,
        text,
        *,
        to_chinese=False,
        before_llm_call=None,
        propagate_errors=False,
        context=None,
        execution_budget=None,
    ):
        if before_llm_call is not None:
            before_llm_call()
        return "Translated output."

    monkeypatch.setattr(SentenceTranslator, "translate_async", fake_translate_async)

    storage = tmp_path / "persist_fail_queue.db"
    now = [time.time()]
    queue = ChannelTaskQueue(
        max_size=4,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=0.0,
        storage_path=storage,
        clock=lambda: now[0],
    )

    # 1. Queue path: SQLite write fails during DELIVERING -> 0 Bot API calls & rollback.
    task = queue.enqueue(
        chat_id=-2001,
        message_id=6210,
        chat_type="supergroup",
        plain="今汐持久化失败测试",
        html=None,
        is_edit=False,
        update_id=10,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )
    assert task is not None

    bot = _FakeBot()
    context = _make_context(sample_db, bot=bot, queue=queue)
    context.application.bot = bot

    def set_write_failure(enabled: bool) -> None:
        assert queue._conn is not None
        queue._conn.execute(f"PRAGMA query_only = {'ON' if enabled else 'OFF'}")

    async def run_with_fail_on_delivering(t):
        set_write_failure(True)
        try:
            return await execute_queued_channel_task(context.application, t)
        finally:
            set_write_failure(False)

    processed = asyncio.run(queue.process_once(run_with_fail_on_delivering, now=now[0]))
    assert processed is True
    assert bot.sent == []
    assert bot.edits == []
    assert queue.has_delivery_unknown(-2001, 6210) is False
    # Task rolled back cleanly to PENDING (never sent).
    pending_task = queue.get(-2001, 6210)
    assert pending_task is not None
    assert pending_task.state == ChannelTaskState.PENDING

    # 2. Direct path + dictionary exact hit: persist fails -> 0 Bot API calls.
    set_write_failure(True)
    dict_msg = _FakeMessage(6211, "今汐")
    dict_msg.text_html = None
    dict_update = SimpleNamespace(
        update_id=11,
        effective_message=dict_msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    asyncio.run(channel_post_handler(dict_update, context))
    assert dict_msg.replies == []
    assert queue.get_delivery_record(-2001, 6211) is None

    # 3. Edit path: persist fails -> 0 edit_message_text calls.
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    reply_index.remember(-2001, 6212, 9100)
    edit_msg = _FakeMessage(6212, "今汐")
    edit_msg.text_html = None
    edit_msg.edit_date = datetime.now(timezone.utc)
    edit_update = SimpleNamespace(
        update_id=12,
        effective_message=edit_msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    asyncio.run(channel_post_handler(edit_update, context))
    assert bot.edits == []

    # 4. HTML fallback changing expected_chunks: persist fails on chunk update -> 0 plain fallback calls.
    set_write_failure(False)

    async def fake_protected(
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None, context=None
    ):
        if before_llm_call is not None:
            before_llm_call()
        new_segments = list(protected.visible_segments)
        new_segments[1] = "Translated HTML body."
        return type(protected)(tuple(new_segments), protected.structures)

    monkeypatch.setattr(SentenceTranslator, "translate_protected_async", fake_protected)

    html_attempted = [0]

    class _HtmlRejectThenFailPersistMsg(_FakeMessage):
        async def reply_text(self, text: str, **kwargs):
            if kwargs.get("parse_mode") == "HTML":
                html_attempted[0] += 1
                # Now fail persistence before plain fallback updates chunk metadata.
                set_write_failure(True)
                raise BadRequest("Can't parse entities")
            return await super().reply_text(text, **kwargs)

    html_msg = _HtmlRejectThenFailPersistMsg(6213, "今汐超长测试", text_html="<b>今汐超长测试</b>")
    html_update = SimpleNamespace(
        update_id=13,
        effective_message=html_msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    # Use a 1-chunk HTML payload that rejects HTML and degrades to 2 plain chunks.
    monkeypatch.setattr(
        "wuwaterm_telegram.channel._channel_delivery_chunks",
        lambda text, parse_mode, mode: (
            ([text], "HTML", mode)
            if parse_mode == "HTML"
            else (["chunk1", "chunk2"], None, f"{mode}-plain-split")
        ),
    )
    asyncio.run(channel_post_handler(html_update, context))
    assert html_attempted[0] == 1
    assert html_msg.replies == []


def test_t2_rate_limit_after_uncertain_chunk_stays_delivery_unknown(
    monkeypatch, sample_db
):
    from wuwaterm_telegram.channel import _DeliverySession, _emit

    now = [1000.0]
    queue = ChannelTaskQueue(
        base_backoff_seconds=1.0,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        clock=lambda: now[0],
    )
    context = _make_context(sample_db, queue=queue)
    config = context.application.bot_data[CONFIG_KEY]
    reply_index = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    from wuwaterm_telegram.channel import _channel_operations, _channel_runtime

    class _RateLimitMsg(_FakeMessage):
        async def reply_text(self, text: str, **kwargs):
            raise RetryAfter(0.0)

    msg = _RateLimitMsg(6220, "今汐测试")
    session = _DeliverySession(
        context=context,
        config=config,
        runtime=_channel_runtime(context, config),
        queue=queue,
        reply_index=reply_index,
        op_registry=_channel_operations(context),
        operation=None,
        message=msg,
        chat_id=-2001,
        chat_type="supergroup",
        is_edit=False,
        update_id=20,
        length_limit=4096,
    )
    # Mark prior chunk uncertain before a later 429 occurs.
    session.mark_uncertain("TimedOut")
    outcome = asyncio.run(
        _emit(
            context,
            reply_index=reply_index,
            message=msg,
            chat_id=-2001,
            chat_type="supergroup",
            is_edit=False,
            existing_reply_id=None,
            edit_work_token=None,
            text="chunk2",
            parse_mode=None,
            mode="plain",
            delivery_session=session,
        )
    )
    assert outcome.kind == "uncertain_delivery"
    assert queue.has_delivery_unknown(-2001, 6220) is True
    assert queue.stats().pending == 0


def test_t2_unknown_cap_retention_no_eviction_and_status_reporting(
    monkeypatch, sample_db, tmp_path
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    now = [5000.0]
    storage = tmp_path / "cap_queue.db"
    queue = ChannelTaskQueue(
        max_size=10,
        ttl_seconds=600.0,
        post_max_age_seconds=86400.0,
        unknown_max_size=2,
        storage_path=storage,
        clock=lambda: now[0],
    )
    # Record 1 with post timestamp, Record 2 without post timestamp (horizon starts at registration).
    queue.mark_delivery_unknown(
        -2001,
        6301,
        reason="TimedOut",
        message_date_ts=now[0] - 1000.0,
        now=now[0],
    )
    queue.mark_delivery_unknown(
        -2001,
        6302,
        reason="NetworkError",
        message_date_ts=None,
        now=now[0],
    )
    rec1 = queue.get_delivery_unknown(-2001, 6301, now=now[0])
    rec2 = queue.get_delivery_unknown(-2001, 6302, now=now[0])
    assert rec1 is not None and rec2 is not None
    assert rec1.expires_at == pytest.approx(now[0] - 1000.0 + 86400.0)
    assert rec2.expires_at == pytest.approx(now[0] + 86400.0)

    # delivery_records schema has no body columns at all.
    import sqlite3

    assert queue.storage_path is not None
    with sqlite3.connect(queue.storage_path) as conn:
        cols = {row[1] for row in conn.execute("PRAGMA table_info(delivery_records)").fetchall()}
    assert "plain" not in cols
    assert "html" not in cols

    # Cap reached (2/2): new enqueue is rejected, valid unknown records are NEVER evicted.
    rejected = queue.enqueue(
        chat_id=-2001,
        message_id=6303,
        chat_type="supergroup",
        plain="新帖子不应挤掉未知记录",
        html=None,
        is_edit=False,
        update_id=30,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
    )
    assert rejected is None
    assert queue.has_delivery_unknown(-2001, 6301, now=now[0]) is True
    assert queue.has_delivery_unknown(-2001, 6302, now=now[0]) is True
    assert queue.stats().dropped_unknown_cap == 1

    # Direct path (including dictionary hit) refuses to send when unknown cap is full.
    bot = _FakeBot()
    context = _make_context(sample_db, bot=bot, queue=queue)
    direct_msg = _FakeMessage(6304, "今汐")
    direct_msg.text_html = None
    direct_update = SimpleNamespace(
        update_id=31,
        effective_message=direct_msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    asyncio.run(channel_post_handler(direct_update, context))
    assert direct_msg.replies == []
    assert queue.has_delivery_unknown(-2001, 6301, now=now[0]) is True
    assert queue.has_delivery_unknown(-2001, 6302, now=now[0]) is True

    # /status reports unknown count, cap, full flag, and reasons without leaking IDs/text.
    status_msg = _FakeMessage(6305, "/status")
    status_update = SimpleNamespace(
        effective_message=status_msg,
        effective_chat=SimpleNamespace(id=11, type="private"),
        effective_user=SimpleNamespace(id=11),
    )
    asyncio.run(status_command(status_update, context))
    reply = status_msg.replies[0][0]
    assert "Channel queue delivery unknown: 2/2" in reply
    assert "Channel queue delivery unknown full: yes" in reply
    assert "NetworkError=1,TimedOut=1" in reply
    assert "Channel queue dropped unknown cap: " in reply
    assert "6301" not in reply
    assert "6302" not in reply
    assert "-2001" not in reply


def test_t2_waiting_edit_and_supersede_respect_unknown_tombstone(
    monkeypatch, sample_db, tmp_path
):
    from telegram.error import TimedOut

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    sending_started = asyncio.Event()
    release_timeout = asyncio.Event()

    async def fake_translate_async(
        self,
        text,
        *,
        to_chinese=False,
        before_llm_call=None,
        propagate_errors=False,
        context=None,
        execution_budget=None,
    ):
        if before_llm_call is not None:
            before_llm_call()
        return f"Translated: {text}"

    monkeypatch.setattr(SentenceTranslator, "translate_async", fake_translate_async)

    class _SlowTimeoutMsg(_FakeMessage):
        async def reply_text(self, text: str, **kwargs):
            sending_started.set()
            await release_timeout.wait()
            raise TimedOut("gateway timed out")

    async def exercise():
        bot = _FakeBot()
        queue = ChannelTaskQueue(post_max_age_seconds=86400.0)
        context = _make_context(sample_db, bot=bot, queue=queue)

        orig_msg = _SlowTimeoutMsg(6400, "今汐原帖待编辑测试")
        orig_msg.text_html = None
        orig_update = SimpleNamespace(
            update_id=200,
            effective_message=orig_msg,
            effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
            effective_user=None,
        )
        orig_task = asyncio.create_task(channel_post_handler(orig_update, context))
        await asyncio.wait_for(sending_started.wait(), timeout=5)

        # Edit arrives while original is DELIVERING and waits on reply_index.wait_in_flight.
        edit_msg = _FakeMessage(6400, "今汐编辑新版内容")
        edit_msg.text_html = None
        edit_msg.edit_date = datetime.now(timezone.utc)
        edit_update = SimpleNamespace(
            update_id=201,
            effective_message=edit_msg,
            effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
            effective_user=None,
        )
        edit_task = asyncio.create_task(channel_post_handler(edit_update, context))
        await asyncio.sleep(0.05)

        release_timeout.set()
        await asyncio.gather(orig_task, edit_task)

        # Unknown tombstone was recorded BEFORE finally woke waiting edit -> edit did NOT send!
        assert queue.has_delivery_unknown(-2001, 6400) is True
        assert edit_msg.replies == []
        # Owner received a sanitized manual-intervention notice pointing to /status unknown.
        assert any(
            chat_id == 11 and "/status unknown" in text
            for chat_id, text, _, _ in bot.sent
        )
        assert not any(chat_id == -2001 for chat_id, _, _, _ in bot.sent)

    asyncio.run(exercise())

    # Queued supersede recovery must also check unknown record and never auto-send.
    import json

    storage = tmp_path / "supersede_unknown.json"
    now = 2000.0
    storage.write_text(
        json.dumps(
            {
                "version": 1,
                "tasks": [],
                "supersede": [
                    {
                        "task_id": "-2001:6401:1",
                        "chat_id": -2001,
                        "message_id": 6401,
                        "chat_type": "supergroup",
                        "plain": "待恢复的编辑正文SECRET",
                        "html": None,
                        "is_edit": True,
                        "update_id": 302,
                        "message_date_ts": now,
                        "length_limit": 4096,
                        "state": "pending",
                        "attempts": 0,
                        "created_at": now,
                        "updated_at": now,
                        "next_attempt_at": now,
                        "expires_at": now + 3600.0,
                        "last_reason": "timeout",
                    }
                ],
                "deliveries": [
                    {
                        "chat_id": -2001,
                        "message_id": 6401,
                        "state": "delivering",
                        "is_edit": False,
                        "update_id": 301,
                        "message_date_ts": now,
                        "recorded_at": now,
                        "updated_at": now,
                        "expires_at": now + 86400.0,
                        "reason": "delivering",
                        "expected_chunks": 1,
                        "source": "queue",
                        "chat_type": "supergroup",
                        "length_limit": 4096,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    reloaded = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        storage_path=storage,
        clock=lambda: now + 1.0,
    )
    assert reloaded.has_delivery_unknown(-2001, 6401) is True
    assert reloaded.get(-2001, 6401) is None
    assert reloaded.stats().pending == 0
    assert reloaded.storage_path is not None
    assert "待恢复的编辑正文SECRET".encode("utf-8") not in _queue_disk_bytes(reloaded.storage_path)


def _enqueue_version(queue, version):
    return queue.enqueue(
        chat_id=-2001, message_id=6600, chat_type="supergroup", plain=f"v{version}",
        html=None, is_edit=version > 1, update_id=version, message_date_ts=None,
        length_limit=4096, reason="timeout", initial_delay_seconds=0,
    )


def test_stale_executor_cannot_promote_over_new_lease():
    queue = ChannelTaskQueue()
    _enqueue_version(queue, 1)

    async def replaced(task):
        queue.complete(*task.post_key, lease_id=task.lease_id)
        _enqueue_version(queue, 2)
        current = queue.lease_due()
        assert current is not None and current.update_id == 2
        _enqueue_version(queue, 3)
        return TaskExecutionOutcome("completed")

    assert asyncio.run(queue.process_once(replaced))
    current = queue.get(-2001, 6600)
    assert current.update_id == 2 and current.state == ChannelTaskState.TRANSLATING
    assert queue.stats().persist_failures == 0
    queue.complete(*current.post_key, lease_id=current.lease_id)
    assert queue.lease_due().update_id == 3
    queue.close()


def test_shutdown_cancels_stale_translation_during_new_delivery():
    async def run():
        queue = ChannelTaskQueue(shutdown_delivery_grace_seconds=0.1)
        _enqueue_version(queue, 1)
        started = asyncio.Event()

        async def translate(task):
            started.set()
            await asyncio.Event().wait()

        queue.start(translate)
        await asyncio.wait_for(started.wait(), timeout=2)
        queue.complete(-2001, 6600)
        _enqueue_version(queue, 2)
        current = queue.lease_due()
        assert queue.begin_delivery(
            chat_id=-2001, message_id=6600, is_edit=True, update_id=2,
            message_date_ts=None, lease_id=current.lease_id, source="queue",
        ).ok

        await queue.stop()

        record = queue.get_delivery_record(-2001, 6600)
        assert record.state == ChannelTaskState.DELIVERING
        assert record.lease_id == current.lease_id
        queue.close()

    asyncio.run(run())


def test_changed_chunk_count_written_once(sample_db):
    from wuwaterm_telegram.channel import _ensure_delivery_session

    queue = ChannelTaskQueue()
    context = _make_context(sample_db, queue=queue)
    session = _ensure_delivery_session(
        context, None, reply_index=context.application.bot_data[CHANNEL_REPLY_INDEX_KEY],
        message=SimpleNamespace(message_id=6600), chat_id=-2001, chat_type="supergroup",
        is_edit=False,
    )
    assert session._persist_before_send("send", 1, 1000) == ""
    # Replanning 1 -> 2 -> 2 -> 1 must skip the unchanged write transaction
    # without suppressing the final return to the original count.
    statements = []
    queue._conn.set_trace_callback(statements.append)
    before = queue._conn.total_changes
    for count in (2, 2, 1):
        assert session._persist_before_send("send", count, 1001) == ""
    assert statements.count("BEGIN IMMEDIATE") == 2
    assert queue._conn.total_changes - before == 2
    assert queue.get_delivery_record(-2001, 6600, now=1002).expected_chunks == 1
    queue.close()


def test_t2_shutdown_cancels_translating_and_grace_waits_delivering(tmp_path):
    from wuwaterm_telegram.channel_queue import DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS

    assert 0.0 < DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS < 10.0

    # Part 1: TRANSLATING is cancelled immediately and returns to PENDING with attempts refunded.
    async def test_translating_cancel():
        storage = tmp_path / "shutdown_tr.db"
        now = [1000.0]
        queue = ChannelTaskQueue(
            base_backoff_seconds=0.0,
            ttl_seconds=300.0,
            post_max_age_seconds=86400.0,
            shutdown_delivery_grace_seconds=0.2,
            storage_path=storage,
            clock=lambda: now[0],
        )
        queue.enqueue(
            chat_id=-2001,
            message_id=6601,
            chat_type="supergroup",
            plain="翻译中停机测试",
            html=None,
            is_edit=False,
            update_id=1,
            message_date_ts=now[0],
            length_limit=4096,
            reason="timeout",
            initial_delay_seconds=0.0,
        )
        started = asyncio.Event()

        async def slow_translating(task):
            started.set()
            await asyncio.sleep(10.0)
            return TaskExecutionOutcome("completed", "done")

        queue.start(slow_translating, poll_interval_seconds=10.0)
        await asyncio.wait_for(started.wait(), timeout=5)
        t0 = time.monotonic()
        await queue.stop()
        elapsed = time.monotonic() - t0
        assert elapsed < 0.5
        task = queue.get(-2001, 6601)
        assert task is not None
        assert task.state == ChannelTaskState.PENDING
        assert task.attempts == 0
        assert queue.has_delivery_unknown(-2001, 6601) is False

    asyncio.run(test_translating_cancel())

    # Part 2: DELIVERING completes within grace -> COMPLETED.
    async def test_delivering_completes_in_grace():
        storage = tmp_path / "shutdown_del_ok.db"
        now = [1000.0]
        queue = ChannelTaskQueue(
            base_backoff_seconds=0.0,
            ttl_seconds=300.0,
            post_max_age_seconds=86400.0,
            shutdown_delivery_grace_seconds=0.5,
            storage_path=storage,
            clock=lambda: now[0],
        )
        queue.enqueue(
            chat_id=-2001,
            message_id=6602,
            chat_type="supergroup",
            plain="发送中宽限内完成",
            html=None,
            is_edit=False,
            update_id=2,
            message_date_ts=now[0],
            length_limit=4096,
            reason="timeout",
            initial_delay_seconds=0.0,
        )
        in_delivering = asyncio.Event()

        async def finish_in_grace(task):
            res = queue.begin_delivery(
                chat_id=task.chat_id,
                message_id=task.message_id,
                is_edit=False,
                update_id=task.update_id,
                message_date_ts=task.message_date_ts,
                expected_chunks=1,
                lease_id=task.lease_id,
                source="queue",
                now=now[0],
            )
            assert res.ok
            in_delivering.set()
            await asyncio.sleep(0.08)
            return TaskExecutionOutcome("completed", "delivered")

        queue.start(finish_in_grace, poll_interval_seconds=10.0)
        await asyncio.wait_for(in_delivering.wait(), timeout=5)
        await queue.stop()
        assert queue.stats().completed == 1
        assert queue.has_delivery_unknown(-2001, 6602) is False

    asyncio.run(test_delivering_completes_in_grace())

    # Part 3: DELIVERING exceeds grace -> persisted as DELIVERY_UNKNOWN (shutdown_timeout).
    async def test_delivering_times_out_to_unknown():
        storage = tmp_path / "shutdown_del_timeout.db"
        now = [1000.0]
        queue = ChannelTaskQueue(
            base_backoff_seconds=0.0,
            ttl_seconds=300.0,
            post_max_age_seconds=86400.0,
            shutdown_delivery_grace_seconds=0.12,
            storage_path=storage,
            clock=lambda: now[0],
        )
        queue.enqueue(
            chat_id=-2001,
            message_id=6603,
            chat_type="supergroup",
            plain="发送中宽限超时SECRET",
            html=None,
            is_edit=False,
            update_id=3,
            message_date_ts=now[0],
            length_limit=4096,
            reason="timeout",
            initial_delay_seconds=0.0,
        )
        in_delivering = asyncio.Event()

        async def hung_delivery(task):
            res = queue.begin_delivery(
                chat_id=task.chat_id,
                message_id=task.message_id,
                is_edit=False,
                update_id=task.update_id,
                message_date_ts=task.message_date_ts,
                expected_chunks=1,
                lease_id=task.lease_id,
                source="queue",
                now=now[0],
            )
            assert res.ok
            in_delivering.set()
            await asyncio.sleep(10.0)
            return TaskExecutionOutcome("completed", "late")

        queue.start(hung_delivery, poll_interval_seconds=10.0)
        await asyncio.wait_for(in_delivering.wait(), timeout=5)
        await queue.stop()
        rec = queue.get_delivery_unknown(-2001, 6603, now=now[0])
        assert rec is not None
        assert rec.reason == "shutdown_timeout"
        assert "发送中宽限超时SECRET".encode("utf-8") not in _queue_disk_bytes(storage)

    asyncio.run(test_delivering_times_out_to_unknown())


@pytest.mark.parametrize(
    "crash_point,expected_first_bot_calls,expected_restart_bot_calls,expected_unknown_after_restart,expected_completed_after_restart",
    [
        ("before_delivering_persist", 0, 1, False, 1),
        ("after_delivering_persist_before_bot", 0, 0, True, 0),
        ("after_bot_accept_before_reply_index", 1, 0, True, 0),
        ("after_partial_reply_index_save", 1, 0, True, 0),
        ("after_full_reply_index_save_before_complete", 1, 0, False, 1),
        ("edit_after_bot_accept_with_old_reply_id", 1, 0, True, 0),
    ],
)
def test_t2_subprocess_hard_exit_crash_recovery_zero_auto_resend(
    tmp_path,
    crash_point,
    expected_first_bot_calls,
    expected_restart_bot_calls,
    expected_unknown_after_restart,
    expected_completed_after_restart,
):
    """Real fake HTTP Bot + subprocess os._exit at every critical crash boundary."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    import json
    import subprocess
    import sys
    import threading

    bot_calls: list[tuple[str, dict]] = []
    lock = threading.Lock()

    class _FakeTelegramHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):  # noqa: A002
            return None

        def do_POST(self):  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8") if length else "{}"
            body = json.loads(raw)
            with lock:
                bot_calls.append((self.path, body))
                msg_id = 9000 + len(bot_calls)
            resp = json.dumps({"ok": True, "result": {"message_id": msg_id}}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(resp)))
            self.end_headers()
            self.wfile.write(resp)

    server = ThreadingHTTPServer(("127.0.0.1", 0), _FakeTelegramHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    worker_script = tmp_path / "crash_worker.py"
    worker_script.write_text(
        """
import asyncio, json, os, sys, time, urllib.request
from types import SimpleNamespace
from wuwaterm_telegram.bot import (
    ADMIN_CACHE_KEY, CHANNEL_QUEUE_KEY, CHANNEL_REPLY_INDEX_KEY,
    CHAT_SETTINGS_KEY, CONFIG_KEY, RATE_LIMITER_KEY, REJECT_LIMITER_KEY,
    AdminStatusCache, BotConfig, PerChatRateLimiter,
)
from wuwaterm_telegram.channel import execute_queued_channel_task
from wuwaterm_telegram.channel_queue import ChannelTaskQueue
from wuwaterm_telegram.channel_reply_index import ChannelReplyIndex
from wuwaterm_telegram.settings import ChatSettings
from wuwaterm_telegram.runtime_keys import CORE_BACKEND_KEY

mode = sys.argv[1]
crash_point = sys.argv[2]
state_dir = sys.argv[3]
bot_url = sys.argv[4]

queue_path = os.path.join(state_dir, "channel_queue.db")
reply_path = os.path.join(state_dir, "channel_replies.json")
settings_path = os.path.join(state_dir, "chat_settings.json")

class HttpFakeBot:
    def _post(self, method, payload):
        req = urllib.request.Request(
            f"{bot_url}/{method}",
            data=json.dumps(payload).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=5) as resp:
            data = json.loads(resp.read().decode("utf-8"))
            return SimpleNamespace(message_id=data["result"]["message_id"])

    async def send_message(self, chat_id, text, **kwargs):
        res = self._post("sendMessage", {"chat_id": chat_id, "text": text})
        if mode == "crash" and crash_point == "after_bot_accept_before_reply_index":
            os._exit(99)
        return res

    async def edit_message_text(self, text, chat_id, message_id, **kwargs):
        res = self._post("editMessageText", {"chat_id": chat_id, "message_id": message_id, "text": text})
        if mode == "crash" and crash_point == "edit_after_bot_accept_with_old_reply_id":
            os._exit(99)
        return res

    async def delete_message(self, chat_id, message_id):
        return True

settings = ChatSettings(settings_path)
settings.allow(-2001)
reply_index = ChannelReplyIndex(ttl_seconds=86400.0, storage_path=reply_path)
queue = ChannelTaskQueue(
    max_size=8,
    ttl_seconds=3600.0,
    post_max_age_seconds=86400.0,
    base_backoff_seconds=0.0,
    storage_path=queue_path,
    reply_index=reply_index,
)

class FakeCore:
    timeout_seconds = 45
    cached_meta = None

    async def lookup_exact(self, text, **kwargs):
        return None

    async def llm_available(self, **kwargs):
        return True

    def retry_after_seconds(self):
        return 0.0

    async def translate_text(self, text, **kwargs):
        kwargs["before_llm_call"]()
        translated = "Translated crash test."
        if crash_point == "after_partial_reply_index_save":
            translated = ("A" * 3000) + "\\n\\n" + ("B" * 3000)
        return SimpleNamespace(failed=False, text=translated)

bot = HttpFakeBot()
app = SimpleNamespace(
    bot=bot,
    bot_data={
        CONFIG_KEY: BotConfig(owner_user_id=None, channel_llm_calls_per_minute=20),
        CHAT_SETTINGS_KEY: settings,
        CHANNEL_REPLY_INDEX_KEY: reply_index,
        CHANNEL_QUEUE_KEY: queue,
        RATE_LIMITER_KEY: PerChatRateLimiter(limit=10),
        REJECT_LIMITER_KEY: PerChatRateLimiter(limit=10),
        ADMIN_CACHE_KEY: AdminStatusCache(),
        CORE_BACKEND_KEY: FakeCore(),
    },
)

if mode == "crash":
    now = time.time()
    is_edit = crash_point == "edit_after_bot_accept_with_old_reply_id"
    if is_edit:
        reply_index.remember(-2001, 7700, 8888, now=now)
        asyncio.run(reply_index.aflush())
    queue.enqueue(
        chat_id=-2001,
        message_id=7700,
        chat_type="supergroup",
        plain="今汐崩溃恢复测试正文",
        html=None,
        is_edit=is_edit,
        update_id=700,
        message_date_ts=now,
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )

    orig_begin = queue.begin_delivery
    def hooked_begin(*args, **kwargs):
        if crash_point == "before_delivering_persist":
            os._exit(99)
        res = orig_begin(*args, **kwargs)
        if crash_point == "after_delivering_persist_before_bot":
            os._exit(99)
        return res
    queue.begin_delivery = hooked_begin

    orig_remember = reply_index.remember_many
    def hooked_remember(*args, **kwargs):
        orig_remember(*args, **kwargs)
        # Force synchronous flush to disk before simulating crash after reply_index save.
        reply_index._write_payload_recording(reply_index._build_payload())
        if crash_point == "after_partial_reply_index_save" and not kwargs.get("complete", True):
            os._exit(99)
        if crash_point == "after_full_reply_index_save_before_complete" and kwargs.get("complete", True):
            os._exit(99)
    reply_index.remember_many = hooked_remember

    asyncio.run(queue.process_once(lambda t: execute_queued_channel_task(app, t)))
    sys.exit(0)
else:
    # Restart mode: drain any due tasks once and report final queue state.
    processed = asyncio.run(queue.process_once(lambda t: execute_queued_channel_task(app, t)))
    asyncio.run(reply_index.aflush())
    print(json.dumps({
        "processed": processed,
        "unknown": queue.has_delivery_unknown(-2001, 7700),
        "completed": queue.stats().completed,
        "pending": queue.stats().pending,
    }))
""",
        encoding="utf-8",
    )

    state_dir = tmp_path / f"state_{crash_point}"
    state_dir.mkdir()
    env = os.environ.copy()
    repo_root = os.path.dirname(os.path.dirname(__file__))
    extra_paths = [os.path.join(repo_root, "src")]
    if env.get("PYTHONPATH"):
        extra_paths.append(env["PYTHONPATH"])
    env["PYTHONPATH"] = os.pathsep.join(extra_paths)

    try:
        # Phase 1: run subprocess until forced os._exit(99).
        p1 = subprocess.run(
            [
                sys.executable,
                str(worker_script),
                "crash",
                crash_point,
                str(state_dir),
                f"http://127.0.0.1:{port}",
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
            check=False,
        )
        assert p1.returncode == 99, f"expected hard exit 99, got {p1.returncode}: {p1.stderr}"
        with lock:
            calls_after_crash = len(bot_calls)
        assert calls_after_crash == expected_first_bot_calls

        # Phase 2: fresh restarted process loads disk state and tries to drain queue.
        p2 = subprocess.run(
            [
                sys.executable,
                str(worker_script),
                "restart",
                crash_point,
                str(state_dir),
                f"http://127.0.0.1:{port}",
            ],
            env=env,
            capture_output=True,
            text=True,
            timeout=20,
            check=True,
        )
        summary = json.loads(p2.stdout.strip())
        with lock:
            restart_calls = len(bot_calls) - calls_after_crash
        assert restart_calls == expected_restart_bot_calls
        assert summary["unknown"] is expected_unknown_after_restart
        assert summary["completed"] == expected_completed_after_restart
        assert summary["pending"] == 0
    finally:
        server.shutdown()
        server.server_close()


def test_t2_active_delivering_never_pruned_and_blocks_supersede_promotion(tmp_path):
    now = [1000.0]
    storage = tmp_path / "active_delivering_supersede.db"
    queue = ChannelTaskQueue(
        max_size=4,
        ttl_seconds=60.0,
        post_max_age_seconds=300.0,
        base_backoff_seconds=0.0,
        storage_path=storage,
        clock=lambda: now[0],
    )
    task = queue.enqueue(
        chat_id=-2001,
        message_id=6700,
        chat_type="supergroup",
        plain="ORIGINAL_BODY_SECRET",
        html=None,
        is_edit=False,
        update_id=10,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )
    assert task is not None
    leased = queue.lease_due(now=now[0])
    assert leased is task
    started = queue.begin_delivery(
        chat_id=-2001,
        message_id=6700,
        is_edit=False,
        update_id=10,
        message_date_ts=now[0],
        expected_chunks=1,
        lease_id=leased.lease_id,
        source="queue",
        now=now[0],
    )
    assert started.ok is True

    # Newer edit arrives while DELIVERING (with a longer TTL).
    now[0] = 1020.0
    queue.enqueue(
        chat_id=-2001,
        message_id=6700,
        chat_type="supergroup",
        plain="NEWER_EDIT_WHILE_DELIVERING",
        html=None,
        is_edit=True,
        update_id=11,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )
    assert queue.get_buffered_supersede(-2001, 6700) is not None

    # Advance past original task's queue TTL (1060): prune_expired must NOT drop
    # active DELIVERING and must NOT promote buffered supersede while DELIVERING.
    now[0] = 1070.0
    queue.prune_expired(now=now[0])
    assert queue._next_wait_seconds(60) == 10  # only the newer edit is due
    active_rec = queue.get_delivery_record(-2001, 6700, now=now[0])
    assert active_rec is not None
    assert active_rec.state == ChannelTaskState.DELIVERING
    assert leased.plain == ""  # expired in-memory body wiped for privacy
    assert queue.get_buffered_supersede(-2001, 6700) is not None
    assert queue.lease_due(now=now[0]) is None
    # Explicit _promote_supersede also defers while DELIVERING.
    assert queue._promote_supersede((-2001, 6700), now=now[0]) is False
    assert queue.get_buffered_supersede(-2001, 6700) is not None

    # Even past post_max_age_seconds while DELIVERING is still active, record stays until settled.
    now[0] = 1400.0
    queue.prune_expired(now=now[0])
    assert queue.get_delivery_record(-2001, 6700, now=now[0]) is not None
    assert queue.get_delivery_record(-2001, 6700, now=now[0]).state == ChannelTaskState.DELIVERING

    assert queue._next_wait_seconds(60) == 60
    assert queue._next_wait_seconds(60, expiry_only=True) == 60

    # Part 2: When DELIVERING settles cleanly via complete(), non-expired supersede promotes.
    now2 = [2000.0]
    queue2 = ChannelTaskQueue(
        max_size=4,
        ttl_seconds=60.0,
        post_max_age_seconds=300.0,
        base_backoff_seconds=0.0,
        clock=lambda: now2[0],
    )
    t2 = queue2.enqueue(
        chat_id=-2001,
        message_id=6705,
        chat_type="supergroup",
        plain="v1",
        html=None,
        is_edit=False,
        update_id=20,
        message_date_ts=now2[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )
    l2 = queue2.lease_due(now=now2[0])
    assert l2 is t2
    assert queue2.begin_delivery(
        chat_id=-2001,
        message_id=6705,
        is_edit=False,
        update_id=20,
        message_date_ts=now2[0],
        expected_chunks=1,
        lease_id=l2.lease_id,
        source="queue",
        now=now2[0],
    ).ok
    queue2.enqueue(
        chat_id=-2001,
        message_id=6705,
        chat_type="supergroup",
        plain="v2-edit",
        html=None,
        is_edit=True,
        update_id=21,
        message_date_ts=now2[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )
    assert queue2._promote_supersede((-2001, 6705), now=now2[0]) is False
    queue2.complete(-2001, 6705, now=now2[0], lease_id=l2.lease_id)
    promoted = queue2.get(-2001, 6705)
    assert promoted is not None
    assert promoted.state == ChannelTaskState.PENDING
    assert promoted.update_id == 21


def test_t2_edit_buffered_during_delivery_is_blocked_or_promoted_after_restart(tmp_path):
    import json
    import sqlite3
    from wuwaterm_telegram.channel_queue import export_queue_to_legacy_json

    now = [4000.0]
    queue_path = tmp_path / "buffered_edits.db"
    reply_path = tmp_path / "buffered_replies.json"
    queue = ChannelTaskQueue(
        max_size=8,
        ttl_seconds=3600.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=0.0,
        storage_path=queue_path,
        clock=lambda: now[0],
    )

    # Post 6710: enters DELIVERING and then receives a newer buffered edit.
    t_del = queue.enqueue(
        chat_id=-2001,
        message_id=6710,
        chat_type="supergroup",
        plain="POST_6710_ORIGINAL",
        html=None,
        is_edit=False,
        update_id=100,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )
    l_del = queue.lease_due(now=now[0])
    assert l_del is t_del
    assert queue.begin_delivery(
        chat_id=-2001,
        message_id=6710,
        is_edit=False,
        update_id=100,
        message_date_ts=now[0],
        expected_chunks=1,
        lease_id=l_del.lease_id,
        source="queue",
        now=now[0],
    ).ok
    queue.enqueue(
        chat_id=-2001,
        message_id=6710,
        chat_type="supergroup",
        plain="POST_6710_BUFFERED_EDIT",
        html=None,
        is_edit=True,
        update_id=101,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )

    # Post 6711: stays in TRANSLATING (never called Bot API) and receives a newer buffered edit.
    t_tr = queue.enqueue(
        chat_id=-2001,
        message_id=6711,
        chat_type="supergroup",
        plain="POST_6711_ORIGINAL",
        html=None,
        is_edit=False,
        update_id=200,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )
    l_tr = queue.lease_due(now=now[0])
    assert l_tr is t_tr
    queue.enqueue(
        chat_id=-2001,
        message_id=6711,
        chat_type="supergroup",
        plain="POST_6711_BUFFERED_EDIT",
        html=None,
        is_edit=True,
        update_id=201,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
        initial_delay_seconds=0.0,
    )

    with sqlite3.connect(queue_path) as conn:
        assert conn.execute("PRAGMA user_version").fetchone()[0] == 1
        assert [r[0] for r in conn.execute("SELECT message_id FROM delivery_records").fetchall()] == [6710]
        assert sorted(
            r[0]
            for r in conn.execute("SELECT message_id FROM queue_tasks WHERE slot='supersede'").fetchall()
        ) == [6710, 6711]

    original_db_bytes = queue_path.read_bytes()
    exported_json_path = tmp_path / "exported_snapshot.json"
    export_queue_to_legacy_json(queue_path, exported_json_path)
    original_payload = exported_json_path.read_text(encoding="utf-8")

    # Recovery without a complete reply -> 6710 becomes DELIVERY_UNKNOWN
    # and its buffered edit is blocked & wiped (never auto-sent).
    copy_unknown = tmp_path / "reload_unknown.db"
    copy_unknown.write_bytes(original_db_bytes)
    reloaded_unknown = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        storage_path=copy_unknown,
        clock=lambda: now[0] + 1.0,
    )
    assert reloaded_unknown.has_delivery_unknown(-2001, 6710) is True
    assert reloaded_unknown.get(-2001, 6710) is None
    assert reloaded_unknown.get(-2001, 6711) is not None
    assert reloaded_unknown.get(-2001, 6711).update_id == 201
    assert b"POST_6710_BUFFERED_EDIT" not in _queue_disk_bytes(copy_unknown)

    # Recovery WITH a complete reply in reply_index -> 6710 original
    # reconciles to COMPLETED, so its buffered edit safely promotes!
    reply_index = ChannelReplyIndex(
        ttl_seconds=86400.0, storage_path=reply_path, clock=lambda: now[0]
    )
    reply_index.remember_many(
        -2001, 6710, (9710,), complete=True, expected_chunks=1, now=now[0]
    )
    copy_complete = tmp_path / "reload_complete.db"
    copy_complete.write_bytes(original_db_bytes)
    reloaded_complete = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        storage_path=copy_complete,
        reply_index=reply_index,
        clock=lambda: now[0] + 1.0,
    )
    assert reloaded_complete.has_delivery_unknown(-2001, 6710) is False
    assert reloaded_complete.stats().completed == 1
    promoted_edit = reloaded_complete.get(-2001, 6710)
    assert promoted_edit is not None
    assert promoted_edit.is_edit is True
    assert promoted_edit.update_id == 101

    # 0.19.1 wrote that edit under `delivery_supersede`; legacy JSON migration keeps it.
    old = json.loads(original_payload)
    old["delivery_supersede"] = [r for r in old["supersede"] if r["message_id"] == 6710]
    old["supersede"] = [r for r in old["supersede"] if r["message_id"] != 6710]
    copy_old = tmp_path / "reload_0_19_1.json"
    copy_old.write_text(json.dumps(old), encoding="utf-8")
    reloaded_old = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        storage_path=copy_old,
        reply_index=reply_index,
        clock=lambda: now[0] + 1.0,
    )
    assert reloaded_old.get(-2001, 6710).update_id == 101


@pytest.mark.parametrize(
    "raw_content,expected_error",
    [
        ("{corrupt json", "persistence_corrupt_json"),
        (f'{{"version":1,"tasks":[{{"expires_at":{"9" * 5000}}}]}}', "persistence_corrupt_json"),
        ('{"version":99,"tasks":[]}', "persistence_invalid_schema"),
        ('{"version":1,"tasks":{}}', "persistence_invalid_tasks"),
        ('{"version":1,"tasks":[],"deliveries":[{"bad":"row"}]}', "persistence_invalid_deliveries"),
    ],
)
def test_t2_corrupt_queue_file_fails_closed_preserves_file_and_blocks_delivery(
    sample_db, tmp_path, raw_content, expected_error
):
    # First-boot empty directory (missing file) MUST NOT lock.
    fresh_queue = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        storage_path=tmp_path / "nonexistent_queue.json",
    )
    assert fresh_queue.is_persistence_corrupt() is False
    assert fresh_queue.stats().persistence_corrupt is False

    # Existing corrupt/invalid file fails closed and preserves original bytes untouched.
    corrupt_path = tmp_path / "channel_queue.json"
    corrupt_path.write_text(raw_content, encoding="utf-8")

    queue = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        storage_path=corrupt_path,
    )
    assert queue.is_persistence_corrupt() is True
    assert queue.persistence_error() == expected_error
    assert corrupt_path.read_text(encoding="utf-8") == raw_content

    # Queue operations fail closed and never overwrite the corrupt file.
    assert (
        queue.enqueue(
            chat_id=-2001,
            message_id=6801,
            chat_type="supergroup",
            plain="今汐",
            html=None,
            is_edit=False,
            update_id=1,
            message_date_ts=time.time(),
            length_limit=4096,
            reason="timeout",
        )
        is None
    )
    assert queue.lease_due() is None
    start_res = queue.begin_delivery(
        chat_id=-2001,
        message_id=6801,
        is_edit=False,
        update_id=1,
        message_date_ts=time.time(),
        expected_chunks=1,
        source="direct",
    )
    assert start_res.ok is False
    assert start_res.reason == "persistence_corrupt"
    assert queue.discard_delivery_unknown(-2001, 6801) == (False, "persistence_corrupt")
    asyncio.run(queue.stop())
    assert corrupt_path.read_text(encoding="utf-8") == raw_content

    # Direct channel post (even exact dictionary hit) is blocked with 0 channel sends.
    bot = _FakeBot()
    context = _make_context(sample_db, bot=bot, queue=queue)
    msg = _FakeMessage(6802, "今汐")
    msg.text_html = None
    upd = SimpleNamespace(
        update_id=2,
        effective_message=msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    asyncio.run(channel_post_handler(upd, context))
    assert msg.replies == []
    assert not any(chat_id == -2001 for chat_id, _, _, _ in bot.sent)

    # /status surfaces corrupt state without leaking filesystem paths.
    status_msg = _FakeMessage(6803, "/status")
    status_upd = SimpleNamespace(
        effective_message=status_msg,
        effective_chat=SimpleNamespace(id=11, type="private"),
        effective_user=SimpleNamespace(id=11),
    )
    asyncio.run(status_command(status_upd, context))
    reply = status_msg.replies[0][0]
    assert f"Channel queue persistence health: corrupt ({expected_error})" in reply
    assert str(tmp_path) not in reply
    assert corrupt_path.name not in reply

    # Explicit owner recovery archives corrupt file as backup and unlocks delivery.
    ok, reset_status = queue.reset_corrupt_persistence(backup=True)
    assert ok is True and reset_status == "reset"
    assert queue.is_persistence_corrupt() is False
    backups = list(tmp_path.glob("channel_queue.json.corrupt.*.bak"))
    assert len(backups) == 1
    assert backups[0].read_text(encoding="utf-8") == raw_content
    asyncio.run(channel_post_handler(upd, context))
    assert len(msg.replies) == 1


def _valid_task_row(msg_id: int, state: str = "pending", now: float = 5000.0) -> dict:
    return {
        "task_id": f"-2001:{msg_id}:1",
        "chat_id": -2001,
        "message_id": msg_id,
        "chat_type": "supergroup",
        "plain": f"BODY_{msg_id}",
        "html": None,
        "is_edit": False,
        "update_id": msg_id,
        "message_date_ts": now,
        "length_limit": 4096,
        "state": state,
        "attempts": 0,
        "created_at": now,
        "updated_at": now,
        "next_attempt_at": now,
        "expires_at": now + 3600.0,
        "last_reason": "timeout",
    }


def _valid_delivery_row(
    msg_id: int, state: str = "delivery_unknown", now: float = 5000.0
) -> dict:
    return {
        "chat_id": -2001,
        "message_id": msg_id,
        "state": state,
        "is_edit": True,
        "update_id": msg_id,
        "message_date_ts": now,
        "recorded_at": now,
        "updated_at": now,
        "expires_at": now + 86400.0,
        "reason": "TimedOut",
        "expected_chunks": 1,
        "source": "queue",
        "chat_type": "supergroup",
        "length_limit": 4096,
    }


@pytest.mark.parametrize(
    "case_name,payload_factory,expected_error",
    [
        (
            "task_terminal_completed",
            lambda: {
                "version": 1,
                "tasks": [_valid_task_row(6900, "pending"), _valid_task_row(6901, "completed")],
            },
            "persistence_invalid_tasks",
        ),
        (
            "task_terminal_failed",
            lambda: {"version": 1, "tasks": [_valid_task_row(6901, "failed")]},
            "persistence_invalid_tasks",
        ),
        (
            "task_terminal_expired",
            lambda: {"version": 1, "tasks": [_valid_task_row(6901, "expired")]},
            "persistence_invalid_tasks",
        ),
        (
            "task_invalid_delivery_unknown_in_tasks",
            lambda: {"version": 1, "tasks": [_valid_task_row(6901, "delivery_unknown")]},
            "persistence_invalid_tasks",
        ),
        (
            "task_invalid_delivering_in_tasks",
            lambda: {"version": 1, "tasks": [_valid_task_row(6901, "delivering")]},
            "persistence_invalid_tasks",
        ),
        (
            "task_unknown_state",
            lambda: {"version": 1, "tasks": [_valid_task_row(6901, "mystery_state")]},
            "persistence_invalid_tasks",
        ),
        (
            "task_missing_state",
            lambda: {
                "version": 1,
                "tasks": [{k: v for k, v in _valid_task_row(6901).items() if k != "state"}],
            },
            "persistence_invalid_tasks",
        ),
        (
            "task_not_dict",
            lambda: {"version": 1, "tasks": [_valid_task_row(6900), "not_a_dict"]},
            "persistence_invalid_tasks",
        ),
        (
            "task_missing_plain",
            lambda: {
                "version": 1,
                "tasks": [{k: v for k, v in _valid_task_row(6901).items() if k != "plain"}],
            },
            "persistence_invalid_tasks",
        ),
        (
            "task_bool_chat_id",
            lambda: {
                "version": 1,
                "tasks": [{**_valid_task_row(6901), "chat_id": True}],
            },
            "persistence_invalid_tasks",
        ),
        (
            "supersede_terminal_completed",
            lambda: {
                "version": 1,
                "tasks": [_valid_task_row(6900, "pending")],
                "supersede": [_valid_task_row(6901, "completed")],
            },
            "persistence_invalid_supersede",
        ),
        (
            "supersede_delivery_unknown_state",
            lambda: {
                "version": 1,
                "tasks": [],
                "supersede": [_valid_task_row(6901, "delivery_unknown")],
            },
            "persistence_invalid_supersede",
        ),
        (
            "supersede_in_flight_state",
            lambda: {
                "version": 1,
                "tasks": [],
                "supersede": [_valid_task_row(6901, "in_flight")],
            },
            "persistence_invalid_supersede",
        ),
        (
            "supersede_missing_required_field",
            lambda: {
                "version": 1,
                "tasks": [_valid_task_row(6900, "pending")],
                "supersede": [{"state": "pending", "chat_id": -2001}],
            },
            "persistence_invalid_supersede",
        ),
        (
            "supersede_not_dict",
            lambda: {"version": 1, "tasks": [], "supersede": [123]},
            "persistence_invalid_supersede",
        ),
        (
            "delivery_supersede_invalid_state",
            lambda: {
                "version": 1,
                "tasks": [_valid_task_row(6900, "pending")],
                "delivery_supersede": [_valid_task_row(6901, "failed")],
            },
            "persistence_invalid_delivery_supersede",
        ),
        (
            "delivery_supersede_missing_field",
            lambda: {
                "version": 1,
                "tasks": [],
                "delivery_supersede": [{"state": "pending", "chat_id": -2001}],
            },
            "persistence_invalid_delivery_supersede",
        ),
        (
            "delivery_missing_state",
            lambda: {
                "version": 1,
                "tasks": [],
                "deliveries": [{"chat_id": -2001, "message_id": 6901}],
            },
            "persistence_invalid_deliveries",
        ),
        (
            "version_bool_true",
            lambda: {"version": True, "tasks": []},
            "persistence_invalid_schema",
        ),
        (
            "version_float_1_0",
            lambda: {"version": 1.0, "tasks": []},
            "persistence_invalid_schema",
        ),
        (
            "task_missing_is_edit",
            lambda: {
                "version": 1,
                "tasks": [{k: v for k, v in _valid_task_row(6901).items() if k != "is_edit"}],
            },
            "persistence_invalid_tasks",
        ),
        (
            "supersede_missing_is_edit",
            lambda: {
                "version": 1,
                "tasks": [],
                "supersede": [{k: v for k, v in _valid_task_row(6901).items() if k != "is_edit"}],
            },
            "persistence_invalid_supersede",
        ),
        (
            "delivery_supersede_missing_is_edit",
            lambda: {
                "version": 1,
                "tasks": [],
                "delivery_supersede": [
                    {k: v for k, v in _valid_task_row(6901).items() if k != "is_edit"}
                ],
            },
            "persistence_invalid_delivery_supersede",
        ),
        (
            "delivery_missing_is_edit",
            lambda: {
                "version": 1,
                "tasks": [],
                "deliveries": [
                    {k: v for k, v in _valid_delivery_row(6901).items() if k != "is_edit"}
                ],
            },
            "persistence_invalid_deliveries",
        ),
        (
            "delivery_missing_expires_at",
            lambda: {
                "version": 1,
                "tasks": [],
                "deliveries": [
                    {k: v for k, v in _valid_delivery_row(6901).items() if k != "expires_at"}
                ],
            },
            "persistence_invalid_deliveries",
        ),
        (
            "delivery_missing_recorded_at",
            lambda: {
                "version": 1,
                "tasks": [],
                "deliveries": [
                    {k: v for k, v in _valid_delivery_row(6901).items() if k != "recorded_at"}
                ],
            },
            "persistence_invalid_deliveries",
        ),
        (
            "task_overflow_int_expires_at",
            lambda: {
                "version": 1,
                "tasks": [{**_valid_task_row(6901), "expires_at": 10**400}],
            },
            "persistence_invalid_tasks",
        ),
        (
            "delivery_overflow_int_message_date_ts",
            lambda: {
                "version": 1,
                "tasks": [],
                "deliveries": [{**_valid_delivery_row(6901), "message_date_ts": 10**400}],
            },
            "persistence_invalid_deliveries",
        ),
    ],
)
def test_t2_corrupt_task_and_supersede_rows_fail_closed(
    tmp_path, case_name, payload_factory, expected_error
):
    import json

    now = 5001.0
    path = tmp_path / f"queue_{case_name}.json"
    original_raw = json.dumps(payload_factory(), ensure_ascii=False)
    path.write_text(original_raw, encoding="utf-8")

    # Even when reply_index already holds a complete original reply for 6901,
    # a corrupt row (e.g. missing `is_edit`) MUST fail closed instead of being
    # defaulted to is_edit=False and falsely cleared as completed.
    reply_index = ChannelReplyIndex(ttl_seconds=86400.0, clock=lambda: now)
    reply_index.remember_many(-2001, 6901, (9901,), complete=True, expected_chunks=1, now=now)

    queue = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        storage_path=path,
        reply_index=reply_index,
        clock=lambda: now,
    )
    assert queue.is_persistence_corrupt() is True
    assert queue.persistence_error() == expected_error
    # Corrupt file MUST NOT be overwritten or silently stripped on load or stop.
    assert path.read_text(encoding="utf-8") == original_raw
    # Nothing from earlier valid rows may leak into active queue/counts.
    stats = queue.stats()
    assert stats.pending == 0
    assert stats.delivery_unknown == 0
    assert stats.completed == 0
    assert queue.lease_due(now=now) is None
    assert (
        queue.begin_delivery(
            chat_id=-2001,
            message_id=6900,
            is_edit=False,
            update_id=1,
            message_date_ts=now,
            expected_chunks=1,
            source="direct",
            now=now,
        ).reason
        == "persistence_corrupt"
    )
    asyncio.run(queue.stop())
    assert path.read_text(encoding="utf-8") == original_raw


def test_telegram_deadline_survives_initial_and_queued_delivery(monkeypatch, sample_db):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
    now = [2000.0]
    queue = ChannelTaskQueue(base_backoff_seconds=2, ttl_seconds=500, clock=lambda: now[0])
    bot = _FakeBot()
    context = _make_context(sample_db, bot=bot, queue=queue)
    context.application.bot = bot
    message = _FakeMessage(5100, "今汐技能说明文本")
    update = SimpleNamespace(
        update_id=5100, effective_message=message,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"), effective_user=None,
    )
    attempts = []

    async def translate(self, text, *, before_llm_call=None, **kwargs):
        if before_llm_call:
            before_llm_call()
        return "Recovered translation."

    async def limited(*args, **kwargs):
        attempts.append(now[0])
        raise RetryAfter([90, 0, 30][len(attempts) - 1])

    monkeypatch.setattr(SentenceTranslator, "translate_async", translate)
    monkeypatch.setattr(message, "reply_text", limited)
    monkeypatch.setattr(bot, "send_message", limited)
    asyncio.run(channel_post_handler(update, context))
    assert attempts == [2000]
    assert queue.get(-2001, 5100).next_attempt_at == 2090

    def drain():
        asyncio.run(queue.process_once(lambda t: execute_queued_channel_task(context.application, t)))

    now[0] = 2089
    drain()
    assert attempts == [2000]
    now[0] = 2090
    drain()
    assert attempts == [2000, 2090, 2090]
    assert queue.get(-2001, 5100).next_attempt_at == 2120


def test_newer_edits_keep_retry_deadlines_across_promotion_and_restart(tmp_path):
    now = [1000.0]
    options = dict(storage_path=tmp_path / "edits.db", clock=lambda: now[0], ttl_seconds=600)
    queue = ChannelTaskQueue(**options)

    def edit(version, delay):
        return queue.enqueue(
            chat_id=-2001, message_id=7100, chat_type="channel", plain=str(version),
            html=None, is_edit=True, update_id=version, message_date_ts=1000.0,
            length_limit=4096, reason="rate_limited", initial_delay_seconds=delay,
        )

    first = edit(1, 0)
    assert first is not None and queue.lease_due() is first
    edit(2, 90)
    edit(3, 2)
    queue.fail_or_requeue(-2001, 7100, reason="rate_limited", min_delay_seconds=75)
    assert queue.lease_due() is None
    edit(4, 1)
    queue = ChannelTaskQueue(**options)
    now[0] += 89
    assert queue.lease_due() is None
    now[0] += 1
    last = queue.lease_due()
    assert last is not None and last.update_id == 4
    edit(5, 1)
    queue.fail_or_requeue(-2001, 7100, reason="rate_limited", min_delay_seconds=120)
    now[0] += 119
    assert queue.lease_due() is None
    now[0] += 1
    assert queue.lease_due().update_id == 5


# ---------------------------------------------------------------------------
# 7. SQLite queue: migration, secure_delete, corrupt WAL & zero idle polling
# ---------------------------------------------------------------------------


def test_sqlite_queue_migrates_legacy_json_once_and_fails_closed_on_corrupt_legacy_json(
    tmp_path,
):
    import json

    now = [6000.0]
    legacy_json = tmp_path / "channel_queue.json"
    db_path = tmp_path / "channel_queue.db"
    payload = {
        "version": 1,
        "tasks": [
            _valid_task_row(7201, "pending", now=now[0]),
            _valid_task_row(7202, "translating", now=now[0]),
        ],
        "supersede": [
            {**_valid_task_row(7202, "pending", now=now[0]), "update_id": 9000, "plain": "EDIT_7202"},
            {**_valid_task_row(7203, "pending", now=now[0]), "plain": "BLOCKED_BY_DELIVERING"},
        ],
        "deliveries": [
            _valid_delivery_row(7203, "delivering", now=now[0]),
            _valid_delivery_row(7204, "delivery_unknown", now=now[0]),
        ],
    }
    legacy_json.write_text(json.dumps(payload), encoding="utf-8")

    # Opening channel_queue.db migrates channel_queue.json once and renames it.
    queue = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        storage_path=db_path,
        clock=lambda: now[0] + 1.0,
    )
    try:
        assert queue.is_persistence_corrupt() is False
        assert db_path.exists()
        assert not legacy_json.exists()
        backups = list(tmp_path.glob("channel_queue.json.migrated.*.bak"))
        assert len(backups) == 1
        if os.name == "posix":
            assert stat.S_IMODE(db_path.stat().st_mode) == 0o600
            assert stat.S_IMODE(backups[0].stat().st_mode) == 0o600

        # Active tasks migrated as PENDING; newer supersede replaced older task.
        t1 = queue.get(-2001, 7201)
        t2 = queue.get(-2001, 7202)
        assert t1 is not None and t1.state == ChannelTaskState.PENDING
        assert t2 is not None and t2.state == ChannelTaskState.PENDING and t2.plain == "EDIT_7202"
        # DELIVERING converted to DELIVERY_UNKNOWN and blocked its buffered supersede.
        assert queue.has_delivery_unknown(-2001, 7203) is True
        assert queue.has_delivery_unknown(-2001, 7204) is True
        assert queue.get(-2001, 7203) is None
        assert b"BLOCKED_BY_DELIVERING" not in _queue_disk_bytes(db_path)
    finally:
        queue.close()

    # Corrupt legacy JSON when DB does not exist fails closed without creating DB or modifying JSON.
    bad_dir = tmp_path / "bad_legacy"
    bad_dir.mkdir()
    bad_json = bad_dir / "channel_queue.json"
    bad_db = bad_dir / "channel_queue.db"
    bad_raw = '{"version":1,"tasks":[{"bad":true}]}'
    bad_json.write_text(bad_raw, encoding="utf-8")

    locked = ChannelTaskQueue(post_max_age_seconds=86400.0, storage_path=bad_db)
    try:
        assert locked.is_persistence_corrupt() is True
        assert locked.persistence_error() == "persistence_invalid_tasks"
        assert not bad_db.exists()
        assert bad_json.read_text(encoding="utf-8") == bad_raw
    finally:
        locked.close()


def test_sqlite_queue_secure_delete_erases_body_bytes_on_complete_unknown_and_expiry(
    tmp_path,
):
    now = [7000.0]
    db_path = tmp_path / "secure_delete.db"
    queue = ChannelTaskQueue(
        max_size=8,
        ttl_seconds=60.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=0.0,
        storage_path=db_path,
        clock=lambda: now[0],
    )
    sentinels = {
        7301: "SENTINEL_COMPLETE_BODY_ALPHA_98765",
        7302: "SENTINEL_UNKNOWN_BODY_BETA_54321",
        7303: "SENTINEL_EXPIRED_BODY_GAMMA_11223",
    }
    try:
        for mid, body in sentinels.items():
            t = queue.enqueue(
                chat_id=-2001,
                message_id=mid,
                chat_type="supergroup",
                plain=body,
                html=f"<b>{body}</b>",
                is_edit=False,
                update_id=mid,
                message_date_ts=now[0],
                length_limit=4096,
                reason="timeout",
                initial_delay_seconds=0.0,
            )
            assert t is not None

        # Confirm bodies were actually written to disk before transitions.
        before_bytes = _queue_disk_bytes(db_path)
        for body in sentinels.values():
            assert body.encode("utf-8") in before_bytes

        # 1) Complete post 7301
        l1 = queue.lease_due(now=now[0])
        assert l1 is not None and l1.message_id == 7301
        assert queue.begin_delivery(
            chat_id=-2001,
            message_id=7301,
            is_edit=False,
            update_id=7301,
            message_date_ts=now[0],
            expected_chunks=1,
            lease_id=l1.lease_id,
            source="queue",
            now=now[0],
        ).ok
        assert list(tmp_path.iterdir()) == [db_path]
        assert sentinels[7301].encode() not in _queue_disk_bytes(db_path)
        queue.complete(-2001, 7301, now=now[0], lease_id=l1.lease_id)

        # 2) Mark post 7302 delivery_unknown
        l2 = queue.lease_due(now=now[0])
        assert l2 is not None and l2.message_id == 7302
        assert queue.begin_delivery(
            chat_id=-2001,
            message_id=7302,
            is_edit=False,
            update_id=7302,
            message_date_ts=now[0],
            expected_chunks=1,
            lease_id=l2.lease_id,
            source="queue",
            now=now[0],
        ).ok
        assert queue.mark_delivery_unknown(
            -2001, 7302, reason="TimedOut", lease_id=l2.lease_id, now=now[0]
        )

        assert list(tmp_path.iterdir()) == [db_path]
        assert sentinels[7302].encode() not in _queue_disk_bytes(db_path)

        # 3) Expire post 7303
        now[0] += 120.0
        assert queue.prune_expired(now=now[0]) >= 1

        assert list(tmp_path.iterdir()) == [db_path]
        after_bytes = _queue_disk_bytes(db_path)
        for body in sentinels.values():
            assert body.encode("utf-8") not in after_bytes
        assert queue.has_delivery_unknown(-2001, 7302, now=now[0]) is True
    finally:
        queue.close()


@pytest.mark.parametrize("suffix", ["", "-wal", "-journal"])
def test_empty_db_or_orphan_journal_locks_queue(tmp_path, suffix):
    db = tmp_path / "queue.db"
    target = Path(f"{db}{suffix}")
    target.write_bytes(b"journal" if suffix else b"")
    queue = ChannelTaskQueue(storage_path=db)
    try:
        assert queue.persistence_error() == "persistence_corrupt_db"
        assert target.exists() and db.exists() == (not suffix)
        assert queue.reset_corrupt_persistence() == (True, "reset")
        assert len(list(tmp_path.glob(f"{target.name}.corrupt.*.bak"))) == 1
    finally:
        queue.close()


def _legacy_wal_snapshot(db_path):
    # Copy while the writer is open so both records still live only in the WAL.
    src = db_path.parent / "old" / "queue.db"
    queue = ChannelTaskQueue(storage_path=src, clock=lambda: 8000.0)
    try:
        assert queue._conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        assert queue.enqueue(
            chat_id=-2001, message_id=7401, chat_type="supergroup", plain="ACTIVE_WAL_ROW",
            html=None, is_edit=False, update_id=1, message_date_ts=8000.0,
            length_limit=4096, reason="timeout",
        )
        assert queue.mark_delivery_unknown(-2001, 7402, reason="timeout")
        db_path.write_bytes(src.read_bytes())
        Path(f"{db_path}-wal").write_bytes(Path(f"{src}-wal").read_bytes())
    finally:
        queue.close()


def test_sqlite_queue_upgrades_live_v0209_wal(tmp_path):
    db = tmp_path / "queue.db"
    _legacy_wal_snapshot(db)
    queue = ChannelTaskQueue(storage_path=db, clock=lambda: 8000.0)
    try:
        assert queue._conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
        assert queue.get(-2001, 7401).plain == "ACTIVE_WAL_ROW"
        assert queue.has_delivery_unknown(-2001, 7402)
        assert b"ACTIVE_WAL_ROW" in _queue_disk_bytes(db)
    finally:
        queue.close()


@pytest.mark.parametrize("damage", ["commit_body", "commit_salt", "middle_salt"])
def test_sqlite_queue_corrupt_wal_fails_closed_and_reset_backs_up_all_sidecars(tmp_path, damage):
    now = [8000.0]
    wal_dir = tmp_path / "corrupt_wal_case"
    wal_dir.mkdir()
    db_path = wal_dir / "channel_queue.db"
    _legacy_wal_snapshot(db_path)
    wal_path = Path(f"{db_path}-wal")
    wal_raw = bytearray(wal_path.read_bytes())
    frame_size = 24 + int.from_bytes(wal_raw[8:12], "big")
    assert len(wal_raw) >= 32 + 3 * frame_size
    offset = {"commit_body": -1, "commit_salt": -frame_size + 8, "middle_salt": 32 + frame_size + 8}
    wal_raw[offset[damage]] ^= 0xFF
    corrupt_wal_bytes = bytes(wal_raw)
    wal_path.write_bytes(corrupt_wal_bytes)
    Path(f"{db_path}-shm").write_bytes(b"shm-sidecar-bytes")

    locked_wal = ChannelTaskQueue(
        post_max_age_seconds=86400.0, storage_path=db_path, clock=lambda: now[0]
    )
    try:
        assert locked_wal.is_persistence_corrupt() is True
        assert locked_wal.persistence_error() == "persistence_corrupt_wal"
        assert locked_wal.begin_delivery(
            chat_id=-2001,
            message_id=7402,
            is_edit=False,
            update_id=2,
            message_date_ts=now[0],
            expected_chunks=1,
            source="direct",
            now=now[0],
        ).reason == "persistence_corrupt"
        # Corrupt sidecar preserved untouched.
        assert wal_path.read_bytes() == corrupt_wal_bytes

        # Owner reset backs up .db, .db-wal, and .db-shm together and creates a clean DB.
        ok, status = locked_wal.reset_corrupt_persistence(backup=True)
        assert ok is True and status == "reset"
        assert locked_wal.is_persistence_corrupt() is False
        assert len(list(wal_dir.glob("channel_queue.db.corrupt.*.bak"))) == 1
        assert len(list(wal_dir.glob("channel_queue.db-wal.corrupt.*.bak"))) == 1
        assert len(list(wal_dir.glob("channel_queue.db-shm.corrupt.*.bak"))) == 1
        assert (
            locked_wal.enqueue(
                chat_id=-2001,
                message_id=7403,
                chat_type="supergroup",
                plain="AFTER_RESET_OK",
                html=None,
                is_edit=False,
                update_id=3,
                message_date_ts=now[0],
                length_limit=4096,
                reason="timeout",
            )
            is not None
        )
    finally:
        locked_wal.close()


def test_sqlite_queue_corrupt_db_fails_closed_and_reset_backs_up_all_sidecars(tmp_path):
    now = [8000.0]
    db_dir = tmp_path / "corrupt_db_case"
    db_dir.mkdir()
    bad_db = db_dir / "channel_queue.db"
    bad_wal = Path(f"{bad_db}-wal")
    bad_shm = Path(f"{bad_db}-shm")
    bad_db.write_bytes(b"not a valid sqlite database file at all")
    bad_wal.write_bytes(b"")
    bad_shm.write_bytes(b"junk-shm")

    locked_db = ChannelTaskQueue(
        post_max_age_seconds=86400.0, storage_path=bad_db, clock=lambda: now[0]
    )
    try:
        assert locked_db.is_persistence_corrupt() is True
        assert locked_db.persistence_error() == "persistence_corrupt_db"
        ok, status = locked_db.reset_corrupt_persistence(backup=True)
        assert ok is True and status == "reset"
        assert len(list(db_dir.glob("channel_queue.db.corrupt.*.bak"))) == 1
        assert len(list(db_dir.glob("channel_queue.db-wal.corrupt.*.bak"))) == 1
        assert len(list(db_dir.glob("channel_queue.db-shm.corrupt.*.bak"))) == 1
    finally:
        locked_db.close()


def test_sqlite_queue_idle_scheduler_zero_polling_wakeups():
    async def exercise() -> None:
        queue = ChannelTaskQueue(
            max_size=4,
            ttl_seconds=60.0,
            base_backoff_seconds=0.0,
        )
        lease_calls = 0
        prune_calls = 0
        orig_lease = queue.lease_due
        orig_prune = queue.prune_expired

        def counted_lease(*, now=None):
            nonlocal lease_calls
            lease_calls += 1
            return orig_lease(now=now)

        def counted_prune(*, now=None):
            nonlocal prune_calls
            prune_calls += 1
            return orig_prune(now=now)

        queue.lease_due = counted_lease  # type: ignore[method-assign]
        queue.prune_expired = counted_prune  # type: ignore[method-assign]

        executed: list[int] = []
        done_event = asyncio.Event()

        async def executor(task):
            executed.append(task.message_id)
            done_event.set()
            return TaskExecutionOutcome("completed", "ok")

        # Even with a tiny poll_interval_seconds=0.05, idle queue must NOT poll.
        queue.start(executor, poll_interval_seconds=0.05)
        try:
            await asyncio.sleep(0.05)
            idle_lease_baseline = lease_calls
            idle_prune_baseline = prune_calls
            assert queue._next_wait_seconds(None) is None
            assert queue._next_wait_seconds(None, expiry_only=True) is None

            # Wait 6x the old poll interval while completely idle -> zero extra wakeups!
            await asyncio.sleep(0.30)
            assert lease_calls == idle_lease_baseline
            assert prune_calls == idle_prune_baseline

            # Enqueue with a short delay -> event-driven wakeup runs on exact deadline.
            queue.enqueue(
                chat_id=-2001,
                message_id=7501,
                chat_type="supergroup",
                plain="EVENT_DRIVEN_WAKEUP",
                html=None,
                is_edit=False,
                update_id=1,
                message_date_ts=time.time(),
                length_limit=4096,
                reason="timeout",
                initial_delay_seconds=0.05,
            )
            await asyncio.wait_for(done_event.wait(), timeout=2.0)
            assert executed == [7501]

            # After draining, returns to zero idle polling wakeups.
            await asyncio.sleep(0.05)
            post_lease = lease_calls
            post_prune = prune_calls
            await asyncio.sleep(0.25)
            assert lease_calls == post_lease
            assert prune_calls == post_prune
        finally:
            await queue.stop()
            queue.close()

    asyncio.run(exercise())


def test_sqlite_queue_durable_on_create_and_reopen(tmp_path):
    for _ in range(2):
        queue = ChannelTaskQueue(storage_path=tmp_path / "queue.db")
        try:
            assert queue._conn.execute("PRAGMA synchronous").fetchone()[0] == 3
            assert queue._conn.execute("PRAGMA journal_mode").fetchone()[0] == "delete"
            assert queue._conn.execute("PRAGMA secure_delete").fetchone()[0] == 1
        finally:
            queue.close()


def test_sqlite_queue_mark_unknown_write_failure_still_blocks_resend_and_flushes(tmp_path):
    now = [9000.0]
    db_path = tmp_path / "unknown_fail_block.db"
    queue = ChannelTaskQueue(
        post_max_age_seconds=86400.0, storage_path=db_path, clock=lambda: now[0]
    )
    try:
        assert queue.begin_delivery(
            chat_id=-2001,
            message_id=7601,
            is_edit=True,
            update_id=1,
            message_date_ts=now[0],
            expected_chunks=1,
            source="direct",
            now=now[0],
        ).ok

        # Simulate DB becoming read-only right when recording delivery_unknown.
        assert queue._conn is not None
        queue._conn.execute("PRAGMA query_only = ON")
        persisted = queue.mark_delivery_unknown(
            -2001, 7601, reason="TimedOut", now=now[0]
        )
        assert persisted is False

        # In-memory guard MUST keep blocking resends and stay visible to /status.
        assert queue.has_delivery_unknown(-2001, 7601, now=now[0]) is True
        rec = queue.get_delivery_unknown(-2001, 7601, now=now[0])
        assert rec is not None and rec.reason == "TimedOut"
        assert [r.message_id for r in queue.list_delivery_unknown(now=now[0])] == [7601]
        st = queue.stats()
        assert st.delivery_unknown == 1
        assert st.delivering == 0
        assert ("TimedOut", 1) in st.unknown_reasons
        assert (
            queue.begin_delivery(
                chat_id=-2001,
                message_id=7601,
                is_edit=False,
                update_id=2,
                message_date_ts=now[0],
                expected_chunks=1,
                source="direct",
                now=now[0],
            ).reason
            == "delivery_unknown_blocked"
        )

        # Once DB becomes writable again, same post MUST STILL be blocked and
        # the unknown tombstone is opportunistically flushed to SQLite.
        queue._conn.execute("PRAGMA query_only = OFF")
        assert (
            queue.begin_delivery(
                chat_id=-2001,
                message_id=7601,
                is_edit=False,
                update_id=3,
                message_date_ts=now[0],
                expected_chunks=1,
                source="direct",
                now=now[0],
            ).reason
            == "delivery_unknown_blocked"
        )
        assert queue._conn.execute("SELECT state FROM delivery_records").fetchone()[0] == "delivery_unknown"
    finally:
        queue.close()

    # Reopening from disk still blocks the post after flush.
    reopened = ChannelTaskQueue(
        post_max_age_seconds=86400.0, storage_path=db_path, clock=lambda: now[0] + 1.0
    )
    try:
        restored = reopened.get_delivery_unknown(-2001, 7601)
        assert restored is not None and restored.is_edit
        assert (restored.update_id, restored.expected_chunks) == (1, 1)
    finally:
        reopened.close()


def test_sqlite_queue_complete_scrubs_body_immediately_while_other_pending_remains(tmp_path):
    now = [9100.0]
    db_path = tmp_path / "scrub_with_pending.db"
    queue = ChannelTaskQueue(
        max_size=8,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=0.0,
        storage_path=db_path,
        clock=lambda: now[0],
    )
    sentinel_done = "COMPLETED_SENTINEL_MUST_BE_SCRUBBED_7701"
    sentinel_pending = "PENDING_SENTINEL_STAYS_QUEUED_7702"
    try:
        assert (
            queue.enqueue(
                chat_id=-2001,
                message_id=7701,
                chat_type="supergroup",
                plain=sentinel_done,
                html=f"<b>{sentinel_done}</b>",
                is_edit=False,
                update_id=1,
                message_date_ts=now[0],
                length_limit=4096,
                reason="timeout",
                initial_delay_seconds=0.0,
            )
            is not None
        )
        assert (
            queue.enqueue(
                chat_id=-2001,
                message_id=7702,
                chat_type="supergroup",
                plain=sentinel_pending,
                html=None,
                is_edit=False,
                update_id=2,
                message_date_ts=now[0],
                length_limit=4096,
                reason="timeout",
                initial_delay_seconds=60.0,
            )
            is not None
        )
        leased = queue.lease_due(now=now[0])
        assert leased is not None and leased.message_id == 7701
        assert queue.begin_delivery(
            chat_id=-2001,
            message_id=7701,
            is_edit=False,
            update_id=1,
            message_date_ts=now[0],
            expected_chunks=1,
            lease_id=leased.lease_id,
            source="queue",
            now=now[0],
        ).ok
        queue.complete(-2001, 7701, now=now[0], lease_id=leased.lease_id)

        assert queue.get(-2001, 7702) is not None
        raw = _queue_disk_bytes(db_path)
        assert sentinel_done.encode("utf-8") not in raw
        assert sentinel_pending.encode("utf-8") in raw
    finally:
        queue.close()


def test_sqlite_queue_legacy_migration_marker_prevents_replay_after_rename_failure(
    monkeypatch, tmp_path
):
    import json

    now = [9200.0]
    legacy_json = tmp_path / "channel_queue.json"
    db_path = tmp_path / "channel_queue.db"
    legacy_json.write_text(
        json.dumps({"version": 1, "tasks": [_valid_task_row(7801, "pending", now=now[0])]}),
        encoding="utf-8",
    )

    orig_replace = os.replace

    def fail_legacy_rename(src, dst):
        if Path(src) == legacy_json:
            raise OSError("simulated rename failure")
        return orig_replace(src, dst)

    monkeypatch.setattr(os, "replace", fail_legacy_rename)
    q1 = ChannelTaskQueue(
        post_max_age_seconds=86400.0, storage_path=db_path, clock=lambda: now[0] + 1.0
    )
    try:
        # Data was imported and committed, even though legacy JSON could not be renamed.
        assert q1.get(-2001, 7801) is not None
        assert legacy_json.exists()
        # Complete the task so queue_tasks and delivery_records are now empty.
        q1.complete(-2001, 7801, now=now[0] + 2.0)
        assert q1.stats().pending == 0
    finally:
        q1.close()

    # Restore os.replace and restart: MUST NOT re-import legacy JSON; only archive it.
    monkeypatch.setattr(os, "replace", orig_replace)
    q2 = ChannelTaskQueue(
        post_max_age_seconds=86400.0, storage_path=db_path, clock=lambda: now[0] + 3.0
    )
    try:
        assert q2.get(-2001, 7801) is None
        assert q2.stats().pending == 0
        assert not legacy_json.exists()
        assert len(list(tmp_path.glob("channel_queue.json.migrated.*.bak"))) == 1
    finally:
        q2.close()


def test_sqlite_queue_int64_overflow_fails_closed_and_rolls_back_cleanly(tmp_path):
    import json

    now = [9300.0]
    # 1) Legacy JSON int outside SQLite int64 fails closed.
    bad_json = tmp_path / "overflow_legacy.json"
    bad_row = {**_valid_task_row(7901, "pending", now=now[0]), "chat_id": 1 << 63}
    bad_json.write_text(json.dumps({"version": 1, "tasks": [bad_row]}), encoding="utf-8")
    locked = ChannelTaskQueue(storage_path=bad_json, clock=lambda: now[0])
    try:
        assert locked.is_persistence_corrupt() is True
        assert locked.persistence_error() == "persistence_invalid_tasks"
    finally:
        locked.close()

    # 2) Runtime OverflowError inside a write tx rolls back cleanly (in_transaction=False)
    #    so the next valid write succeeds.
    queue = ChannelTaskQueue(
        storage_path=tmp_path / "overflow_runtime.db", clock=lambda: now[0]
    )
    try:
        assert (
            queue.enqueue(
                chat_id=1 << 63,
                message_id=7902,
                chat_type="supergroup",
                plain="overflow",
                html=None,
                is_edit=False,
                update_id=1,
                message_date_ts=now[0],
                length_limit=4096,
                reason="timeout",
            )
            is None
        )
        assert queue._conn is not None
        assert queue._conn.in_transaction is False
        ok_task = queue.enqueue(
            chat_id=-2001,
            message_id=7903,
            chat_type="supergroup",
            plain="valid-after-overflow",
            html=None,
            is_edit=False,
            update_id=2,
            message_date_ts=now[0],
            length_limit=4096,
            reason="timeout",
        )
        assert ok_task is not None
        assert queue.get(-2001, 7903) is not None

        # 3) Unexpected BaseException inside _write_tx also rolls back cleanly.
        def boom(_conn):
            raise RuntimeError("unexpected")

        with pytest.raises(RuntimeError, match="unexpected"):
            queue._write_tx(boom)
        assert queue._conn.in_transaction is False
    finally:
        queue.close()


@pytest.mark.parametrize("first_read", ["stats", "is_unknown_cap_reached"])
def test_queue_reads_only_take_write_lock_for_expiry(tmp_path, first_read):
    now = 1000.0
    queue = ChannelTaskQueue(
        storage_path=tmp_path / "queue.db", clock=lambda: now,
        ttl_seconds=60, unknown_max_size=1,
    )
    try:
        statements = []
        queue._conn.set_trace_callback(statements.append)
        assert not queue.is_unknown_cap_reached()
        assert not queue.stats().unknown_full
        assert not any(sql.startswith("BEGIN") for sql in statements)

        assert queue.mark_delivery_unknown(-2001, 1, reason="timeout")
        statements.clear()
        assert queue.is_unknown_cap_reached()
        assert queue.stats().unknown_full
        assert not any(sql.startswith("BEGIN") for sql in statements)

        now += 60
        getattr(queue, first_read)()
        assert queue._conn.execute("SELECT COUNT(*) FROM delivery_records").fetchone()[0] == 0
        assert not queue.is_unknown_cap_reached()
        assert not queue.stats().unknown_full
        assert statements.count("BEGIN IMMEDIATE") == 1
    finally:
        queue.close()


def test_direct_completion_cancels_only_matching_pending_retries():
    queue = ChannelTaskQueue()
    try:
        assert queue.begin_delivery(
            chat_id=-2001, message_id=1, is_edit=False, update_id=1,
            message_date_ts=None, expected_chunks=1, source="direct",
        ).ok
        statements = []
        queue._conn.set_trace_callback(statements.append)
        queue.finish_direct_delivery(-2001, 1)
        assert not queue.cancel_pending(-2001, 1, update_id=1)
        assert statements.count("BEGIN IMMEDIATE") == 1

        for mid in (1, 2):
            assert queue.enqueue(
                chat_id=-2001, message_id=mid, chat_type="supergroup",
                plain="retry", html=None, is_edit=True, update_id=2,
                message_date_ts=None, length_limit=4096, reason="timeout",
            )
        assert not queue.cancel_pending(-2001, 1, update_id=1)
        assert queue.cancel_pending(-2001, 1, update_id=2)
        assert queue.get(-2001, 1) is None
        assert queue.get(-2001, 2).plain == "retry"
    finally:
        queue.close()


def test_sqlite_queue_deleting_delivering_wakes_blocked_pending_task():
    async def exercise() -> None:
        now = time.time()
        queue = ChannelTaskQueue(
            max_size=4, ttl_seconds=60.0, base_backoff_seconds=0.0
        )
        # Active direct delivering marker for (-2001, 7950) + due pending task for same post.
        assert queue.begin_delivery(
            chat_id=-2001,
            message_id=7950,
            is_edit=False,
            update_id=1,
            message_date_ts=now,
            expected_chunks=1,
            source="direct",
            now=now,
        ).ok
        assert (
            queue.enqueue(
                chat_id=-2001,
                message_id=7950,
                chat_type="supergroup",
                plain="WAITING_ON_DIRECT_DELIVERING",
                html=None,
                is_edit=True,
                update_id=2,
                message_date_ts=now,
                length_limit=4096,
                reason="timeout",
                initial_delay_seconds=0.0,
            )
            is not None
        )

        ran = asyncio.Event()

        async def executor(task):
            ran.set()
            return TaskExecutionOutcome("completed", "ok")

        queue.start(executor, poll_interval_seconds=60.0)
        try:
            await asyncio.sleep(0.08)
            assert not ran.is_set()
            # Deleting the direct delivering marker must wake the sleeping worker immediately.
            queue.finish_direct_delivery(-2001, 7950)
            await asyncio.wait_for(ran.wait(), timeout=1.0)
        finally:
            await queue.stop()
            queue.close()

    asyncio.run(exercise())


def test_sqlite_queue_reset_corrupt_enforces_0600_and_stays_locked_on_chmod_failure(
    monkeypatch, tmp_path
):
    if os.name != "posix":
        pytest.skip("POSIX file mode check only")

    bad_db = tmp_path / "corrupt_perm.db"
    bad_wal = Path(f"{bad_db}-wal")
    bad_db.write_bytes(b"corrupt sqlite bytes")
    bad_wal.write_bytes(b"corrupt wal bytes")
    os.chmod(bad_db, 0o644)
    os.chmod(bad_wal, 0o644)

    queue = ChannelTaskQueue(storage_path=bad_db)
    try:
        assert queue.is_persistence_corrupt() is True

        # If chmod fails during backup, reset MUST fail closed and restore original files.
        orig_chmod = os.chmod

        def deny_chmod(path, mode, *args, **kwargs):
            raise PermissionError("chmod denied")

        monkeypatch.setattr(os, "chmod", deny_chmod)
        ok, status = queue.reset_corrupt_persistence(backup=True)
        assert ok is False and status == "backup_failed"
        assert queue.is_persistence_corrupt() is True
        assert bad_db.exists() and bad_wal.exists()
        assert list(tmp_path.glob("*.corrupt.*.bak")) == []

        # Restore chmod -> backup succeeds and every archived file is strictly 0600.
        monkeypatch.setattr(os, "chmod", orig_chmod)
        ok, status = queue.reset_corrupt_persistence(backup=True)
        assert ok is True and status == "reset"
        assert queue.is_persistence_corrupt() is False
        backups = list(tmp_path.glob("*.corrupt.*.bak"))
        assert len(backups) == 2
        for bak in backups:
            assert stat.S_IMODE(bak.stat().st_mode) == 0o600
    finally:
        queue.close()


def test_sqlite_queue_unpersisted_unknown_cap1_schedules_wakeup_and_clears_stale_delivering_after_ttl(
    tmp_path,
):
    now = [10000.0]
    db_path = tmp_path / "cap1_unpersisted.db"
    queue = ChannelTaskQueue(
        ttl_seconds=60.0,
        post_max_age_seconds=60.0,
        unknown_max_size=1,
        base_backoff_seconds=0.1,
        storage_path=db_path,
        clock=lambda: now[0],
    )
    try:
        assert queue.begin_delivery(
            chat_id=-2001,
            message_id=8001,
            is_edit=False,
            update_id=1,
            message_date_ts=now[0],
            expected_chunks=1,
            source="direct",
            now=now[0],
        ).ok

        # DB becomes read-only when recording delivery_unknown; cap=1 is occupied.
        assert queue._conn is not None
        queue._conn.execute("PRAGMA query_only = ON")
        assert queue.mark_delivery_unknown(-2001, 8001, reason="TimedOut", now=now[0]) is False

        # Scheduler must schedule retry/expiry wakeup (never return None while unpersisted).
        wait_worker = queue._next_wait_seconds(None)
        wait_sweeper = queue._next_wait_seconds(None, expiry_only=True)
        assert wait_worker is not None and wait_worker > 0
        assert wait_sweeper is not None and wait_sweeper > 0

        # Advance past TTL, then restore DB writeability: stale DB `delivering` row MUST
        # be settled/deleted so capacity=1 is freed and new deliveries succeed!
        now[0] += 120.0
        queue._conn.execute("PRAGMA query_only = OFF")
        res = queue.begin_delivery(
            chat_id=-2001,
            message_id=8002,
            is_edit=False,
            update_id=2,
            message_date_ts=now[0],
            expected_chunks=1,
            source="direct",
            now=now[0],
        )
        assert res.ok is True
        assert queue.get_delivery_record(-2001, 8001, now=now[0]) is None
        assert queue.stats().delivering == 1
        assert queue.stats().delivery_unknown == 0
    finally:
        queue.close()


def test_sqlite_queue_flushed_unknown_scrubs_task_body(tmp_path):

    now = [11000.0]
    db_path = tmp_path / "unknown_flush.db"
    queue = ChannelTaskQueue(
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=0.05,
        storage_path=db_path,
        clock=lambda: now[0],
    )
    sentinel_a = "FLUSH_UNKNOWN_SCRUB_SENTINEL_8101"
    try:
        # Queued task for 8101 exists on disk; mark_delivery_unknown fails (query_only=ON),
        # then DB recovers -> next prune_expired flushes unknown, deletes task 8101.
        assert (
            queue.enqueue(
                chat_id=-2001,
                message_id=8101,
                chat_type="supergroup",
                plain=sentinel_a,
                html=f"<b>{sentinel_a}</b>",
                is_edit=False,
                update_id=1,
                message_date_ts=now[0],
                length_limit=4096,
                reason="timeout",
                initial_delay_seconds=60.0,
            )
            is not None
        )
        assert sentinel_a.encode("utf-8") in _queue_disk_bytes(db_path)
        assert queue._conn is not None
        queue._conn.execute("PRAGMA query_only = ON")
        assert queue.mark_delivery_unknown(-2001, 8101, reason="TimedOut", now=now[0]) is False
        queue._conn.execute("PRAGMA query_only = OFF")
        queue.prune_expired(now=now[0])
        assert queue.get(-2001, 8101) is None
        assert queue.has_delivery_unknown(-2001, 8101, now=now[0]) is True
        assert sentinel_a.encode("utf-8") not in _queue_disk_bytes(db_path)

    finally:
        queue.close()


def test_sqlite_queue_reopen_db_and_legacy_archive_fail_closed_on_0600_chmod_error(
    monkeypatch, tmp_path
):
    if os.name != "posix":
        pytest.skip("POSIX file mode check only")
    import json

    now = [12000.0]
    orig_chmod = os.chmod

    # Case A: Reopening an existing DB when chmod 0600 fails must fail closed.
    reopen_dir = tmp_path / "reopen_perm"
    reopen_dir.mkdir()
    db_path = reopen_dir / "channel_queue.db"
    q_init = ChannelTaskQueue(storage_path=db_path, clock=lambda: now[0])
    q_init.close()
    os.chmod(db_path, 0o644)

    def deny_chmod(path, mode, *args, **kwargs):
        raise PermissionError("chmod denied")

    monkeypatch.setattr(os, "chmod", deny_chmod)
    q_locked = ChannelTaskQueue(storage_path=db_path, clock=lambda: now[0])
    try:
        assert q_locked.is_persistence_corrupt() is True
        assert q_locked.persistence_error() == "persistence_insecure_permissions"
    finally:
        q_locked.close()
        monkeypatch.setattr(os, "chmod", orig_chmod)

    # Case B: Legacy JSON migration archiving when chmod 0600 fails on legacy JSON
    # must leave NO readable .migrated.*.bak backup and lock fail-closed.
    mig_dir = tmp_path / "mig_perm"
    mig_dir.mkdir()
    legacy_json = mig_dir / "channel_queue.json"
    mig_db = mig_dir / "channel_queue.db"
    legacy_json.write_text(
        json.dumps({"version": 1, "tasks": [_valid_task_row(8201, "pending", now=now[0])]}),
        encoding="utf-8",
    )
    os.chmod(legacy_json, 0o644)

    def deny_legacy_chmod(path, mode, *args, **kwargs):
        if Path(path).name.startswith("channel_queue.json"):
            raise PermissionError("chmod denied on legacy json")
        return orig_chmod(path, mode, *args, **kwargs)

    monkeypatch.setattr(os, "chmod", deny_legacy_chmod)
    q_mig = ChannelTaskQueue(storage_path=mig_db, clock=lambda: now[0] + 1.0)
    try:
        assert q_mig.is_persistence_corrupt() is True
        assert q_mig.persistence_error() == "persistence_insecure_permissions"
        assert list(mig_dir.glob("channel_queue.json.migrated.*.bak")) == []
        assert legacy_json.exists()
    finally:
        q_mig.close()
        monkeypatch.setattr(os, "chmod", orig_chmod)
