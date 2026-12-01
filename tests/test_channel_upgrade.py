"""Targeted tests for channel P0 upgrades: rich HTML, context, checks, queue, flood delete."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import logging
import os
import stat
import time
from types import SimpleNamespace

import pytest
from telegram.error import RetryAfter

from wuwaterm.application import (
    LLM_INPUT_CHAR_LIMIT,
    LLMTranslationError,
    SentenceTranslator,
    TermService,
    TranslationContext,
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
    SERVICE_KEY,
    TELEGRAM_TEXT_MESSAGE_LIMIT,
    TRANSLATOR_KEY,
    AdminStatusCache,
    BotConfig,
    ChannelReplyIndex,
    PerChatRateLimiter,
    status_command,
)
from wuwaterm_telegram.channel import (
    channel_post_handler,
    execute_queued_channel_task,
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

    num_warn = check_channel_translation(
        "攻击力提升 20%，暴击率提升 15%",
        "ATK increases by 20%.",
        to_chinese=False,
    )
    assert num_warn.passed is True
    assert num_warn.severity == "warning"
    assert num_warn.action == "deliver_with_warning"
    assert "number_missing" in num_warn.rule_counts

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
        SERVICE_KEY: TermService(sample_db),
        TRANSLATOR_KEY: SentenceTranslator(sample_db),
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


def test_long_plain_channel_post_passes_context_before_and_keeps_paragraphs(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    captured_contexts: list[TranslationContext | None] = []
    idx = 0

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
        nonlocal idx
        if before_llm_call is not None:
            before_llm_call()
        captured_contexts.append(context)
        idx += 1
        return f"Translated paragraph {idx}."

    monkeypatch.setattr(SentenceTranslator, "translate_async", fake_translate_async)
    para1 = "今汐在第一段释放技能。" * 140
    para2 = "声骸在第二段提供增益。" * 100
    full_text = f"{para1}\n\n{para2}"
    assert len(full_text) > LLM_INPUT_CHAR_LIMIT

    msg = _FakeMessage(5001, full_text)
    update = SimpleNamespace(
        update_id=5001,
        effective_message=msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    context = _make_context(sample_db)
    asyncio.run(channel_post_handler(update, context))

    assert len(captured_contexts) == 2
    assert isinstance(captured_contexts[0], TranslationContext)
    assert captured_contexts[0].before is None
    assert isinstance(captured_contexts[1], TranslationContext)
    assert captured_contexts[1].before is not None
    assert captured_contexts[1].before.target == "Translated paragraph 1."
    assert msg.replies == [
        ("Translated paragraph 1.\n\nTranslated paragraph 2.", None, 5001)
    ]


def test_long_html_output_preserves_balanced_html_across_multiple_chunks(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    part1 = "First translated section. " * 100
    part2 = "Second translated section. " * 100

    async def fake_translate_protected_async(
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None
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

    async def fake_translate_protected_async(
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None
    ):
        if before_llm_call is not None:
            before_llm_call()
        # Simulate a leaked internal token inside visible output.
        return type(protected)(
            ("__WUWA_TERM_0123456789abcdef_0001__ leaked.",), ()
        )

    monkeypatch.setattr(
        SentenceTranslator, "translate_protected_async", fake_translate_protected_async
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


def test_channel_queue_state_machine_backoff_supersede_and_disk_privacy(
    tmp_path, caplog
):
    now = [1000.0]
    storage = tmp_path / "channel_queue.json"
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
        persisted_text = storage.read_text(encoding="utf-8")
        assert secret_v1 not in persisted_text
        assert secret_v2 not in persisted_text

        # Advance past TTL -> remaining task expires and wipes text from disk.
        now[0] += 400.0
        assert reloaded.prune_expired() == 1
        assert reloaded.stats().expired == 1
        assert "second" not in storage.read_text(encoding="utf-8")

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

    async def flaky_protected(
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None
    ):
        if before_llm_call is not None:
            before_llm_call()
        attempts[0] += 1
        if attempts[0] == 1:
            raise LLMTranslationError("unavailable", reason="timeout")
        return type(protected)(("Recovered translation.",), ())

    monkeypatch.setattr(
        SentenceTranslator, "translate_protected_async", flaky_protected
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
    assert "Core backend: local" in reply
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
    storage = tmp_path / "queue_supersede.json"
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
    # Older or equal update_id must not overwrite pending v20.
    stale = queue.enqueue(
        chat_id=-2001,
        message_id=7100,
        chat_type="supergroup",
        plain="v19",
        html=None,
        is_edit=True,
        update_id=19,
        message_date_ts=now[0],
        length_limit=4096,
        reason="timeout",
    )
    assert stale is t20
    assert t20.plain == "v20"
    assert t20.update_id == 20

    # Advance past backoff so v20 runs IN_FLIGHT; enqueue stale v19 and newer v21 mid-flight.
    now[0] += 5.0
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


@pytest.mark.parametrize("transient_reason", ["upstream", "connect", "request"])
def test_channel_enqueues_core_016_transient_transport_reasons(
    monkeypatch, sample_db, transient_reason
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    async def failing_protected(
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None
    ):
        if before_llm_call is not None:
            before_llm_call()
        raise LLMTranslationError("transient", reason=transient_reason)

    monkeypatch.setattr(
        SentenceTranslator, "translate_protected_async", failing_protected
    )
    queue = ChannelTaskQueue(base_backoff_seconds=1.0)
    msg = _FakeMessage(5300, "今汐技能测试")
    update = SimpleNamespace(
        update_id=5300,
        effective_message=msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    context = _make_context(sample_db, queue=queue)
    asyncio.run(channel_post_handler(update, context))
    assert queue.stats().pending == 1


def test_channel_queue_separates_post_max_age_from_queue_ttl_and_enforces_inflight_deadline(
    monkeypatch, sample_db, tmp_path
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    now = [time.time()]
    storage = tmp_path / "ttl_queue.json"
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
    assert "两小时前发布的今汐帖子" not in storage.read_text(encoding="utf-8")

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


def test_long_html_post_recovers_segment_integrity_via_plain_fallback_and_keeps_blank_lines(
    monkeypatch, sample_db
):
    from wuwaterm_telegram.telegram_html import translator_supports_protected_context

    # Core 0.16.0 SentenceTranslator.translate_protected_async does not declare context yet.
    assert translator_supports_protected_context(SentenceTranslator(sample_db)) is False

    class _ContextCapableTranslator:
        async def translate_protected_async(
            self, protected, *, to_chinese=False, context=None, **kwargs
        ):
            return protected

    assert translator_supports_protected_context(_ContextCapableTranslator()) is True

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    protected_calls = [0]
    fallback_contexts: list[TranslationContext | None] = []

    async def fake_translate_protected_async(
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None
    ):
        if before_llm_call is not None:
            before_llm_call()
        protected_calls[0] += 1
        if protected_calls[0] == 1:
            new_segments = list(protected.visible_segments)
            new_segments[1] = "First rich segment."
            return type(protected)(tuple(new_segments), protected.structures)
        # Second segment breaks placeholder integrity -> triggers budgeted plain fallback.
        raise LLMTranslationError("placeholder broken", reason="html_integrity")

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
        fallback_contexts.append(context)
        return "Second segment plain fallback <safe>."

    monkeypatch.setattr(
        SentenceTranslator, "translate_protected_async", fake_translate_protected_async
    )
    monkeypatch.setattr(SentenceTranslator, "translate_async", fake_translate_async)

    seg1_plain = "今汐在第一段展示技能。" * 130
    seg2_plain = "声骸在第二段提供效果。" * 110
    full_plain = f"{seg1_plain}\n\n{seg2_plain}"
    full_html = f"<b>{seg1_plain}</b>\n\n<i>{seg2_plain}</i>"
    assert len(full_plain) > LLM_INPUT_CHAR_LIMIT

    msg = _FakeMessage(5500, full_plain, text_html=full_html)
    update = SimpleNamespace(
        update_id=5500,
        effective_message=msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    context = _make_context(sample_db)
    asyncio.run(channel_post_handler(update, context))

    assert len(msg.replies) == 1
    delivered_text, parse_mode, _ = msg.replies[0]
    assert parse_mode == "HTML"
    assert validate_telegram_html(delivered_text)
    assert delivered_text == "<b>First rich segment.</b>\n\nSecond segment plain fallback &lt;safe&gt;."
    assert len(fallback_contexts) == 1
    assert fallback_contexts[0] is not None
    assert fallback_contexts[0].before is not None
    assert fallback_contexts[0].before.target == "First rich segment."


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
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None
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
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    long_out = ("A" * 3000) + "\n\n" + ("B" * 3000)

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
        return long_out

    monkeypatch.setattr(SentenceTranslator, "translate_async", fake_translate_async)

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


def test_channel_queue_worker_proactively_wakes_on_ttl_and_wipes_expired_text(tmp_path):
    storage = tmp_path / "proactive_ttl.json"
    secret = "PROACTIVE_TTL_SECRET_BODY"

    async def exercise() -> None:
        queue = ChannelTaskQueue(
            max_size=4,
            ttl_seconds=0.08,
            base_backoff_seconds=30.0,  # next attempt far beyond TTL
            storage_path=storage,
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
        assert secret in storage.read_text(encoding="utf-8")

        async def never_runs(task):
            raise AssertionError("task past TTL before backoff should never run")

        # Large default poll_interval_seconds verifies wakeup is driven by expires_at.
        queue.start(never_runs, poll_interval_seconds=60.0)
        try:
            await asyncio.sleep(0.25)
            assert queue.get(-2001, 5800) is None
            assert secret not in storage.read_text(encoding="utf-8")
        finally:
            await queue.stop()

    asyncio.run(exercise())


def test_channel_queue_lease_id_prevents_old_cancelled_task_from_expiring_promoted_edit(
    tmp_path,
):
    now = [1000.0]
    storage = tmp_path / "lease_isolation.json"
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
        assert "v2-newer-edit" in storage.read_text(encoding="utf-8")

    asyncio.run(exercise())


def test_long_html_spanning_tag_preserves_inner_blank_line_at_split_boundary(
    monkeypatch, sample_db
):
    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    call_idx = [0]

    async def stripping_protected(
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None
    ):
        if before_llm_call is not None:
            before_llm_call()
        call_idx[0] += 1
        # Simulate an LLM/translator that trims edge whitespace inside tags.
        new_segments = tuple(
            f"Paragraph {call_idx[0]}." if seg.strip() else ""
            for seg in protected.visible_segments
        )
        return type(protected)(new_segments, protected.structures)

    monkeypatch.setattr(
        SentenceTranslator, "translate_protected_async", stripping_protected
    )

    p1 = "今汐在第一段展示技能效果。" * 120
    p2 = "声骸在第二段提供增益效果。" * 100
    full_plain = f"{p1}\n\n{p2}"
    # Single <b> tag spans BOTH paragraphs across the segment split boundary!
    full_html = f"<b>{p1}\n\n{p2}</b>"
    assert len(full_plain) > LLM_INPUT_CHAR_LIMIT

    msg = _FakeMessage(5900, full_plain, text_html=full_html)
    update = SimpleNamespace(
        update_id=5900,
        effective_message=msg,
        effective_chat=SimpleNamespace(id=-2001, type="supergroup"),
        effective_user=None,
    )
    context = _make_context(sample_db)
    asyncio.run(channel_post_handler(update, context))

    assert len(msg.replies) == 1
    delivered, parse_mode, _ = msg.replies[0]
    assert parse_mode == "HTML"
    assert validate_telegram_html(delivered)
    assert delivered == "<b>Paragraph 1.</b>\n\n<b>Paragraph 2.</b>"


def test_partial_delivery_persists_across_restart_and_completes_only_after_remaining_chunk(
    monkeypatch, sample_db, tmp_path
):
    import json

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    long_out = ("A" * 3000) + "\n\n" + ("B" * 3000)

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
        return long_out

    monkeypatch.setattr(SentenceTranslator, "translate_async", fake_translate_async)

    now = [time.time()]
    reply_path = tmp_path / "channel_replies.json"
    queue_path = tmp_path / "channel_queue.json"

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
    storage = tmp_path / "sweeper_busy.json"
    inflight_secret = "INFLIGHT_BLOCKED_SECRET_BODY"
    pending_secret = "PENDING_QUEUED_SECRET_BODY"

    async def exercise() -> None:
        queue = ChannelTaskQueue(
            max_size=4,
            ttl_seconds=0.08,
            base_backoff_seconds=0.0,
            storage_path=storage,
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
            await asyncio.wait_for(started.wait(), timeout=2.0)
            # While executor is STILL blocked on task 1, wait past TTL (0.08s).
            await asyncio.sleep(0.22)
            assert queue.get(-2001, 5960) is None
            assert queue.get(-2001, 5961) is None
            assert t_inflight.plain == "" and t_inflight.html is None
            assert t_pending.plain == "" and t_pending.html is None
            persisted = storage.read_text(encoding="utf-8")
            assert inflight_secret not in persisted
            assert pending_secret not in persisted
        finally:
            release.set()
            await queue.stop()

    asyncio.run(exercise())


# ---------------------------------------------------------------------------
# 6. T2: Five-stage delivery state machine, crash recovery & unknown controls
# ---------------------------------------------------------------------------


def test_t2_five_stage_state_enum_and_write_ahead_delivering_schema(tmp_path):
    import json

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
    storage = tmp_path / "queue_t2.json"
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

    raw = json.loads(storage.read_text(encoding="utf-8"))
    assert raw["version"] == 1
    assert raw["tasks"] == []
    assert len(raw["deliveries"]) == 1
    assert raw["deliveries"][0]["state"] == "delivering"
    assert secret not in storage.read_text(encoding="utf-8")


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

    storage = tmp_path / "persist_fail_queue.json"
    now = [time.time()]
    queue = ChannelTaskQueue(
        max_size=4,
        ttl_seconds=300.0,
        post_max_age_seconds=86400.0,
        base_backoff_seconds=0.0,
        storage_path=storage,
        clock=lambda: now[0],
    )
    assert queue._persist(now=now[0]) is True

    # 1. Queue path: persist returns False during DELIVERING -> 0 Bot API calls & rollback.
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

    orig_persist = queue._persist
    fail_persist = [False]

    def guarded_persist(*, now=None):
        if fail_persist[0]:
            return False
        return orig_persist(now=now)

    monkeypatch.setattr(queue, "_persist", guarded_persist)

    async def run_with_fail_on_delivering(t):
        fail_persist[0] = True
        try:
            return await execute_queued_channel_task(context.application, t)
        finally:
            fail_persist[0] = False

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
    fail_persist[0] = True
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
    fail_persist[0] = False

    async def fake_protected(
        self, protected, *, to_chinese=False, before_llm_call=None, execution_budget=None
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
                fail_persist[0] = True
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
    import json

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")

    now = [5000.0]
    storage = tmp_path / "cap_queue.json"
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

    # Disk JSON contains no body fields.
    persisted = json.loads(storage.read_text(encoding="utf-8"))
    for entry in persisted["deliveries"]:
        assert "plain" not in entry
        assert "html" not in entry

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
        await asyncio.wait_for(sending_started.wait(), timeout=2.0)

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
    assert "待恢复的编辑正文SECRET" not in storage.read_text(encoding="utf-8")


def test_t2_legacy_in_flight_conversion_and_v070_backward_compatibility(tmp_path):
    import json
    import subprocess
    import sys

    now = 3000.0
    reply_path = tmp_path / "channel_replies.json"
    queue_path = tmp_path / "channel_queue.json"

    # Prepare reply index:
    # - 6501: no reply (legacy in_flight -> DELIVERY_UNKNOWN)
    # - 6502: partial reply 1/2 (legacy in_flight -> DELIVERY_UNKNOWN)
    # - 6503: complete reply [9503] for original post (legacy in_flight -> COMPLETED)
    # - 6504: complete old reply [9504], but legacy in_flight is_edit=True -> DELIVERY_UNKNOWN
    reply_index = ChannelReplyIndex(
        ttl_seconds=86400.0, storage_path=reply_path, clock=lambda: now
    )
    reply_index.remember_many(-2001, 6502, (9502,), complete=False, expected_chunks=2, now=now)
    reply_index.remember_many(-2001, 6503, (9503,), complete=True, expected_chunks=1, now=now)
    reply_index.remember_many(-2001, 6504, (9504,), complete=True, expected_chunks=1, now=now)

    # Confirm reply index disk schema stays unchanged (version 1).
    from wuwaterm_telegram.channel_reply_schema import (
        CHANNEL_REPLY_INDEX_VERSION,
        parse_channel_reply_payload,
    )

    reply_raw = json.loads(reply_path.read_text(encoding="utf-8"))
    assert reply_raw["version"] == CHANNEL_REPLY_INDEX_VERSION == 1
    parsed_rows, malformed = parse_channel_reply_payload(reply_raw)
    assert malformed == 0 and len(parsed_rows) == 3

    def _legacy_task(msg_id: int, state: str, *, is_edit: bool = False) -> dict:
        return {
            "task_id": f"-2001:{msg_id}:1",
            "chat_id": -2001,
            "message_id": msg_id,
            "chat_type": "supergroup",
            "plain": f"BODY_{msg_id}",
            "html": None,
            "is_edit": is_edit,
            "update_id": msg_id,
            "message_date_ts": now,
            "length_limit": 4096,
            "state": state,
            "attempts": 1,
            "created_at": now,
            "updated_at": now,
            "next_attempt_at": now,
            "expires_at": now + 3600.0,
            "last_reason": "timeout",
        }

    queue_path.write_text(
        json.dumps(
            {
                "version": 1,
                "tasks": [
                    _legacy_task(6500, "pending"),
                    _legacy_task(6501, "in_flight"),
                    _legacy_task(6502, "in_flight"),
                    _legacy_task(6503, "in_flight"),
                    _legacy_task(6504, "in_flight", is_edit=True),
                ],
                "supersede": [],
            }
        ),
        encoding="utf-8",
    )

    reloaded = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        storage_path=queue_path,
        reply_index=reply_index,
        clock=lambda: now + 1.0,
    )
    assert reloaded.get(-2001, 6500) is not None
    assert reloaded.get(-2001, 6500).state == ChannelTaskState.PENDING
    assert reloaded.has_delivery_unknown(-2001, 6501) is True
    assert reloaded.has_delivery_unknown(-2001, 6502) is True
    assert reloaded.has_delivery_unknown(-2001, 6503) is False
    assert reloaded.stats().completed == 1
    assert reloaded.has_delivery_unknown(-2001, 6504) is True
    assert reloaded.get(-2001, 6501) is None
    assert reloaded.get(-2001, 6502) is None
    assert reloaded.get(-2001, 6503) is None
    assert reloaded.get(-2001, 6504) is None
    # Unknown records stripped all post bodies on disk.
    on_disk_text = queue_path.read_text(encoding="utf-8")
    assert "BODY_6500" in on_disk_text
    for stripped_id in (6501, 6502, 6503, 6504):
        assert f"BODY_{stripped_id}" not in on_disk_text

    # Verify actual v0.7.0 channel_queue.py reads the new file: keeps pending 6500,
    # ignores deliveries, and never replays 6501/6502/6504 from queue!
    repo_root = os.path.dirname(os.path.dirname(__file__))
    git_show = subprocess.run(
        ["git", "show", "v0.7.0:src/wuwaterm_telegram/channel_queue.py"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if git_show.returncode == 0 and "class ChannelTaskQueue" in git_show.stdout:
        v070_file = tmp_path / "v070_channel_queue.py"
        v070_file.write_text(git_show.stdout, encoding="utf-8")
        probe_script = (
            "import importlib.util, json, sys\n"
            "spec = importlib.util.spec_from_file_location('v070_cq', sys.argv[1])\n"
            "mod = importlib.util.module_from_spec(spec)\n"
            "sys.modules['v070_cq'] = mod\n"
            "spec.loader.exec_module(mod)\n"
            "q = mod.ChannelTaskQueue(storage_path=sys.argv[2], post_max_age_seconds=86400.0, clock=lambda: 3002.0)\n"
            "keys = sorted(list(q._tasks.keys()))\n"
            "print(json.dumps({'keys': keys, 'pending': q.stats().pending}))\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", probe_script, str(v070_file), str(queue_path)],
            capture_output=True,
            text=True,
            check=True,
        )
        result = json.loads(proc.stdout.strip())
        assert result["keys"] == [[-2001, 6500]]
        assert result["pending"] == 1
    else:
        # Shallow CI clone fallback: verify exact v0.7.0 schema contract directly.
        disk_payload = json.loads(queue_path.read_text(encoding="utf-8"))
        assert disk_payload["version"] == 1
        assert [t["message_id"] for t in disk_payload["tasks"]] == [6500]
        assert {d["message_id"] for d in disk_payload["deliveries"]} == {6501, 6502, 6504}


def test_t2_shutdown_cancels_translating_and_grace_waits_delivering(tmp_path):
    from wuwaterm_telegram.channel_queue import DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS

    assert 0.0 < DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS < 10.0

    # Part 1: TRANSLATING is cancelled immediately and returns to PENDING with attempts refunded.
    async def test_translating_cancel():
        storage = tmp_path / "shutdown_tr.json"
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
        await asyncio.wait_for(started.wait(), timeout=2.0)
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
        storage = tmp_path / "shutdown_del_ok.json"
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
        await asyncio.wait_for(in_delivering.wait(), timeout=2.0)
        await queue.stop()
        assert queue.stats().completed == 1
        assert queue.has_delivery_unknown(-2001, 6602) is False

    asyncio.run(test_delivering_completes_in_grace())

    # Part 3: DELIVERING exceeds grace -> persisted as DELIVERY_UNKNOWN (shutdown_timeout).
    async def test_delivering_times_out_to_unknown():
        storage = tmp_path / "shutdown_del_timeout.json"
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
        await asyncio.wait_for(in_delivering.wait(), timeout=2.0)
        await queue.stop()
        rec = queue.get_delivery_unknown(-2001, 6603, now=now[0])
        assert rec is not None
        assert rec.reason == "shutdown_timeout"
        assert "发送中宽限超时SECRET" not in storage.read_text(encoding="utf-8")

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
from wuwaterm.application import SentenceTranslator

mode = sys.argv[1]
crash_point = sys.argv[2]
state_dir = sys.argv[3]
bot_url = sys.argv[4]

queue_path = os.path.join(state_dir, "channel_queue.json")
reply_path = os.path.join(state_dir, "channel_replies.json")
settings_path = os.path.join(state_dir, "chat_settings.json")

os.environ["WUWATERM_OPENAI_BASE_URL"] = "http://127.0.0.1:4000/v1"
os.environ["WUWATERM_OPENAI_API_KEY"] = "test-key"
os.environ["WUWATERM_OPENAI_MODEL"] = "test-model"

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

class FakeTranslator:
    async def translate_async(self, text, **kwargs):
        before = kwargs.get("before_llm_call")
        if before:
            before()
        if crash_point == "after_partial_reply_index_save":
            return ("A" * 3000) + "\\n\\n" + ("B" * 3000)
        return "Translated crash test."

class FakeTermService:
    def lookup_exact(self, text):
        return SimpleNamespace(exact=False, best=None)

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
        "wuwaterm_service": FakeTermService(),
        "wuwaterm_translator": FakeTranslator(),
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
    storage = tmp_path / "active_delivering_supersede.json"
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


def test_t2_delivering_supersede_isolated_from_v070_top_level_supersede(tmp_path):
    import json
    import subprocess
    import sys

    now = [4000.0]
    queue_path = tmp_path / "v070_supersede_isolation.json"
    reply_path = tmp_path / "v070_replies.json"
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

    # Disk contract: 6710 (in deliveries) MUST NOT appear in top-level `supersede`!
    original_payload = queue_path.read_text(encoding="utf-8")
    disk = json.loads(original_payload)
    assert disk["version"] == 1
    assert [item["message_id"] for item in disk["deliveries"]] == [6710]
    assert [item["message_id"] for item in disk["supersede"]] == [6711]
    assert [item["message_id"] for item in disk["delivery_supersede"]] == [6710]

    # Real v0.7.0 loader MUST NOT replay 6710 or its buffered edit, while keeping 6711!
    repo_root = os.path.dirname(os.path.dirname(__file__))
    git_show = subprocess.run(
        ["git", "show", "v0.7.0:src/wuwaterm_telegram/channel_queue.py"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    if git_show.returncode == 0 and "class ChannelTaskQueue" in git_show.stdout:
        v070_copy = tmp_path / "v070_reload.json"
        v070_copy.write_text(original_payload, encoding="utf-8")
        v070_file = tmp_path / "v070_cq_supersede.py"
        v070_file.write_text(git_show.stdout, encoding="utf-8")
        probe = (
            "import importlib.util, json, sys\n"
            "spec = importlib.util.spec_from_file_location('v070_cq2', sys.argv[1])\n"
            "mod = importlib.util.module_from_spec(spec)\n"
            "sys.modules['v070_cq2'] = mod\n"
            "spec.loader.exec_module(mod)\n"
            "q = mod.ChannelTaskQueue(storage_path=sys.argv[2], post_max_age_seconds=86400.0, clock=lambda: 4002.0)\n"
            "keys = sorted(list(q._tasks.keys()))\n"
            "updates = {k[1]: t.update_id for k, t in q._tasks.items()}\n"
            "print(json.dumps({'keys': keys, 'updates': updates}))\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", probe, str(v070_file), str(v070_copy)],
            capture_output=True,
            text=True,
            check=True,
        )
        res = json.loads(proc.stdout.strip())
        assert res["keys"] == [[-2001, 6711]]
        assert res["updates"] == {"6711": 201}

    # New version recovery without complete reply -> 6710 becomes DELIVERY_UNKNOWN
    # and its delivery_supersede edit is blocked & wiped (never auto-sent).
    copy_unknown = tmp_path / "reload_unknown.json"
    copy_unknown.write_text(original_payload, encoding="utf-8")
    reloaded_unknown = ChannelTaskQueue(
        post_max_age_seconds=86400.0,
        storage_path=copy_unknown,
        clock=lambda: now[0] + 1.0,
    )
    assert reloaded_unknown.has_delivery_unknown(-2001, 6710) is True
    assert reloaded_unknown.get(-2001, 6710) is None
    assert reloaded_unknown.get(-2001, 6711) is not None
    assert reloaded_unknown.get(-2001, 6711).update_id == 201
    assert "POST_6710_BUFFERED_EDIT" not in copy_unknown.read_text(encoding="utf-8")

    # New version recovery WITH complete reply in reply_index -> 6710 original
    # reconciles to COMPLETED, so its delivery_supersede edit safely promotes!
    reply_index = ChannelReplyIndex(
        ttl_seconds=86400.0, storage_path=reply_path, clock=lambda: now[0]
    )
    reply_index.remember_many(
        -2001, 6710, (9710,), complete=True, expected_chunks=1, now=now[0]
    )
    copy_complete = tmp_path / "reload_complete.json"
    copy_complete.write_text(original_payload, encoding="utf-8")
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
    assert queue._persist() is False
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
            "legacy_in_flight_missing_chat_id",
            lambda: {
                "version": 1,
                "tasks": [
                    _valid_task_row(6900, "pending"),
                    {k: v for k, v in _valid_task_row(6901, "in_flight").items() if k != "chat_id"},
                ],
            },
            "persistence_invalid_tasks",
        ),
        (
            "legacy_in_flight_bad_expires_at",
            lambda: {
                "version": 1,
                "tasks": [{**_valid_task_row(6901, "in_flight"), "expires_at": "bad"}],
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
            "legacy_in_flight_missing_is_edit",
            lambda: {
                "version": 1,
                "tasks": [
                    {k: v for k, v in _valid_task_row(6901, "in_flight").items() if k != "is_edit"}
                ],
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
def test_t2_corrupt_task_in_flight_and_supersede_rows_fail_closed(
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
