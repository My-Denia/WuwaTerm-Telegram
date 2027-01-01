from __future__ import annotations
from core_fakes import review_backend

import asyncio
from types import SimpleNamespace

import httpx
import pytest
from review_fakes import FakeBackend, wire_response
from telegram.error import BadRequest, Forbidden, NetworkError, TimedOut

from wuwaterm_telegram import channel, review_bot
from wuwaterm_telegram.channel_queue import ChannelTaskQueue
from wuwaterm_telegram.bot import (
    ADMIN_CACHE_KEY,
    CHAT_SETTINGS_KEY,
    CONFIG_KEY,
    RATE_LIMITER_KEY,
    REJECT_LIMITER_KEY,
    RESULT_LOST_NOTICE,
    THROTTLE_NOTICE,
    admin_cache,
    BotConfig,
    PerChatRateLimiter,
    TranslationReply,
    _telegram_reply,
)
from wuwaterm_telegram.review_jobs import ReviewJobStore
from wuwaterm_telegram.runtime_keys import REVIEW_BACKEND_KEY, REVIEW_STORE_KEY
from wuwaterm_telegram.settings import ChatSettings

OWNER = 11
CHAT = 500


def network_error(cause: Exception) -> NetworkError:
    """A `NetworkError` shaped like python-telegram-bot's `raise ... from err`."""
    error = NetworkError(f"httpx.{type(cause).__name__}: {cause}")
    error.__cause__ = cause
    return error


def timed_out(cause: Exception) -> TimedOut:
    """PTB raises every `httpx` timeout, `ConnectTimeout` included, as `TimedOut`."""
    error = TimedOut()
    error.__cause__ = cause
    return error


class Msg:
    def __init__(self, message_id, text=None, *, reply_to=None, from_user=None):
        self.message_id, self.text, self.reply_to_message = message_id, text, reply_to
        self.from_user, self.sender_chat = from_user, None
        self.sent = []  # (text, kwargs)
        self._next = message_id * 100
        self.attempts = 0  # every send tried, including the ones that fail
        self.fail_times = 0  # the next N sends raise a provably pre-send network error

    async def reply_text(self, text, **kwargs):
        self.attempts += 1
        self.maybe_fail(self.attempts)
        if self.fail_times > 0:
            self.fail_times -= 1
            # A connection that never opened: provably pre-send, so retried.
            raise network_error(httpx.ConnectError("connection refused"))
        self.sent.append((text, kwargs))
        self._next += 1
        return SimpleNamespace(message_id=self._next)

    def maybe_fail(self, attempt):
        """Extension point: raise here to fail the `attempt`-th send (1-based)."""


class Query:
    def __init__(self, data, message):
        self.data, self.message = data, message
        self.answers, self.edits = [], []

    async def answer(self, text=None, show_alert=False):
        self.answers.append((text, show_alert))

    async def edit_message_text(self, text, **kwargs):
        self.edits.append((text, kwargs))


def make_context(tmp_path, backend, *, limit=10):
    settings = ChatSettings(ChannelTaskQueue())
    settings.allow(CHAT)
    store = ReviewJobStore()
    config = BotConfig(rate_limit_per_minute=limit, owner_user_id=OWNER)
    context = SimpleNamespace(
        args=[],
        bot=SimpleNamespace(id=999, send_chat_action=_noop, get_chat_member=_member),
        application=SimpleNamespace(bot_data={
            CONFIG_KEY: config, CHAT_SETTINGS_KEY: settings, ADMIN_CACHE_KEY: admin_cache(),
            RATE_LIMITER_KEY: PerChatRateLimiter(limit=limit), REJECT_LIMITER_KEY: PerChatRateLimiter(limit=limit),
            REVIEW_BACKEND_KEY: backend, REVIEW_STORE_KEY: store,
        }),
    )
    return context, store, settings


async def _noop(*a, **k):
    return True


async def _member(chat_id, user_id):
    return SimpleNamespace(status="member")


def update_for(message, *, user_id=OWNER, chat_type="private", query=None):
    chat = SimpleNamespace(id=CHAT, type=chat_type)
    user = SimpleNamespace(id=user_id) if user_id is not None else None
    return SimpleNamespace(
        effective_message=message, effective_chat=chat,
        effective_user=user, callback_query=query,
    )


def command(context, text, *, reply_to=None, user_id=OWNER, chat_type="private", message_id=10, fail_times=0):
    message = Msg(message_id, text, reply_to=reply_to)
    message.fail_times = fail_times
    update = update_for(message, user_id=user_id, chat_type=chat_type)
    asyncio.run(review_bot.review_command(update, context))
    return message


def press(context, data, message, *, user_id=OWNER, chat_type="private"):
    query = Query(data, message)
    update = update_for(message, user_id=user_id, chat_type=chat_type, query=query)
    asyncio.run(review_bot.review_callback(update, context))
    return query


def texts(message):
    return [t for t, _ in message.sent]


def newest_done(store, chat_id=CHAT):
    """The chat's newest finished job, or None."""
    done = store.done_jobs(chat_id)
    return done[0] if done else None


def test_inline_form_replies_with_two_sections_and_a_keyboard_on_the_last_message(tmp_path):
    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    message = command(context, "/review 今汐来了\n---\nJinhsi arrives")
    assert len(backend.calls) == 1 and backend.calls[0]["direction"] == "en"
    body = "\n".join(texts(message))
    assert "语义疑点（实验性" in body
    assert all(kw.get("parse_mode") == "HTML" for _, kw in message.sent)
    markup = message.sent[-1][1]["reply_markup"]
    assert markup.inline_keyboard[0][0].callback_data.startswith("rv:")
    assert all(len(b.callback_data.encode()) <= 64 for row in markup.inline_keyboard for b in row)
    assert newest_done(store) is not None


def test_reply_form_uses_the_replied_message_as_source(tmp_path):
    backend = FakeBackend()
    context, _, _ = make_context(tmp_path, backend)
    source = Msg(5, "今汐来了", from_user=SimpleNamespace(id=OWNER, is_bot=False))
    command(context, "/review Jinhsi arrives", reply_to=source)
    assert (backend.calls[0]["source"], backend.calls[0]["target"]) == ("今汐来了", "Jinhsi arrives")


def test_no_input_shows_usage_and_costs_nothing(tmp_path):
    backend = FakeBackend()
    context, _, _ = make_context(tmp_path, backend, limit=1)
    message = command(context, "/review")
    assert texts(message) == [review_bot.REVIEW_USAGE_NOTICE] and backend.calls == []
    assert context.application.bot_data[RATE_LIMITER_KEY].allow(CHAT)  # slot untouched


def test_manual_split_explains_and_sends_no_request(tmp_path, caplog):
    caplog.set_level("INFO", logger=review_bot.LOGGER.name)
    backend = FakeBackend()
    context, _, _ = make_context(tmp_path, backend)
    message = command(context, "/review 甲\n\n乙\n---\nonly one block")
    body = "\n".join(texts(message))
    assert backend.calls == [] and "无法可靠配对" in body and "插入空行" in body
    assert "未检查" in body  # nothing was checked, so no "all clear" is implied
    assert "review asked for blank lines" in caplog.text


def test_same_content_twice_points_to_the_first_result_without_a_second_call(tmp_path):
    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    first = command(context, "/review 甲\n---\na")
    second = command(context, "/review 甲\n---\na", message_id=11)
    assert len(backend.calls) == 1
    first_result_id = newest_done(store).result_message_ids[0]
    (_, kwargs), = second.sent
    assert kwargs["reply_to_message_id"] == first_result_id
    assert first.sent


def test_review_last_points_to_the_previous_result_or_says_there_is_none(tmp_path):
    context, store, _ = make_context(tmp_path, FakeBackend())
    assert texts(command(context, "/review last")) == [review_bot.NO_LAST_NOTICE]
    command(context, "/review 甲\n---\na")
    pointer = command(context, "/review last", message_id=12)
    (text, kwargs), = pointer.sent
    assert kwargs["reply_to_message_id"] == newest_done(store).result_message_ids[0]
    assert "上一条审校结果" in text


def test_a_command_spends_one_rate_limit_slot_however_many_segments(tmp_path):
    backend = FakeBackend()
    context, _, settings = make_context(tmp_path, backend, limit=1)
    settings.set_public(CHAT, True)
    group = dict(chat_type="supergroup", user_id=77)
    command(context, "/review 甲\n\n乙\n---\na\n\nb", **group)
    assert len(backend.calls) == 2  # two segments, one slot
    duplicate = command(context, "/review 甲\n\n乙\n---\na\n\nb", message_id=11, **group)
    assert len(backend.calls) == 2 and THROTTLE_NOTICE not in texts(duplicate)  # a duplicate is free
    other = command(context, "/review 丙\n---\nc", message_id=12, **group)
    assert texts(other) == [THROTTLE_NOTICE] and len(backend.calls) == 2


def test_untrusted_member_is_limited_to_one_request_sized_input(tmp_path):
    backend = FakeBackend()
    context, _, settings = make_context(tmp_path, backend)
    settings.set_public(CHAT, True)
    message = command(
        context, "/review " + "甲" * 2001 + "\n---\n" + "a" * 10, chat_type="supergroup", user_id=77
    )
    assert backend.calls == []
    assert texts(message) == [review_bot.too_long_notice(2000)]


def test_a_stranger_in_private_is_rejected_and_nothing_runs(tmp_path):
    backend = FakeBackend()
    context, _, _ = make_context(tmp_path, backend)
    message = command(context, "/review 甲\n---\na", user_id=12345)
    assert backend.calls == [] and message.sent
    assert not any("语义疑点" in t for t in texts(message))


def test_authorization_lost_while_running_sends_nothing(tmp_path):
    holder = {}

    def answer(source, target):
        holder["settings"].disallow(CHAT)  # /revoke lands while the model works
        return wire_response(source, target, find=target)

    backend = FakeBackend(answer=answer)
    context, store, holder["settings"] = make_context(tmp_path, backend)
    message = command(context, "/review 甲\n---\na", chat_type="supergroup")
    assert len(backend.calls) == 1
    assert message.sent == [] and newest_done(store) is None


def card_flow(tmp_path):
    backend = FakeBackend(answer=lambda s, t: wire_response(s, t, find="wrong", replacement="right"))
    context, store, _ = make_context(tmp_path, backend)
    command(context, "/review 甲乙\n---\nthis is wrong now")
    job = newest_done(store)
    keyboard_message = Msg(job.result_message_ids[-1], "summary")
    return context, store, job, keyboard_message


def test_buttons_step_accept_and_build_the_revised_translation(tmp_path):
    context, store, job, kb = card_flow(tmp_path)
    opened = press(context, f"rv:{job.id}:c:1", kb)
    assert "1/1" in opened.edits[0][1]["reply_markup"].inline_keyboard[0][1].text
    accepted = press(context, f"rv:{job.id}:a:1", kb)
    assert job.accepted and "✅" in accepted.edits[0][0]
    final = press(context, f"rv:{job.id}:f", kb)
    assert final.answers
    assert "this is right now" in kb.sent[-1][0]
    undone = press(context, f"rv:{job.id}:u:1", kb)
    assert not job.accepted and undone.edits


def test_revision_without_acceptance_says_so_and_sends_nothing(tmp_path):
    context, _, job, kb = card_flow(tmp_path)
    query = press(context, f"rv:{job.id}:f", kb)
    assert query.answers == [(review_bot.NOTHING_ACCEPTED_TOAST, True)] and kb.sent == []


def test_only_the_requester_or_an_admin_may_press(tmp_path):
    backend = FakeBackend(answer=lambda s, t: wire_response(s, t, find="wrong", replacement="right"))
    context, store, settings = make_context(tmp_path, backend)
    settings.set_public(CHAT, True)
    group = dict(chat_type="supergroup")
    command(context, "/review 甲\n---\nthis is wrong", user_id=77, **group)
    job = newest_done(store)
    kb = Msg(job.result_message_ids[-1], "summary")
    other = press(context, f"rv:{job.id}:a:1", kb, user_id=78, **group)
    assert other.answers == [(review_bot.NOT_OWNER_TOAST, True)] and not job.accepted
    mine = press(context, f"rv:{job.id}:a:1", kb, user_id=77, **group)
    assert job.accepted and mine.edits
    admin = press(context, f"rv:{job.id}:u:1", kb, user_id=OWNER, **group)
    assert not job.accepted and admin.edits


def test_expired_job_buttons_answer_with_an_alert(tmp_path):
    context, store, job, kb = card_flow(tmp_path)
    query = press(context, "rv:nosuchid:c:1", kb)
    assert query.answers == [(review_bot.EXPIRED_TOAST, True)]


def test_buttons_stop_working_when_the_chat_is_revoked(tmp_path):
    backend = FakeBackend(answer=lambda s, t: wire_response(s, t, find="wrong", replacement="right"))
    context, store, settings = make_context(tmp_path, backend)
    command(context, "/review 甲\n---\nthis is wrong", chat_type="supergroup")
    job = newest_done(store)
    kb = Msg(job.result_message_ids[-1], "summary")
    settings.disallow(CHAT)
    query = press(context, f"rv:{job.id}:c:1", kb, chat_type="supergroup")
    assert query.answers == [(review_bot.DENIED_TOAST, True)] and query.edits == []


# --- /tr integration ---------------------------------------------------------------


def test_a_model_translation_offers_a_review_button_only_when_the_model_track_exists(tmp_path):
    reply = TranslationReply("Hello", review_target="Hello", review_direction="en")
    on_context, store, _ = make_context(tmp_path, FakeBackend(semantic=True))
    update = update_for(Msg(1, "/tr 你好"))
    offer = review_bot.offer_translation_review(update, on_context, source="你好", target=reply.review_target, direction="en")
    assert offer is not None and offer.markup.inline_keyboard[0][0].callback_data == f"rv:{offer.record.id}:g"
    off_context, _, _ = make_context(tmp_path, FakeBackend(semantic=False))
    kept = review_bot.offer_translation_review(update, off_context, source="你好", target="Hello", direction="en")
    assert kept is not None and kept.markup is None  # the record is kept, the button is not shown
    assert review_bot.offer_translation_review(update, on_context, source="你好", target=None, direction=None) is None


def test_tr_button_runs_a_review_of_that_translation_once(tmp_path):
    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    tr_message = Msg(40, "bot translation")
    update = update_for(tr_message)
    offer = review_bot.offer_translation_review(update, context, source="今汐来了", target="Jinhsi arrives", direction="en")
    review_bot.attach_sent_messages(offer, [SimpleNamespace(message_id=40)])
    press(context, f"rv:{offer.record.id}:g", tr_message)
    press(context, f"rv:{offer.record.id}:g", tr_message)  # double tap
    assert len(backend.calls) == 1
    assert (backend.calls[0]["source"], backend.calls[0]["target"]) == ("今汐来了", "Jinhsi arrives")


def test_replying_to_a_tr_result_reviews_it_and_an_unknown_reply_explains(tmp_path):
    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    update = update_for(Msg(1))
    offer = review_bot.offer_translation_review(update, context, source="今汐来了", target="Jinhsi arrives", direction="en")
    review_bot.attach_sent_messages(offer, [SimpleNamespace(message_id=77)])
    bot_message = Msg(77, "Jinhsi arrives", from_user=SimpleNamespace(id=999, is_bot=True))
    command(context, "/review", reply_to=bot_message)
    assert backend.calls and backend.calls[0]["target"] == "Jinhsi arrives"
    stranger = Msg(88, "old bot text", from_user=SimpleNamespace(id=999, is_bot=True))
    answer = command(context, "/review", reply_to=stranger, message_id=12)
    assert texts(answer) == [review_bot.NO_TRANSLATION_RECORD_NOTICE]


def test_translation_reply_carries_the_plain_text_for_llm_results_only():
    from wuwaterm_telegram.outcome import KIND_LLM, TranslationOutcome

    llm = _telegram_reply(TranslationOutcome(kind=KIND_LLM, text="Hello", dictionary_miss=True))
    assert llm.review_target == "Hello" and llm.review_direction == "en"
    assert llm.text == "Hello"  # a dictionary miss never leaks into the sent text
    exact = _telegram_reply(TranslationOutcome(kind="exact", text="Echo"))
    assert exact.review_target is None


def test_tr_command_adds_the_review_button_to_a_model_translation_only(monkeypatch, sample_db):
    from test_bot import enable_mock_llm, fake_context, fake_update, placeholder_for
    from wuwaterm_telegram.bot import term_command

    calls = []

    def response(_locked_text, locks, references):
        return f"{placeholder_for(locks, 'Jinhsi', references, to_chinese=False)} says hello."

    enable_mock_llm(monkeypatch, calls, response)
    store = ReviewJobStore()
    context = fake_context(sample_db, ["今汐说你好"])
    context.application.bot_data[REVIEW_STORE_KEY] = store
    context.application.bot_data[REVIEW_BACKEND_KEY] = FakeBackend(semantic=True)
    update, message = fake_update()
    asyncio.run(term_command(update, context))

    (text, _), = [(t, k) for t, k in zip([r[0] for r in message.replies], message.reply_kwargs)]
    markup = message.reply_kwargs[-1]["reply_markup"]
    button = markup.inline_keyboard[0][0]
    record_id = button.callback_data.split(":")[1]
    record = store.get_translation(1, record_id)
    assert record.source == "今汐说你好" and record.target == "Jinhsi says hello."
    assert record.direction == "en" and record.message_ids  # the sent message is findable
    assert "reply_markup" in message.reply_kwargs[-1]
    assert store.translation_for_message(1, record.message_ids[0]) is record

    # A dictionary hit has nothing to review and gets no button.
    exact_update, exact_message = fake_update()
    exact_context = fake_context(sample_db, ["今汐"])
    exact_context.application.bot_data[REVIEW_STORE_KEY] = store
    exact_context.application.bot_data[REVIEW_BACKEND_KEY] = FakeBackend(semantic=True)
    asyncio.run(term_command(exact_update, exact_context))
    assert all("reply_markup" not in kw for kw in exact_message.reply_kwargs)
    assert text.startswith("Jinhsi says hello")


def test_dictionary_miss_offers_a_bounded_kb_button_instead_of_a_text_tail(
    monkeypatch, sample_db
):
    from test_bot import enable_mock_llm, fake_context, fake_update
    from wuwaterm_telegram.bot import term_command

    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "Unlisted term")
    store = ReviewJobStore()
    context = fake_context(sample_db, ["不存在词条"])
    context.application.bot_data[REVIEW_STORE_KEY] = store
    context.application.bot_data[REVIEW_BACKEND_KEY] = FakeBackend(semantic=False)
    update, message = fake_update()

    asyncio.run(term_command(update, context))

    # The translation is clean; the miss becomes one quiet button on the same
    # time-limited record /review already uses.
    assert message.replies[0][0] == "Unlisted term"
    markup = message.reply_kwargs[-1]["reply_markup"]
    assert [row[0].text for row in markup.inline_keyboard] == ["查词条"]
    record_id = markup.inline_keyboard[0][0].callback_data.split(":")[1]
    record = store.get_translation(1, record_id)
    assert record is not None and record.source == "不存在词条"


def test_kb_button_callback_looks_up_the_stored_source(monkeypatch, sample_db):
    from test_bot import enable_mock_llm, fake_context, fake_update
    from wuwaterm_telegram.bot import term_command

    calls = []
    enable_mock_llm(monkeypatch, calls, lambda _locked_text, _locks: "Unlisted term")
    context = fake_context(sample_db, ["不存在词条"])
    store = ReviewJobStore()
    context.application.bot_data[REVIEW_STORE_KEY] = store
    context.application.bot_data[REVIEW_BACKEND_KEY] = FakeBackend(semantic=False)
    update, message = fake_update()
    asyncio.run(term_command(update, context))
    record_id = message.reply_kwargs[-1]["reply_markup"].inline_keyboard[0][0]
    record_id = record_id.callback_data.split(":")[1]

    result = Msg(500, "Unlisted term")
    query = Query(f"rv:{record_id}:k", result)
    callback_update = SimpleNamespace(
        effective_message=result,
        effective_chat=SimpleNamespace(id=1, type="private"),
        effective_user=SimpleNamespace(id=OWNER),
        callback_query=query,
    )

    asyncio.run(review_bot.review_callback(callback_update, context))

    assert query.answers == [(None, False)]
    text, kwargs = result.sent[0]
    assert "词典中没有找到" in text and "知识库当前不可用" in text
    assert kwargs["parse_mode"] == "HTML"


def test_a_review_that_stopped_early_can_be_run_again(tmp_path):
    backend = FakeBackend(errors={2: "rate_limited"})
    context, store, _ = make_context(tmp_path, backend)
    first = command(context, "/review 甲\n\n乙\n---\na\n\nb")
    assert len(backend.calls) == 2 and "已审 1/2" in "\n".join(texts(first))
    backend.errors = {}
    command(context, "/review 甲\n\n乙\n---\na\n\nb", message_id=11)
    assert len(backend.calls) == 4  # not treated as a duplicate of the unfinished run


def test_long_tr_keeps_the_senders_blank_lines_and_adds_none(monkeypatch, sample_db):
    from test_bot import fake_context, fake_update
    from wuwaterm_telegram.bot import term_command

    async def fake_call(locked_text, locks, html_mode=False, to_chinese=False, timeout_seconds=45.0,
                        transport=None, references=(), **_kwargs):
        return locked_text.translate(str.maketrans("甲乙丙", "ABC"))

    monkeypatch.setenv("WUWATERM_OPENAI_BASE_URL", "http://127.0.0.1:4000/v1")
    monkeypatch.setenv("WUWATERM_OPENAI_API_KEY", "test-key")
    monkeypatch.setenv("WUWATERM_OPENAI_MODEL", "test-model")
    monkeypatch.setattr("wuwaterm.sentence._call_llm_async", fake_call)
    text = "甲" * 1000 + "\n\n" + "乙" * 1000 + "\n\n" + "丙" * 1000
    context = fake_context(sample_db, [text], member_status="administrator")
    update, message = fake_update(chat_id=-2001, chat_type="supergroup", message_id=801, user_id=42)
    asyncio.run(term_command(update, context))
    expected = "A" * 1000 + "\n\n" + "B" * 1000 + "\n\n" + "C" * 1000
    assert message.replies == [(expected, 801)]


def test_review_with_the_experimental_track_off_gives_terms_only_and_does_not_claim_more(
    monkeypatch, tmp_path, sample_db
):

    for name in ("WUWATERM_SEMANTIC_REVIEW_ENABLED", "WUWATERM_OPENAI_BASE_URL",
                 "WUWATERM_OPENAI_API_KEY", "WUWATERM_OPENAI_MODEL"):
        monkeypatch.delenv(name, raising=False)
    context, _, _ = make_context(tmp_path, review_backend(sample_db))
    message = command(context, "/review 今汐来了。\n---\nSomeone arrives.")
    body = "\n".join(texts(message))
    assert "术语（词典，确定性）" in body and "需核对" in body
    assert "语义疑点未开启" in body and "语义疑点（实验性" not in body
    assert "reply_markup" not in message.sent[-1][1]  # no model issues, no buttons


def test_a_demoted_admin_loses_the_buttons_at_once(tmp_path):
    from wuwaterm_telegram.runtime_keys import REVIEW_STORE_KEY as _  # noqa: F401

    backend = FakeBackend(answer=lambda s, t: wire_response(s, t, find="wrong", replacement="right"))
    context, store, settings = make_context(tmp_path, backend)
    settings.set_public(CHAT, True)
    command(context, "/review 甲乙\n---\nthis is wrong", user_id=77, chat_type="supergroup")
    job = newest_done(store)
    context.application.bot_data[ADMIN_CACHE_KEY][CHAT, 78] = True  # stale "admin" verdict
    checks = []

    async def now_a_member(chat_id, user_id):
        checks.append(user_id)
        return SimpleNamespace(status="member")

    context.bot.get_chat_member = now_a_member
    kb = Msg(job.result_message_ids[-1], "summary")
    query = press(context, f"rv:{job.id}:a:1", kb, user_id=78, chat_type="supergroup")
    assert checks == [78]  # asked Telegram, did not trust the cache
    assert query.answers == [(review_bot.NOT_OWNER_TOAST, True)] and not job.accepted and query.edits == []


def test_a_recent_tr_result_can_be_reviewed_while_the_model_track_is_off(monkeypatch, tmp_path, sample_db):

    for name in ("WUWATERM_SEMANTIC_REVIEW_ENABLED", "WUWATERM_OPENAI_BASE_URL",
                 "WUWATERM_OPENAI_API_KEY", "WUWATERM_OPENAI_MODEL"):
        monkeypatch.delenv(name, raising=False)
    context, store, _ = make_context(tmp_path, review_backend(sample_db))
    offer = review_bot.offer_translation_review(
        update_for(Msg(1)), context, source="今汐来了。", target="Someone arrives.", direction="en"
    )
    assert offer is not None and offer.markup is None  # no button while off
    review_bot.attach_sent_messages(offer, [SimpleNamespace(message_id=77)])
    bot_message = Msg(77, "Someone arrives.", from_user=SimpleNamespace(id=999, is_bot=True))
    answer = command(context, "/review", reply_to=bot_message)
    body = "\n".join(texts(answer))
    assert "需核对" in body and review_bot.NO_TRANSLATION_RECORD_NOTICE not in body


def test_a_result_that_could_not_be_sent_is_resent_without_another_model_call(tmp_path):
    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    failed = command(context, "/review 甲\n---\na", fail_times=2)  # the send and its retry
    assert len(backend.calls) == 1
    # the result send failed twice; one short notice went out instead of the result
    assert texts(failed) == [review_bot.DELIVERY_FAILED_NOTICE]
    job = newest_done(store)
    assert job.delivered is False and job.result_message_ids == []
    again = command(context, "/review 甲\n---\na", message_id=11)
    assert len(backend.calls) == 1  # no new model call
    body = "\n".join(texts(again))
    assert "语义疑点（实验性" in body  # the full result
    assert review_bot.RESULT_HINT in body
    assert job.delivered is True and job.result_message_ids
    third = command(context, "/review 甲\n---\na", message_id=12)  # now an ordinary duplicate
    assert len(backend.calls) == 1 and len(third.sent) == 1 and "语义疑点（实验性" not in third.sent[0][0]


def test_when_even_the_failure_notice_cannot_be_sent_nothing_is_retried_or_raised(tmp_path):
    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    silent = command(context, "/review 甲\n---\na", fail_times=3)  # send, retry, notice
    assert silent.sent == [] and len(backend.calls) == 1
    assert newest_done(store).delivered is False
    # /review last also delivers the stored result instead of pointing at nothing
    last = command(context, "/review last", message_id=11)
    assert "语义疑点（实验性" in "\n".join(texts(last)) and len(backend.calls) == 1


# --- the same content submitted by a second member -------------------------------


def shared_content(tmp_path):
    """A public-group member reviews a pair; another member submits it again."""
    backend = FakeBackend(answer=lambda s, t: wire_response(s, t, find="wrong", replacement="right"))
    context, store, settings = make_context(tmp_path, backend)
    settings.set_public(CHAT, True)
    group = dict(chat_type="supergroup")
    command(context, "/review 甲乙\n---\nthis is wrong", user_id=77, **group)
    first = newest_done(store)
    second = command(context, "/review 甲乙\n---\nthis is wrong", user_id=88, message_id=21, **group)
    return context, store, backend, first, second, group


def job_from_markup(store, message):
    (text, kwargs), = message.sent[-1:]
    button = kwargs["reply_markup"].inline_keyboard[0][0]
    return text, store.get(CHAT, button.callback_data.split(":")[1])


def test_a_second_member_gets_own_controls_for_reused_content_without_a_model_call(tmp_path):
    context, store, backend, first, second, group = shared_content(tmp_path)
    assert len(backend.calls) == 1  # the report is reused, not recomputed
    text, job = job_from_markup(store, second)
    assert job is not None and job is not first
    assert job.user_id == 88 and first.user_id == 77
    assert job.state == "done" and job.report is first.report  # one immutable computed report
    # Separate mutable state: nothing was copied from the first requester.
    assert job.accepted == {} and job.skipped == set()
    assert job.accepted is not first.accepted and job.skipped is not first.skipped
    assert first.accepted == {} and first.delivered is True
    assert "刚审校过" in text and job.result_message_ids
    # The second member works their own copy; the first one is untouched.
    own = press(context, f"rv:{job.id}:a:1", Msg(job.result_message_ids[-1], "summary"), user_id=88, **group)
    assert own.edits and job.accepted and first.accepted == {}
    mine = press(context, f"rv:{first.id}:a:1", Msg(first.result_message_ids[-1]), user_id=77, **group)
    assert mine.edits and first.accepted and job.accepted == {first.report.issues[0].key: 0}


def test_a_second_member_still_cannot_press_the_first_members_buttons(tmp_path):
    context, store, backend, first, second, group = shared_content(tmp_path)
    assert store.get(CHAT, first.id) is not None
    denied = press(context, f"rv:{first.id}:a:1", Msg(first.result_message_ids[-1]), user_id=88, **group)
    assert denied.answers == [(review_bot.NOT_OWNER_TOAST, True)] and not first.accepted
    assert denied.edits == []
    _, job = job_from_markup(store, second)
    assert job.accepted == {}


def test_repeating_the_same_content_points_at_the_requesters_own_result(tmp_path):
    context, store, backend, first, second, group = shared_content(tmp_path)
    _, job = job_from_markup(store, second)
    press(context, f"rv:{job.id}:a:1", Msg(job.result_message_ids[-1]), user_id=88, **group)
    again = command(context, "/review 甲乙\n---\nthis is wrong", user_id=88, message_id=22, **group)
    assert len(backend.calls) == 1 and store.stats()["jobs"] == 2  # no clone, no new call
    (_, kwargs), = again.sent
    assert kwargs["reply_to_message_id"] == job.result_message_ids[0]
    assert kwargs["reply_to_message_id"] != first.result_message_ids[0]
    assert job.accepted  # the second member's own state survives the repeat
    # The first requester keeps pointing at her own result and state.
    back = command(context, "/review 甲乙\n---\nthis is wrong", user_id=77, message_id=23, **group)
    (_, back_kwargs), = back.sent
    assert back_kwargs["reply_to_message_id"] == first.result_message_ids[0]
    assert len(backend.calls) == 1 and store.stats()["jobs"] == 2


def test_a_second_member_does_not_inherit_the_first_members_accepted_issues(tmp_path):
    backend = FakeBackend(answer=lambda s, t: wire_response(s, t, find="wrong", replacement="right"))
    context, store, settings = make_context(tmp_path, backend)
    settings.set_public(CHAT, True)
    group = dict(chat_type="supergroup")
    command(context, "/review 甲乙\n---\nthis is wrong", user_id=77, **group)
    first = newest_done(store)
    press(context, f"rv:{first.id}:a:1", Msg(first.result_message_ids[-1]), user_id=77, **group)
    assert first.accepted and first.delivered
    first_result_ids, first_keyboard = list(first.result_message_ids), first.result_message_ids[-1]
    second = command(context, "/review 甲乙\n---\nthis is wrong", user_id=88, message_id=21, **group)
    _, job = job_from_markup(store, second)
    assert job.accepted == {} and job.skipped == set()  # nothing was copied from the first member
    assert first.accepted and first.result_message_ids == first_result_ids
    assert first.result_message_ids[-1] == first_keyboard
    assert len(backend.calls) == 1


# --- MY-338: delivery in flight, waiting requesters, resend and toasts -----------


class GatedBackend(FakeBackend):
    """Holds the model call until the test releases it.

    A second submission then lands while the first review is genuinely running,
    which is the state the waiter queue exists for; nothing here races.
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    async def semantic_review(self, source, target, **kwargs):
        self.started.set()
        await self.release.wait()
        return await super().semantic_review(source, target, **kwargs)


SHARED = "/review 甲乙\n---\nthis is wrong"


def waiting_setup(tmp_path, *, backend=None, limit=2):
    backend = backend or GatedBackend(
        answer=lambda s, t: wire_response(s, t, find="wrong", replacement="right")
    )
    context, store, settings = make_context(tmp_path, backend, limit=limit)
    settings.set_public(CHAT, True)
    return backend, context, store


async def queue_waiter(context, store, *, user_id, message_id, group):
    """Drive a second member's identical submission into the running job."""
    source = store.find_duplicate(CHAT, store.content_key("甲乙", "this is wrong", "en"))
    message = Msg(message_id, SHARED)
    await review_bot.review_command(update_for(message, user_id=user_id, **group), context)
    return source, message


def test_new_content_is_refused_when_every_slot_is_running_or_delivering(tmp_path):
    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    for number in range(5):
        job = store.create(CHAT, 90 + number, f"s{number}", f"t{number}", "en")
        job.state = "done"  # finished, but every result is on its way to Telegram
        job.delivering = True
    message = command(context, "/review 甲\n---\na", message_id=11)
    assert texts(message) == [review_bot.BUSY_NOTICE] and backend.calls == []
    assert store.stats()["jobs"] == 5  # nothing was evicted mid-delivery


def test_content_submitted_while_the_review_runs_gets_its_own_result_and_buttons(tmp_path):
    backend, context, store = waiting_setup(tmp_path)
    group = dict(chat_type="supergroup")

    async def scenario():
        first = Msg(20, SHARED)
        task = asyncio.create_task(
            review_bot.review_command(update_for(first, user_id=77, **group), context)
        )
        await asyncio.wait_for(backend.started.wait(), 5)
        source, waiting = await queue_waiter(
            context, store, user_id=88, message_id=21, group=group
        )
        assert source is not None and source.state == "running"
        assert texts(waiting) == [review_bot.WAITER_NOTICE]  # queued, nothing submitted
        assert waiting.attempts == 1  # the notice only: no model call, no slot
        assert [w.user_id for w in source.waiters] == [88]
        backend.release.set()
        await task
        return source, waiting

    source, waiting = asyncio.run(scenario())
    assert len(backend.calls) == 1  # one model call for two requesters
    assert source.delivered and source.waiters == []  # her update is not kept
    own = store.find_owner_duplicate(CHAT, source.content_key, 88)
    assert own is not None and own is not source and own.delivered
    body = "\n".join(texts(waiting))
    # The one computed report is pointed at, not posted again: only her own
    # job, buttons and message are new.
    assert "刚审校过" in body and review_bot.RESULT_HINT in body
    assert waiting.sent[-1][1]["reply_to_message_id"] == source.result_message_ids[0]
    buttons = [
        button
        for _, kwargs in waiting.sent
        if kwargs.get("reply_markup")
        for row in kwargs["reply_markup"].inline_keyboard
        for button in row
    ]
    assert buttons and {b.callback_data.split(":")[1] for b in buttons} == {own.id}
    # Each requester works her own copy, and the chat spent one rate-limit slot.
    pressed = press(context, f"rv:{own.id}:a:1", Msg(own.result_message_ids[-1]), user_id=88, **group)
    assert pressed.edits and own.accepted and source.accepted == {}
    limiter = context.application.bot_data[RATE_LIMITER_KEY]
    assert [limiter.allow(CHAT), limiter.allow(CHAT)] == [True, False]


def test_a_fifth_waiter_is_told_to_submit_again_shortly(tmp_path):
    backend, context, store = waiting_setup(tmp_path)
    group = dict(chat_type="supergroup")

    async def scenario():
        first = Msg(20, SHARED)
        task = asyncio.create_task(
            review_bot.review_command(update_for(first, user_id=77, **group), context)
        )
        await asyncio.wait_for(backend.started.wait(), 5)
        queued, refused = [], None
        for number, user_id in enumerate((88, 89, 90, 91)):
            source, message = await queue_waiter(
                context, store, user_id=user_id, message_id=30 + number, group=group
            )
            queued.append(message)
        source, refused = await queue_waiter(
            context, store, user_id=92, message_id=40, group=group
        )
        backend.release.set()
        await task
        return source, queued, refused

    source, queued, refused = asyncio.run(scenario())
    # Each of the four was queued and then served her own result, in place.
    assert [texts(message)[0] for message in queued] == [review_bot.WAITER_NOTICE] * 4
    assert all("刚审校过" in "\n".join(texts(m)) for m in queued)
    assert texts(refused) == [review_bot.WAITER_FULL_NOTICE]
    assert source.waiters == [] and source.delivered
    # Four waiters plus the source fit the chat's five slots: none is evicted.
    assert store.stats()["jobs"] == 5
    assert len([job for job in store.done_jobs(CHAT) if job.delivered]) == 5


def test_waiters_are_told_when_the_shared_review_crashes(tmp_path):
    class CrashingBackend(GatedBackend):
        async def semantic_review(self, source, target, **kwargs):
            self.started.set()
            await self.release.wait()
            raise RuntimeError("boom")  # unlike a ReviewBackendError, nothing absorbs it

    backend = CrashingBackend()
    backend, context, store = waiting_setup(tmp_path, backend=backend)
    group = dict(chat_type="supergroup")

    async def scenario():
        first = Msg(20, SHARED)
        task = asyncio.create_task(
            review_bot.review_command(update_for(first, user_id=77, **group), context)
        )
        await asyncio.wait_for(backend.started.wait(), 5)
        source, waiting = await queue_waiter(
            context, store, user_id=88, message_id=21, group=group
        )
        backend.release.set()
        await task
        return first, source, waiting

    first, source, waiting = asyncio.run(scenario())
    assert texts(first) == [review_bot.FAILED_NOTICE]
    assert waiting.sent[-1][0] == review_bot.WAITERS_FAILED_NOTICE
    assert source.state == "failed" and source.waiters == []
    assert store.find_owner_duplicate(CHAT, source.content_key, 88) is None


def test_waiters_are_dropped_silently_when_the_chat_is_revoked_mid_review(tmp_path):
    backend, context, store = waiting_setup(tmp_path)
    settings = context.application.bot_data[CHAT_SETTINGS_KEY]
    group = dict(chat_type="supergroup")

    async def scenario():
        first = Msg(20, SHARED)
        task = asyncio.create_task(
            review_bot.review_command(update_for(first, user_id=77, **group), context)
        )
        await asyncio.wait_for(backend.started.wait(), 5)
        source, waiting = await queue_waiter(
            context, store, user_id=88, message_id=21, group=group
        )
        settings.set_public(CHAT, False)
        settings.disallow(CHAT)  # /revoke lands while the model works
        backend.release.set()
        await task
        return first, source, waiting

    first, source, waiting = asyncio.run(scenario())
    assert first.sent == []  # the requester is told nothing, as before
    assert texts(waiting) == [review_bot.WAITER_NOTICE]  # the waiter gets no result either
    assert source.state == "failed" and source.waiters == []


def test_a_part_with_an_unknown_outcome_is_not_sent_again(tmp_path, monkeypatch):
    monkeypatch.setattr(
        review_bot, "format_report", lambda report, footer="": ["part one", "part two"]
    )

    class PartlyFailingMessage(Msg):
        def maybe_fail(self, attempt):
            if attempt == 2:  # the second part
                raise NetworkError("uncertain delivery")

    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    message = PartlyFailingMessage(10, "/review 甲\n---\na")
    asyncio.run(review_bot.review_command(update_for(message), context))
    job = newest_done(store)
    assert texts(message) == ["part one", review_bot.DELIVERY_FAILED_UNCERTAIN_NOTICE]
    assert message.attempts == 3 and job.delivered is False
    assert len(backend.calls) == 1


def test_only_a_connection_that_never_opened_counts_as_provably_unsent():
    classify = channel.is_presend_network_error
    # The connection itself failed: no request byte reached Telegram.
    assert classify(network_error(httpx.ConnectError("connection refused")))
    assert classify(timed_out(httpx.ConnectTimeout("connect timed out")))
    assert classify(network_error(httpx.ProxyError("proxy refused")))
    # The request may have been processed: retrying can post the report twice.
    assert not classify(NetworkError("read failed"))  # no cause at all
    assert not classify(network_error(httpx.ReadError("read failed")))
    assert not classify(network_error(httpx.RemoteProtocolError("server disconnected")))
    assert not classify(network_error(httpx.WriteError("write failed")))
    request = httpx.Request("POST", "https://api.telegram.org/bot/sendMessage")
    gateway_failure = httpx.HTTPStatusError(
        "bad gateway", request=request, response=httpx.Response(502, request=request)
    )
    assert not classify(network_error(gateway_failure))
    assert not classify(TimedOut())
    assert not classify(timed_out(httpx.ReadTimeout("read timed out")))
    assert not classify(BadRequest("can't parse entities"))  # a NetworkError subclass
    assert not classify(Forbidden("bot was kicked"))
    # PTB chains its own exception, so an extra link before the httpx one is walked.
    nested = network_error(ValueError("transport"))
    nested.__cause__.__cause__ = httpx.ConnectError("connection refused")
    assert classify(nested)


# Failures that provably happened before the request was written.
PRE_SEND_FAILURES = {
    "connect_error": lambda: network_error(httpx.ConnectError("connection refused")),
    "connect_timeout": lambda: timed_out(httpx.ConnectTimeout("connect timed out")),
}
# Failures whose outcome is unknown: Telegram may already have the message.
UNCERTAIN_FAILURES = {
    "read_error": lambda: network_error(httpx.ReadError("read failed")),
    "remote_protocol_error": lambda: network_error(
        httpx.RemoteProtocolError("server disconnected")
    ),
    "bare_network_error": lambda: NetworkError("read failed"),
    "timed_out": TimedOut,
}


@pytest.mark.parametrize("failure", list(UNCERTAIN_FAILURES), ids=list(UNCERTAIN_FAILURES))
def test_an_uncertain_network_failure_is_never_retried(tmp_path, failure):
    raise_failure = UNCERTAIN_FAILURES[failure]

    class FailingMessage(Msg):
        def maybe_fail(self, attempt):
            if attempt == 1:
                raise raise_failure()

    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    message = FailingMessage(10, "/review 甲\n---\na")
    asyncio.run(review_bot.review_command(update_for(message), context))
    job = newest_done(store)
    # One failed report send and the notice: never a second report send.
    assert message.attempts == 2
    assert texts(message) == [review_bot.DELIVERY_FAILED_UNCERTAIN_NOTICE]
    assert job.delivered is False and job.result_message_ids == []
    assert len(backend.calls) == 1
    button = message.sent[0][1]["reply_markup"].inline_keyboard[0][0]
    assert button.callback_data == f"rv:{job.id}:d"
    assert job.state == "done"
    assert len(button.callback_data.encode()) <= 64  # Telegram's callback_data limit


@pytest.mark.parametrize("failure", list(PRE_SEND_FAILURES), ids=list(PRE_SEND_FAILURES))
def test_a_connection_that_never_opened_is_retried_once_and_arrives(tmp_path, failure):
    raise_failure = PRE_SEND_FAILURES[failure]

    class FlakyMessage(Msg):
        def maybe_fail(self, attempt):
            if attempt == 1:
                raise raise_failure()

    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    message = FlakyMessage(10, "/review 甲\n---\na")
    asyncio.run(review_bot.review_command(update_for(message), context))
    job = newest_done(store)
    assert message.attempts == 2 and len(backend.calls) == 1  # the send and its one retry
    assert "语义疑点（实验性" in "\n".join(texts(message))
    assert review_bot.DELIVERY_FAILED_NOTICE not in texts(message)
    assert review_bot.DELIVERY_FAILED_UNCERTAIN_NOTICE not in texts(message)
    assert job.delivered is True and job.result_message_ids
    assert review_bot.DELIVERY_FAILED_NOTICE not in "\n".join(texts(message))


PAIR_BODY = "/review 甲乙\n---\nthis is wrong"


def test_a_review_held_by_an_unreachable_admin_check_says_so_and_is_kept(tmp_path):
    backend = FakeBackend()
    context, store, _ = make_context(tmp_path, backend)
    unreachable = [True]

    async def get_chat_member(chat_id, user_id):
        if backend.calls and unreachable[0]:
            raise NetworkError("blip")
        return SimpleNamespace(status="administrator")

    context.bot.get_chat_member = get_chat_member
    group = dict(user_id=77, chat_type="supergroup")

    held = command(context, PAIR_BODY, **group)
    assert texts(held) == [RESULT_LOST_NOTICE]
    unreachable[0] = False
    again = command(context, PAIR_BODY, **group)

    assert "语义疑点（实验性" in "\n".join(texts(again))
    assert len(backend.calls) == 1


def test_a_held_report_is_not_sent_to_a_requester_demoted_since(tmp_path):
    backend = FakeBackend()
    context, _, _ = make_context(tmp_path, backend)
    status, down, calls = ["administrator"], [True], []

    async def get_chat_member(chat_id, user_id):
        calls.append(user_id)
        if backend.calls and down[0]:
            raise NetworkError("blip")
        return SimpleNamespace(status=status[0])

    context.bot.get_chat_member = get_chat_member
    group = dict(user_id=77, chat_type="supergroup")
    command(context, PAIR_BODY, **group)  # held: the admin check cannot run
    status[0], down[0] = "member", False
    before = len(calls)
    again = command(context, PAIR_BODY, **group)  # the actor check is still cached

    assert again.sent == [] and len(calls) > before


def shared_pointer_setup(tmp_path):
    """A first member's result is in the chat; a second member submits the pair."""
    backend = FakeBackend(
        answer=lambda s, t: wire_response(s, t, find="wrong", replacement="right")
    )
    context, store, settings = make_context(tmp_path, backend)
    settings.set_public(CHAT, True)
    group = dict(chat_type="supergroup")
    command(context, PAIR_BODY, user_id=77, **group)
    first = newest_done(store)
    assert first is not None and first.delivered and len(backend.calls) == 1
    return backend, context, store, first, group


@pytest.mark.parametrize(
    ("failure", "attempts", "notice"),
    [
        ("connect_twice", 3, review_bot.DELIVERY_FAILED_NOTICE),
        ("read_error", 2, review_bot.DELIVERY_FAILED_UNCERTAIN_NOTICE),
        ("timed_out", 2, review_bot.DELIVERY_FAILED_UNCERTAIN_NOTICE),
    ],
)
def test_a_failed_shared_pointer_leaves_the_requester_a_resend_button(
    tmp_path, failure, attempts, notice
):
    backend, context, store, first, group = shared_pointer_setup(tmp_path)

    def raise_failure():
        if failure == "timed_out":
            raise TimedOut()
        if failure == "read_error":
            raise network_error(httpx.ReadError("read failed"))
        raise network_error(httpx.ConnectError("connection refused"))

    failing_attempts = (1, 2) if failure == "connect_twice" else (1,)

    class FailingPointer(Msg):
        def maybe_fail(self, attempt):
            if attempt in failing_attempts:
                raise_failure()

    message = FailingPointer(21, PAIR_BODY)
    asyncio.run(
        review_bot.review_command(
            update_for(message, user_id=88, chat_type="supergroup"), context
        )
    )
    job = store.find_owner_duplicate(CHAT, first.content_key, 88)
    assert job is not None and job is not first and job.user_id == 88
    assert first.content_key == store.content_key("甲乙", "this is wrong", "en")
    # The pointer (plus its one retry when pre-send) and then the notice.
    assert message.attempts == attempts
    assert texts(message) == [notice]
    assert job.delivered is False and job.result_message_ids == []
    assert len(backend.calls) == 1  # the report was reused, not reviewed again
    button = message.sent[0][1]["reply_markup"].inline_keyboard[0][0]
    assert button.callback_data == f"rv:{job.id}:d" and "重新发送" in button.text
    # Her own button sends the stored report, with no second model call.
    query = press(context, button.callback_data, message, user_id=88, **group)
    assert query.answers == [(None, False)]
    assert job.delivered is True and job.result_message_ids
    assert "语义疑点（实验性" in texts(message)[-1]
    assert len(backend.calls) == 1


def test_a_waiters_failed_shared_pointer_leaves_her_own_resend_button(tmp_path):
    backend, context, store = waiting_setup(tmp_path)
    group = dict(chat_type="supergroup")

    class FailingPointerMsg(Msg):
        failed = False

        async def reply_text(self, text, **kwargs):
            if not self.failed and "刚审校过" in text:
                self.failed = True
                self.attempts += 1
                raise network_error(httpx.ReadError("read failed"))
            return await super().reply_text(text, **kwargs)

    async def scenario():
        first = Msg(20, SHARED)
        task = asyncio.create_task(
            review_bot.review_command(update_for(first, user_id=77, **group), context)
        )
        await asyncio.wait_for(backend.started.wait(), 5)
        waiting = FailingPointerMsg(21, SHARED)
        await review_bot.review_command(
            update_for(waiting, user_id=88, **group), context
        )
        backend.release.set()
        await task
        return store.done_jobs(CHAT)[-1], waiting  # newest first: the source is oldest

    source, waiting = asyncio.run(scenario())
    assert source.delivered
    own = store.find_owner_duplicate(CHAT, source.content_key, 88)
    assert own is not None and own is not source
    assert own.delivered is False and own.result_message_ids == []
    assert texts(waiting) == [
        review_bot.WAITER_NOTICE,
        review_bot.DELIVERY_FAILED_UNCERTAIN_NOTICE,
    ]
    button = waiting.sent[-1][1]["reply_markup"].inline_keyboard[0][0]
    assert button.callback_data == f"rv:{own.id}:d"
    press(context, button.callback_data, waiting, user_id=88, **group)
    assert own.delivered is True and own.result_message_ids
    assert "语义疑点（实验性" in texts(waiting)[-1]
    assert len(backend.calls) == 1  # one model call served both members


def resend_setup(tmp_path):
    backend = FakeBackend()
    context, store, settings = make_context(tmp_path, backend)
    settings.set_public(CHAT, True)
    group = dict(chat_type="supergroup")
    notice = command(context, SHARED, user_id=77, fail_times=2, **group)
    job = newest_done(store)
    assert job is not None and not job.delivered and len(backend.calls) == 1
    return context, store, backend, job, notice, group


def test_the_resend_button_sends_the_stored_result_without_another_model_call(tmp_path):
    context, store, backend, job, notice, group = resend_setup(tmp_path)
    (text, kwargs), = notice.sent
    assert text == review_bot.DELIVERY_FAILED_NOTICE
    button = kwargs["reply_markup"].inline_keyboard[0][0]
    assert button.callback_data == f"rv:{job.id}:d" and "重新发送" in button.text

    query = press(context, button.callback_data, notice, user_id=77, **group)
    assert query.answers == [(None, False)]
    assert job.delivered is True and job.result_message_ids
    assert review_bot.RESULT_HINT in texts(notice)[-1]
    assert len(backend.calls) == 1  # the stored report, no second review
    sent_before = len(notice.sent)
    again = press(context, button.callback_data, notice, user_id=77, **group)
    assert again.answers == [(None, False)] and len(notice.sent) == sent_before


def test_only_the_requester_or_an_admin_may_press_resend(tmp_path):
    context, store, backend, job, notice, group = resend_setup(tmp_path)
    data = f"rv:{job.id}:d"
    denied = press(context, data, notice, user_id=88, **group)
    assert denied.answers == [(review_bot.NOT_OWNER_TOAST, True)]
    assert job.delivered is False and len(backend.calls) == 1
    admin = press(context, data, notice, user_id=OWNER, **group)
    assert admin.answers == [(None, False)] and job.delivered is True


def test_the_expiry_and_issue_toasts_are_bilingual_and_fit_telegram():
    for toast in (review_bot.EXPIRED_TOAST, review_bot.TR_EXPIRED_TOAST):
        assert len(toast) <= 200 and "\n" in toast  # one line per language
    for toast in (review_bot.DENIED_TOAST, review_bot.NOT_OWNER_TOAST):
        assert len(toast) <= 200 and "/" in toast  # both languages on one line
    assert review_bot.TR_EXPIRED_TOAST != review_bot.EXPIRED_TOAST
    assert "/tr" in review_bot.TR_EXPIRED_TOAST  # what actually brings the record back
    assert "/review" not in review_bot.TR_EXPIRED_TOAST
    assert "/review" in review_bot.EXPIRED_TOAST


def test_an_issue_number_outside_the_report_answers_unknown_issue(tmp_path):
    context, _, job, kb = card_flow(tmp_path)
    for data in (f"rv:{job.id}:c:0", f"rv:{job.id}:c:9"):
        assert press(context, data, kb).answers == [
            (review_bot.ACCEPT_REASONS["unknown_issue"], True)
        ]


def test_waiter_joining_during_resend_or_shared_delivery_is_released(tmp_path):
    context, store, backend, job, _, group = resend_setup(tmp_path)
    entered, release = asyncio.Event(), asyncio.Event()

    class SlowMsg(Msg):
        async def reply_text(self, text, **kwargs):
            if not entered.is_set():
                entered.set()
                await asyncio.wait_for(release.wait(), 5)
            return await super().reply_text(text, **kwargs)

    async def scenario():
        slow = SlowMsg(50)
        q = Query(f"rv:{job.id}:d", slow)
        resend = asyncio.create_task(
            review_bot.review_callback(update_for(slow, user_id=77, query=q, **group), context)
        )
        await asyncio.wait_for(entered.wait(), 5)
        late = Msg(51, SHARED)
        await review_bot.review_command(update_for(late, user_id=88, **group), context)
        assert texts(late) == [review_bot.WAITER_NOTICE]
        release.set()
        await asyncio.wait_for(resend, 5)
        # Variant: user 90 arrives while user 89's shared pointer is mid-send.
        entered2, release2 = asyncio.Event(), asyncio.Event()

        class SlowShareMsg(Msg):
            async def reply_text(self, text, **kwargs):
                if not entered2.is_set():
                    entered2.set()
                    await asyncio.wait_for(release2.wait(), 5)
                return await super().reply_text(text, **kwargs)

        share_msg = SlowShareMsg(52, SHARED)
        share_task = asyncio.create_task(
            review_bot.review_command(update_for(share_msg, user_id=89, **group), context)
        )
        await asyncio.wait_for(entered2.wait(), 5)
        late2 = Msg(53, SHARED)
        await review_bot.review_command(update_for(late2, user_id=90, **group), context)
        assert texts(late2) == [review_bot.WAITER_NOTICE]
        release2.set()
        await asyncio.wait_for(share_task, 5)
        return late, late2

    late, late2 = asyncio.run(scenario())
    assert any("刚审校过" in t for t in texts(late)) and job.waiters == []
    assert any("刚审校过" in t for t in texts(late2))
    assert all(j.waiters == [] for j in store.done_jobs(CHAT))
    assert len(backend.calls) == 1


def test_release_waiters_isolates_full_notice_errors_and_skips_resubmitted_waiter(tmp_path):
    backend, context, store = waiting_setup(tmp_path)
    group = dict(chat_type="supergroup")
    entered1, release1 = asyncio.Event(), asyncio.Event()

    class FailingNoticeMsg(Msg):
        async def reply_text(self, text, **kwargs):
            if text == review_bot.WAITER_SLOTS_FULL_NOTICE:
                raise TimedOut()
            return await super().reply_text(text, **kwargs)

    class SlowWaiterMsg(Msg):
        async def reply_text(self, text, **kwargs):
            if text != review_bot.WAITER_NOTICE and not entered1.is_set():
                entered1.set()
                await asyncio.wait_for(release1.wait(), 5)
            return await super().reply_text(text, **kwargs)

    async def scenario():
        first = Msg(20, SHARED)
        task = asyncio.create_task(
            review_bot.review_command(update_for(first, user_id=77, **group), context)
        )
        await asyncio.wait_for(backend.started.wait(), 5)
        w1 = SlowWaiterMsg(21, SHARED)
        await review_bot.review_command(update_for(w1, user_id=88, **group), context)
        w2 = Msg(22, SHARED)
        await review_bot.review_command(update_for(w2, user_id=89, **group), context)
        backend.release.set()
        await asyncio.wait_for(entered1.wait(), 5)
        # Waiter 89 resubmits while waiter 88 is being answered; she must only get one job.
        w2_repeat = Msg(23, SHARED)
        await review_bot.review_command(update_for(w2_repeat, user_id=89, **group), context)
        release1.set()
        await asyncio.wait_for(task, 5)
        # Also verify a throwing slots_full_notice on waiter #1 does not abort waiter #2.
        source = newest_done(store)
        for uid in (91, 92, 93, 94):
            j = store.create(CHAT, uid, f"甲{uid}", f"a{uid}", "en")
            j.delivering = True
        f1, f2 = FailingNoticeMsg(24), Msg(25)
        store.join_waiters(source, 95, update_for(f1, user_id=95, **group))
        store.join_waiters(source, 96, update_for(f2, user_id=96, **group))
        await review_bot._release_waiters(context, source)
        return w2, w2_repeat, f2

    w2, w2_repeat, f2 = asyncio.run(scenario())
    user89_jobs = [j for j in store.done_jobs(CHAT) if j.user_id == 89]
    assert len(user89_jobs) == 1
    assert any("刚审校过" in t for t in texts(w2_repeat))
    assert texts(w2) == [review_bot.WAITER_NOTICE]
    assert texts(f2) == [review_bot.WAITER_SLOTS_FULL_NOTICE]


def test_double_tapping_resend_sends_the_report_only_once(tmp_path):
    context, store, backend, job, _, group = resend_setup(tmp_path)
    answer_entered, release_answer = asyncio.Event(), asyncio.Event()

    class SlowQuery(Query):
        async def answer(self, text=None, show_alert=False):
            await super().answer(text, show_alert)
            answer_entered.set()
            await asyncio.wait_for(release_answer.wait(), 5)

    async def scenario():
        msg = Msg(60)
        q1, q2 = SlowQuery(f"rv:{job.id}:d", msg), Query(f"rv:{job.id}:d", msg)
        t1 = asyncio.create_task(
            review_bot.review_callback(update_for(msg, user_id=77, query=q1, **group), context)
        )
        await asyncio.wait_for(answer_entered.wait(), 5)
        assert job.delivering is True
        t2 = asyncio.create_task(
            review_bot.review_callback(update_for(msg, user_id=77, query=q2, **group), context)
        )
        await asyncio.wait_for(t2, 5)  # second tap finishes immediately while first awaits answer()
        assert job.delivering is True  # not cleared by the second tap
        release_answer.set()
        await asyncio.wait_for(t1, 5)
        return msg, q1, q2

    msg, q1, q2 = asyncio.run(scenario())
    assert len(msg.sent) == 1 and job.delivered is True and job.delivering is False
    assert q1.answers == [(None, False)] and q2.answers == [(None, False)]
    assert len(backend.calls) == 1


def test_back_to_summary_keeps_result_hint_footer(tmp_path):
    context, _, job, kb = card_flow(tmp_path)
    initial_text = review_bot.format_report(job.report, footer=review_bot.RESULT_HINT)[-1]
    assert review_bot.RESULT_HINT in initial_text

    press(context, f"rv:{job.id}:c:1", kb)
    back = press(context, f"rv:{job.id}:s", kb)
    assert back.answers == [(None, False)]
    assert len(back.edits) == 1
    edited_text, edited_kwargs = back.edits[0]
    assert edited_text == initial_text
    assert review_bot.RESULT_HINT in edited_text
    assert edited_kwargs["parse_mode"] == "HTML"
    assert edited_kwargs["reply_markup"] is not None


@pytest.mark.parametrize(
    "error_message",
    [
        "Bad Request: can't find end of the entity starting at byte offset 5",
        'Bad Request: unsupported start tag "div" at byte offset 0',
        'Bad Request: unexpected end tag "b" at byte offset 4',
    ],
)
def test_review_edit_falls_back_to_plain_on_html_parse_bad_request(error_message):
    class ParseFailQuery(Query):
        async def edit_message_text(self, text, **kwargs):
            self.edits.append((text, kwargs))
            if kwargs.get("parse_mode") == "HTML":
                raise BadRequest(error_message)

    msg = Msg(10)
    query = ParseFailQuery("rv:id:c:1", msg)
    markup = review_bot.resend_keyboard(
        review_bot.ReviewJob(
            id="x", chat_id=CHAT, user_id=OWNER, source="a", target="b",
            direction="en", content_key="k", created_at=0.0, report_created_at=0.0,
        )
    )
    asyncio.run(review_bot._edit(update_for(msg, query=query), "<b>疑点</b> &amp; 说明", markup))

    assert len(query.edits) == 2
    assert query.edits[0][1]["parse_mode"] == "HTML"
    assert query.edits[1] == ("疑点 & 说明", {"reply_markup": markup})


def test_review_edit_ignores_not_modified_and_reraises_other_bad_request():
    class NotModifiedQuery(Query):
        async def edit_message_text(self, text, **kwargs):
            self.edits.append((text, kwargs))
            raise BadRequest("Message is not modified")

    class MissingQuery(Query):
        async def edit_message_text(self, text, **kwargs):
            self.edits.append((text, kwargs))
            raise BadRequest("Message to edit not found")

    msg = Msg(10)
    q_same = NotModifiedQuery("rv:id:c:1", msg)
    asyncio.run(review_bot._edit(update_for(msg, query=q_same), "<b>ok</b>", None))
    assert len(q_same.edits) == 1

    q_missing = MissingQuery("rv:id:c:1", msg)
    with pytest.raises(BadRequest, match="Message to edit not found"):
        asyncio.run(review_bot._edit(update_for(msg, query=q_missing), "<b>ok</b>", None))
    assert len(q_missing.edits) == 1


def test_concurrent_callbacks_serialize_per_job_and_snapshot_revision(tmp_path):
    context, _, job, _ = card_flow(tmp_path)
    issue_key = job.report.issues[0].key
    edit_entered = asyncio.Event()
    release_edit = asyncio.Event()
    recorded_edits: list[str] = []

    class SlowEditQuery(Query):
        async def edit_message_text(self, text, **kwargs):
            if not edit_entered.is_set():
                edit_entered.set()
                await asyncio.wait_for(release_edit.wait(), 5)
            recorded_edits.append(text)
            await super().edit_message_text(text, **kwargs)

    class RecordingQuery(Query):
        async def edit_message_text(self, text, **kwargs):
            recorded_edits.append(text)
            await super().edit_message_text(text, **kwargs)

    async def scenario():
        msg = Msg(90)
        q_accept = SlowEditQuery(f"rv:{job.id}:a:1", msg)
        q_undo = RecordingQuery(f"rv:{job.id}:u:1", msg)
        t_accept = asyncio.create_task(
            review_bot.review_callback(update_for(msg, query=q_accept), context)
        )
        await asyncio.wait_for(edit_entered.wait(), 5)
        t_undo = asyncio.create_task(
            review_bot.review_callback(update_for(msg, query=q_undo), context)
        )
        await asyncio.sleep(0)
        # While t_accept holds the lock inside _edit, t_undo has not mutated job.accepted yet.
        assert issue_key in job.accepted
        release_edit.set()
        await asyncio.gather(t_accept, t_undo)
        assert job.accepted == {}
        assert "已采纳 ✅" in recorded_edits[0]
        assert "待处理" in recorded_edits[1]

        # Now verify _send_revision snapshots accepted_snapshot BEFORE any await:
        # mutate job.accepted during query.answer() while _send_revision runs directly.
        job.accepted[issue_key] = 0

        class MutatingAnswerQuery(Query):
            async def answer(self, text=None, show_alert=False):
                await super().answer(text, show_alert)
                job.accepted.pop(issue_key, None)

        rev_msg = Msg(91)
        q_rev = MutatingAnswerQuery(f"rv:{job.id}:f", rev_msg)
        await review_bot._send_revision(update_for(rev_msg, query=q_rev), context, job)
        return rev_msg

    rev_msg = asyncio.run(scenario())
    assert len(rev_msg.sent) == 1
    body = rev_msg.sent[0][0]
    assert "已采纳 1 条" in body
    assert "this is right now" in body


def test_user_id_none_never_collides_across_jobs_last_or_callbacks(tmp_path, monkeypatch):
    from wuwaterm_telegram import bot as bot_mod
    from wuwaterm_telegram.bot import TranslationActor

    backend = FakeBackend(answer=lambda s, t: wire_response(s, t, find="wrong", replacement="right"))
    context, store, settings = make_context(tmp_path, backend)
    settings.set_public(CHAT, True)
    group = dict(chat_type="supergroup")

    def anon_msg(mid, text=None, *, fail_times=0):
        m = Msg(mid, text)
        m.sender_chat = SimpleNamespace(id=CHAT, type="supergroup")
        m.fail_times = fail_times
        return m

    # Undelivered user_id=None job must not be handed to another user_id=None on /review last.
    m1 = anon_msg(10, "/review 甲乙\n---\nthis is wrong", fail_times=2)
    asyncio.run(review_bot.review_command(update_for(m1, user_id=None, **group), context))
    first = newest_done(store)
    assert first is not None and first.user_id is None and not first.delivered

    m_last = anon_msg(20, "/review last")
    asyncio.run(review_bot.review_command(update_for(m_last, user_id=None, **group), context))
    assert texts(m_last) == [review_bot.NO_LAST_NOTICE]

    # Deliver first job, then a second user_id=None submission gets its own job (not first's).
    assert press(context, f"rv:{first.id}:d", Msg(21), user_id=OWNER, **group).answers == [(None, False)]
    assert first.delivered
    second_msg = anon_msg(22, "/review 甲乙\n---\nthis is wrong")
    asyncio.run(review_bot.review_command(update_for(second_msg, user_id=None, **group), context))
    _, second_job = job_from_markup(store, second_msg)
    assert second_job is not None and second_job is not first
    assert len(backend.calls) == 1

    # Untrusted user_id=None callback cannot act on a user_id=None job or /tr record.
    async def untrusted_actor(*_args, **_kwargs):
        return TranslationActor("public_member", trusted=False, rate_limited=True)

    monkeypatch.setattr(bot_mod, "_translation_actor", untrusted_actor)
    denied_job = press(context, f"rv:{first.id}:a:1", Msg(23), user_id=None, **group)
    assert denied_job.answers == [(review_bot.NOT_OWNER_TOAST, True)]
    assert not first.accepted

    tr_msg = Msg(24, "bot translation")
    offer = review_bot.offer_translation_review(
        update_for(tr_msg, user_id=None, **group),
        context, source="甲乙", target="this is wrong", direction="en",
    )
    assert offer is not None
    denied_tr = press(context, f"rv:{offer.record.id}:g", tr_msg, user_id=None, **group)
    assert denied_tr.answers == [(review_bot.NOT_OWNER_TOAST, True)]


def admins_except(context, down):
    """Everyone is a group admin; the lookup for a user in `down` cannot reach Telegram."""

    async def get_chat_member(chat_id, user_id):
        if user_id in down:
            raise NetworkError("blip")
        return SimpleNamespace(status="administrator")

    context.bot.get_chat_member = get_chat_member


def test_a_waiter_whose_admin_check_cannot_run_is_told_and_gets_no_report(tmp_path):
    backend, context, store = waiting_setup(tmp_path)
    context.application.bot_data[CHAT_SETTINGS_KEY].set_public(CHAT, False)
    down: set[int] = set()
    admins_except(context, down)
    group = dict(chat_type="supergroup")

    async def scenario():
        first = Msg(20, SHARED)
        task = asyncio.create_task(
            review_bot.review_command(update_for(first, user_id=77, **group), context)
        )
        await asyncio.wait_for(backend.started.wait(), 5)
        _, waiting = await queue_waiter(context, store, user_id=88, message_id=21, group=group)
        down.add(88)
        backend.release.set()
        await task
        return waiting

    waiting = asyncio.run(scenario())
    assert texts(waiting) == [review_bot.WAITER_NOTICE, RESULT_LOST_NOTICE]
    down.clear()
    again = command(context, SHARED, user_id=88, message_id=22, **group)
    assert "刚审校过" in "\n".join(texts(again)) and len(backend.calls) == 1


def test_a_missing_pointer_target_with_no_admin_check_is_not_silent(tmp_path):
    backend, context, _, first, group = shared_pointer_setup(tmp_path)
    context.application.bot_data[CHAT_SETTINGS_KEY].set_public(CHAT, False)
    down: set[int] = set()
    admins_except(context, down)

    class TargetGone(Msg):
        def maybe_fail(self, attempt):
            if attempt == 1:
                down.add(88)
                raise BadRequest("Message to be replied not found")

    message = TargetGone(21, PAIR_BODY)
    asyncio.run(review_bot.review_command(update_for(message, user_id=88, **group), context))
    assert texts(message) == [RESULT_LOST_NOTICE]
    down.clear()
    again = command(context, PAIR_BODY, user_id=88, message_id=22, **group)
    assert "语义疑点（实验性" in "\n".join(texts(again)) and len(backend.calls) == 1


@pytest.mark.parametrize("trouble", ["admin_check", "send"])
def test_a_revised_translation_that_does_not_arrive_is_reported(tmp_path, trouble):
    backend = FakeBackend(
        answer=lambda s, t: wire_response(s, t, find="wrong", replacement="right")
    )
    context, store, _ = make_context(tmp_path, backend)
    lookups_left: list[int] = []

    async def get_chat_member(chat_id, user_id):
        if lookups_left:
            if lookups_left[0] == 0:
                raise NetworkError("blip")
            lookups_left[0] -= 1
        return SimpleNamespace(status="administrator")

    context.bot.get_chat_member = get_chat_member
    group = dict(user_id=77, chat_type="supergroup")
    command(context, "/review 甲乙\n---\nthis is wrong now", **group)
    job = newest_done(store)
    keyboard = Msg(job.result_message_ids[-1], "summary")
    press(context, f"rv:{job.id}:a:1", keyboard, **group)

    if trouble == "admin_check":
        lookups_left.append(1)  # the button's own check passes, the delivery check cannot run
        press(context, f"rv:{job.id}:f", keyboard, **group)
    else:
        keyboard.fail_times = 2  # the send and its one retry never leave
        with pytest.raises(NetworkError):  # still reaches the error log
            press(context, f"rv:{job.id}:f", keyboard, **group)
    assert texts(keyboard) == [RESULT_LOST_NOTICE]
    lookups_left.clear()
    press(context, f"rv:{job.id}:f", keyboard, **group)
    assert "this is right now" in keyboard.sent[-1][0]
