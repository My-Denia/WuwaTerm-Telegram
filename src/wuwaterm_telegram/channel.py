"""Passive linked-channel auto-translation (HTML-preserving)."""

from __future__ import annotations

import asyncio
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from importlib import metadata
import inspect
import json
import logging
import os
import time
from types import SimpleNamespace
from typing import TYPE_CHECKING, Callable, Literal

import httpx
from telegram import Message, Update
from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter, TelegramError, TimedOut
from telegram.ext import ContextTypes

from .channel_checks import check_channel_translation
from .channel_operations import (
    CHANNEL_OPERATIONS_KEY,
    ChannelOperation,
    ChannelOperationKind,
    ChannelOperationRegistry,
    compute_content_key,
    new_operation_id,
)
from .channel_queue import ChannelTask, ChannelTaskQueue, DeliveryStartResult, PostSnapshot, TaskExecutionOutcome
from .channel_reply_index import ChannelReplyIndex, OriginalPostClaim
from .channel_runtime import ChannelRuntime
from .core_backend import CAP_DOCUMENT, HTTP_TERM_QUERY_MAX_CHARS, CoreBackendError, HttpCoreBackend
from .document import Document
from .limits import OperationExecutionBudget
from .outcome import LLMTranslationError, TRANSLATION_UNAVAILABLE_NOTICE
from .prose import count_cjk, count_latin, normalize_prose_text, source_to_chinese, strip_telegram_wrapper_noise
from .redaction import redact_id, safe_error_type, safe_text_len
from .runtime_keys import (
    CHANNEL_CAPACITY_NOTIFIER_KEY,
    CHANNEL_QUEUE_KEY,
    CHANNEL_REPLY_INDEX_KEY,
    CHANNEL_RUNTIME_KEY,
    CHAT_SETTINGS_KEY,
    CONFIG_KEY,
    CORE_BACKEND_KEY,
)
from .settings import ChatSettings
from .telegram_html import (
    normalize_and_validate_telegram_html,
    normalize_telegram_html,
    prepare_telegram_chunks,
    strip_telegram_html,
    telegram_html_has_tags,
    telegram_html_visible_text,
)

if TYPE_CHECKING:
    from .bot import BotConfig


_ChannelContext = ContextTypes.DEFAULT_TYPE | SimpleNamespace

LOGGER = logging.getLogger(__name__)
LONG_OUTPUT_MODE_SUFFIX = "plain-split"
LONG_HTML_OUTPUT_MODE_SUFFIX = "html-split"
FLOOD_RETRY_MAX_SLEEP_SECONDS = 60.0
TRANSIENT_RETRY_DELAY = 1.5
CAPACITY_SKIP_REASONS = frozenset({"queue_full", "llm_budget"})
MANUAL_INTERVENTION_REASONS = frozenset({"delivery_unknown_blocked", "delivery_unknown_cap", "queue_persistence_corrupt"})
CHANNEL_MANUAL_NOTIFIER_KEY = "wuwaterm_channel_manual_notifier"
TELEGRAM_UNREACHABLE = "telegram_unreachable"
CAPACITY_NOTIFY_COOLDOWN_SECONDS = 600.0
CAPACITY_NOTIFY_FAILURE_RETRY_SECONDS = 60.0
EDIT_BUDGET_HEADROOM_CALLS = 2
DEFAULT_CHANNEL_OPERATION_MAX_SECONDS = 900.0
_ABORTED_SLOT_RELEASE_WAIT_SECONDS = 0.5
_PRESEND_TRANSPORT_ERRORS = (httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError)

ChannelOutcomeKind = Literal[
    "delivered", "already_handled", "expired", "retryable_failure", "uncertain_delivery", "permanent_skip",
]

_PRE_SEND_REJECT_MAP: dict[str, tuple[str, str, ChannelOutcomeKind]] = {
    "lease_invalid": ("skipped", "lease_invalid", "expired"),
    "expired": ("skipped", "expired", "expired"),
    "stale_edit": ("skipped", "stale_edit_before_delivery", "already_handled"),
    "persist_failed": ("delivery", "delivery_persist_failed", "retryable_failure"),
    "persistence_corrupt": ("delivery", "queue_persistence_corrupt", "permanent_skip"),
    "unknown_cap_reached": ("skipped", "delivery_unknown_cap", "permanent_skip"),
    "delivery_unknown_blocked": ("delivery", "delivery_unknown_blocked", "uncertain_delivery"),
    "uncertain_delivery": ("delivery", "uncertain_delivery", "uncertain_delivery"),
}
_PRE_SEND_REJECT_REASONS = frozenset({"gated", "aborted", *_PRE_SEND_REJECT_MAP})
RECOVERABLE_CHANNEL_REASONS = frozenset({
    "document_unavailable", "translation_incomplete", "edit_yield", "queue_full", "llm_budget",
    "operation_budget", "timeout", "rate_limited", "upstream", "connect", "request", "network",
    "upstream_error", "service_unavailable", "translation_unavailable", "connection_error",
    "output_check_blocked", TELEGRAM_UNREACHABLE,
})
RULE_SKIP_LABELS = {
    "no_text": "没有文字", "language_threshold": "中文或英文字数太少", "too_long": "超过长度上限",
    "disabled": "自动翻译没开", "not_authorized": "群没有授权", "stale": "帖子过期", "expired": "帖子过期",
    "gated": "发送前过期或授权取消", "authorization_changed": "授权被取消",
    "authorization_changed_after_wait": "授权被取消", "authorization_changed_before_llm": "授权被取消",
    "authorization_changed_before_delivery": "授权被取消",
    "edit_untracked": "改的是没有记录的旧帖", "edit_untracked_no_date": "改的是没有记录的旧帖",
}
_CAPACITY_MISS_REASONS = frozenset({
    "llm_budget", "queue_full", "rate_limited", "operation_budget", "edit_yield", "stale_after_wait", "stale_before_llm",
})
_DELIVERY_MISS_REASONS = frozenset({
    "BadRequest", "RetryAfter", "edit_target_unavailable", "delivery_persist_failed",
    "delivery_unknown_cap", "queue_persistence_corrupt", TELEGRAM_UNREACHABLE,
})
_MEDIA_ATTRIBUTES = ("photo", "video", "animation", "document", "audio", "voice", "video_note", "sticker", "poll")
_TASK_STATE_BY_OUTCOME = {
    "delivered": "completed", "already_handled": "completed", "expired": "expired", "retryable_failure": "retry",
}


@dataclass(frozen=True)
class ChannelPostOutcome:
    kind: ChannelOutcomeKind
    reason: str = ""
    retry_after_seconds: float = 0.0


class CapacitySkipNotifier:
    """Rate-limited owner DM bookkeeping for capacity/manual-intervention skips."""

    def __init__(
        self, *, cooldown_seconds: float = CAPACITY_NOTIFY_COOLDOWN_SECONDS,
        failure_retry_seconds: float = CAPACITY_NOTIFY_FAILURE_RETRY_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._cooldown_seconds, self._failure_retry_seconds, self._clock = cooldown_seconds, failure_retry_seconds, clock
        self._last_attempt_at: float | None = None
        self._last_attempt_ok = True
        self._pending_counts: Counter[str] = Counter()

    def note_skip(self, reason: str) -> tuple[bool, dict[str, int]]:
        self._pending_counts[reason] += 1
        now = self._clock()
        if self._last_attempt_at is not None and now - self._last_attempt_at < (self._cooldown_seconds if self._last_attempt_ok else self._failure_retry_seconds):
            return False, dict(self._pending_counts)
        self._last_attempt_at = now
        return True, dict(self._pending_counts)

    def mark_result(self, sent: bool, *, counted: dict[str, int] | None = None) -> None:
        self._last_attempt_ok = sent
        if sent and counted:
            for reason, amount in counted.items():
                if (rem := self._pending_counts.get(reason, 0) - amount) > 0:
                    self._pending_counts[reason] = rem
                else:
                    self._pending_counts.pop(reason, None)


def _get_or_init(context: _ChannelContext, key: str, cls: type, factory: Callable[[], object]):
    obj = context.application.bot_data.get(key)
    if not isinstance(obj, cls):
        obj = context.application.bot_data[key] = factory()
    return obj


async def _notify_owner(context: _ChannelContext, config: "BotConfig", reason: str, *, manual: bool = False) -> None:
    owner_user_id = getattr(config, "owner_user_id", None)
    if reason not in (MANUAL_INTERVENTION_REASONS if manual else CAPACITY_SKIP_REASONS) or not owner_user_id:
        return
    notifier = _get_or_init(context, CHANNEL_MANUAL_NOTIFIER_KEY if manual else CHANNEL_CAPACITY_NOTIFIER_KEY, CapacitySkipNotifier, CapacitySkipNotifier)
    should_notify, counts = notifier.note_skip(reason)
    if not should_notify:
        return
    total, breakdown = sum(counts.values()), "、".join(f"{n} ×{c}" for n, c in sorted(counts.items()))
    text = (
        f"频道自动翻译有 {total} 次投递因存在未知投递记录、未知上限已满或持久化文件损坏被暂停"
        f"（{breakdown}），系统不会自动重发。请用 /status 查看统计，或用 /status unknown 查看并显式处置。"
        if manual else
        f"频道自动翻译因容量限制跳过了 {total} 条帖子（{breakdown}）。"
        "频道内不会显示任何提示，请关注交付情况；可用 /status 查看计数，需要更高吞吐时调大 "
        "WUWATERM_CHANNEL_LLM_CALLS_PER_MINUTE 或 WUWATERM_CHANNEL_MAX_PENDING。"
    )
    try:
        await context.bot.send_message(chat_id=owner_user_id, text=text)
    except Exception as exc:
        notifier.mark_result(False)
        LOGGER.info("channel %s notice to owner failed: %s", "manual-intervention" if manual else "capacity", safe_error_type(exc))
        return
    notifier.mark_result(True, counted=counts)


def _channel_now(queue: ChannelTaskQueue | None = None) -> float:
    return float(queue._clock()) if (queue is not None and queue._clock is not time.time) else datetime.now(timezone.utc).timestamp()


def _message_is_fresh(message, max_age_seconds: int) -> bool:
    return (msg_date := getattr(message, "date", None)) is None or (datetime.now(timezone.utc) - msg_date).total_seconds() <= max_age_seconds


def _is_stale(context: _ChannelContext, config: "BotConfig", message) -> bool:
    deadline = getattr(context, "_queue_expires_at", None)
    return (deadline is not None and getattr(context, "_queue_clock", time.time)() >= deadline) or not _message_is_fresh(message, config.channel_max_age_seconds)


@dataclass
class _DeliverySession:
    """Unified pre-send hook combining authorization, freshness, phase, and write-ahead persist."""

    context: _ChannelContext
    config: "BotConfig"
    runtime: ChannelRuntime
    queue: ChannelTaskQueue | None
    reply_index: ChannelReplyIndex
    op_registry: ChannelOperationRegistry
    operation: ChannelOperation | None
    message: Message | _QueuedChannelMessage
    chat_id: int | None
    chat_type: str
    is_edit: bool
    update_id: int | None
    length_limit: int
    edit_work_token: int | None = None
    lease_id: int | None = None
    from_queue: bool = False
    allow_known_edit: bool = False
    allow_explicit_resend: bool = False
    start: DeliveryStartResult | None = None
    any_chunk_uncertain: bool = False
    any_api_attempted: bool = False
    last_reject_reason: str = ""

    @property
    def storage(self) -> ChannelTaskQueue:
        return self.queue or self.reply_index.queue

    def _refuse(self, reason: str) -> tuple[bool, str]:
        self.last_reject_reason = reason
        return False, reason

    def _log_gate_skip(self, reason: str, text: str, mode: str) -> tuple[bool, str]:
        _channel_event(self.runtime, stage="skipped", reason=reason, message=self.message, chat_id=self.chat_id, is_edit=self.is_edit, text_len=safe_text_len(text), mode=mode)
        return self._refuse("gated")

    async def _check_gates(self, settings: ChatSettings, *, same_db: bool, text: str, mode: str) -> tuple[bool, str] | None:
        if _is_stale(self.context, self.config, self.message):
            return self._log_gate_skip("stale_before_delivery", text, mode)
        if self.chat_id is None or settings.revoked(self.chat_id) or (not same_db and not await settings.allowed(self.chat_id)):
            return self._log_gate_skip("authorization_changed_before_delivery", text, mode)
        if self.is_edit and not self.any_api_attempted and self.edit_work_token is not None and not self.reply_index.is_latest_edit(self.chat_id, self.message.message_id, self.edit_work_token):
            return self._refuse("stale_edit")
        return None

    async def prepare_send(self, *, action: str, text: str, mode: str, expected_chunks: int | None = None) -> tuple[bool, str]:
        if self.any_chunk_uncertain:
            return self._refuse("uncertain_delivery")
        settings: ChatSettings = self.context.application.bot_data[CHAT_SETTINGS_KEY]
        same_db = self.queue is not None and settings.queue is self.queue
        if (blocked := await self._check_gates(settings, same_db=same_db, text=text, mode=mode)) is not None:
            return blocked
        try:
            if self.queue is not None:
                check_allowed = (lambda: settings.is_allowed(self.chat_id)) if same_db else None
                if refusal := await self.queue.run(self._persist_before_send, action, expected_chunks, check_allowed=check_allowed):
                    return self._log_gate_skip(refusal, text, mode) if refusal == "authorization_changed_before_delivery" else self._refuse(refusal)
                if (blocked := await self._check_gates(settings, same_db=same_db, text=text, mode=mode)) is not None:
                    return blocked
            if self.operation is not None:
                ok = self.op_registry.enter_delivering(self.operation) if self.operation.phase == "translating" else self.op_registry.is_delivering(self.operation)
                if not ok:
                    return self._refuse("aborted")
            self.any_api_attempted = True
            return True, "ok"
        finally:
            if not self.any_api_attempted and self.start is not None:
                await self.storage.run(self.undo_delivery)

    def undo_delivery(self) -> None:
        assert self.start is not None
        self.storage.undo_delivery(self.start)
        self.start = None

    def _record_kwargs(self, *, expected_chunks: int | None, now: float) -> dict:
        msg_date = getattr(self.message, "date", None)
        return {
            "is_edit": self.is_edit, "update_id": self.update_id,
            "message_date_ts": msg_date.timestamp() if msg_date is not None else None,
            "expected_chunks": expected_chunks, "lease_id": self.lease_id,
            "source": "queue" if self.from_queue else "direct",
            "chat_type": self.chat_type, "length_limit": self.length_limit, "now": now,
        }

    def _persist_before_send(
        self, action: str, expected_chunks: int | None, now: float | None = None,
        *, check_allowed: Callable[[], bool] | None = None,
    ) -> str:
        if self.queue is None or self.chat_id is None:
            return ""
        msg_id, ts = self.message.message_id, _channel_now(self.queue) if now is None else now
        if self.lease_id is not None and not self.queue.is_delivery_lease_valid(self.chat_id, msg_id, lease_id=self.lease_id, now=ts):
            return "lease_invalid"
        if self.start is not None:
            if check_allowed is not None and not check_allowed():
                return "authorization_changed_before_delivery"
            record = self.start.record
            assert record is not None
            if expected_chunks is None or expected_chunks == record.expected_chunks or action not in {"send", "edit"}:
                return ""
            return "" if self.queue.update_delivery_expected_chunks(record, expected_chunks, ts) else "persist_failed"
        start = self.queue.begin_delivery(
            chat_id=self.chat_id, message_id=msg_id, allow_known_edit=self.allow_known_edit,
            allow_explicit_resend=self.allow_explicit_resend, check_allowed=check_allowed,
            **self._record_kwargs(expected_chunks=expected_chunks, now=ts),
        )
        if not start.ok:
            return start.reason
        self.start = start
        return ""

    def mark_uncertain(self, reason: str) -> None:
        self.any_chunk_uncertain = True
        if self.queue is not None and self.chat_id is not None:
            persisted = self.queue.mark_delivery_unknown(
                self.chat_id, self.message.message_id, reason=reason or "delivery_unknown",
                **self._record_kwargs(expected_chunks=self.start.record.expected_chunks if self.start and self.start.record else None, now=_channel_now(self.queue)),
            )
            if persisted and self.from_queue and self.lease_id is not None and hasattr(self.context, "_queue_settled"):
                self.context._queue_settled = True

    def record_chunks(self, reply_ids: tuple[int, ...], total: int, *, complete: bool) -> None:
        if self.chat_id is None:
            return
        confirm = complete and self.start is not None and not self.any_chunk_uncertain
        self.reply_index.remember_many(
            self.chat_id, self.message.message_id, reply_ids, complete=complete,
            expected_chunks=total, delivery=(self.lease_id, self.update_id) if confirm else None,
        )
        if confirm:
            self.start = None
            if self.from_queue and self.lease_id is not None and hasattr(self.context, "_queue_settled"):
                self.context._queue_settled = True

    def finish_clean(self) -> None:
        if not self.from_queue and self.start is not None and not self.any_chunk_uncertain:
            assert self.queue is not None and self.chat_id is not None
            self.queue.finish_direct_delivery(self.chat_id, self.message.message_id, now=_channel_now(self.queue))
            self.start = None


def flood_wait_seconds(exc: RetryAfter) -> float:
    delay = exc.retry_after
    return max(delay.total_seconds() if isinstance(delay, timedelta) else float(delay), 0.0)


async def _gate_allows(retry_gate) -> bool:
    if retry_gate is None:
        return True
    allowed = retry_gate()
    return bool(await allowed if inspect.isawaitable(allowed) else allowed)


async def send_with_flood_retry(send_callable, *, retry_gate=None):
    try:
        return await send_callable()
    except RetryAfter as exc:
        delay = flood_wait_seconds(exc)
        if delay > FLOOD_RETRY_MAX_SLEEP_SECONDS:
            LOGGER.warning("telegram flood wait; no inline retry for %.1fs", delay)
            raise
        LOGGER.warning("telegram flood wait; retrying send in %.1fs", delay)
        await asyncio.sleep(delay)
        if not await _gate_allows(retry_gate):
            LOGGER.warning("flood-wait retry aborted: delivery gate closed")
            raise
        return await send_callable()


def is_presend_network_error(exc: TelegramError) -> bool:
    if not isinstance(exc, NetworkError) or isinstance(exc, (BadRequest, Forbidden)):
        return False
    cur = exc.__cause__
    for _ in range(8):
        if cur is None or isinstance(cur, httpx.HTTPError):
            return isinstance(cur, _PRESEND_TRANSPORT_ERRORS)
        cur = cur.__cause__
    return False


async def send_with_presend_retry(send_callable, *, retry_gate):
    retried = False

    async def send():
        nonlocal retried
        try:
            return await send_callable()
        except TelegramError as exc:
            if retried or not is_presend_network_error(exc):
                raise
            retried = True
            await asyncio.sleep(TRANSIENT_RETRY_DELAY)
            if not await _gate_allows(retry_gate):
                raise
        return await send_callable()

    return await send_with_flood_retry(send, retry_gate=retry_gate)


async def _send_guarded(session: _DeliverySession, *, action: str, text: str, mode: str, send_callable, expected_chunks: int | None = None) -> tuple[str, object | None]:
    async def gate() -> bool:
        return (await session.prepare_send(action=action, text=text, mode=mode, expected_chunks=expected_chunks))[0]

    if not await gate():
        return session.last_reject_reason, None
    return "", await send_with_flood_retry(send_callable, retry_gate=gate)


def _channel_runtime(context: _ChannelContext, config: "BotConfig") -> ChannelRuntime:
    return _get_or_init(
        context, CHANNEL_RUNTIME_KEY, ChannelRuntime,
        lambda: ChannelRuntime(max_active=config.llm_max_concurrency, max_pending=config.channel_max_pending, llm_calls_per_minute=config.channel_llm_calls_per_minute),
    )


def _channel_queue(context: _ChannelContext) -> ChannelTaskQueue:
    return _get_or_init(context, CHANNEL_QUEUE_KEY, ChannelTaskQueue, lambda: context.application.bot_data[CHANNEL_REPLY_INDEX_KEY].queue)


def _channel_operations(context: _ChannelContext) -> ChannelOperationRegistry:
    return _get_or_init(context, CHANNEL_OPERATIONS_KEY, ChannelOperationRegistry, ChannelOperationRegistry)


def _compute_channel_operation_timeout_seconds(context: _ChannelContext, config: "BotConfig", message, *, planned_calls: int, per_call_timeout: float) -> float:
    max_op_cap = float(getattr(config, "channel_operation_max_seconds", DEFAULT_CHANNEL_OPERATION_MAX_SECONDS))
    candidates = [min(max(0.0, float(per_call_timeout)) * max(1, int(planned_calls)), max(0.0, max_op_cap))]
    wall_clock = getattr(context, "_queue_clock", None)
    if (queue_expires_at := getattr(context, "_queue_expires_at", None)) is not None:
        candidates.append(max(0.0, float(queue_expires_at) - (float(wall_clock()) if wall_clock is not None else time.time())))
    if (message_date := getattr(message, "date", None)) is not None:
        now_post = float(wall_clock()) if wall_clock is not None else datetime.now(timezone.utc).timestamp()
        candidates.append(max(0.0, message_date.timestamp() + float(config.channel_max_age_seconds) - now_post))
    return max(0.0, min(candidates))


async def _enter_admission_with_budget(admission, budget: OperationExecutionBudget) -> bool:
    aenter_started = entered = False

    async def _acquire() -> None:
        nonlocal aenter_started, entered
        aenter_started = True
        await admission.__aenter__()
        entered = True

    semaphore = getattr(getattr(admission, "_runtime", None), "_semaphore", None)
    waited = bool(semaphore is not None and semaphore.locked())
    try:
        if not waited:
            budget.check_not_stopped()
            await _acquire()
        else:
            await budget.run(_acquire())
    except BaseException:
        if entered or getattr(admission, "_entered", False):
            await admission.__aexit__(None, None, None)
        elif not aenter_started and not getattr(admission, "_entered", False):
            runtime, res_id = getattr(admission, "_runtime", None), getattr(admission, "_reservation_id", None)
            if runtime is not None and res_id is not None:
                runtime._cancel_wait(res_id)
        raise
    return waited


def _edit_lacks_headroom(runtime: ChannelRuntime, required_calls: int) -> bool:
    return runtime.budget_remaining() < min(required_calls + EDIT_BUDGET_HEADROOM_CALLS, runtime.llm_calls_per_minute)


def _channel_event(
    runtime: ChannelRuntime, *, stage: str, reason: str, message=None, chat_id: int | None = None,
    is_edit: bool = False, direction: str = "unknown", text_len: int = 0, mode: str = "none", update_type: str | None = None,
) -> None:
    runtime.record(stage, reason)
    snap = runtime.snapshot()
    log = LOGGER.warning if stage in {"llm", "delivery"} and reason not in {"started", "success"} else LOGGER.info
    log(
        "channel_translation stage=%s reason=%s chat=%s incoming_message=%s edit=%s direction=%s text_len=%s mode=%s active=%s pending=%s high_water=%s%s",
        stage, reason, redact_id(chat_id), redact_id(getattr(message, "message_id", None)),
        is_edit, direction, text_len, mode, snap.active, snap.pending, snap.high_water,
        f" update={update_type}" if update_type else "",
    )


def _iso_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def _record_channel_sample(state: "_PostState", *, text: str, parse_mode: str | None, mode: str) -> None:
    if not (path := state.config.channel_samples_path):
        return
    try:
        delivered_at = datetime.now(timezone.utc)
        post_date = None if (state.from_queue and state.is_edit) else (getattr(state.message, "edit_date", None) or state.message.date)
        meta = state.http_backend.cached_meta
        record = {
            "schema": "channel-sample-v1", "origin": "production",
            "id": f"{redact_id(state.chat_id)}:{state.message_id}", "edit": state.is_edit,
            "post_date": _iso_utc(post_date) if post_date is not None else None,
            "delivered_at": _iso_utc(delivered_at),
            "latency_ms": int((delivered_at - post_date).total_seconds() * 1000) if post_date is not None else None,
            "direction": state.direction, "mode": mode,
            "source": state.pipeline_plain.strip() if mode == "dictionary" else state.document.source,
            "translation": strip_telegram_html(text) if parse_mode == "HTML" else text,
            "core_version": meta.service_version if meta is not None else "unknown",
            "bot_version": metadata.version("wuwaterm-telegram"),
        }
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600), "a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")
    except Exception as exc:
        LOGGER.warning("channel_sample_write_failed chat=%s incoming_message=%s error=%s",
                       redact_id(state.chat_id), redact_id(state.message_id), safe_error_type(exc))


async def channel_post_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    context.application.bot_data[CHANNEL_REPLY_INDEX_KEY].note_channel_update(_iso_utc(datetime.now(timezone.utc)))
    await _handle_channel_post(update, context)


async def _note_missed_post(update: Update | SimpleNamespace, context: _ChannelContext, outcome: ChannelPostOutcome) -> None:
    message, chat = update.effective_message, update.effective_chat
    if message is None or chat is None or outcome.kind == "already_handled":
        return
    reply_index: ChannelReplyIndex = context.application.bot_data[CHANNEL_REPLY_INDEX_KEY]
    key, album = (chat.id, message.message_id), getattr(message, "media_group_id", None)
    if outcome.kind == "delivered":
        await reply_index.forget_missed_posts(key, (chat.id, album))
        return
    if outcome.reason == "no_text" and album:
        key = (chat.id, album)
    previous = reply_index.missed_post(key)
    if previous and outcome.kind == "expired":
        return
    category = (
        "rule" if outcome.reason in RULE_SKIP_LABELS
        else "capacity" if outcome.reason in _CAPACITY_MISS_REASONS
        else "delivery" if (outcome.kind == "uncertain_delivery" or outcome.reason in _DELIVERY_MISS_REASONS)
        else "failed"
    )
    media = (previous["media"] if previous else "unknown") if getattr(context, "_from_channel_queue", False) else next((n for n in _MEDIA_ATTRIBUTES if getattr(message, n, None)), "text")
    await reply_index.note_missed_post(key, {
        "at": _iso_utc(getattr(message, "date", None) or datetime.now(timezone.utc)),
        "outcome": category, "reason": outcome.reason, "length": len(message.text or message.caption or ""),
        "edit": getattr(message, "edit_date", None) is not None, "media": media,
    })


@dataclass
class _PostState(_DeliverySession):
    """Per-post execution state extending ``_DeliverySession`` without duplicating fields."""

    http_backend: HttpCoreBackend = field(kw_only=True)
    started_as_edit: bool = field(kw_only=True)
    initial_text: str = field(kw_only=True)
    raw_plain: str = field(kw_only=True)
    raw_html: str | None = field(kw_only=True)
    had_raw_html: bool = False
    existing_reply_id: int | None = None
    original_claim: OriginalPostClaim | None = None
    resuming_partial: bool = False
    delivered: bool = False
    snapshot: PostSnapshot | None = None
    aborted_ops: list[ChannelOperation] = field(default_factory=list)
    plain: str = ""
    html_text: str | None = None
    direction: str = "unknown"
    to_chinese: bool = False
    pipeline_plain: str = ""
    required_calls: int = 0
    document: Document = field(init=False, repr=False)
    op_budget: OperationExecutionBudget = field(init=False, repr=False)

    @property
    def message_id(self) -> int:
        return self.message.message_id

    @property
    def settings(self) -> ChatSettings:
        return self.context.application.bot_data[CHAT_SETTINGS_KEY]

    def event(self, stage: str, reason: str, **overrides) -> None:
        _channel_event(
            self.runtime, stage=stage, reason=reason,
            **{"message": self.message, "chat_id": self.chat_id, "is_edit": self.is_edit,
               "direction": self.direction, "text_len": safe_text_len(self.plain or self.initial_text),
               "mode": "none", **overrides},
        )

    def exit(self, stage: str, reason: str, kind: ChannelOutcomeKind, **overrides) -> ChannelPostOutcome:
        self.event(stage, reason, **overrides)
        return ChannelPostOutcome(kind, reason)

    async def recover(self, stage: str, reason: str, **overrides) -> ChannelPostOutcome:
        if reason in {"llm_unavailable", "internal"}:
            reason = "upstream"
        elif stage == "llm" and reason == "invalid_response":
            reason = "translation_incomplete"
        self.event(stage, reason, **overrides)
        await self.enqueue_for_recovery(reason)
        return ChannelPostOutcome("retryable_failure" if reason in RECOVERABLE_CHANNEL_REASONS else "permanent_skip", reason)

    def expired(self) -> bool:
        return _is_stale(self.context, self.config, self.message)

    async def authorized(self) -> bool:
        return self.chat_id is not None and await self.settings.allowed(self.chat_id)

    async def enqueue_for_recovery(self, reason: str, retry_after_seconds: float = 0.0) -> None:
        if self.chat_id is None or self.from_queue or reason not in RECOVERABLE_CHANNEL_REASONS or self.queue is None:
            return
        msg_date = getattr(self.message, "date", None)
        await self.queue.run(
            self.queue.enqueue, chat_id=self.chat_id, message_id=self.message_id, chat_type=self.chat_type,
            plain=self.plain, html=self.html_text, is_edit=self.is_edit, update_id=self.update_id,
            message_date_ts=msg_date.timestamp() if msg_date is not None else None,
            length_limit=self.length_limit, reason=reason,
            document=self.document if self.required_calls > 1 else None,
            initial_delay_seconds=max(self.queue.base_backoff_seconds, retry_after_seconds, self.http_backend.retry_after_seconds()),
        )

    async def after_wait_gates(self) -> ChannelPostOutcome | None:
        if self.expired():
            return self.exit("skipped", "stale_after_wait", "expired")
        if not await self.authorized():
            return self.exit("skipped", "authorization_changed_after_wait", "expired")
        return None


def _try_abort_superseded_operations(state: _PostState) -> list[ChannelOperation]:
    if state.chat_id is None or state.update_id is None:
        return []
    post_key = (state.chat_id, state.message_id)
    if not (active_ops := state.op_registry.get_active(post_key)):
        return []
    allowed_kinds: frozenset[ChannelOperationKind] = frozenset({"original", "edit"})
    if any(op.kind == "edit" for op in active_ops) and _edit_lacks_headroom(state.runtime, Document(strip_telegram_wrapper_noise(state.raw_plain), state.raw_html, None).required_calls):
        allowed_kinds = frozenset({"original"})
    aborted = state.op_registry.abort_superseded(
        post_key, new_update_id=state.update_id, new_content_key=compute_content_key(state.raw_plain, state.raw_html),
        reason="superseded_by_edit", allowed_kinds=allowed_kinds,
    )
    for op in aborted:
        LOGGER.info("channel_operation action=abort_superseded op_id=%s chat=%s incoming_message=%s kind=%s",
                    op.operation_id, redact_id(state.chat_id), redact_id(state.message_id), op.kind)
    state.aborted_ops.extend(aborted)
    return aborted


async def _inspect(state: _PostState) -> PostSnapshot:
    assert state.chat_id is not None and state.queue is not None
    if state.reply_index.queue is state.queue:
        state.snapshot = await state.queue.run_read(state.queue.inspect_post, state.chat_id, state.message_id, now=_channel_now(state.queue))
        return state.snapshot
    now = _channel_now(state.queue)
    unknown = await state.queue.run(state.queue.get_delivery_unknown, state.chat_id, state.message_id, now=now)
    cap = await state.queue.run(state.queue.is_unknown_cap_reached, chat_id=state.chat_id, message_id=state.message_id, now=now)
    row = await state.reply_index.queue.run_read(state.reply_index._row, state.chat_id, state.message_id, None)
    state.snapshot = PostSnapshot(True, tuple(json.loads(row[0])) if row and row[0] else (), row[1] if row else None, row is not None and row[0] is None, unknown, cap)
    return state.snapshot


async def _claim_post(state: _PostState) -> ChannelPostOutcome | None:
    chat_id, snap = state.chat_id, state.snapshot
    if chat_id is None:
        return None
    assert snap is not None
    if state.allow_explicit_resend:
        if snap.reply_ids and snap.reply_expected_chunks is None:
            state.existing_reply_id, state.is_edit, state.allow_known_edit = snap.reply_ids[0], True, True
            return None
        state.is_edit = False
        claim = await state.reply_index.claim_original(chat_id, state.message_id, resume_observed=True, resume_partial=True, snapshot=snap)
        if claim.role == "waiter":
            await state.reply_index.wait_for_original(claim)
            return ChannelPostOutcome("already_handled", "duplicate_in_flight")
        if claim.role == "done":
            if not snap.reply_ids:
                return ChannelPostOutcome("already_handled", "duplicate")
            state.existing_reply_id, state.is_edit, state.allow_known_edit = snap.reply_ids[0], True, True
        elif claim.role in {"producer", "partial_producer"}:
            state.original_claim = claim
            if claim.role == "partial_producer":
                state.resuming_partial, state.existing_reply_id = True, (snap.reply_ids[0] if snap.reply_ids else None)
        return None
    if state.started_as_edit:
        return await _claim_edit(state)
    if snap.delivery_unknown is not None:
        LOGGER.warning("channel post blocked by delivery_unknown (manual intervention required) chat=%s incoming_message=%s", redact_id(chat_id), redact_id(state.message_id))
        return state.exit("delivery", "delivery_unknown_blocked", "uncertain_delivery")
    claim = await state.reply_index.claim_original(chat_id, state.message_id, resume_observed=state.from_queue, resume_partial=state.from_queue, snapshot=snap)
    if claim.role == "done":
        return state.exit("skipped", "duplicate", "already_handled")
    if claim.role == "partial":
        return state.exit("delivery", "partial_delivery", "uncertain_delivery")
    if claim.role == "waiter":
        await state.reply_index.wait_for_original(claim)
        return state.exit("skipped", "duplicate_in_flight", "already_handled")
    state.original_claim = claim
    if claim.role == "partial_producer":
        state.resuming_partial, state.existing_reply_id = True, (snap.reply_ids[0] if snap.reply_ids else None)
    return None


async def _claim_edit(state: _PostState) -> ChannelPostOutcome | None:
    reply_index, chat_id, message_id, snap = state.reply_index, state.chat_id, state.message_id, state.snapshot
    assert chat_id is not None and snap is not None
    while True:
        _try_abort_superseded_operations(state)
        state.existing_reply_id = snap.reply_ids[0] if snap.reply_ids else None
        waited = await reply_index.wait_in_flight(chat_id, message_id)
        if not waited and state.existing_reply_id is None:
            await asyncio.sleep(0)
            _try_abort_superseded_operations(state)
            waited = await reply_index.wait_in_flight(chat_id, message_id)
        if waited:
            state.is_edit = True
            if (expired := await state.after_wait_gates()) is not None:
                return expired
            snap = await _inspect(state)
            state.existing_reply_id = snap.reply_ids[0] if snap.reply_ids else None
        if snap.delivery_unknown is not None:
            if state.existing_reply_id is not None and snap.reply_expected_chunks is None:
                state.is_edit, state.allow_known_edit = True, True
                return None
            LOGGER.warning("channel edit blocked by delivery_unknown (manual intervention required; use /status unknown to inspect, resend, or discard) chat=%s incoming_message=%s unknown_reason=%s",
                           redact_id(chat_id), redact_id(message_id), snap.delivery_unknown.reason)
            state.event("delivery", "delivery_unknown_blocked", is_edit=True)
            await _notify_owner(state.context, state.config, "delivery_unknown_blocked", manual=True)
            return ChannelPostOutcome("uncertain_delivery", "delivery_unknown_blocked")
        if state.existing_reply_id is not None:
            state.is_edit = True
            return None
        if (published := getattr(state.message, "date", None)) is None:
            return state.exit("skipped", "edit_untracked_no_date", "permanent_skip", is_edit=True)
        if not (snap.observed_without_reply or reply_index.is_unhandled(chat_id, message_id, published.timestamp())):
            return state.exit("skipped", "edit_untracked", "permanent_skip", is_edit=True)
        claim = await reply_index.claim_original(chat_id, message_id, resume_observed=True, resume_partial=False, snapshot=snap)
        if claim.role == "producer":
            LOGGER.info("channel autotranslate treating fresh edit as new post incoming_message=%s", redact_id(message_id))
            state.is_edit, state.original_claim = False, claim
            return None
        if claim.role == "waiter":
            snap = await _inspect(state)
            continue
        if claim.role == "done":
            snap = await _inspect(state)
            state.existing_reply_id = snap.reply_ids[0] if snap.reply_ids else None
            if state.existing_reply_id is not None:
                state.is_edit = True
                return None
            return state.exit("skipped", "duplicate", "already_handled")
        if claim.role == "partial":
            return state.exit("delivery", "partial_delivery", "uncertain_delivery")
        raise AssertionError(f"unhandled claim role {claim.role!r}")


def _budget_cancelled(state: _PostState, *, stage: str = "llm", mode: str = "none") -> ChannelPostOutcome:
    cancel_reason = state.op_budget.cancel_reason or "cancelled"
    if cancel_reason == "superseded_by_edit":
        state.event("skipped", "superseded_by_edit", mode=mode)
        return ChannelPostOutcome("already_handled", "superseded_by_edit")
    state.event(stage, cancel_reason, mode=mode)
    return ChannelPostOutcome("permanent_skip", cancel_reason)


async def _lookup_official(state: _PostState) -> tuple[str | None, ChannelPostOutcome | None]:
    query = state.pipeline_plain.strip()
    if len(query) <= HTTP_TERM_QUERY_MAX_CHARS and "\n" not in query and "\r" not in query:
        try:
            if official := await state.http_backend.lookup_exact(query, to_chinese=state.to_chinese, execution_budget=state.op_budget):
                return official, None
        except CoreBackendError as exc:
            if exc.code not in {"invalid_request", "input_too_long"}:
                return None, (_budget_cancelled(state, mode="http-lookup") if exc.code == "cancelled" else await state.recover("llm", exc.code, mode="http-lookup"))
    try:
        remote_llm_ok = await state.http_backend.llm_available(execution_budget=state.op_budget)
    except CoreBackendError as exc:
        return None, (_budget_cancelled(state, mode="http-probe") if exc.code == "cancelled" else await state.recover("llm", exc.code, mode="http-probe"))
    if state.required_calls > 1 and state.http_backend.cached_meta is not None and CAP_DOCUMENT not in state.http_backend.cached_meta.capabilities:
        return None, await state.recover("llm", "document_unavailable")
    return None, (None if remote_llm_ok else state.exit("skipped", "llm_not_configured", "permanent_skip"))


async def _deliver(state: _PostState, *, text: str, parse_mode: str | None, mode: str) -> ChannelPostOutcome:
    state.is_edit = state.is_edit or state.resuming_partial
    outcome = await _emit(
        state.context, reply_index=state.reply_index, message=state.message, chat_id=state.chat_id,
        chat_type=state.chat_type, is_edit=state.is_edit, existing_reply_id=state.existing_reply_id,
        edit_work_token=state.edit_work_token, text=text, parse_mode=parse_mode, mode=mode, delivery_session=state,
    )
    if state.started_as_edit and not state.is_edit and outcome.kind == "delivered" and state.chat_id is not None and state.update_id is not None:
        state.reply_index.begin_edit(state.chat_id, state.message_id, state.update_id)
    if outcome.kind == "uncertain_delivery":
        if not state.any_chunk_uncertain and outcome.reason not in {"delivery_unknown_blocked", "partial_delivery"}:
            await state.storage.run(state.mark_uncertain, outcome.reason or "uncertain_delivery")
    elif state.start is not None and not state.from_queue:
        await state.storage.run(state.undo_delivery if (outcome.kind != "delivered" and state.start.prior is not None) else state.finish_clean)
    if outcome.reason in {"delivery_unknown_cap", "queue_persistence_corrupt"}:
        await _notify_owner(state.context, state.config, outcome.reason, manual=True)
    if state.chat_id is not None and not state.from_queue and outcome.kind == "retryable_failure" and not state.allow_explicit_resend and not state.any_chunk_uncertain and outcome.reason != "delivery_persist_failed":
        await state.enqueue_for_recovery(outcome.reason if outcome.reason == TELEGRAM_UNREACHABLE else "rate_limited", outcome.retry_after_seconds)
    if outcome.kind == "delivered":
        state.delivered = True
        _record_channel_sample(state, text=text, parse_mode=parse_mode, mode=mode)
    return outcome


async def _handle_channel_post(update: Update | SimpleNamespace, context: _ChannelContext) -> ChannelPostOutcome:
    try:
        outcome = await _process_channel_post(update, context)
    except Exception:
        await _note_missed_post(update, context, ChannelPostOutcome("permanent_skip", "internal_error"))
        raise
    await _note_missed_post(update, context, outcome)
    return outcome


async def _process_channel_post(update: Update | SimpleNamespace, context: _ChannelContext) -> ChannelPostOutcome:
    bot_data = context.application.bot_data
    config: BotConfig = bot_data[CONFIG_KEY]
    runtime = _channel_runtime(context, config)
    if (message := update.effective_message) is None:
        _channel_event(runtime, stage="skipped", reason="no_message")
        return ChannelPostOutcome("permanent_skip", "no_message")
    chat = update.effective_chat
    chat_id = chat.id if chat else None
    raw_update_id = getattr(update, "update_id", None)
    if message.text:
        raw_plain, raw_html_src, length_limit = message.text, message.text_html, config.channel_text_limit
    elif message.caption:
        raw_plain, raw_html_src, length_limit = message.caption, message.caption_html, config.channel_caption_limit
    else:
        raw_plain, raw_html_src, length_limit = "", None, config.channel_text_limit
    raw_html, had_raw_html = (normalize_telegram_html(raw_html_src), True) if raw_html_src else (None, False)
    is_edit, from_queue = getattr(message, "edit_date", None) is not None, bool(getattr(context, "_from_channel_queue", False))
    state = _PostState(
        context=context, config=config, runtime=runtime, queue=_channel_queue(context),
        reply_index=bot_data[CHANNEL_REPLY_INDEX_KEY], op_registry=_channel_operations(context),
        operation=None, message=message, chat_id=chat_id, chat_type=chat.type if chat else "unknown",
        is_edit=is_edit, update_id=raw_update_id if isinstance(raw_update_id, int) else None,
        length_limit=length_limit, lease_id=getattr(context, "_queue_lease_id", None) if from_queue else None,
        from_queue=from_queue, allow_explicit_resend=bool(getattr(context, "_explicit_unknown_resend", False)),
        http_backend=bot_data[CORE_BACKEND_KEY], started_as_edit=is_edit,
        initial_text=message.text or message.caption or "", raw_plain=raw_plain, raw_html=raw_html, had_raw_html=had_raw_html,
    )
    state.event("received", "update", update_type=next((k for k in ("edited_message", "message") if getattr(update, k, None) is not None), "replay"))

    if not config.channel_autotranslate:
        return state.exit("skipped", "disabled", "permanent_skip")
    if state.expired():
        return state.exit("skipped", "stale", "expired")
    if chat_id is None:
        return state.exit("skipped", "not_authorized", "expired")

    settings = state.settings
    assert state.queue is not None
    if settings.queue is state.queue and state.reply_index.queue is state.queue and not state.queue.is_persistence_corrupt():
        snap = await state.queue.run_read(state.queue.inspect_post, chat_id, state.message_id, now=_channel_now(state.queue), check_allowed=settings.is_allowed)
        if not snap.allowed or settings.revoked(chat_id):
            return state.exit("skipped", "not_authorized", "expired")
        state.snapshot = snap
    else:
        if not await settings.allowed(chat_id):
            return state.exit("skipped", "not_authorized", "expired")
        if state.queue.is_persistence_corrupt():
            LOGGER.error("channel autotranslate blocked: queue persistence corrupt error=%s chat=%s incoming_message=%s",
                         state.queue.persistence_error(), redact_id(chat_id), redact_id(state.message_id))
            state.event("delivery", "queue_persistence_corrupt")
            await _notify_owner(context, config, "queue_persistence_corrupt", manual=True)
            return ChannelPostOutcome("permanent_skip", "queue_persistence_corrupt")
        await _inspect(state)

    try:
        if (claimed := await _claim_post(state)) is not None:
            return claimed
        state.plain, state.html_text = state.raw_plain, state.raw_html
        rejected: ChannelPostOutcome | None = None
        if not state.plain:
            state.event("skipped", "no_text", text_len=0)
            rejected = ChannelPostOutcome("permanent_skip", "no_text")
        else:
            if not state.had_raw_html:
                state.event("received", "no_html_plain_fallback")
            state.pipeline_plain = strip_telegram_wrapper_noise(state.plain)
            classified = normalize_prose_text(state.pipeline_plain)
            cjk = count_cjk(classified)
            if not (classified and (cjk >= config.channel_min_cjk or (cjk == 0 and count_latin(classified) >= config.channel_min_latin))):
                rejected = state.exit("skipped", "language_threshold", "permanent_skip")
            else:
                state.to_chinese = source_to_chinese(classified)
                state.direction = "to_zh" if state.to_chinese else "to_en"
                if len(state.plain) > state.length_limit:
                    rejected = state.exit("skipped", "too_long", "permanent_skip")
                elif strip_telegram_wrapper_noise(classified) != classified:
                    LOGGER.info("channel_input wrapper_marker_left chat=%s incoming_message=%s", redact_id(chat_id), redact_id(state.message_id))
        if rejected is not None:
            if state.started_as_edit and not state.from_queue:
                await state.queue.run(state.queue.cancel_pending, chat_id, state.message_id, update_id=state.update_id)
            return rejected

        task = getattr(context, "_queue_task", None)
        state.document = (task and task.document) or Document(state.pipeline_plain, state.html_text, state.to_chinese)
        if task and state.document.required_calls > 1:
            task.document = state.document
        state.required_calls = state.document.required_calls
        op_clock = state.op_registry.clock
        if op_clock is time.monotonic and getattr(state.http_backend, "_clock", time.monotonic) is not time.monotonic:
            op_clock = state.http_backend._clock
        state.op_budget = OperationExecutionBudget(
            max_total_calls=state.required_calls,
            timeout_seconds=_compute_channel_operation_timeout_seconds(context, config, message, planned_calls=state.required_calls, per_call_timeout=state.http_backend.timeout_seconds),
            clock=op_clock,
        )
        state.operation = ChannelOperation(
            operation_id=new_operation_id(), post_key=(chat_id, state.message_id), update_id=state.update_id,
            kind="resume" if state.resuming_partial else ("edit" if state.is_edit else "original"),
            content_key=compute_content_key(state.plain, state.html_text), budget=state.op_budget,
        )
        state.op_registry.register(state.operation)

        official, rejected = await _lookup_official(state)
        if rejected is not None:
            return rejected
        if official:
            if settings.revoked(chat_id):
                return state.exit("skipped", "authorization_changed", "expired")
            if state.is_edit:
                state.edit_work_token = state.reply_index.begin_edit(chat_id, state.message_id, state.update_id)
            state.event("dictionary", "exact_hit", mode="dictionary")
            return await _deliver(state, text=official, parse_mode=None, mode="dictionary")
        return await _translate_and_deliver(state)
    except asyncio.CancelledError:
        if state.any_api_attempted and state.start and not state.any_chunk_uncertain:
            await state.storage.run(state.mark_uncertain, "cancelled_during_delivery")
        raise
    finally:
        if state.operation is not None:
            state.op_registry.release(state.operation)
        if state.original_claim is not None:
            try:
                if not state.delivered and not state.any_chunk_uncertain:
                    await state.reply_index.queue.run(state.reply_index.remember_observed_without_reply, chat_id, message.message_id)
            finally:
                state.reply_index.finish_original(state.original_claim)


async def _translate_and_deliver(state: _PostState) -> ChannelPostOutcome:
    assert state.chat_id is not None
    if not state.allow_explicit_resend and not state.allow_known_edit and state.snapshot is not None and state.snapshot.unknown_cap_reached:
        state.event("skipped", "delivery_unknown_cap")
        await _notify_owner(state.context, state.config, "delivery_unknown_cap", manual=True)
        return ChannelPostOutcome("permanent_skip", "delivery_unknown_cap")
    if state.is_edit and _edit_lacks_headroom(state.runtime, state.required_calls):
        return await state.recover("skipped", "edit_yield")

    while True:
        admission, rejection = state.runtime.reserve(state.required_calls)
        if admission is None and rejection == "queue_full" and state.aborted_ops:
            for aborted_op in state.aborted_ops:
                await state.op_registry.wait_released(aborted_op, timeout=_ABORTED_SLOT_RELEASE_WAIT_SECONDS)
            if state.op_budget.is_cancelled:
                return _budget_cancelled(state, stage="skipped")
            if (gated := await state.after_wait_gates()) is not None:
                return gated
            admission, rejection = state.runtime.reserve(state.required_calls)
        if admission is None:
            resolved = rejection or "admission_rejected"
            state.event("skipped", resolved)
            await state.enqueue_for_recovery(resolved)
            await _notify_owner(state.context, state.config, resolved)
            return ChannelPostOutcome("retryable_failure", resolved)

        try:
            waited = await _enter_admission_with_budget(admission, state.op_budget)
        except LLMTranslationError as exc:
            reason = getattr(exc, "reason", "translation_unavailable")
            if reason == "cancelled":
                return _budget_cancelled(state, mode="admission-wait")
            if reason == "timeout" and state.expired():
                return state.exit("skipped", "stale_after_wait", "expired")
            return await state.recover("llm", reason, mode="admission-wait")

        started_calls = 0

        def guard_request() -> None:
            nonlocal started_calls
            if state.expired():
                raise LLMTranslationError(TRANSLATION_UNAVAILABLE_NOTICE, reason="stale_before_llm")
            if state.settings.revoked(state.chat_id):
                raise LLMTranslationError(TRANSLATION_UNAVAILABLE_NOTICE, reason="authorization_changed_before_llm")
            if started_calls:
                return
            if state.required_calls == 1:
                admission.mark_call_started()
            if state.edit_work_token is None and state.is_edit:
                state.edit_work_token = state.reply_index.begin_edit(state.chat_id, state.message_id, state.update_id)
            started_calls += 1
            state.event("llm", "started", mode="document" if state.required_calls > 1 else "plain")

        translated = None
        try:
            if waited:
                if (gated := await state.after_wait_gates()) is not None:
                    return gated
            elif state.expired():
                return state.exit("skipped", "stale_after_wait", "expired")
            elif state.settings.revoked(state.chat_id):
                return state.exit("skipped", "authorization_changed_after_wait", "expired")
            try:
                with state.op_budget.activate():
                    doc = state.document
                    out = (
                        await state.http_backend.translate_text(doc.source, to_chinese=doc.direction == "zh", before_llm_call=guard_request, execution_budget=state.op_budget)
                        if doc.required_calls == 1 else
                        await state.http_backend.translate_document(doc, budget=state.op_budget, before_request=guard_request)
                    )
                    if out is not None:
                        if out.failed:
                            raise LLMTranslationError(out.text, reason=out.error_code or "upstream")
                        translated = (out.text, "HTML", "HTML") if (doc.markup and out.markup_used) else (out.text, None, "plain")
            except CoreBackendError as exc:
                return _budget_cancelled(state, mode="document") if exc.code == "cancelled" else await state.recover("llm", exc.code, mode="document")
            except LLMTranslationError as exc:
                reason = getattr(exc, "reason", "translation_unavailable")
                if reason == "cancelled":
                    return _budget_cancelled(state)
                if reason == "timeout" and state.expired():
                    return state.exit("skipped", "stale_before_llm" if started_calls == 0 else "stale", "expired")
                if reason in {"stale_before_llm", "authorization_changed_before_llm"}:
                    return state.exit("skipped", reason, "expired")
                return await state.recover("llm", reason)
            if translated is not None:
                state.event("llm", "success", mode=translated[2])
                break
        finally:
            if state.required_calls > 1 and started_calls:
                for _ in range(state.document.used):
                    admission.mark_call_started()
            await admission.__aexit__(None, None, None)

    text, parse_mode, mode = translated
    if state.op_budget.is_cancelled:
        return _budget_cancelled(state, stage="skipped")
    if parse_mode == "HTML":
        text, valid = normalize_and_validate_telegram_html(text)
        if not valid:
            state.event("llm", "invalid_html")
            text, parse_mode, mode = strip_telegram_html(text), None, "plain-after-invalid-html"
    output_check = check_channel_translation(state.document.source, text, parse_mode=parse_mode, to_chinese=state.to_chinese)
    state.runtime.record("output_check", output_check.severity)
    for rule_id in output_check.rule_counts:
        state.runtime.record("output_check_rule", rule_id)
    if output_check.action == "block":
        state.event("output_check", "blocked", text_len=safe_text_len(text), mode=output_check.rule_summary())
        await state.enqueue_for_recovery("output_check_blocked")
        return ChannelPostOutcome("retryable_failure", "output_check_blocked")
    if output_check.action == "deliver_with_warning":
        LOGGER.info("channel_output_check severity=warning rules=%s chat=%s incoming_message=%s", output_check.rule_summary(), redact_id(state.chat_id), redact_id(state.message_id))
    if state.settings.revoked(state.chat_id):
        return state.exit("skipped", "authorization_changed_before_delivery", "expired")
    if state.op_budget.is_cancelled:
        return _budget_cancelled(state, stage="skipped")
    if parse_mode != "HTML":
        return await _deliver(state, text=text, parse_mode=None, mode=mode)
    plain_text, fits = telegram_html_visible_text(text)
    if not fits and not telegram_html_has_tags(text):
        return await _deliver(state, text=plain_text, parse_mode=None, mode=mode)
    try:
        return await _deliver(state, text=text, parse_mode="HTML", mode=mode)
    except BadRequest:
        if not await state.authorized():
            state.event("skipped", "authorization_changed_before_delivery")
            if state.start is not None and not state.from_queue:
                await state.storage.run(state.undo_delivery if state.start.prior is not None else state.finish_clean)
            return ChannelPostOutcome("expired", "authorization_changed_before_delivery")
        return await _deliver(state, text=plain_text, parse_mode=None, mode="plain-after-badrequest")


def _ensure_delivery_session(
    context: _ChannelContext, session: _DeliverySession | None, *, reply_index: ChannelReplyIndex,
    message, chat_id: int | None, chat_type: str, is_edit: bool, edit_work_token: int | None = None,
) -> _DeliverySession:
    if session is not None:
        return session
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    queue = context.application.bot_data.get(CHANNEL_QUEUE_KEY)
    return _DeliverySession(
        context=context, config=config, runtime=_channel_runtime(context, config),
        queue=queue if isinstance(queue, ChannelTaskQueue) else None, reply_index=reply_index,
        op_registry=_channel_operations(context), operation=None, message=message, chat_id=chat_id,
        chat_type=chat_type, is_edit=is_edit, update_id=None, length_limit=config.channel_text_limit,
        edit_work_token=edit_work_token, lease_id=getattr(context, "_queue_lease_id", None),
        from_queue=bool(getattr(context, "_from_channel_queue", False)),
    )


def _channel_delivery_chunks(text: str, parse_mode: str | None, mode: str) -> tuple[list[str], str | None, str]:
    chunks, chunk_mode = prepare_telegram_chunks(text, parse_mode, allow_html_split=True)
    if len(chunks) > 1:
        mode = f"{mode}-{LONG_HTML_OUTPUT_MODE_SUFFIX if chunk_mode == 'HTML' else LONG_OUTPUT_MODE_SUFFIX}"
    return chunks, chunk_mode, mode


async def _emit(
    context: _ChannelContext, *, reply_index: ChannelReplyIndex, message, chat_id: int | None,
    chat_type: str = "supergroup", is_edit: bool = False, existing_reply_id: int | None = None,
    edit_work_token: int | None = None, text: str, parse_mode: str | None = None,
    mode: str = "plain", delivery_session: _DeliverySession | None = None,
) -> ChannelPostOutcome:
    runtime = _channel_runtime(context, context.application.bot_data[CONFIG_KEY])
    session = _ensure_delivery_session(
        context, delivery_session, reply_index=reply_index, message=message, chat_id=chat_id,
        chat_type=chat_type, is_edit=is_edit, edit_work_token=edit_work_token,
    )

    def emit_event(stage: str, reason: str) -> None:
        _channel_event(runtime, stage=stage, reason=reason, message=message, chat_id=chat_id, is_edit=is_edit, text_len=safe_text_len(text), mode=mode)

    def pre_send_reject(reject_reason: str) -> ChannelPostOutcome:
        if reject_reason == "gated":
            return ChannelPostOutcome("expired", "gated")
        if reject_reason == "aborted":
            cr = (getattr(session.operation.budget, "cancel_reason", None) if session.operation is not None else None) or "aborted"
            emit_event("skipped", cr)
            return ChannelPostOutcome("already_handled" if cr == "superseded_by_edit" else "permanent_skip", cr)
        if (mapped := _PRE_SEND_REJECT_MAP.get(reject_reason)) is not None:
            emit_event(mapped[0], mapped[1])
            return ChannelPostOutcome(mapped[2], mapped[1])
        return ChannelPostOutcome("expired", reject_reason or "gated")

    try:
        chunks, chunk_pm, chunk_mode = _channel_delivery_chunks(text, parse_mode, mode)
        if session.is_edit:
            outcome = await _emit_edit(session, existing_reply_id, chunks, parse_mode=chunk_pm, mode=chunk_mode)
        else:
            reply_ids: list[int] = []
            outcome = "success"
            for idx, chunk in enumerate(chunks):
                if reject := await _send_and_record_chunk(session, reply_ids, chunk, chunk_index=idx, total_chunks=len(chunks), parse_mode=chunk_pm, mode=chunk_mode, allow_html_fallback=idx > 0):
                    outcome = reject
                    break
    except OSError:
        await session.storage.run(session.mark_uncertain, "reply_persist_failed")
        return ChannelPostOutcome("uncertain_delivery", "reply_persist_failed")
    except BadRequest as exc:
        err_name = safe_error_type(exc)
        emit_event("delivery", err_name)
        if parse_mode == "HTML":
            raise
        return ChannelPostOutcome("uncertain_delivery" if session.any_chunk_uncertain else "permanent_skip", err_name)
    except RetryAfter as exc:
        if session.any_chunk_uncertain:
            await session.storage.run(session.mark_uncertain, "partial_uncertain_then_rate_limit")
            emit_event("delivery", "partial_uncertain_then_rate_limit")
            return ChannelPostOutcome("uncertain_delivery", "partial_uncertain_then_rate_limit")
        if session.last_reject_reason:
            return pre_send_reject(session.last_reject_reason)
        err_name = safe_error_type(exc)
        emit_event("delivery", err_name)
        return ChannelPostOutcome("retryable_failure", err_name, flood_wait_seconds(exc))
    except (TimedOut, TelegramError) as exc:
        if not session.any_chunk_uncertain and is_presend_network_error(exc):
            emit_event("delivery", TELEGRAM_UNREACHABLE)
            return ChannelPostOutcome("retryable_failure", TELEGRAM_UNREACHABLE)
        err_name = safe_error_type(exc)
        await session.storage.run(session.mark_uncertain, err_name)
        emit_event("delivery", err_name)
        return ChannelPostOutcome("uncertain_delivery", err_name)
    if outcome in _PRE_SEND_REJECT_REASONS:
        return pre_send_reject(outcome)
    emit_event("delivery", outcome)
    if session.any_chunk_uncertain:
        return ChannelPostOutcome("uncertain_delivery", outcome)
    return ChannelPostOutcome("permanent_skip" if outcome == "edit_target_unavailable" else "delivered", outcome)


async def _emit_edit(session: _DeliverySession, existing_reply_id: int | None, chunks: list[str], *, parse_mode: str | None, mode: str) -> str:
    reply_index, chat_id, msg_id = session.reply_index, session.chat_id, session.message.message_id

    async def apply_edit() -> str:
        tracked = await reply_index.queue.run_read(reply_index.get_many, chat_id, msg_id) if chat_id is not None else ()
        if not tracked and existing_reply_id is not None:
            tracked = (existing_reply_id,)
        return await _edit_reply_chunks(session, tracked, chunks, parse_mode=parse_mode, mode=mode)

    if chat_id is None or session.edit_work_token is None:
        return await apply_edit()
    async with reply_index.edit_delivery_lock(chat_id, msg_id):
        if not reply_index.is_latest_edit(chat_id, msg_id, session.edit_work_token):
            LOGGER.info("channel edit skipped: stale translation incoming_message=%s reply_message=%s", redact_id(msg_id), redact_id(existing_reply_id))
            return "stale_edit"
        return await apply_edit()


async def _send_and_record_chunk(
    session: _DeliverySession, reply_ids: list[int], chunk: str, *, chunk_index: int, total_chunks: int,
    parse_mode: str | None, mode: str, allow_html_fallback: bool,
) -> str:
    message, attempt_mode, sent_text = session.message, mode, chunk
    try:
        reject_reason, sent = await _send_guarded(
            session, action="send", text=chunk, mode=attempt_mode, expected_chunks=total_chunks,
            send_callable=lambda: message.reply_text(chunk, parse_mode=parse_mode, reply_to_message_id=message.message_id),
        )
    except BadRequest:
        if parse_mode != "HTML" or not allow_html_fallback:
            raise
        sent_text, attempt_mode = strip_telegram_html(chunk), "plain-after-badrequest"
        reject_reason, sent = await _send_guarded(
            session, action="send", text=sent_text, mode=attempt_mode, expected_chunks=total_chunks,
            send_callable=lambda: message.reply_text(sent_text, parse_mode=None, reply_to_message_id=message.message_id),
        )
    if reject_reason:
        return reject_reason
    if (reply_id := getattr(sent, "message_id", None)) is None:
        await session.storage.run(session.mark_uncertain, "missing_reply_id")
        return "missing_reply_id"
    reply_ids.append(reply_id)
    final = chunk_index == total_chunks - 1
    if not (final and session.is_edit):
        await session.storage.run(session.record_chunks, tuple(reply_ids), total_chunks, complete=final)
    _log_emit(session.chat_type, message, reply_id, attempt_mode, edited=False, text=sent_text)
    return ""


async def _edit_reply_chunks(session: _DeliverySession, existing_reply_ids: tuple[int, ...], chunks: list[str], *, parse_mode: str | None, mode: str) -> str:
    chat_id, reply_index, message = session.chat_id, session.reply_index, session.message
    if chat_id is None or not existing_reply_ids:
        return "edit_target_unavailable"
    remembered: list[int] = []
    stale_extra: list[int] = []
    remaining = list(existing_reply_ids)
    for chunk_index, chunk in enumerate(chunks):
        while remaining:
            rid = remaining.pop(0)
            try:
                reject_reason, _ = await _send_guarded(
                    session, action="edit", text=chunk, mode=mode, expected_chunks=len(chunks),
                    send_callable=lambda r=rid: session.context.bot.edit_message_text(text=chunk, chat_id=chat_id, message_id=r, parse_mode=parse_mode),
                )
                if reject_reason:
                    return reject_reason
                _log_emit(session.chat_type, message, rid, mode, edited=True, text=chunk)
                edit_result = "applied"
            except BadRequest as exc:
                lowered = str(exc).lower()
                if "not modified" in lowered:
                    LOGGER.info("channel edit no-op (unchanged translation) incoming_message=%s reply_message=%s", redact_id(message.message_id), redact_id(rid))
                    edit_result = "applied"
                elif parse_mode is not None:
                    raise
                else:
                    edit_result = "gone" if "not found" in lowered else "uneditable"
                    LOGGER.info("channel edit skipped: reply %s incoming_message=%s reply_message=%s", "already gone" if edit_result == "gone" else "not updatable", redact_id(message.message_id), redact_id(rid))
            if edit_result == "applied":
                remembered.append(rid)
                break
            if edit_result == "uneditable" and remembered:
                stale_extra.extend(await _delete_reply_chunks(session.context, message=message, chat_id=chat_id, reply_message_ids=(rid,), delivery_session=session))
                continue
            if remembered:
                continue
            failed = await _delete_reply_chunks(session.context, message=message, chat_id=chat_id, reply_message_ids=tuple(remaining) if edit_result == "gone" else (rid, *remaining), delivery_session=session)
            await reply_index.queue.run(reply_index.remember_many, chat_id, message.message_id, failed) if failed else await reply_index.queue.run(reply_index.forget, chat_id, message.message_id)
            return "edit_target_unavailable"
        else:
            if reject := await _send_and_record_chunk(session, remembered, chunk, chunk_index=chunk_index, total_chunks=len(chunks), parse_mode=parse_mode, mode=mode, allow_html_fallback=False):
                return reject
    if remaining:
        stale_extra.extend(await _delete_reply_chunks(session.context, message=message, chat_id=chat_id, reply_message_ids=tuple(remaining), delivery_session=session))
    if remembered or stale_extra:
        await session.storage.run(session.record_chunks, tuple(remembered + stale_extra), len(chunks), complete=True)
    else:
        await reply_index.queue.run(reply_index.forget, chat_id, message.message_id)
    return "stale_chunks_retained" if stale_extra else "success"


async def _delete_reply_chunks(
    context: _ChannelContext, *, message, chat_id: int, reply_message_ids: tuple[int, ...], delivery_session: _DeliverySession | None = None,
) -> tuple[int, ...]:
    owned = delivery_session is None
    session = _ensure_delivery_session(
        context, delivery_session, reply_index=context.application.bot_data[CHANNEL_REPLY_INDEX_KEY],
        message=message, chat_id=chat_id, chat_type="supergroup", is_edit=True,
    )
    failed_ids: list[int] = []
    try:
        for index, reply_id in enumerate(reply_message_ids):
            try:
                reject_reason, _ = await _send_guarded(
                    session, action="delete", text="", mode="edit-delete",
                    send_callable=lambda rid=reply_id: context.bot.delete_message(chat_id=chat_id, message_id=rid),
                )
            except BadRequest as exc:
                if "not found" in str(exc).lower():
                    LOGGER.info("channel edit extra chunk delete already gone incoming_message=%s reply_message=%s", redact_id(message.message_id), redact_id(reply_id))
                    continue
                failed_ids.append(reply_id)
                LOGGER.info("channel edit extra chunk delete skipped incoming_message=%s reply_message=%s", redact_id(message.message_id), redact_id(reply_id))
            except RetryAfter:
                failed_ids.append(reply_id)
                LOGGER.info("channel edit extra chunk delete rate-limited incoming_message=%s reply_message=%s", redact_id(message.message_id), redact_id(reply_id))
            except (TimedOut, TelegramError) as exc:
                failed_ids.append(reply_id)
                error_type = safe_error_type(exc)
                await session.storage.run(session.mark_uncertain, error_type)
                LOGGER.warning("channel edit extra chunk delete uncertain incoming_message=%s reply_message=%s error_type=%s", redact_id(message.message_id), redact_id(reply_id), error_type)
            else:
                if reject_reason:
                    failed_ids.extend(reply_message_ids[index:])
                    break
    finally:
        if owned:
            await session.storage.run(session.finish_clean)
    return tuple(failed_ids)


def _log_emit(chat_type: str, message, reply_message_id, mode: str, *, edited: bool, text: str) -> None:
    LOGGER.info(
        "bot_reply chat_type=%s incoming_message=%s reply_message=%s reply_to_message=%s mode=%s edited=%s text_len=%s",
        chat_type, redact_id(message.message_id), redact_id(reply_message_id), redact_id(message.message_id),
        mode, edited, safe_text_len(text),
    )


class _QueuedChannelMessage:
    def __init__(self, bot, task: ChannelTask) -> None:
        self._bot, self._chat_id, self.message_id = bot, task.chat_id, task.message_id
        self.text, self.caption, self.text_html, self.caption_html = task.plain, None, task.html, None
        self.date = datetime.fromtimestamp(task.message_date_ts, tz=timezone.utc) if task.message_date_ts is not None else None
        self.edit_date = datetime.now(timezone.utc) if task.is_edit else None

    async def reply_text(self, text: str, **kwargs):
        return await self._bot.send_message(chat_id=self._chat_id, text=text, **kwargs)


async def resend_unknown_channel_post(context: _ChannelContext, *, chat_id: int, chat_type: str, target_message) -> ChannelPostOutcome:
    update = SimpleNamespace(update_id=None, effective_message=target_message, effective_chat=SimpleNamespace(id=chat_id, type=chat_type), effective_user=None)
    return await _handle_channel_post(update, SimpleNamespace(args=[], bot=context.bot, application=context.application, _explicit_unknown_resend=True))


async def execute_queued_channel_task(application, task: ChannelTask) -> TaskExecutionOutcome:
    config: BotConfig = application.bot_data[CONFIG_KEY]
    settings: ChatSettings = application.bot_data[CHAT_SETTINGS_KEY]
    clock = getattr(application.bot_data.get(CHANNEL_QUEUE_KEY), "_clock", time.time)
    if clock() >= task.expires_at:
        return TaskExecutionOutcome("expired", "queue_ttl_expired")
    if not await settings.allowed(task.chat_id):
        return TaskExecutionOutcome("expired", "not_authorized")
    message = _QueuedChannelMessage(application.bot, task)
    if not _message_is_fresh(message, config.channel_max_age_seconds):
        return TaskExecutionOutcome("expired", "stale")
    update = SimpleNamespace(update_id=task.update_id, effective_message=message, effective_chat=SimpleNamespace(id=task.chat_id, type=task.chat_type), effective_user=None)
    context = SimpleNamespace(
        args=[], bot=application.bot, application=application, _from_channel_queue=True,
        _queue_task=task, _queue_lease_id=task.lease_id, _queue_expires_at=task.expires_at,
        _queue_clock=clock, _queue_settled=False,
    )
    outcome = await _handle_channel_post(update, context)
    settled = bool(getattr(context, "_queue_settled", False))
    if outcome.kind == "uncertain_delivery":
        return TaskExecutionOutcome("delivery_unknown", outcome.reason or "delivery_uncertain", settled=settled)
    if outcome.kind == "permanent_skip":
        return TaskExecutionOutcome("failed", outcome.reason or "permanent_skip", settled=settled)
    return TaskExecutionOutcome(
        _TASK_STATE_BY_OUTCOME[outcome.kind], outcome.reason,
        max(outcome.retry_after_seconds, application.bot_data[CORE_BACKEND_KEY].retry_after_seconds()),
        settled=settled,
    )
