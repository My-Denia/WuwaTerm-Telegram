"""Passive linked-channel auto-translation (HTML-preserving)."""

from __future__ import annotations

import asyncio
from contextlib import AbstractContextManager, nullcontext
import inspect
import logging
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from html import escape as html_escape
from types import SimpleNamespace
from typing import TYPE_CHECKING, Callable, Literal

from telegram import Update
from telegram.error import BadRequest, RetryAfter, TelegramError, TimedOut
from telegram.ext import ContextTypes

from wuwaterm import llm_transport
from wuwaterm.application import (
    ContextBefore,
    LLM_INPUT_CHAR_LIMIT,
    LLMTranslationError,
    OperationExecutionBudget,
    SentenceTranslator,
    TermService,
    TRANSLATION_UNAVAILABLE_NOTICE,
    TranslationContext,
    count_cjk,
    count_latin,
    llm_configured,
)
from wuwaterm.logging_utils import redact_id, safe_error_type, safe_text_len
from wuwaterm.segmentation import (
    SEGMENT_LIMIT,
    WHITESPACE as _SEGMENT_WHITESPACE,
    segment_text,
)

from .channel_checks import check_channel_translation
from .channel_operations import (
    CHANNEL_OPERATIONS_KEY,
    ChannelOperation,
    ChannelOperationBudget,
    ChannelOperationKind,
    ChannelOperationRegistry,
    add_budget_cancel_callback,
    compute_content_key,
    new_operation_id,
)
from .channel_queue import (
    ChannelTask,
    ChannelTaskQueue,
    DEFAULT_DELIVERY_UNKNOWN_MAX_SIZE,
    DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS,
    TaskExecutionOutcome,
)
from .channel_reply_index import ChannelReplyIndex, OriginalPostClaim
from .channel_runtime import ChannelRuntime
from .core_backend import (
    HTTP_TERM_QUERY_MAX_CHARS,
    CoreBackendError,
    HttpCoreBackend,
)
from .core_compat import strip_telegram_wrapper_noise
from .runtime_keys import (
    CHANNEL_CAPACITY_NOTIFIER_KEY,
    CHANNEL_QUEUE_KEY,
    CHANNEL_REPLY_INDEX_KEY,
    CHANNEL_RUNTIME_KEY,
    CHAT_SETTINGS_KEY,
    CONFIG_KEY,
    CORE_BACKEND_KEY,
    SERVICE_KEY,
    TRANSLATOR_KEY,
)
from .settings import ChatSettings
from .telegram_html import (
    HTML_CONTENT_FAILURE_REASONS,
    normalize_telegram_html,
    split_telegram_html,
    split_telegram_html_segments,
    strip_telegram_html,
    telegram_html_has_tags,
    translate_html_async,
    translator_supports_protected_context,
    validate_telegram_html,
)
from .telegram_text import (
    TELEGRAM_TEXT_MESSAGE_LIMIT,
    split_telegram_text,
    telegram_text_units,
)
if TYPE_CHECKING:
    from .bot import BotConfig


LOGGER = logging.getLogger(__name__)
LONG_OUTPUT_MODE_SUFFIX = "plain-split"
LONG_HTML_OUTPUT_MODE_SUFFIX = "html-split"
CONTEXT_BEFORE_MAX_SCALARS = 400
FLOOD_RETRY_MAX_SLEEP_SECONDS = 60.0
# Capacity rejections the owner should hear about. Content gates (language,
# length, staleness, authorization) stay silent by design - they are policy,
# not degradation.
CAPACITY_SKIP_REASONS = frozenset({"queue_full", "llm_budget"})
MANUAL_INTERVENTION_REASONS = frozenset(
    {
        "delivery_unknown_blocked",
        "delivery_unknown_cap",
        "queue_persistence_corrupt",
    }
)
CHANNEL_MANUAL_NOTIFIER_KEY = "wuwaterm_channel_manual_notifier"
# ``_emit_unchecked`` results that mean no Bot API call happened: the pre-send
# hook or the edit path rejected the delivery before it could start.
_PRE_SEND_REJECT_REASONS = frozenset(
    {
        "gated",
        "stale_edit",
        "aborted",
        "lease_invalid",
        "persist_failed",
        "persistence_corrupt",
        "unknown_cap_reached",
        "delivery_unknown_blocked",
        "uncertain_delivery",
        "expired",
    }
)
# Transient failure reasons eligible for bounded background queue recovery,
# aligned with Core 0.18.0's wuwaterm.llm_transport reason vocabulary.
RECOVERABLE_CHANNEL_REASONS = frozenset(
    {
        "queue_full",
        "llm_budget",
        "timeout",
        "rate_limit",
        "upstream",
        "connect",
        "request",
        "network",
        "upstream_error",
        "service_unavailable",
        "translation_unavailable",
        "connection_error",
        "output_check_blocked",
    }
)


# Durable task state each replayed post outcome maps onto.
_TASK_STATE_BY_OUTCOME = {
    "delivered": "completed",
    "already_handled": "completed",
    "expired": "expired",
    "retryable_failure": "retry",
}


ChannelOutcomeKind = Literal[
    "delivered",
    "already_handled",
    "expired",
    "retryable_failure",
    "uncertain_delivery",
    "permanent_skip",
]


@dataclass(frozen=True)
class ChannelPostOutcome:
    """Explicit per-post outcome for queue recovery and observability."""

    kind: ChannelOutcomeKind
    reason: str = ""
# One DM per window no matter how large the burst; the message carries the
# suppressed count instead.
CAPACITY_NOTIFY_COOLDOWN_SECONDS = 600.0
# After a failed DM attempt the next skip retries sooner than the full
# cooldown, so a transient Telegram blip cannot silence the alert for the
# whole window; still bounded so a persistent failure (e.g. owner never
# started the bot) does not cost one API call per dropped post.
CAPACITY_NOTIFY_FAILURE_RETRY_SECONDS = 60.0
# Headroom an edit must leave unused so a burst of edits cannot starve the
# next new post: a yielded edit only delays refreshing an already-delivered
# translation, a rejected new post means no translation appears at all.
EDIT_BUDGET_HEADROOM_CALLS = 2
DEFAULT_CHANNEL_OPERATION_MAX_SECONDS = 900.0
_ABORTED_SLOT_RELEASE_WAIT_SECONDS = 0.5


class CapacitySkipNotifier:
    """Rate-limited owner DM bookkeeping for capacity-driven channel skips.

    A post dropped because the queue or LLM budget is full is invisible from
    the channel itself: nothing appears and nobody complains to the bot. The
    DM is capped at one per cooldown window; ``note_skip`` returns the
    per-reason counts since the previous notification so a burst produces one
    message that says how much was dropped instead of one message per dropped
    post. The cooldown and pending counts are committed only when the DM
    actually sends (``mark_result``): otherwise a transient send failure
    would both suppress alerts for the rest of the window and lose the failed
    counts.
    """

    def __init__(
        self,
        *,
        cooldown_seconds: float = CAPACITY_NOTIFY_COOLDOWN_SECONDS,
        failure_retry_seconds: float = CAPACITY_NOTIFY_FAILURE_RETRY_SECONDS,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._cooldown_seconds = cooldown_seconds
        self._failure_retry_seconds = failure_retry_seconds
        self._clock = clock
        self._last_attempt_at: float | None = None
        self._last_attempt_ok = True
        self._pending_counts: Counter[str] = Counter()

    def note_skip(self, reason: str) -> tuple[bool, dict[str, int]]:
        """Record a skip; returns (should attempt a DM now, counts snapshot).

        The snapshot is a copy: skips accumulating per reason while the DM is
        in flight must not leak into it.
        """
        self._pending_counts[reason] += 1
        now = self._clock()
        if self._last_attempt_at is not None:
            cooldown = (
                self._cooldown_seconds
                if self._last_attempt_ok
                else self._failure_retry_seconds
            )
            if now - self._last_attempt_at < cooldown:
                return False, dict(self._pending_counts)
        self._last_attempt_at = now
        return True, dict(self._pending_counts)

    def mark_result(
        self, sent: bool, *, counted: dict[str, int] | None = None
    ) -> None:
        """Commit the outcome of a DM attempt.

        On success only the skips captured in that DM are cleared: skips that
        arrived while ``send_message`` was in flight stay pending and fold
        into the next notice instead of being silently zeroed.
        """
        self._last_attempt_ok = sent
        if sent and counted:
            for reason, amount in counted.items():
                remaining = self._pending_counts.get(reason, 0) - amount
                if remaining > 0:
                    self._pending_counts[reason] = remaining
                else:
                    self._pending_counts.pop(reason, None)


def _notifier(
    context: ContextTypes.DEFAULT_TYPE, key: str
) -> CapacitySkipNotifier:
    """Fetch (or create) the rate-limited owner-DM bookkeeper stored at ``key``."""
    notifier = context.application.bot_data.get(key)
    if isinstance(notifier, CapacitySkipNotifier):
        return notifier
    notifier = CapacitySkipNotifier()
    context.application.bot_data[key] = notifier
    return notifier


def _capacity_notifier(context: ContextTypes.DEFAULT_TYPE) -> CapacitySkipNotifier:
    return _notifier(context, CHANNEL_CAPACITY_NOTIFIER_KEY)


def _manual_notifier(context: ContextTypes.DEFAULT_TYPE) -> CapacitySkipNotifier:
    return _notifier(context, CHANNEL_MANUAL_NOTIFIER_KEY)


def _skip_breakdown(counts: dict[str, int]) -> str:
    """Attribute each suppressed count to its own reason, never the trigger's."""
    return "、".join(f"{name} ×{n}" for name, n in sorted(counts.items()))


async def _notify_owner(
    context: ContextTypes.DEFAULT_TYPE,
    config: "BotConfig",
    notifier: CapacitySkipNotifier,
    reason: str,
    compose,
    *,
    failure_label: str,
) -> None:
    """DM the owner at most once per cooldown window; never raise into the handler.

    The notice carries counts and internal reason vocabulary only - never post
    text - and its own delivery failure (owner never started the bot, network
    error) is swallowed into the log with the same redaction rules as the rest.
    """
    owner_user_id = getattr(config, "owner_user_id", None)
    if not owner_user_id:
        return
    should_notify, counts = notifier.note_skip(reason)
    if not should_notify:
        return
    text = compose(sum(counts.values()), _skip_breakdown(counts))
    try:
        await context.bot.send_message(chat_id=owner_user_id, text=text)
    except Exception as exc:
        # Counts and the short retry re-arm stay uncommitted so the next skip
        # retries with the failed skips folded into the eventual message.
        notifier.mark_result(False)
        LOGGER.info("%s: %s", failure_label, safe_error_type(exc))
        return
    notifier.mark_result(True, counted=counts)


async def _notify_owner_capacity_skip(
    context: ContextTypes.DEFAULT_TYPE, config: "BotConfig", reason: str
) -> None:
    """DM the owner when a channel post is dropped for capacity reasons."""
    if reason not in CAPACITY_SKIP_REASONS:
        return
    await _notify_owner(
        context,
        config,
        _capacity_notifier(context),
        reason,
        lambda total, breakdown: (
            f"频道自动翻译因容量限制跳过了 {total} 条帖子（{breakdown}）。"
            "频道内不会显示任何提示，请关注交付情况；"
            "可用 /status 查看计数，需要更高吞吐时调大 "
            "WUWATERM_CHANNEL_LLM_CALLS_PER_MINUTE 或 WUWATERM_CHANNEL_MAX_PENDING。"
        ),
        failure_label="channel capacity notice to owner failed",
    )


async def _notify_owner_manual_intervention(
    context: ContextTypes.DEFAULT_TYPE, config: "BotConfig", reason: str
) -> None:
    """Rate-limited sanitized owner DM when unknown deliveries need manual action."""
    if reason not in MANUAL_INTERVENTION_REASONS:
        return
    await _notify_owner(
        context,
        config,
        _manual_notifier(context),
        reason,
        lambda total, breakdown: (
            f"频道自动翻译有 {total} 次投递因存在未知投递记录、未知上限已满或持久化文件损坏被暂停"
            f"（{breakdown}），系统不会自动重发。"
            "请用 /status 查看统计，或用 /status unknown 查看并显式处置。"
        ),
        failure_label="channel manual-intervention notice to owner failed",
    )


def _channel_now(queue: ChannelTaskQueue | None = None) -> float:
    """Wall-clock timestamp aligned with queue's injected clock or channel.datetime."""
    if queue is not None and queue._clock is not time.time:
        return float(queue._clock())
    return datetime.now(timezone.utc).timestamp()


@dataclass
class _DeliverySession:
    """Unified pre-send hook for new posts, edits, deletes, HTML fallback & dictionary hits.

    Every Bot API send/edit/delete call — including flood-wait retries — passes
    through ``prepare_send`` so freshness, authorization, T1 operation phase,
    edit version, queue lease, unknown-record cap, and write-ahead ``DELIVERING``
    persistence are verified uniformly before any Telegram request goes out.
    """

    context: ContextTypes.DEFAULT_TYPE
    config: "BotConfig"
    runtime: ChannelRuntime
    queue: ChannelTaskQueue | None
    reply_index: ChannelReplyIndex
    op_registry: ChannelOperationRegistry
    operation: ChannelOperation | None
    message: object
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
    delivering_persisted: bool = False
    any_chunk_uncertain: bool = False
    any_api_attempted: bool = False
    last_expected_chunks: int | None = None
    last_reject_reason: str = ""
    prior_unknown_reason: str | None = None
    prior_unknown_is_edit: bool = False

    def _message_date_ts(self) -> float | None:
        message_date = getattr(self.message, "date", None)
        return message_date.timestamp() if message_date is not None else None

    def _refuse(self, reason: str) -> tuple[bool, str]:
        """Record the rejection reason and refuse this Bot API call."""
        self.last_reject_reason = reason
        return False, reason

    def prepare_send(
        self,
        *,
        action: str,
        text: str,
        mode: str,
        expected_chunks: int | None = None,
    ) -> tuple[bool, str]:
        """Synchronous pre-send hook called right before every Bot API request."""
        if self.any_chunk_uncertain:
            return self._refuse("uncertain_delivery")

        if not _passes_final_delivery_gate(
            self.context,
            message=self.message,
            chat_id=self.chat_id,
            is_edit=self.is_edit,
            text=text,
            mode=mode,
        ):
            return self._refuse("gated")

        # Synchronize with the operation phase; no await may sit between the
        # cancel check and the phase switch.
        if self.operation is not None and not self._enter_delivering_phase():
            return self._refuse("aborted")

        # The newest edit token wins before the first Bot API call. Once an edit
        # has sent its first chunk inside edit_delivery_lock it finishes its
        # chunk sequence so a queued newer edit reloads a complete chunk list.
        if self._edit_superseded():
            return self._refuse("stale_edit")

        now = _channel_now(self.queue)
        if self._lease_lost(now):
            return self._refuse("lease_invalid")

        refusal = self._persist_before_send(action, expected_chunks, now)
        if refusal:
            return self._refuse(refusal)

        self.any_api_attempted = True
        return True, "ok"

    def _edit_superseded(self) -> bool:
        """True when a newer edit already claimed this post before any API call."""
        if (
            not self.is_edit
            or self.any_api_attempted
            or self.chat_id is None
            or self.edit_work_token is None
        ):
            return False
        return not self.reply_index.is_latest_edit(
            self.chat_id, self.message.message_id, self.edit_work_token
        )

    def _lease_lost(self, now: float) -> bool:
        """True when a queued task's delivery lease no longer covers this post."""
        if self.queue is None or self.chat_id is None or self.lease_id is None:
            return False
        return not self.queue.is_delivery_lease_valid(
            self.chat_id,
            self.message.message_id,
            lease_id=self.lease_id,
            now=now,
        )

    def _enter_delivering_phase(self) -> bool:
        """Move the post's operation into delivering, or report it was aborted."""
        if self.operation.phase == "translating":
            return self.op_registry.enter_delivering(self.operation)
        return self.op_registry.is_delivering(self.operation)

    def _persist_before_send(
        self, action: str, expected_chunks: int | None, now: float
    ) -> str:
        """Write-ahead DELIVERING persistence; returns a rejection or ``""``."""
        if self.queue is None or self.chat_id is None:
            return ""
        if self.delivering_persisted:
            if (
                expected_chunks is None
                or expected_chunks == self.last_expected_chunks
                or action not in {"send", "edit"}
            ):
                return ""
            persisted = self.queue.update_delivery_expected_chunks(
                self.chat_id,
                self.message.message_id,
                expected_chunks,
                lease_id=self.lease_id,
                now=now,
            )
            if not persisted:
                return "persist_failed"
            self.last_expected_chunks = expected_chunks
            return ""
        existing_unknown = self.queue.get_delivery_unknown(
            self.chat_id, self.message.message_id, now=now
        )
        if existing_unknown is not None:
            self.prior_unknown_reason = existing_unknown.reason
            self.prior_unknown_is_edit = existing_unknown.is_edit
        start = self.queue.begin_delivery(
            chat_id=self.chat_id,
            message_id=self.message.message_id,
            is_edit=self.is_edit,
            update_id=self.update_id,
            message_date_ts=self._message_date_ts(),
            expected_chunks=expected_chunks,
            lease_id=self.lease_id,
            source="queue" if self.from_queue else "direct",
            chat_type=self.chat_type,
            length_limit=self.length_limit,
            allow_known_edit=self.allow_known_edit,
            allow_explicit_resend=self.allow_explicit_resend,
            now=now,
        )
        if not start.ok:
            return start.reason
        self.delivering_persisted = True
        self.last_expected_chunks = expected_chunks
        return ""

    def _record_unknown(
        self, reason: str, *, is_edit: bool, lease_id: int | None, source: str
    ) -> None:
        """Write the body-free DELIVERY_UNKNOWN tombstone for this post."""
        self.queue.mark_delivery_unknown(
            self.chat_id,
            self.message.message_id,
            reason=reason,
            is_edit=is_edit,
            update_id=self.update_id,
            message_date_ts=self._message_date_ts(),
            expected_chunks=self.last_expected_chunks,
            lease_id=lease_id,
            source=source,
            chat_type=self.chat_type,
            length_limit=self.length_limit,
            now=_channel_now(self.queue),
        )

    def mark_uncertain(self, reason: str) -> None:
        """Immediately record DELIVERY_UNKNOWN (before any finally observed-without-reply)."""
        self.any_chunk_uncertain = True
        if self.queue is None or self.chat_id is None:
            return
        self._record_unknown(
            reason or "delivery_unknown",
            is_edit=self.is_edit,
            lease_id=self.lease_id,
            source="queue" if self.from_queue else "direct",
        )

    def _persisted_direct(self) -> bool:
        """True when this session owns a live direct-path persistence marker."""
        return (
            not self.from_queue
            and self.queue is not None
            and self.chat_id is not None
            and not self.any_chunk_uncertain
        )

    def finish_clean(self, *, clear_unknown: bool = False) -> None:
        """Clear direct-path DELIVERING marker once outcome is definitely known."""
        if not self._persisted_direct():
            return
        self.queue.finish_direct_delivery(
            self.chat_id,
            self.message.message_id,
            clear_unknown=clear_unknown,
            now=_channel_now(self.queue),
        )

    def restore_prior_unknown_if_not_delivered(self) -> None:
        """Keep original unknown tombstone if an explicit resend did not deliver."""
        if (
            not self._persisted_direct()
            or self.prior_unknown_reason is None
            or not self.delivering_persisted
        ):
            return
        self._record_unknown(
            self.prior_unknown_reason,
            is_edit=self.prior_unknown_is_edit,
            lease_id=None,
            source="direct",
        )


async def send_with_flood_retry(send_callable, *, retry_gate=None):
    """Run one Telegram send/edit; on RetryAfter, wait once and retry.

    A 429 flood-wait guarantees the request was NOT executed, so a single
    retry cannot duplicate (unlike TimedOut/NetworkError, which may have
    succeeded server-side and are deliberately not retried). Granularity is
    ONE API call: retrying a whole multi-chunk emit would resend chunks that
    were already delivered. A second RetryAfter propagates to the caller's
    normal error handling.

    ``retry_gate`` (sync or async, returning truthy to proceed) re-checks
    volatile policy after the sleep: authorization can be revoked and posts
    can age out during a flood-wait, and the retry would otherwise be the
    first actual API call. A closed gate re-raises the original RetryAfter,
    which flows into the caller's existing delivery-failure handling —
    logged, silent, and never delivered.
    """
    try:
        return await send_callable()
    except RetryAfter as exc:
        raw_delay = getattr(exc, "retry_after", None)
        if hasattr(raw_delay, "total_seconds"):  # PTB >=23 returns timedelta
            raw_delay = raw_delay.total_seconds()
        requested = max(float(raw_delay) if raw_delay is not None else 1.0, 0.0)
        # Bounded-latency trade-off: a wait beyond the cap retries early and
        # will likely re-flood (the second RetryAfter then propagates). Log
        # both values so a log review can tell "waited fully" from "gave up".
        delay = min(requested, FLOOD_RETRY_MAX_SLEEP_SECONDS)
        LOGGER.warning(
            "telegram flood wait; retrying send in %.1fs (requested %.1fs)",
            delay,
            requested,
        )
        await asyncio.sleep(delay)
        if retry_gate is not None:
            allowed = retry_gate()
            if inspect.isawaitable(allowed):
                allowed = await allowed
            if not allowed:
                LOGGER.warning("flood-wait retry aborted: delivery gate closed")
                raise
        return await send_callable()

async def _send_guarded(
    session: _DeliverySession,
    *,
    action: str,
    text: str,
    mode: str,
    send_callable,
    expected_chunks: int | None = None,
    empty_text: bool = False,
) -> tuple[str, object | None]:
    """Run one Bot API call behind the pre-send hook and flood retry.

    Returns ``(reject_reason, None)`` when the hook refuses the call (no API
    request is made), else ``("", sent_object)``.
    """

    def gate() -> bool:
        return session.prepare_send(
            action=action,
            text="" if empty_text else text,
            mode=mode,
            expected_chunks=expected_chunks,
        )[0]

    if not gate():
        return session.last_reject_reason, None
    return "", await send_with_flood_retry(send_callable, retry_gate=gate)

def _channel_runtime(
    context: ContextTypes.DEFAULT_TYPE, config: "BotConfig"
) -> ChannelRuntime:
    runtime = context.application.bot_data.get(CHANNEL_RUNTIME_KEY)
    if isinstance(runtime, ChannelRuntime):
        return runtime
    runtime = ChannelRuntime(
        max_active=config.llm_max_concurrency,
        max_pending=config.channel_max_pending,
        llm_calls_per_minute=config.channel_llm_calls_per_minute,
    )
    context.application.bot_data[CHANNEL_RUNTIME_KEY] = runtime
    return runtime


def _channel_queue(
    context: ContextTypes.DEFAULT_TYPE, config: "BotConfig"
) -> ChannelTaskQueue:
    queue = context.application.bot_data.get(CHANNEL_QUEUE_KEY)
    if isinstance(queue, ChannelTaskQueue):
        return queue
    reply_index = context.application.bot_data.get(CHANNEL_REPLY_INDEX_KEY)
    queue = ChannelTaskQueue(
        max_size=getattr(config, "channel_queue_max_size", 128),
        ttl_seconds=float(
            getattr(config, "channel_queue_ttl_seconds", 3600)
        ),
        post_max_age_seconds=float(config.channel_max_age_seconds),
        max_attempts=getattr(config, "channel_queue_max_attempts", 5),
        unknown_max_size=getattr(
            config,
            "channel_queue_unknown_max_size",
            DEFAULT_DELIVERY_UNKNOWN_MAX_SIZE,
        ),
        shutdown_delivery_grace_seconds=float(
            getattr(
                config,
                "channel_shutdown_delivery_grace_seconds",
                DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS,
            )
        ),
        reply_index=reply_index if isinstance(reply_index, ChannelReplyIndex) else None,
    )
    context.application.bot_data[CHANNEL_QUEUE_KEY] = queue
    return queue


def _http_core_backend(context: ContextTypes.DEFAULT_TYPE) -> HttpCoreBackend | None:
    backend = context.application.bot_data.get(CORE_BACKEND_KEY)
    return backend if isinstance(backend, HttpCoreBackend) else None


def _channel_operations(
    context: ContextTypes.DEFAULT_TYPE,
) -> ChannelOperationRegistry:
    registry = context.application.bot_data.get(CHANNEL_OPERATIONS_KEY)
    if isinstance(registry, ChannelOperationRegistry):
        return registry
    registry = ChannelOperationRegistry()
    context.application.bot_data[CHANNEL_OPERATIONS_KEY] = registry
    return registry


def _extract_raw_channel_content(
    message, config: "BotConfig"
) -> tuple[str, str | None, int, bool]:
    """Return ``(plain, normalized_html, length_limit, had_raw_html)``."""
    if message.text:
        plain = message.text
        raw_html = message.text_html
        length_limit = config.channel_text_limit
    elif message.caption:
        plain = message.caption
        raw_html = message.caption_html
        length_limit = config.channel_caption_limit
    else:
        return "", None, config.channel_text_limit, False
    if not raw_html:
        return plain, None, length_limit, False
    return plain, normalize_telegram_html(raw_html), length_limit, True


@dataclass(frozen=True)
class _CallPlan:
    """Reserved LLM calls and segmentation choices for one channel post."""

    required_calls: int
    allow_plain_fallback: bool
    max_corrective_calls: int
    max_corrective_per_segment: int
    html_segments: list[tuple[str, str, str]] | None = None
    plain_segments: list[object] | None = None


def _plan_channel_calls(
    runtime: ChannelRuntime,
    pipeline_plain: str,
    html_text: str | None,
) -> _CallPlan:
    """Plan LLM call counts, corrective allowance, and segments for one post."""
    if len(pipeline_plain) <= LLM_INPUT_CHAR_LIMIT:
        required_calls = min(2, runtime.llm_calls_per_minute) if html_text else 1
        allow_plain_fallback = bool(html_text) and required_calls >= 2
        corrective = 1 if allow_plain_fallback else 0
        return _CallPlan(
            required_calls=required_calls,
            allow_plain_fallback=allow_plain_fallback,
            max_corrective_calls=corrective,
            max_corrective_per_segment=corrective,
        )
    html_segments, plain_segments, base_calls = _plan_long_channel_segments(
        pipeline_plain, html_text
    )
    if html_segments is None:
        return _CallPlan(
            required_calls=base_calls,
            allow_plain_fallback=False,
            max_corrective_calls=0,
            max_corrective_per_segment=0,
            plain_segments=plain_segments,
        )
    # Reserve at most 1 shared HTML->plain fallback call when the per-minute
    # budget permits, keeping per-segment corrective retries disabled.
    fallback_slot = 1 if runtime.llm_calls_per_minute > base_calls else 0
    return _CallPlan(
        required_calls=base_calls + fallback_slot,
        allow_plain_fallback=fallback_slot >= 1,
        max_corrective_calls=fallback_slot,
        max_corrective_per_segment=0,
        html_segments=html_segments,
    )


def _compute_channel_operation_timeout_seconds(
    context: ContextTypes.DEFAULT_TYPE,
    config: "BotConfig",
    message,
    *,
    planned_calls: int,
    per_call_timeout: float,
) -> float:
    """Convert wall-clock deadlines to relative seconds for monotonic budgets.

    Picks the earliest of:
    1. Per-post operation cap: ``min(per_call_timeout * planned_calls, max_op_cap)``
    2. Queue expiry deadline (if replayed from ``ChannelTaskQueue``)
    3. Post freshness horizon (``message.date + channel_max_age_seconds``)
    """
    max_op_cap = float(
        getattr(
            config,
            "channel_operation_max_seconds",
            DEFAULT_CHANNEL_OPERATION_MAX_SECONDS,
        )
    )
    base_cap = min(
        max(0.0, float(per_call_timeout)) * max(1, int(planned_calls)),
        max(0.0, max_op_cap),
    )
    wall_clock = getattr(context, "_queue_clock", None)
    candidates = [base_cap]
    queue_expires_at = getattr(context, "_queue_expires_at", None)
    if queue_expires_at is not None:
        now_queue = float(wall_clock()) if wall_clock is not None else time.time()
        candidates.append(max(0.0, float(queue_expires_at) - now_queue))
    message_date = getattr(message, "date", None)
    if message_date is not None:
        now_post = (
            float(wall_clock())
            if wall_clock is not None
            else datetime.now(timezone.utc).timestamp()
        )
        post_expires_at = message_date.timestamp() + float(
            config.channel_max_age_seconds
        )
        candidates.append(max(0.0, post_expires_at - now_post))
    return max(0.0, min(candidates))


def _unavailable_error(reason: str) -> LLMTranslationError:
    """The flow-control translation error used for budget and policy rejections."""
    return LLMTranslationError(TRANSLATION_UNAVAILABLE_NOTICE, reason=reason)


def _budget_refusal(budget: OperationExecutionBudget) -> LLMTranslationError | None:
    """The error to raise when this budget is already spent or expired."""
    if budget.is_cancelled:
        return _unavailable_error("cancelled")
    if budget.deadline_expired():
        return _unavailable_error("timeout")
    remaining = budget.remaining_seconds()
    if remaining is not None and remaining <= 0.0:
        return _unavailable_error("timeout")
    return None


async def _run_coro_with_budget_cancel(
    coro,
    budget: OperationExecutionBudget,
):
    """Await ``coro`` with immediate budget-cancel and total-deadline interrupts.

    Distinguishes cooperative budget cancellation from external task
    cancellation; when both occur concurrently, external ``CancelledError``
    takes precedence.
    """
    if budget.is_cancelled:
        coro.close()
        raise _unavailable_error("cancelled")
    if budget.deadline_expired():
        coro.close()
        raise _unavailable_error("timeout")
    remaining = budget.remaining_seconds()
    if remaining is not None and remaining <= 0.0:
        coro.close()
        raise _unavailable_error("timeout")

    task = asyncio.create_task(coro)
    cancelled_by_budget = False
    timed_out_by_budget = False
    outer_task = asyncio.current_task()
    initial_cancelling = (
        outer_task.cancelling() if outer_task is not None else 0
    )

    def _on_budget_cancel() -> None:
        nonlocal cancelled_by_budget
        cancelled_by_budget = True
        if not task.done():
            task.cancel()

    remove_cb = add_budget_cancel_callback(budget, _on_budget_cancel)
    timer: asyncio.TimerHandle | None = None
    if remaining is not None:
        loop = asyncio.get_running_loop()

        def _on_deadline() -> None:
            nonlocal timed_out_by_budget
            timed_out_by_budget = True
            if not task.done():
                task.cancel()

        timer = loop.call_later(remaining, _on_deadline)

    try:
        try:
            return await task
        except asyncio.CancelledError:
            outer_cancelled = (
                outer_task is not None
                and outer_task.cancelling() > initial_cancelling
            )
            if not task.done():
                task.cancel()
            while not task.done():
                try:
                    await asyncio.shield(task)
                except asyncio.CancelledError:
                    outer_cancelled = True
                    if not task.done():
                        task.cancel()
                except BaseException:
                    break
            else:
                if not task.cancelled():
                    task.exception()
            if outer_cancelled:
                raise
            if cancelled_by_budget or budget.is_cancelled:
                raise _unavailable_error("cancelled") from None
            if timed_out_by_budget or budget.deadline_expired():
                raise _unavailable_error("timeout") from None
            raise
    finally:
        if timer is not None:
            timer.cancel()
        remove_cb()


def _release_unentered_admission(admission) -> None:
    """Release pending slot & reserved budget tokens if ``__aenter__`` never ran."""
    if getattr(admission, "_entered", False):
        return
    runtime = getattr(admission, "_runtime", None)
    reservation_id = getattr(admission, "_reservation_id", None)
    if runtime is not None and reservation_id is not None:
        runtime._cancel_wait(reservation_id)


async def _enter_admission_with_budget(
    admission,
    budget: OperationExecutionBudget,
) -> None:
    """Enter ``admission`` while allowing budget cancellation/expiry during wait.

    Guarantees that on any exception (budget already cancelled/expired before
    entering, cancellation before/during ``__aenter__``, or cancellation racing
    with acquisition), the reservation is released exactly once.
    """
    if budget.is_cancelled:
        _release_unentered_admission(admission)
        raise _unavailable_error("cancelled")
    if budget.deadline_expired():
        _release_unentered_admission(admission)
        raise _unavailable_error("timeout")
    remaining = budget.remaining_seconds()
    if remaining is not None and remaining <= 0.0:
        _release_unentered_admission(admission)
        raise _unavailable_error("timeout")
    semaphore = getattr(getattr(admission, "_runtime", None), "_semaphore", None)
    if semaphore is not None and not semaphore.locked():
        await admission.__aenter__()
        return

    aenter_started = False
    entered = False

    async def _acquire() -> None:
        nonlocal aenter_started, entered
        aenter_started = True
        await admission.__aenter__()
        entered = True

    try:
        await _run_coro_with_budget_cancel(_acquire(), budget)
    except BaseException:
        if entered or getattr(admission, "_entered", False):
            await admission.__aexit__(None, None, None)
        elif not aenter_started:
            _release_unentered_admission(admission)
        raise


def _try_abort_superseded_operations(
    op_registry: ChannelOperationRegistry,
    runtime: ChannelRuntime,
    *,
    chat_id: int,
    message_id: int,
    incoming_update_id: int | None,
    raw_plain: str,
    raw_html: str | None,
) -> list[ChannelOperation]:
    """Abort translating operations for ``(chat_id, message_id)`` when eligible."""
    if incoming_update_id is None or not raw_plain or not raw_plain.strip():
        return []
    post_key = (chat_id, message_id)
    active_ops = op_registry.get_active(post_key)
    if not active_ops:
        return []
    incoming_content_key = compute_content_key(raw_plain, raw_html)
    # Never abort an in-flight edit if this incoming edit will permanently yield
    # on per-minute headroom (otherwise both edits are lost). Original posts are
    # always eligible because a takeover edit proceeds as a new post (no yield).
    allowed_kinds: frozenset[ChannelOperationKind] = frozenset(
        {"original", "edit"}
    )
    if any(op.kind == "edit" for op in active_ops):
        pipeline_plain = strip_telegram_wrapper_noise(
            raw_plain, keep_paragraphs=True
        )
        required_calls = _plan_channel_calls(
            runtime, pipeline_plain, raw_html
        ).required_calls
        if runtime.budget_remaining() < min(
            required_calls + EDIT_BUDGET_HEADROOM_CALLS,
            runtime.llm_calls_per_minute,
        ):
            allowed_kinds = frozenset({"original"})
    aborted = op_registry.abort_superseded(
        post_key,
        new_update_id=incoming_update_id,
        new_content_key=incoming_content_key,
        reason="superseded_by_edit",
        allowed_kinds=allowed_kinds,
    )
    for op in aborted:
        LOGGER.info(
            "channel_operation action=abort_superseded op_id=%s chat=%s incoming_message=%s kind=%s",
            op.operation_id,
            redact_id(chat_id),
            redact_id(message_id),
            op.kind,
        )
    return aborted


def _queue_deadline_expired(context: ContextTypes.DEFAULT_TYPE) -> bool:
    deadline = getattr(context, "_queue_expires_at", None)
    if deadline is None:
        return False
    clock = getattr(context, "_queue_clock", time.time)
    return clock() >= deadline


def _enqueue_for_recovery(
    context: ContextTypes.DEFAULT_TYPE,
    config: "BotConfig",
    *,
    message,
    chat_id: int | None,
    chat_type: str,
    plain: str,
    html_text: str | None,
    is_edit: bool,
    update: Update,
    length_limit: int,
    reason: str,
) -> None:
    if chat_id is None or getattr(context, "_from_channel_queue", False):
        return
    if reason not in RECOVERABLE_CHANNEL_REASONS:
        return
    queue = _channel_queue(context, config)
    message_date = getattr(message, "date", None)
    message_date_ts = message_date.timestamp() if message_date is not None else None
    update_id = getattr(update, "update_id", None)
    queue.enqueue(
        chat_id=chat_id,
        message_id=message.message_id,
        chat_type=chat_type,
        plain=plain,
        html=html_text,
        is_edit=is_edit,
        update_id=update_id if isinstance(update_id, int) else None,
        message_date_ts=message_date_ts,
        length_limit=length_limit,
        reason=reason,
    )


def _tail_context(text: str, limit: int = CONTEXT_BEFORE_MAX_SCALARS) -> str:
    return text[-limit:] if len(text) > limit else text


def _strip_segment_separators(text: str) -> str:
    start, end = 0, len(text)
    while start < end and text[start] in _SEGMENT_WHITESPACE:
        start += 1
    while end > start and text[end - 1] in _SEGMENT_WHITESPACE:
        end -= 1
    return text[start:end]


def _plan_long_channel_segments(
    plain: str, html_text: str | None
) -> tuple[list[tuple[str, str, str]] | None, list[object] | None, int]:
    """Plan segmented calls for posts longer than ``LLM_INPUT_CHAR_LIMIT``.

    Returns ``(html_segments, plain_segments, base_calls)``. Exactly one of
    ``html_segments`` and ``plain_segments`` is non-None. Each HTML segment is
    ``(leading_ws, core_html, trailing_ws)`` so inter-segment blank lines are
    preserved verbatim across translation.
    """
    if telegram_html_has_tags(html_text):
        assert html_text is not None
        html_segments = split_telegram_html_segments(
            html_text, limit=SEGMENT_LIMIT
        )
        if html_segments:
            non_empty = sum(1 for _l, core, _t in html_segments if core)
            return html_segments, None, max(1, non_empty)
    plain_segments = segment_text(plain, limit=SEGMENT_LIMIT)
    non_empty = sum(1 for seg in plain_segments if seg.core_start < seg.core_end)
    return None, plain_segments, max(1, non_empty)


def _channel_event(
    runtime: ChannelRuntime,
    *,
    stage: str,
    reason: str,
    message=None,
    chat_id: int | None = None,
    is_edit: bool = False,
    direction: str = "unknown",
    text_len: int = 0,
    mode: str = "none",
) -> None:
    runtime.record(stage, reason)
    snapshot = runtime.snapshot()
    log = (
        LOGGER.warning
        if stage in {"llm", "delivery"} and reason not in {"started", "success"}
        else LOGGER.info
    )
    log(
        "channel_translation stage=%s reason=%s chat=%s incoming_message=%s "
        "edit=%s direction=%s text_len=%s mode=%s active=%s pending=%s high_water=%s",
        stage,
        reason,
        redact_id(chat_id),
        redact_id(getattr(message, "message_id", None)),
        is_edit,
        direction,
        text_len,
        mode,
        snapshot.active,
        snapshot.pending,
        snapshot.high_water,
    )


def _message_is_fresh(message, max_age_seconds: int) -> bool:
    message_date = getattr(message, "date", None)
    if message_date is None:
        return True
    return (
        datetime.now(timezone.utc) - message_date
    ).total_seconds() <= max_age_seconds


async def channel_post_handler(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Translate automatic forwards from the linked channel, in-thread.

    Every early exit is silent: this path never posts notices under
    channel posts (a notice comment under every post would be spam).

    An edited post updates the bot's existing reply for that post in place
    (tracked per (chat, post) in memory). If a fresh edit has no tracked reply,
    handle it as the first translatable version of that post; Telegram can
    deliver media posts before their caption/text is available.
    """
    await _handle_channel_post(update, context)


@dataclass
class _PostState:
    """Working state for one channel post or edit.

    ``is_edit`` stays mutable: a fresh edit with no tracked reply is treated as
    the first translatable version of that post.
    """

    context: ContextTypes.DEFAULT_TYPE
    config: "BotConfig"
    runtime: ChannelRuntime
    http_backend: HttpCoreBackend | None
    reply_index: ChannelReplyIndex
    queue: ChannelTaskQueue
    op_registry: ChannelOperationRegistry
    message: object
    update: Update
    chat_id: int | None
    chat_type: str
    is_edit: bool
    started_as_edit: bool
    initial_text: str
    update_id: int | None
    from_queue: bool
    queue_lease_id: int | None
    explicit_resend: bool
    raw_plain: str
    raw_html: str | None
    existing_reply_id: int | None = None
    edit_work_token: int | None = None
    original_claim: OriginalPostClaim | None = None
    operation: ChannelOperation | None = None
    delivery_session: _DeliverySession | None = None
    resuming_partial: bool = False
    allow_known_edit: bool = False
    resume_observed: bool = False
    aborted_ops: list[ChannelOperation] = field(default_factory=list)
    plain: str = ""
    html_text: str | None = None
    length_limit: int = 0
    direction: str = "unknown"
    to_chinese: bool = False
    pipeline_plain: str = ""
    required_calls: int = 0
    allow_plain_fallback: bool = False
    planned_html_segments: list[tuple[str, str, str]] | None = None
    planned_plain_segments: list[object] | None = None
    op_budget: ChannelOperationBudget | None = None

    @property
    def message_id(self) -> int:
        return self.message.message_id

    @property
    def message_date(self):
        return getattr(self.message, "date", None)

    def event(self, stage: str, reason: str, **overrides) -> None:
        """Record one runtime metric plus its sanitized log line."""
        fields = {
            "message": self.message,
            "chat_id": self.chat_id,
            "is_edit": self.is_edit,
            "direction": self.direction,
            "text_len": safe_text_len(self.plain or self.initial_text),
            "mode": "none",
        }
        fields.update(overrides)
        _channel_event(self.runtime, stage=stage, reason=reason, **fields)

    def exit(
        self, stage: str, reason: str, kind: ChannelOutcomeKind, **overrides
    ) -> ChannelPostOutcome:
        """Record one event and return the outcome that ends this update."""
        self.event(stage, reason, **overrides)
        return ChannelPostOutcome(kind, reason)

    def recover(self, stage: str, reason: str, **overrides) -> ChannelPostOutcome:
        """Record a transient failure, queue the post, and classify the outcome."""
        self.event(stage, reason, **overrides)
        self.enqueue_for_recovery(reason)
        return _recovery_outcome(reason)

    def expired(self) -> bool:
        return _queue_deadline_expired(self.context) or not _message_is_fresh(
            self.message, self.config.channel_max_age_seconds
        )

    def unknown_record(self):
        """The active DELIVERY_UNKNOWN tombstone for this post, if any."""
        if self.chat_id is None:
            return None
        return self.queue.get_delivery_unknown(
            self.chat_id, self.message_id, now=_channel_now(self.queue)
        )

    def has_unknown(self) -> bool:
        return self.unknown_record() is not None

    def new_session(self) -> _DeliverySession:
        """Build the unified pre-send hook for this post's delivery attempt."""
        return _DeliverySession(
            context=self.context,
            config=self.config,
            runtime=self.runtime,
            queue=self.queue,
            reply_index=self.reply_index,
            op_registry=self.op_registry,
            operation=self.operation,
            message=self.message,
            chat_id=self.chat_id,
            chat_type=self.chat_type,
            is_edit=self.is_edit or self.resuming_partial,
            update_id=self.update_id,
            length_limit=self.length_limit,
            edit_work_token=self.edit_work_token,
            lease_id=self.queue_lease_id if self.from_queue else None,
            from_queue=self.from_queue,
            allow_known_edit=self.allow_known_edit,
            allow_explicit_resend=self.explicit_resend,
        )

    def settle_markers(self, outcome: ChannelPostOutcome) -> None:
        """Resolve the persisted delivery marker for this post's outcome."""
        session = self.delivery_session
        if outcome.kind == "delivered":
            session.finish_clean(
                clear_unknown=self.allow_known_edit or self.explicit_resend
            )
            return
        if outcome.kind == "uncertain_delivery":
            if not session.any_chunk_uncertain and outcome.reason not in {
                "delivery_unknown_blocked",
                "partial_delivery",
            }:
                session.mark_uncertain(outcome.reason or "uncertain_delivery")
            return
        if self.explicit_resend and session.prior_unknown_reason is not None:
            session.restore_prior_unknown_if_not_delivered()
            return
        session.finish_clean()

    def warn_unknown_blocked(self, headline: str, *, unknown_reason: str = "") -> None:
        """Log the sanitized manual-intervention warning for a blocked delivery."""
        LOGGER.warning(
            "%s chat=%s incoming_message=%s%s",
            headline,
            redact_id(self.chat_id),
            redact_id(self.message_id),
            f" unknown_reason={unknown_reason}" if unknown_reason else "",
        )

    def begin_edit_token(self) -> int:
        """Stamp a fresh edit version so only the newest edit may deliver."""
        return self.reply_index.begin_edit(
            self.chat_id, self.message_id, self.update_id
        )

    def authorized(self) -> bool:
        return _passes_channel_delivery_gate(self.context, self.chat_id)

    def enqueue_for_recovery(self, reason: str) -> None:
        """Queue this post for bounded background recovery (ineligible: no-op)."""
        _enqueue_for_recovery(
            self.context,
            self.config,
            message=self.message,
            chat_id=self.chat_id,
            chat_type=self.chat_type,
            plain=self.plain,
            html_text=self.html_text,
            is_edit=self.is_edit,
            update=self.update,
            length_limit=self.length_limit,
            reason=reason,
        )

    def after_wait_gates(self) -> ChannelPostOutcome | None:
        """Recheck the two volatile gates that expire work waiting in line."""
        if self.expired():
            return self.exit("skipped", "stale_after_wait", "expired")
        if not self.authorized():
            return self.exit("skipped", "authorization_changed_after_wait", "expired")
        return None


def _recovery_outcome(reason: str) -> ChannelPostOutcome:
    """A queued transient failure retries; anything else is a permanent skip."""
    if reason in RECOVERABLE_CHANNEL_REASONS:
        return ChannelPostOutcome("retryable_failure", reason)
    return ChannelPostOutcome("permanent_skip", reason)


def _supersede_inflight(state: _PostState) -> None:
    """Abort translating operations this newer edit makes obsolete."""
    if state.chat_id is None:
        return
    state.aborted_ops.extend(
        _try_abort_superseded_operations(
            state.op_registry,
            state.runtime,
            chat_id=state.chat_id,
            message_id=state.message_id,
            incoming_update_id=state.update_id,
            raw_plain=state.raw_plain,
            raw_html=state.raw_html,
        )
    )


async def _claim_post(state: _PostState) -> ChannelPostOutcome | None:
    """Resolve duplicate, in-flight and edit-vs-new-post ownership.

    Returns the outcome that ends this update, or ``None`` when this call owns
    delivery. Branch order and every wait/abort/skip sequence are unchanged.
    """
    chat_id = state.chat_id
    if state.explicit_resend and chat_id is not None:
        return await _claim_explicit_resend(state)
    if state.started_as_edit:
        return await _claim_edit(state)
    if chat_id is None:
        return None
    if state.has_unknown():
        state.warn_unknown_blocked(
            "channel post blocked by delivery_unknown (manual intervention required)"
        )
        return state.exit("delivery", "delivery_unknown_blocked", "uncertain_delivery")
    if state.from_queue:
        state.resume_observed = True
    claim = state.reply_index.claim_original(
        chat_id,
        state.message_id,
        resume_observed=state.resume_observed,
        resume_partial=state.from_queue,
    )
    return await _apply_claim(state, claim)


async def _apply_claim(
    state: _PostState, claim: OriginalPostClaim
) -> ChannelPostOutcome | None:
    """Apply a claimed role, or return the skip outcome it implies."""
    if claim.role == "done":
        return state.exit("skipped", "duplicate", "already_handled")
    if claim.role == "partial":
        return state.exit("delivery", "partial_delivery", "uncertain_delivery")
    if claim.role == "waiter":
        await state.reply_index.wait_for_original(claim)
        return state.exit("skipped", "duplicate_in_flight", "already_handled")
    if claim.role == "partial_producer":
        state.resuming_partial = True
        state.existing_reply_id = state.reply_index.get(
            state.chat_id, state.message_id
        )
    state.original_claim = claim
    return None


async def _claim_explicit_resend(state: _PostState) -> ChannelPostOutcome | None:
    """Admin-explicit resend of a post tracked as DELIVERY_UNKNOWN."""
    reply_index = state.reply_index
    chat_id = state.chat_id
    message_id = state.message_id
    state.existing_reply_id = reply_index.get(chat_id, message_id)
    if state.existing_reply_id is not None and not reply_index.is_partial_delivery(
        chat_id, message_id
    ):
        state.is_edit = True
        state.allow_known_edit = True
        return None
    state.is_edit = False
    claim = reply_index.claim_original(
        chat_id,
        message_id,
        resume_observed=True,
        resume_partial=True,
    )
    if claim.role == "waiter":
        await reply_index.wait_for_original(claim)
        return ChannelPostOutcome("already_handled", "duplicate_in_flight")
    if claim.role == "partial_producer":
        state.resuming_partial = True
        state.existing_reply_id = reply_index.get(chat_id, message_id)
    elif claim.role == "done":
        state.existing_reply_id = reply_index.get(chat_id, message_id)
        if state.existing_reply_id is not None:
            state.is_edit = True
            state.allow_known_edit = True
        else:
            return ChannelPostOutcome("already_handled", "duplicate")
    if claim.role in {"producer", "partial_producer"}:
        state.original_claim = claim
    return None


async def _claim_edit(state: _PostState) -> ChannelPostOutcome | None:
    """Resolve an edit: supersede, wait for the in-flight reply, then edit in place."""
    reply_index = state.reply_index
    chat_id = state.chat_id
    message_id = state.message_id

    while True:
        if chat_id is not None:
            _supersede_inflight(state)
            state.existing_reply_id = reply_index.get(chat_id, message_id)
            waited_for_original = await reply_index.wait_in_flight(chat_id, message_id)
            if not waited_for_original and state.existing_reply_id is None:
                await asyncio.sleep(0)
                _supersede_inflight(state)
                waited_for_original = await reply_index.wait_in_flight(
                    chat_id, message_id
                )
            if waited_for_original:
                if state.expired():
                    state.event("skipped", "stale_after_wait", is_edit=True)
                    return ChannelPostOutcome("expired", "stale_after_wait")
                if not state.authorized():
                    state.event(
                        "skipped", "authorization_changed_after_wait", is_edit=True
                    )
                    return ChannelPostOutcome(
                        "expired", "authorization_changed_after_wait"
                    )
                state.existing_reply_id = reply_index.get(chat_id, message_id)

        # DELIVERY_UNKNOWN is checked before either editing a partial reply or
        # entering the "treat fresh edit as new post" branch.
        unknown_rec = state.unknown_record()
        is_partial = (
            reply_index.is_partial_delivery(chat_id, message_id)
            if chat_id is not None
            else False
        )
        if unknown_rec is not None:
            if state.existing_reply_id is not None and not is_partial:
                # A complete, reliable reply ID already exists; an in-place edit
                # updates it without risking a duplicate new reply.
                state.is_edit = True
                state.allow_known_edit = True
                return None
            state.warn_unknown_blocked(
                "channel edit blocked by delivery_unknown (manual intervention "
                "required; use /status unknown to inspect, resend, or discard)",
                unknown_reason=unknown_rec.reason,
            )
            state.event("delivery", "delivery_unknown_blocked", is_edit=True)
            await _notify_owner_manual_intervention(
                state.context, state.config, "delivery_unknown_blocked"
            )
            return ChannelPostOutcome("uncertain_delivery", "delivery_unknown_blocked")

        if state.existing_reply_id is not None:
            state.is_edit = True
            return None
        if state.message_date is None:
            state.event("skipped", "edit_untracked_no_date", is_edit=True)
            return ChannelPostOutcome("permanent_skip", "edit_untracked_no_date")
        if chat_id is None or not reply_index.was_observed_without_reply(
            chat_id, message_id
        ):
            state.event("skipped", "edit_untracked", is_edit=True)
            return ChannelPostOutcome("permanent_skip", "edit_untracked")
        claim = reply_index.claim_original(
            chat_id,
            message_id,
            resume_observed=True,
            resume_partial=False,
        )
        if claim.role == "producer":
            LOGGER.info(
                "channel autotranslate treating fresh edit as new post "
                "incoming_message=%s",
                redact_id(message_id),
            )
            state.is_edit = False
            state.resume_observed = True
            state.original_claim = claim
            return None
        if claim.role == "waiter":
            # Another takeover edit claimed the producer slot right before us;
            # keep edit semantics and loop to abort it (if newer with different
            # content) or wait and apply our edit afterwards.
            continue
        if claim.role == "done":
            state.existing_reply_id = reply_index.get(chat_id, message_id)
            if state.existing_reply_id is not None:
                state.is_edit = True
                return None
            return state.exit("skipped", "duplicate", "already_handled")
        if claim.role == "partial":
            return state.exit("delivery", "partial_delivery", "uncertain_delivery")
        raise AssertionError(f"unhandled claim role {claim.role!r}")


def _classify_post(state: _PostState) -> ChannelPostOutcome | None:
    """Extract the raw content and decide direction and length rejection."""
    plain, html_text, length_limit, had_raw_html = _extract_raw_channel_content(
        state.message, state.config
    )
    state.plain = plain
    state.html_text = html_text
    state.length_limit = length_limit
    if not plain:
        state.event("skipped", "no_text", text_len=0)
        return ChannelPostOutcome("permanent_skip", "no_text")
    if not had_raw_html:
        state.event("received", "no_html_plain_fallback")
    pipeline_plain = strip_telegram_wrapper_noise(plain, keep_paragraphs=True)
    state.pipeline_plain = pipeline_plain
    cjk = count_cjk(pipeline_plain)
    if pipeline_plain and cjk >= state.config.channel_min_cjk:
        state.to_chinese = False
    elif (
        pipeline_plain
        and cjk == 0
        and count_latin(pipeline_plain) >= state.config.channel_min_latin
    ):
        state.to_chinese = True
    else:
        return state.exit("skipped", "language_threshold", "permanent_skip")
    state.direction = "to_zh" if state.to_chinese else "to_en"
    if len(plain) > length_limit:
        return state.exit("skipped", "too_long", "permanent_skip")
    return None


def _plan_operation(state: _PostState) -> None:
    """Plan LLM calls and register this post's operation and budget."""
    plan = _plan_channel_calls(
        state.runtime, state.pipeline_plain, state.html_text
    )
    state.required_calls = plan.required_calls
    state.allow_plain_fallback = plan.allow_plain_fallback
    state.planned_html_segments = plan.html_segments
    state.planned_plain_segments = plan.plain_segments
    http_backend = state.http_backend
    per_call_timeout = (
        http_backend.timeout_seconds
        if http_backend is not None
        else float(state.config.llm_timeout_seconds)
    )
    op_registry = state.op_registry
    op_clock = op_registry.clock
    if (
        op_clock is time.monotonic
        and http_backend is not None
        and getattr(http_backend, "_clock", time.monotonic) is not time.monotonic
    ):
        op_clock = http_backend._clock
    state.op_budget = ChannelOperationBudget(
        max_total_calls=state.required_calls,
        max_corrective_calls=plan.max_corrective_calls,
        max_corrective_calls_per_segment=plan.max_corrective_per_segment,
        timeout_seconds=_compute_channel_operation_timeout_seconds(
            state.context,
            state.config,
            state.message,
            planned_calls=state.required_calls,
            per_call_timeout=per_call_timeout,
        ),
        clock=op_clock,
    )
    if state.chat_id is None:
        return
    state.operation = ChannelOperation(
        operation_id=new_operation_id(),
        post_key=(state.chat_id, state.message_id),
        update_id=state.update_id,
        kind=(
            "resume"
            if state.resuming_partial
            else ("edit" if state.is_edit else "original")
        ),
        content_key=compute_content_key(state.plain, state.html_text),
        budget=state.op_budget,
    )
    op_registry.register(state.operation)


def _budget_cancelled(
    state: _PostState, *, stage: str = "llm", mode: str = "none"
) -> ChannelPostOutcome:
    """Outcome for a post whose operation budget was cancelled mid-flight."""
    cancel_reason = state.op_budget.cancel_reason or "cancelled"
    if cancel_reason == "superseded_by_edit":
        state.event("skipped", "superseded_by_edit", mode=mode)
        return ChannelPostOutcome("already_handled", "superseded_by_edit")
    state.event(stage, cancel_reason, mode=mode)
    return ChannelPostOutcome("permanent_skip", cancel_reason)


async def _lookup_official(
    state: _PostState,
) -> tuple[str | None, ChannelPostOutcome | None]:
    """Dictionary-first: an exact term hit needs no LLM call."""
    http_backend = state.http_backend
    if http_backend is None:
        service: TermService = state.context.application.bot_data[SERVICE_KEY]
        lookup_result = service.lookup_exact(state.pipeline_plain)
        if lookup_result.exact and lookup_result.best:
            return (
                lookup_result.best.entry.zh
                if state.to_chinese
                else lookup_result.best.entry.en
            ), None
        return None, await _require_llm(state)

    if not (
        len(state.pipeline_plain) <= HTTP_TERM_QUERY_MAX_CHARS
        and "\n" not in state.pipeline_plain
        and "\r" not in state.pipeline_plain
    ):
        return None, await _require_llm(state)
    try:
        official = await http_backend.lookup_exact(
            state.pipeline_plain,
            to_chinese=state.to_chinese,
            execution_budget=state.op_budget,
        )
    except CoreBackendError as exc:
        if exc.code in {"invalid_request", "input_too_long"}:
            return None, await _require_llm(state)
        if exc.code == "cancelled":
            return None, _budget_cancelled(state, mode="http-lookup")
        reason = "upstream" if exc.code == "llm_unavailable" else exc.code
        return None, state.recover("llm", reason, mode="http-lookup")
    if official:
        return official, None
    return None, await _require_llm(state)


async def _require_llm(state: _PostState) -> ChannelPostOutcome | None:
    """Fail closed when no LLM is reachable; ``None`` when translation may run."""
    http_backend = state.http_backend
    if http_backend is None:
        if llm_configured():
            return None
        return state.exit("skipped", "llm_not_configured", "permanent_skip")
    try:
        remote_llm_ok = await http_backend.llm_available(execution_budget=state.op_budget)
    except CoreBackendError as exc:
        if exc.code == "cancelled":
            return _budget_cancelled(state, mode="http-probe")
        reason = "upstream" if exc.code == "llm_unavailable" else exc.code
        return state.recover("llm", reason, mode="http-probe")
    if remote_llm_ok:
        return None
    return state.exit("skipped", "llm_not_configured", "permanent_skip")


async def _deliver(
    state: _PostState, *, text: str, parse_mode: str | None, mode: str
) -> ChannelPostOutcome:
    """Emit one translation through the delivery session, then settle its state."""
    session = state.delivery_session
    outcome = await _emit(
        state.context,
        reply_index=state.reply_index,
        message=state.message,
        chat_id=state.chat_id,
        chat_type=state.chat_type,
        is_edit=session.is_edit,
        existing_reply_id=state.existing_reply_id,
        edit_work_token=state.edit_work_token,
        text=text,
        parse_mode=parse_mode,
        mode=mode,
        delivery_session=session,
    )
    return await _settle_delivery(state, outcome)


async def _settle_delivery(
    state: _PostState, outcome: ChannelPostOutcome
) -> ChannelPostOutcome:
    """Settle reply index, delivery markers, and recovery for one attempt."""
    session = state.delivery_session
    chat_id = state.chat_id
    if (
        state.started_as_edit
        and not state.is_edit
        and outcome.kind == "delivered"
        and chat_id is not None
        and state.update_id is not None
    ):
        state.begin_edit_token()
    state.settle_markers(outcome)

    if outcome.reason in {"delivery_unknown_cap", "queue_persistence_corrupt"}:
        await _notify_owner_manual_intervention(
            state.context, state.config, outcome.reason
        )

    if chat_id is None or state.from_queue:
        return outcome
    if outcome.kind == "delivered":
        existing_queue = state.context.application.bot_data.get(CHANNEL_QUEUE_KEY)
        if isinstance(existing_queue, ChannelTaskQueue):
            existing_queue.cancel_pending(
                chat_id, state.message_id, update_id=state.update_id
            )
    elif outcome.kind == "retryable_failure" and not state.explicit_resend:
        if (
            not session.any_chunk_uncertain
            and outcome.reason != "delivery_persist_failed"
        ):
            state.enqueue_for_recovery("rate_limit")
    return outcome


async def _start_admission(state: _PostState) -> tuple[object, ChannelPostOutcome | None]:
    """Reserve an LLM slot; retry once when superseded work frees capacity."""
    runtime = state.runtime
    admission, rejection_reason = runtime.reserve(state.required_calls)
    if admission is None and rejection_reason == "queue_full" and state.aborted_ops:
        for aborted_op in state.aborted_ops:
            await state.op_registry.wait_released(
                aborted_op, timeout=_ABORTED_SLOT_RELEASE_WAIT_SECONDS
            )
        if state.op_budget.is_cancelled:
            return None, _budget_cancelled(state, stage="skipped")
        gated = state.after_wait_gates()
        if gated is not None:
            return None, gated
        admission, rejection_reason = runtime.reserve(state.required_calls)
    if admission is not None:
        return admission, None
    resolved_rejection = rejection_reason or "admission_rejected"
    state.event("skipped", resolved_rejection)
    state.enqueue_for_recovery(resolved_rejection)
    await _notify_owner_capacity_skip(state.context, state.config, resolved_rejection)
    return None, ChannelPostOutcome("retryable_failure", resolved_rejection)


async def _translate(
    state: _PostState, admission, translator: SentenceTranslator | None
) -> tuple[tuple[str, str | None, str] | None, ChannelPostOutcome | None]:
    """Enter admission, translate with budget cancel, and record the LLM events."""
    op_budget = state.op_budget
    try:
        await _enter_admission_with_budget(admission, op_budget)
    except LLMTranslationError as exc:
        reason = getattr(exc, "reason", "translation_unavailable")
        if reason == "cancelled":
            return None, _budget_cancelled(state, mode="admission-wait")
        if reason == "timeout" and state.expired():
            state.event("skipped", "stale_after_wait")
            return None, ChannelPostOutcome("expired", "stale_after_wait")
        return None, state.recover("llm", reason, mode="admission-wait")

    started_calls = 0

    def mark_channel_llm_call_started() -> None:
        """Recheck volatile policy after the shared LLM-slot wait."""
        nonlocal started_calls
        if state.expired():
            raise _unavailable_error("stale_before_llm")
        if not state.authorized():
            raise _unavailable_error("authorization_changed_before_llm")
        admission.mark_call_started()
        if started_calls == 0 and state.is_edit and state.chat_id is not None:
            state.edit_work_token = state.begin_edit_token()
        started_calls += 1
        state.event(
            "llm", "started", mode=f"call:{started_calls}/{state.required_calls}"
        )

    try:
        gated = state.after_wait_gates()
        if gated is not None:
            return None, gated
        try:
            with op_budget.activate():
                translate_coro = _translate_channel_input(
                    translator,
                    state.pipeline_plain,
                    state.html_text,
                    to_chinese=state.to_chinese,
                    before_llm_call=mark_channel_llm_call_started,
                    allow_plain_fallback=state.allow_plain_fallback,
                    execution_budget=op_budget,
                    planned_html_segments=state.planned_html_segments,
                    planned_plain_segments=state.planned_plain_segments,
                    http_backend=state.http_backend,
                )
                if state.http_backend is not None:
                    translated = await translate_coro
                else:
                    translated = await _run_coro_with_budget_cancel(
                        translate_coro, op_budget
                    )
        except LLMTranslationError as exc:
            return None, _translation_failed(state, exc, started_calls)
        state.event("llm", "success", mode=translated[2])
        return translated, None
    finally:
        await admission.__aexit__(None, None, None)


def _translation_failed(
    state: _PostState, exc: LLMTranslationError, started_calls: int
) -> ChannelPostOutcome:
    """Classify one failed translation attempt into its post outcome."""
    reason = getattr(exc, "reason", "translation_unavailable")
    failure_stage = getattr(exc, "failure_stage", None) or "none"
    if reason == "cancelled":
        return _budget_cancelled(state, mode=failure_stage)
    if reason == "timeout" and state.expired():
        stale_reason = "stale_before_llm" if started_calls == 0 else "stale"
        state.event("skipped", stale_reason, mode=failure_stage)
        return ChannelPostOutcome("expired", stale_reason)
    gated = reason in {"stale_before_llm", "authorization_changed_before_llm"}
    if gated:
        return state.exit("skipped", reason, "expired", mode=failure_stage)
    return state.recover("llm", reason, mode=failure_stage)


def _check_translation(
    state: _PostState, translated: str, parse_mode: str | None, mode: str
) -> tuple[str, str | None, str, object]:
    """Normalize HTML output and run the deterministic output checks."""
    if parse_mode == "HTML":
        translated = normalize_telegram_html(translated)
        if not validate_telegram_html(translated):
            state.event("llm", "invalid_html")
            translated = strip_telegram_html(translated)
            parse_mode = None
            mode = "plain-after-invalid-html"
    output_check = check_channel_translation(
        state.pipeline_plain,
        translated,
        parse_mode=parse_mode,
        to_chinese=state.to_chinese,
    )
    state.runtime.record("output_check", output_check.severity)
    for rule_id in output_check.rule_counts:
        state.runtime.record("output_check_rule", rule_id)
    return translated, parse_mode, mode, output_check


async def _deliver_translation(
    state: _PostState, translated: str, parse_mode: str | None, mode: str
) -> ChannelPostOutcome:
    """Deliver one translated post, degrading HTML to plain when Telegram rejects it."""
    if parse_mode != "HTML":
        return await _deliver(state, text=translated, parse_mode=None, mode=mode)
    plain_translated = strip_telegram_html(translated)
    if (
        telegram_text_units(plain_translated) > TELEGRAM_TEXT_MESSAGE_LIMIT
        and not telegram_html_has_tags(translated)
    ):
        return await _deliver(state, text=plain_translated, parse_mode=None, mode=mode)
    try:
        return await _deliver(state, text=translated, parse_mode="HTML", mode=mode)
    except BadRequest:
        if not state.authorized():
            state.event("skipped", "authorization_changed_before_delivery")
            return await _settle_delivery(
                state,
                ChannelPostOutcome("expired", "authorization_changed_before_delivery"),
            )
        return await _deliver(
            state,
            text=plain_translated,
            parse_mode=None,
            mode="plain-after-badrequest",
        )


async def _handle_channel_post(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> ChannelPostOutcome:
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    runtime = _channel_runtime(context, config)
    http_backend = _http_core_backend(context)
    message = update.effective_message
    if message is None:
        _channel_event(runtime, stage="skipped", reason="no_message")
        return ChannelPostOutcome("permanent_skip", "no_message")
    chat = update.effective_chat
    chat_id = chat.id if chat else None
    raw_update_id = getattr(update, "update_id", None)
    raw_plain, raw_html, _raw_limit, _had_raw_html = _extract_raw_channel_content(
        message, config
    )
    state = _PostState(
        context=context,
        config=config,
        runtime=runtime,
        http_backend=http_backend,
        reply_index=context.application.bot_data[CHANNEL_REPLY_INDEX_KEY],
        queue=_channel_queue(context, config),
        op_registry=_channel_operations(context),
        message=message,
        update=update,
        chat_id=chat_id,
        chat_type=chat.type if chat else "unknown",
        is_edit=getattr(message, "edit_date", None) is not None,
        started_as_edit=getattr(message, "edit_date", None) is not None,
        initial_text=message.text or message.caption or "",
        update_id=raw_update_id if isinstance(raw_update_id, int) else None,
        from_queue=bool(getattr(context, "_from_channel_queue", False)),
        queue_lease_id=getattr(context, "_queue_lease_id", None),
        explicit_resend=bool(getattr(context, "_explicit_unknown_resend", False)),
        raw_plain=raw_plain,
        raw_html=raw_html,
    )
    state.event("received", "update")

    if not config.channel_autotranslate:
        return state.exit("skipped", "disabled", "permanent_skip")
    if state.expired():
        return state.exit("skipped", "stale", "expired")
    settings: ChatSettings = context.application.bot_data[CHAT_SETTINGS_KEY]
    if chat_id is None or not settings.is_allowed(chat_id):
        return state.exit("skipped", "not_authorized", "expired")
    queue = state.queue
    if queue.is_persistence_corrupt():
        LOGGER.error(
            "channel autotranslate blocked: queue persistence corrupt error=%s "
            "chat=%s incoming_message=%s",
            queue.persistence_error(),
            redact_id(chat_id),
            redact_id(state.message_id),
        )
        state.event("delivery", "queue_persistence_corrupt")
        await _notify_owner_manual_intervention(
            context, config, "queue_persistence_corrupt"
        )
        return ChannelPostOutcome("permanent_skip", "queue_persistence_corrupt")

    try:
        claimed = await _claim_post(state)
        if claimed is not None:
            return claimed
        rejected = _classify_post(state)
        if rejected is not None:
            return rejected
        _plan_operation(state)
        official, rejected = await _lookup_official(state)
        if rejected is not None:
            return rejected
        if official:
            return await _deliver_dictionary(state, official)
        return await _translate_and_deliver(state)
    except asyncio.CancelledError:
        # Direct path: register DELIVERY_UNKNOWN BEFORE finally marks observed-without-reply.
        session = state.delivery_session
        if (
            session is not None
            and session.delivering_persisted
            and not session.any_chunk_uncertain
        ):
            session.mark_uncertain("cancelled_during_delivery")
        raise
    finally:
        if state.operation is not None:
            state.op_registry.release(state.operation)
        if state.original_claim is not None and chat_id is not None:
            try:
                if state.reply_index.get(chat_id, message.message_id) is None:
                    state.reply_index.remember_observed_without_reply(
                        chat_id, message.message_id
                    )
            finally:
                state.reply_index.finish_original(state.original_claim)


async def _deliver_dictionary(
    state: _PostState, official: str
) -> ChannelPostOutcome:
    """Deliver an exact dictionary hit as plain text, without any LLM call."""
    if not state.authorized():
        return state.exit("skipped", "authorization_changed", "expired")
    if state.is_edit and state.chat_id is not None:
        state.edit_work_token = state.begin_edit_token()
    state.event("dictionary", "exact_hit", mode="dictionary")
    state.delivery_session = state.new_session()
    return await _deliver(state, text=official, parse_mode=None, mode="dictionary")


async def _translate_and_deliver(state: _PostState) -> ChannelPostOutcome:
    """Translate with the LLM, check the output, and deliver the result."""
    rejected = await _pre_translation_gates(state)
    if rejected is not None:
        return rejected
    translator: SentenceTranslator | None = (
        None
        if state.http_backend is not None
        else state.context.application.bot_data[TRANSLATOR_KEY]
    )
    admission, rejected = await _start_admission(state)
    if rejected is not None:
        return rejected
    translated, rejected = await _translate(state, admission, translator)
    if rejected is not None:
        return rejected
    text, parse_mode, mode = translated
    if state.op_budget.is_cancelled:
        return _budget_cancelled(state, stage="skipped")
    text, parse_mode, mode, output_check = _check_translation(
        state, text, parse_mode, mode
    )
    if output_check.action == "block":
        state.event(
            "output_check",
            "blocked",
            text_len=safe_text_len(text),
            mode=output_check.rule_summary(),
        )
        state.enqueue_for_recovery("output_check_blocked")
        return ChannelPostOutcome("retryable_failure", "output_check_blocked")
    if output_check.action == "deliver_with_warning":
        _log_output_warning(state, output_check)
    if not state.authorized():
        return state.exit("skipped", "authorization_changed_before_delivery", "expired")
    if state.op_budget.is_cancelled:
        return _budget_cancelled(state, stage="skipped")
    state.delivery_session = state.new_session()
    return await _deliver_translation(state, text, parse_mode, mode)


async def _pre_translation_gates(state: _PostState) -> ChannelPostOutcome | None:
    """The two admission gates checked before any LLM call is reserved."""
    queue = state.queue
    if (
        state.chat_id is not None
        and not state.explicit_resend
        and not state.allow_known_edit
        and queue.is_unknown_cap_reached(
            chat_id=state.chat_id,
            message_id=state.message_id,
            now=_channel_now(queue),
        )
    ):
        state.event("skipped", "delivery_unknown_cap")
        await _notify_owner_manual_intervention(
            state.context, state.config, "delivery_unknown_cap"
        )
        return ChannelPostOutcome("permanent_skip", "delivery_unknown_cap")
    if state.is_edit and (
        state.runtime.budget_remaining()
        < min(
            state.required_calls + EDIT_BUDGET_HEADROOM_CALLS,
            state.runtime.llm_calls_per_minute,
        )
    ):
        return state.exit("skipped", "edit_yield", "permanent_skip")
    return None


def _log_output_warning(state: _PostState, output_check) -> None:
    """Record a non-blocking structural warning as sanitized counters."""
    LOGGER.info(
        "channel_output_check severity=warning rules=%s chat=%s "
        "incoming_message=%s src_paras=%s tgt_paras=%s",
        output_check.rule_summary(),
        redact_id(state.chat_id),
        redact_id(state.message_id),
        output_check.source_paragraphs,
        output_check.target_paragraphs,
    )


def _passes_channel_delivery_gate(
    context: ContextTypes.DEFAULT_TYPE, chat_id: int | None
) -> bool:
    if chat_id is None:
        return False
    settings: ChatSettings = context.application.bot_data[CHAT_SETTINGS_KEY]
    return settings.is_allowed(chat_id)


def _passes_final_delivery_gate(
    context: ContextTypes.DEFAULT_TYPE,
    *,
    message,
    chat_id: int | None,
    is_edit: bool,
    text: str,
    mode: str,
) -> bool:
    """Recheck volatile policy immediately before a Telegram API call."""

    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    runtime = _channel_runtime(context, config)
    stale = _queue_deadline_expired(context) or not _message_is_fresh(
        message, config.channel_max_age_seconds
    )
    if not stale and _passes_channel_delivery_gate(context, chat_id):
        return True
    _channel_event(
        runtime,
        stage="skipped",
        reason=(
            "stale_before_delivery"
            if stale
            else "authorization_changed_before_delivery"
        ),
        message=message,
        chat_id=chat_id,
        is_edit=is_edit,
        text_len=safe_text_len(text),
        mode=mode,
    )
    return False


def _translation_budget_context(
    *,
    is_long: bool,
    html_text: str | None,
    allow_plain_fallback: bool,
    execution_budget: OperationExecutionBudget | None,
    planned_html_segments: list[tuple[str, str, str]] | None,
    planned_plain_segments: list[object] | None,
) -> AbstractContextManager[OperationExecutionBudget]:
    """Pick the execution budget to run this translation under.

    An active budget from an outer frame is reused as-is, never nested.
    """
    existing = llm_transport.current_execution_budget()
    if execution_budget is not None:
        return (
            nullcontext(execution_budget)
            if existing is execution_budget
            else execution_budget.activate()
        )
    if isinstance(existing, OperationExecutionBudget):
        return nullcontext(existing)
    if not is_long:
        if html_text and not allow_plain_fallback:
            max_total, max_corr = 1, 0
        else:
            max_total, max_corr = 2, 1
        max_corr_seg = max_corr
    elif planned_html_segments is not None:
        base = max(1, sum(1 for _l, core, _t in planned_html_segments if core))
        max_corr = 1 if allow_plain_fallback else 0
        max_total = base + max_corr
        max_corr_seg = 0
    else:
        assert planned_plain_segments is not None
        max_total = max(
            1,
            sum(1 for seg in planned_plain_segments if seg.core_start < seg.core_end),
        )
        max_corr = 0
        max_corr_seg = 0
    return OperationExecutionBudget(
        max_total_calls=max_total,
        max_corrective_calls=max_corr,
        max_corrective_calls_per_segment=max_corr_seg,
    ).activate()


async def _short_html_attempt(
    call_html,
    call_plain,
    *,
    plain: str,
    html_text: str,
    allow_plain_fallback: bool,
    budget: OperationExecutionBudget,
) -> tuple[str, str | None, str]:
    """One HTML attempt for a short post, with a budgeted plain fallback."""
    try:
        translated_html, markup_used = await call_html(html_text, budget=budget)
    except LLMTranslationError as exc:
        if (
            getattr(exc, "reason", "") not in HTML_CONTENT_FAILURE_REASONS
            or not allow_plain_fallback
            or budget.is_cancelled
            or budget.deadline_expired()
            or (budget.calls_used > 0 and not budget.try_consume_html_fallback())
        ):
            exc.failure_stage = "html-attempt"
            raise
        translated = await call_plain(
            plain, stage="plain-fallback", budget=budget
        )
        return translated, None, "plain-after-html-failure"
    if markup_used:
        return translated_html, "HTML", "HTML"
    return translated_html, None, "plain-http-degraded"


async def _translate_channel_input(
    translator: SentenceTranslator | None,
    plain: str,
    html_text: str | None,
    *,
    to_chinese: bool,
    before_llm_call,
    allow_plain_fallback: bool = True,
    execution_budget: OperationExecutionBudget | None = None,
    planned_html_segments: list[tuple[str, str, str]] | None = None,
    planned_plain_segments: list[object] | None = None,
    http_backend: HttpCoreBackend | None = None,
) -> tuple[str, str | None, str]:
    """Translate one post; LLMTranslationError carries a ``failure_stage``
    attribute (html-attempt / plain-fallback / plain-no-html /
    html-input-split / plain-input-split) so the caller's log event can say
    which call failed."""
    is_long = len(plain) > LLM_INPUT_CHAR_LIMIT
    if is_long and planned_html_segments is None and planned_plain_segments is None:
        (
            planned_html_segments,
            planned_plain_segments,
            _planned_calls,
        ) = _plan_long_channel_segments(plain, html_text)
    budget_cm = _translation_budget_context(
        is_long=is_long,
        html_text=html_text,
        allow_plain_fallback=allow_plain_fallback,
        execution_budget=execution_budget,
        planned_html_segments=planned_html_segments,
        planned_plain_segments=planned_plain_segments,
    )

    async def _call_plain(
        text: str,
        *,
        stage: str,
        context: TranslationContext | None = None,
        budget: OperationExecutionBudget | None = None,
    ) -> str:
        if http_backend is not None:
            outcome = await http_backend.translate_text(
                text,
                to_chinese=to_chinese,
                context=context,
                before_llm_call=before_llm_call,
                execution_budget=budget,
            )
            if outcome.failed:
                exc = LLMTranslationError(
                    outcome.text or TRANSLATION_UNAVAILABLE_NOTICE,
                    reason=outcome.error_code or "upstream",
                )
                exc.failure_stage = stage
                raise exc
            return outcome.text
        assert translator is not None
        return await _translate_plain_stage(
            translator,
            text,
            stage=stage,
            to_chinese=to_chinese,
            before_llm_call=before_llm_call,
            context=context,
            execution_budget=budget,
        )

    async def _call_html(
        seg_html: str,
        *,
        context: TranslationContext | None = None,
        budget: OperationExecutionBudget | None = None,
    ) -> tuple[str, bool]:
        if http_backend is not None:
            return await http_backend.translate_protected_html(
                seg_html,
                to_chinese=to_chinese,
                context=context,
                before_llm_call=before_llm_call,
                execution_budget=budget,
            )
        assert translator is not None
        translated_seg = await translate_html_async(
            translator,
            seg_html,
            to_chinese=to_chinese,
            before_llm_call=before_llm_call,
            execution_budget=budget,
            context=(
                context
                if context is not None and translator_supports_protected_context(translator)
                else None
            ),
        )
        return translated_seg, True

    with budget_cm as active_budget:
        if not is_long:
            if not html_text:
                translated = await _call_plain(
                    plain, stage="plain-no-html", budget=active_budget
                )
                return translated, None, "plain-no-html"
            return await _short_html_attempt(
                _call_html,
                _call_plain,
                plain=plain,
                html_text=html_text,
                allow_plain_fallback=allow_plain_fallback,
                budget=active_budget,
            )
        if planned_html_segments is not None:
            return await _long_html_stage(
                _call_html,
                _call_plain,
                segments=planned_html_segments,
                allow_plain_fallback=allow_plain_fallback,
                budget=active_budget,
            )
        assert planned_plain_segments is not None
        return await _long_plain_stage(
            _call_plain,
            plain=plain,
            segments=planned_plain_segments,
            budget=active_budget,
        )


async def _long_html_stage(
    call_html,
    call_plain,
    *,
    segments: list[tuple[str, str, str]],
    allow_plain_fallback: bool,
    budget: OperationExecutionBudget,
) -> tuple[str, str | None, str]:
    """Paragraph-aware HTML segmentation with per-segment plain fallback.

    Inter-segment whitespace stays verbatim so blank lines survive the round
    trip; each segment carries the previous segment's tail as context.
    """
    translated_html_chunks: list[str] = []
    any_markup_used = False
    before: ContextBefore | None = None
    for lead_ws, core_html, trail_ws in segments:
        if not core_html:
            translated_html_chunks.append(lead_ws + trail_ws)
            continue
        seg_plain = strip_telegram_html(core_html)
        if not seg_plain.strip():
            translated_html_chunks.append(lead_ws + core_html + trail_ws)
            continue
        seg_context = TranslationContext(before=before)
        try:
            translated_seg, seg_markup = await call_html(
                core_html, context=seg_context, budget=budget
            )
            if seg_markup:
                any_markup_used = True
            else:
                translated_seg = html_escape(
                    _strip_segment_separators(translated_seg), quote=False
                )
        except LLMTranslationError as exc:
            fallback_allowed = (
                getattr(exc, "reason", "") in HTML_CONTENT_FAILURE_REASONS
                and allow_plain_fallback
                and not budget.is_cancelled
                and not budget.deadline_expired()
                and budget.try_consume_html_fallback()
            )
            if not fallback_allowed:
                exc.failure_stage = "html-input-split"
                raise
            plain_seg = await call_plain(
                strip_telegram_wrapper_noise(seg_plain, keep_paragraphs=True)
                or seg_plain,
                stage="plain-fallback",
                context=seg_context,
                budget=budget,
            )
            translated_seg = html_escape(
                _strip_segment_separators(plain_seg), quote=False
            )
        translated_html_chunks.append(lead_ws + translated_seg + trail_ws)
        before = ContextBefore(
            source=_tail_context(seg_plain),
            target=_tail_context(strip_telegram_html(translated_seg)),
        )
    combined_html = normalize_telegram_html("".join(translated_html_chunks))
    if any_markup_used and validate_telegram_html(combined_html):
        return combined_html, "HTML", "html-input-split"
    return (
        strip_telegram_html(combined_html),
        None,
        "plain-after-invalid-html" if any_markup_used else "plain-http-degraded",
    )


async def _long_plain_stage(
    call_plain,
    *,
    plain: str,
    segments: list[object],
    budget: OperationExecutionBudget,
) -> tuple[str, str | None, str]:
    """Plain long post: Core segmentation-v1 with context, whitespace verbatim."""
    pieces: list[str] = []
    before = None
    for seg in segments:
        core = plain[seg.core_start : seg.core_end]
        if not core:
            pieces.append(plain[seg.start : seg.end])
            continue
        translated = await call_plain(
            core,
            stage="plain-input-split",
            context=TranslationContext(before=before),
            budget=budget,
        )
        translated = _strip_segment_separators(translated)
        pieces.append(
            plain[seg.start : seg.core_start]
            + translated
            + plain[seg.core_end : seg.end]
        )
        before = ContextBefore(
            source=_tail_context(core),
            target=_tail_context(translated),
        )
    return "".join(pieces), None, "plain-input-split"


async def _translate_plain_stage(
    translator: SentenceTranslator,
    text: str,
    *,
    stage: str,
    to_chinese: bool,
    before_llm_call,
    context: TranslationContext | None = None,
    execution_budget: OperationExecutionBudget | None = None,
) -> str:
    try:
        kwargs = {
            "to_chinese": to_chinese,
            "before_llm_call": before_llm_call,
            "propagate_errors": True,
        }
        if context is not None:
            kwargs["context"] = context
        if execution_budget is not None:
            kwargs["execution_budget"] = execution_budget
        return await translator.translate_async(text, **kwargs)
    except LLMTranslationError as exc:
        exc.failure_stage = stage
        raise


# Pre-send hook rejection -> (log stage, logged reason) plus the resulting post
# outcome kind. Rejections absent here expire the post with their own reason.
_REJECT_EVENTS: dict[str, tuple[str, str]] = {
    "lease_invalid": ("skipped", "lease_invalid"),
    "expired": ("skipped", "expired"),
    "stale_edit": ("skipped", "stale_edit_before_delivery"),
    "persist_failed": ("delivery", "delivery_persist_failed"),
    "persistence_corrupt": ("delivery", "queue_persistence_corrupt"),
    "unknown_cap_reached": ("skipped", "delivery_unknown_cap"),
}
_REJECT_OUTCOMES: dict[str, tuple[str, str]] = {
    "lease_invalid": ("expired", "lease_invalid"),
    "expired": ("expired", "expired"),
    "stale_edit": ("already_handled", "stale_edit_before_delivery"),
    "persist_failed": ("retryable_failure", "delivery_persist_failed"),
    "persistence_corrupt": ("permanent_skip", "queue_persistence_corrupt"),
    "unknown_cap_reached": ("permanent_skip", "delivery_unknown_cap"),
    "delivery_unknown_blocked": ("uncertain_delivery", "delivery_unknown_blocked"),
    "uncertain_delivery": ("uncertain_delivery", "uncertain_delivery"),
}


class _DeliveryEvent:
    """Bound ``channel_translation`` emitter for one delivery attempt."""

    __slots__ = ("runtime", "message", "chat_id", "is_edit", "text", "mode")

    def __init__(self, runtime, message, chat_id, is_edit, text, mode):
        self.runtime = runtime
        self.message = message
        self.chat_id = chat_id
        self.is_edit = is_edit
        self.text = text
        self.mode = mode

    def __call__(self, stage: str, reason: str) -> None:
        _channel_event(
            self.runtime,
            stage=stage,
            reason=reason,
            message=self.message,
            chat_id=self.chat_id,
            is_edit=self.is_edit,
            text_len=safe_text_len(self.text),
            mode=self.mode,
        )


def _outcome_for_pre_send_reject(
    operation: ChannelOperation | None,
    reject_reason: str,
    record: _DeliveryEvent,
) -> ChannelPostOutcome:
    """Map a pre-send hook rejection to the logged event and post outcome."""
    if reject_reason == "gated":
        return ChannelPostOutcome("expired", "gated")
    if reject_reason == "aborted":
        cancel_reason = (
            getattr(operation.budget, "cancel_reason", None)
            if operation is not None
            else None
        ) or "aborted"
        record("skipped", cancel_reason)
        if cancel_reason == "superseded_by_edit":
            return ChannelPostOutcome("already_handled", "superseded_by_edit")
        return ChannelPostOutcome("permanent_skip", cancel_reason)
    event = _REJECT_EVENTS.get(reject_reason)
    if event is not None:
        record(*event)
        kind, reason = _REJECT_OUTCOMES[reject_reason]
        return ChannelPostOutcome(kind, reason)
    if reject_reason in {"delivery_unknown_blocked", "uncertain_delivery"}:
        record("delivery", reject_reason)
        return ChannelPostOutcome("uncertain_delivery", reject_reason)
    return ChannelPostOutcome("expired", reject_reason or "gated")


def _default_delivery_session(
    context: ContextTypes.DEFAULT_TYPE,
    *,
    reply_index: ChannelReplyIndex,
    message,
    chat_id: int | None,
    chat_type: str,
    is_edit: bool,
    edit_work_token: int | None = None,
) -> _DeliverySession:
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    runtime = _channel_runtime(context, config)
    queue = context.application.bot_data.get(CHANNEL_QUEUE_KEY)
    if not isinstance(queue, ChannelTaskQueue):
        queue = None
    op_registry = _channel_operations(context)
    return _DeliverySession(
        context=context,
        config=config,
        runtime=runtime,
        queue=queue,
        reply_index=reply_index,
        op_registry=op_registry,
        operation=None,
        message=message,
        chat_id=chat_id,
        chat_type=chat_type,
        is_edit=is_edit,
        update_id=None,
        length_limit=config.channel_text_limit,
        edit_work_token=edit_work_token,
        lease_id=getattr(context, "_queue_lease_id", None),
        from_queue=bool(getattr(context, "_from_channel_queue", False)),
    )


def _resolve_session(
    context: ContextTypes.DEFAULT_TYPE,
    session: _DeliverySession | None,
    *,
    reply_index: ChannelReplyIndex,
    message,
    chat_id: int | None,
    chat_type: str,
    is_edit: bool,
    edit_work_token: int | None = None,
) -> _DeliverySession:
    """Reuse the caller's delivery session, or build the default one for this call."""
    if session is not None:
        return session
    return _default_delivery_session(
        context,
        reply_index=reply_index,
        message=message,
        chat_id=chat_id,
        chat_type=chat_type,
        is_edit=is_edit,
        edit_work_token=edit_work_token,
    )


async def _emit(
    context: ContextTypes.DEFAULT_TYPE,
    **kwargs,
) -> ChannelPostOutcome:
    """Deliver one translation, converting Bot API failures into post outcomes."""
    message = kwargs["message"]
    chat_id = kwargs.get("chat_id")
    is_edit = bool(kwargs.get("is_edit"))
    text = kwargs["text"]
    mode = kwargs["mode"]
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    runtime = _channel_runtime(context, config)
    delivery_session = _resolve_session(
        context,
        kwargs.get("delivery_session"),
        reply_index=kwargs["reply_index"],
        message=message,
        chat_id=chat_id,
        chat_type=kwargs.get("chat_type", "supergroup"),
        is_edit=is_edit,
        edit_work_token=kwargs.get("edit_work_token"),
    )
    kwargs["delivery_session"] = delivery_session
    if not _passes_final_delivery_gate(
        context,
        message=message,
        chat_id=chat_id,
        is_edit=is_edit,
        text=text,
        mode=mode,
    ):
        return ChannelPostOutcome("expired", "gated")

    event = _DeliveryEvent(runtime, message, chat_id, is_edit, text, mode)

    def record(reason: str) -> None:
        event("delivery", reason)

    def pre_send_reject(reject_reason: str) -> ChannelPostOutcome:
        return _outcome_for_pre_send_reject(
            delivery_session.operation, reject_reason, event
        )

    try:
        outcome = await _emit_unchecked(context, **kwargs)
    except asyncio.CancelledError:
        if delivery_session.delivering_persisted and not delivery_session.any_chunk_uncertain:
            delivery_session.mark_uncertain("cancelled_during_delivery")
        raise
    except BadRequest as exc:
        err_name = safe_error_type(exc)
        record(err_name)
        if kwargs.get("parse_mode") == "HTML":
            raise
        if delivery_session.any_chunk_uncertain:
            return ChannelPostOutcome("uncertain_delivery", err_name)
        return ChannelPostOutcome("permanent_skip", err_name)
    except RetryAfter as exc:
        err_name = safe_error_type(exc)
        if delivery_session.any_chunk_uncertain:
            delivery_session.mark_uncertain("partial_uncertain_then_rate_limit")
            record("partial_uncertain_then_rate_limit")
            return ChannelPostOutcome(
                "uncertain_delivery", "partial_uncertain_then_rate_limit"
            )
        if delivery_session.last_reject_reason:
            return pre_send_reject(delivery_session.last_reject_reason)
        record(err_name)
        # 429 guarantees the current request was NOT executed; safe to retry
        # only when no earlier chunk has an unknown delivery outcome.
        return ChannelPostOutcome("retryable_failure", err_name)
    except (TimedOut, TelegramError) as exc:
        err_name = safe_error_type(exc)
        delivery_session.mark_uncertain(err_name)
        record(err_name)
        # TimedOut / NetworkError / unknown TelegramError may have succeeded
        # server-side; never report as completed and never blind-resend.
        return ChannelPostOutcome("uncertain_delivery", err_name)
    if outcome in _PRE_SEND_REJECT_REASONS:
        return pre_send_reject(outcome)
    record(outcome)
    if delivery_session.any_chunk_uncertain:
        return ChannelPostOutcome("uncertain_delivery", outcome)
    if outcome == "edit_target_unavailable":
        return ChannelPostOutcome("permanent_skip", outcome)
    return ChannelPostOutcome("delivered", outcome)


async def _emit_unchecked(
    context: ContextTypes.DEFAULT_TYPE,
    *,
    reply_index: ChannelReplyIndex,
    message,
    chat_id: int | None,
    chat_type: str,
    is_edit: bool,
    existing_reply_id: int | None,
    edit_work_token: int | None,
    text: str,
    parse_mode: str | None,
    mode: str,
    delivery_session: _DeliverySession | None = None,
) -> str:
    """Send the reply chunks for a new post, or apply an edit to tracked ones.

    Every Bot API call passes through the unified ``prepare_send`` hook.
    """
    delivery_session = _resolve_session(
        context,
        delivery_session,
        reply_index=reply_index,
        message=message,
        chat_id=chat_id,
        chat_type=chat_type,
        is_edit=is_edit,
        edit_work_token=edit_work_token,
    )
    chunks, chunk_parse_mode, chunk_mode = _channel_delivery_chunks(
        text, parse_mode, mode
    )
    if is_edit:
        return await _emit_edit(
            context,
            reply_index=reply_index,
            message=message,
            chat_type=chat_type,
            existing_reply_id=existing_reply_id,
            edit_work_token=edit_work_token,
            chunks=chunks,
            chat_id=chat_id,
            parse_mode=chunk_parse_mode,
            mode=chunk_mode,
            delivery_session=delivery_session,
        )

    reply_message_ids = []
    for index, chunk in enumerate(chunks):
        (
            reject_reason,
            reply_message_id,
            send_mode,
        ) = await _send_chunk(
            delivery_session,
            message,
            chunk,
            parse_mode=chunk_parse_mode,
            mode=chunk_mode,
            expected_chunks=len(chunks),
            allow_html_fallback=index > 0,
        )
        if reject_reason:
            return reject_reason
        if reply_message_id is not None:
            reply_message_ids.append(reply_message_id)
            if chat_id is not None:
                reply_index.remember_many(
                    chat_id,
                    message.message_id,
                    tuple(reply_message_ids),
                    complete=(index == len(chunks) - 1),
                    expected_chunks=len(chunks),
                )
        _log_emit(
            chat_type,
            message,
            reply_message_id,
            send_mode,
            edited=False,
            text=chunk,
        )
    if chat_id is not None and reply_message_ids:
        reply_index.mark_complete(chat_id, message.message_id)
    return "success"


async def _emit_edit(
    context: ContextTypes.DEFAULT_TYPE,
    *,
    reply_index: ChannelReplyIndex,
    message,
    chat_type: str,
    existing_reply_id: int | None,
    edit_work_token: int | None,
    chunks: list[str],
    chat_id: int | None,
    parse_mode: str | None,
    mode: str,
    delivery_session: _DeliverySession,
) -> str:
    """Update a tracked reply in place, holding the per-post delivery lock.

    The lock covers the whole chunk sequence so a newer queued edit reloads a
    complete chunk list instead of seeing half-sent replies.
    """
    async def apply_edit() -> str:
        # Read the tracked chunk list inside the lock: a newer queued edit must
        # reload what this one actually delivered, not a pre-lock snapshot.
        existing_reply_ids = (
            reply_index.get_many(chat_id, message.message_id)
            if chat_id is not None
            else ()
        )
        if not existing_reply_ids and existing_reply_id is not None:
            existing_reply_ids = (existing_reply_id,)
        return await _edit_reply_chunks(
            context,
            reply_index=reply_index,
            message=message,
            chat_type=chat_type,
            existing_reply_ids=existing_reply_ids,
            chunks=chunks,
            chat_id=chat_id,
            parse_mode=parse_mode,
            mode=mode,
            delivery_session=delivery_session,
        )

    if chat_id is None or edit_work_token is None:
        return await apply_edit()
    async with reply_index.edit_delivery_lock(chat_id, message.message_id):
        if not reply_index.is_latest_edit(
            chat_id, message.message_id, edit_work_token
        ):
            LOGGER.info(
                "channel edit skipped: stale translation "
                "incoming_message=%s reply_message=%s",
                redact_id(message.message_id),
                redact_id(existing_reply_id),
            )
            return "stale_edit"
        return await apply_edit()


async def _send_chunk(
    session: _DeliverySession,
    message,
    chunk: str,
    *,
    parse_mode: str | None,
    mode: str,
    expected_chunks: int,
    allow_html_fallback: bool,
) -> tuple[str, int | None, str]:
    """Send one reply chunk, degrading a later HTML chunk to plain on rejection.

    Returns ``(reject_reason, reply_message_id, mode_used)``.
    """
    attempt_mode = mode
    try:
        reject_reason, sent = await _send_guarded(
            session,
            action="send",
            text=chunk,
            mode=attempt_mode,
            send_callable=lambda: message.reply_text(
                chunk,
                parse_mode=parse_mode,
                reply_to_message_id=message.message_id,
            ),
            expected_chunks=expected_chunks,
        )
    except BadRequest:
        if parse_mode != "HTML" or not allow_html_fallback:
            raise
        # Earlier chunks were already delivered, so this one is degraded to
        # plain through the same unified pre-send hook instead of failing.
        plain = strip_telegram_html(chunk)
        attempt_mode = "plain-after-badrequest"
        reject_reason, sent = await _send_guarded(
            session,
            action="send",
            text=plain,
            mode=attempt_mode,
            send_callable=lambda: message.reply_text(
                plain,
                parse_mode=None,
                reply_to_message_id=message.message_id,
            ),
            expected_chunks=expected_chunks,
        )
    return reject_reason, getattr(sent, "message_id", None), attempt_mode


def _channel_delivery_chunks(
    text: str, parse_mode: str | None, mode: str
) -> tuple[list[str], str | None, str]:
    if parse_mode == "HTML":
        text = normalize_telegram_html(text)
        visible_text = strip_telegram_html(text)
        if telegram_text_units(visible_text) > TELEGRAM_TEXT_MESSAGE_LIMIT:
            if telegram_html_has_tags(text):
                html_chunks = split_telegram_html(
                    text,
                    limit=TELEGRAM_TEXT_MESSAGE_LIMIT,
                    unit_counter=telegram_text_units,
                    max_raw_units=TELEGRAM_TEXT_MESSAGE_LIMIT,
                )
                if html_chunks:
                    return (
                        html_chunks,
                        "HTML",
                        f"{mode}-{LONG_HTML_OUTPUT_MODE_SUFFIX}",
                    )
            return (
                split_telegram_text(visible_text),
                None,
                f"{mode}-{LONG_OUTPUT_MODE_SUFFIX}",
            )
        return [text], parse_mode, mode
    chunks = split_telegram_text(text)
    if len(chunks) > 1:
        return chunks, parse_mode, f"{mode}-{LONG_OUTPUT_MODE_SUFFIX}"
    return chunks, parse_mode, mode


async def _edit_reply_chunks(
    context: ContextTypes.DEFAULT_TYPE,
    *,
    reply_index: ChannelReplyIndex,
    message,
    chat_type: str,
    existing_reply_ids: tuple[int, ...],
    chunks: list[str],
    chat_id: int | None,
    parse_mode: str | None,
    mode: str,
    delivery_session: _DeliverySession | None = None,
) -> str:
    if chat_id is None or not existing_reply_ids:
        return "edit_target_unavailable"
    delivery_session = _resolve_session(
        context,
        delivery_session,
        reply_index=reply_index,
        message=message,
        chat_id=chat_id,
        chat_type=chat_type,
        is_edit=True,
    )
    remembered_reply_ids: list[int] = []
    # Ids kept tracked only because their delete failed. Collected apart from
    # freshly updated/sent chunk ids and appended at the very end: splicing
    # them in at the position where the delete failed would map the next
    # edit's chunk onto the stale, still-uneditable reply and treat the real
    # replacement as an extra chunk to delete.
    stale_extra_ids: list[int] = []
    remaining_reply_ids = list(existing_reply_ids)
    for chunk_index, chunk in enumerate(chunks):
        while remaining_reply_ids:
            reject_reason = _gate_chunk_pre_send(
                delivery_session, chunk, mode, len(chunks)
            )
            if reject_reason:
                return reject_reason
            reply_message_id = remaining_reply_ids.pop(0)
            edit_result = await _edit_existing_reply(
                context,
                message=message,
                chat_type=chat_type,
                existing_reply_id=reply_message_id,
                text=chunk,
                chat_id=chat_id,
                parse_mode=parse_mode,
                mode=mode,
                expected_chunks=len(chunks),
                delivery_session=delivery_session,
            )
            if edit_result == "applied":
                remembered_reply_ids.append(reply_message_id)
                break
            if edit_result == "uneditable" and remembered_reply_ids:
                # A later-chunk reply that rejects edits would otherwise be
                # dropped from the rebuilt index while staying visible - the
                # orphan this path exists to prevent. Delete it whatever the
                # chunk position; keep it tracked only if the delete fails.
                stale_extra_ids.extend(
                    await _delete_reply_chunks(
                        context,
                        message=message,
                        chat_id=chat_id,
                        reply_message_ids=(reply_message_id,),
                        delivery_session=delivery_session,
                    )
                )
                continue
            if remembered_reply_ids:
                # A "gone" later chunk leaves no stale text behind; try the next
                # tracked reply for this chunk instead of aborting the edit.
                continue
            await _prune_untracked_target(
                context,
                reply_index=reply_index,
                message=message,
                chat_id=chat_id,
                reply_message_id=reply_message_id,
                remaining_reply_ids=remaining_reply_ids,
                edit_result=edit_result,
                delivery_session=delivery_session,
            )
            return "edit_target_unavailable"
        else:
            reject_reason, reply_message_id, _mode = await _send_chunk(
                delivery_session,
                message,
                chunk,
                parse_mode=parse_mode,
                mode=mode,
                expected_chunks=len(chunks),
                allow_html_fallback=False,
            )
            if reject_reason:
                return reject_reason
            if reply_message_id is not None:
                remembered_reply_ids.append(reply_message_id)
                reply_index.remember_many(
                    chat_id,
                    message.message_id,
                    tuple(remembered_reply_ids),
                    complete=(chunk_index == len(chunks) - 1),
                    expected_chunks=len(chunks),
                )
            _log_emit(
                chat_type,
                message,
                reply_message_id,
                mode,
                edited=False,
                text=chunk,
            )
    if remaining_reply_ids:
        stale_extra_ids.extend(
            await _delete_reply_chunks(
                context,
                message=message,
                chat_id=chat_id,
                reply_message_ids=tuple(remaining_reply_ids),
                delivery_session=delivery_session,
            )
        )
    if remembered_reply_ids or stale_extra_ids:
        reply_index.remember_many(
            chat_id,
            message.message_id,
            tuple(remembered_reply_ids) + tuple(stale_extra_ids),
            complete=True,
            expected_chunks=len(chunks),
        )
    else:
        reply_index.forget(chat_id, message.message_id)
    if stale_extra_ids:
        return "stale_chunks_retained"
    return "success"


def _gate_chunk_pre_send(
    session: _DeliverySession, text: str, mode: str, expected_chunks: int
) -> str:
    """The pre-send rejection reason, or ``""`` when this chunk may go out."""
    ok, reject_reason = session.prepare_send(
        action="edit",
        text=text,
        mode=mode,
        expected_chunks=expected_chunks,
    )
    return "" if ok else reject_reason


async def _prune_untracked_target(
    context: ContextTypes.DEFAULT_TYPE,
    *,
    reply_index: ChannelReplyIndex,
    message,
    chat_id: int,
    reply_message_id: int,
    remaining_reply_ids: list[int],
    edit_result: str,
    delivery_session: _DeliverySession,
) -> None:
    """Drop a stale reply that can no longer be edited, or keep it tracked.

    "gone" needs no delete of the failed id (it no longer exists);
    "uneditable" must include it, or the post keeps a stale translation that is
    no longer tracked.
    """
    prune_ids = (
        tuple(remaining_reply_ids)
        if edit_result == "gone"
        else (reply_message_id, *remaining_reply_ids)
    )
    failed_delete_ids = await _delete_reply_chunks(
        context,
        message=message,
        chat_id=chat_id,
        reply_message_ids=prune_ids,
        delivery_session=delivery_session,
    )
    if failed_delete_ids:
        reply_index.remember_many(chat_id, message.message_id, failed_delete_ids)
    else:
        reply_index.forget(chat_id, message.message_id)


async def _delete_reply_chunks(
    context: ContextTypes.DEFAULT_TYPE,
    *,
    message,
    chat_id: int,
    reply_message_ids: tuple[int, ...],
    delivery_session: _DeliverySession | None = None,
) -> tuple[int, ...]:
    owned_session = delivery_session is None
    delivery_session = _resolve_session(
        context,
        delivery_session,
        reply_index=context.application.bot_data[CHANNEL_REPLY_INDEX_KEY],
        message=message,
        chat_id=chat_id,
        chat_type="supergroup",
        is_edit=True,
    )
    failed_reply_message_ids = []
    try:
        for index, reply_message_id in enumerate(reply_message_ids):
            try:
                reject_reason, _sent = await _send_guarded(
                    delivery_session,
                    action="delete",
                    text="",
                    mode="edit-delete",
                    send_callable=lambda reply_message_id=reply_message_id: (
                        context.bot.delete_message(
                            chat_id=chat_id,
                            message_id=reply_message_id,
                        )
                    ),
                    empty_text=True,
                )
            except BadRequest as exc:
                if _delete_error_means_already_gone(exc):
                    _log_delete(message, reply_message_id, "already gone", info=True)
                    continue
                failed_reply_message_ids.append(reply_message_id)
                _log_delete(message, reply_message_id, "skipped", info=True)
            except RetryAfter:
                failed_reply_message_ids.append(reply_message_id)
                _log_delete(message, reply_message_id, "rate-limited", info=True)
            except (TimedOut, TelegramError) as exc:
                failed_reply_message_ids.append(reply_message_id)
                # Timeout / network / unknown TelegramError means the delete
                # outcome is unknown; record DELIVERY_UNKNOWN instead of
                # clearing DELIVERING as delivered.
                delivery_session.mark_uncertain(safe_error_type(exc))
                _log_delete(
                    message,
                    reply_message_id,
                    "uncertain",
                    info=False,
                    error_type=safe_error_type(exc),
                )
            else:
                if reject_reason:
                    failed_reply_message_ids.extend(reply_message_ids[index:])
                    break
    finally:
        if owned_session:
            delivery_session.finish_clean()
    return tuple(failed_reply_message_ids)


def _log_delete(message, reply_message_id, outcome: str, *, info: bool, error_type=None) -> None:
    """Log one extra-chunk delete attempt without leaking ids or text."""
    fields = (redact_id(message.message_id), redact_id(reply_message_id))
    if error_type is not None:
        LOGGER.warning(
            "channel edit extra chunk delete %s "
            "incoming_message=%s reply_message=%s error_type=%s",
            outcome,
            *fields,
            error_type,
        )
        return
    LOGGER.info(
        "channel edit extra chunk delete %s "
        "incoming_message=%s reply_message=%s",
        outcome,
        *fields,
    )


def _delete_error_means_already_gone(exc: BadRequest) -> bool:
    text = str(exc).lower()
    return "not found" in text or "message to delete not found" in text


async def _edit_existing_reply(
    context: ContextTypes.DEFAULT_TYPE,
    *,
    message,
    chat_type: str,
    existing_reply_id: int | None,
    text: str,
    chat_id: int | None,
    parse_mode: str | None,
    mode: str,
    expected_chunks: int | None = None,
    delivery_session: _DeliverySession | None = None,
) -> Literal["applied", "gone", "uneditable"]:
    """Edit one tracked reply in place.

    The caller needs the failure shape: "gone" the message no longer exists,
    "uneditable" it still exists but must be deleted or it becomes an orphan.
    """
    if delivery_session is not None:
        retry_gate = lambda: delivery_session.prepare_send(  # noqa: E731
            action="edit",
            text=text,
            mode=mode,
            expected_chunks=expected_chunks,
        )[0]
    else:
        retry_gate = lambda: _passes_final_delivery_gate(  # noqa: E731
            context,
            message=message,
            chat_id=chat_id,
            is_edit=True,
            text=text,
            mode=mode,
        )

    def log(outcome: str) -> None:
        LOGGER.info(
            "channel edit %s incoming_message=%s reply_message=%s",
            outcome,
            redact_id(message.message_id),
            redact_id(existing_reply_id),
        )

    try:
        # The flood sleep here runs inside edit_delivery_lock; a newer edit
        # queues behind it and re-checks is_latest_edit after acquiring, so
        # the unified hook re-validates freshness, auth, lease & version.
        await send_with_flood_retry(
            lambda: context.bot.edit_message_text(
                text=text,
                chat_id=chat_id,
                message_id=existing_reply_id,
                parse_mode=parse_mode,
            ),
            retry_gate=retry_gate,
        )
    except BadRequest as exc:
        lowered = str(exc).lower()
        if "not modified" in lowered:
            LOGGER.info(
                "channel edit no-op (unchanged translation) "
                "incoming_message=%s reply_message=%s",
                redact_id(message.message_id),
                redact_id(existing_reply_id),
            )
            return "applied"
        if parse_mode is not None:
            # HTML edit rejected -> let the caller retry as plain.
            raise
        if "not found" in lowered:
            log("skipped: reply already gone")
            return "gone"
        log("skipped: reply not updatable")
        return "uneditable"
    _log_emit(chat_type, message, existing_reply_id, mode, edited=True, text=text)
    return "applied"


def _log_emit(
    chat_type: str,
    message,
    reply_message_id,
    mode: str,
    *,
    edited: bool,
    text: str,
) -> None:
    LOGGER.info(
        "bot_reply chat_type=%s incoming_message=%s reply_message=%s "
        "reply_to_message=%s mode=%s edited=%s text_len=%s",
        chat_type,
        redact_id(message.message_id),
        redact_id(reply_message_id),
        redact_id(message.message_id),
        mode,
        edited,
        safe_text_len(text),
    )


def _replay_update(
    *, message, chat_id: int, chat_type: str, update_id
) -> SimpleNamespace:
    """Build the minimal Update envelope used when replaying a stored post."""
    return SimpleNamespace(
        update_id=update_id,
        effective_message=message,
        effective_chat=SimpleNamespace(id=chat_id, type=chat_type),
        effective_user=None,
    )


class _QueuedChannelMessage:
    """Minimal message proxy for replaying a queued channel task via Bot API."""

    def __init__(self, bot, task: ChannelTask) -> None:
        self._bot = bot
        self._chat_id = task.chat_id
        self.message_id = task.message_id
        self.text = task.plain
        self.caption = None
        self.text_html = task.html
        self.caption_html = None
        self.date = (
            datetime.fromtimestamp(task.message_date_ts, tz=timezone.utc)
            if task.message_date_ts is not None
            else None
        )
        self.edit_date = (
            datetime.now(timezone.utc) if task.is_edit else None
        )

    async def reply_text(self, text: str, **kwargs):
        return await self._bot.send_message(
            chat_id=self._chat_id,
            text=text,
            **kwargs,
        )


async def resend_unknown_channel_post(
    context: ContextTypes.DEFAULT_TYPE,
    *,
    chat_id: int,
    chat_type: str,
    target_message,
) -> ChannelPostOutcome:
    """Admin-explicit resend for a post currently tracked as DELIVERY_UNKNOWN."""
    update = _replay_update(
        message=target_message, chat_id=chat_id, chat_type=chat_type, update_id=None
    )
    resend_ctx = SimpleNamespace(
        args=[],
        bot=context.bot,
        application=context.application,
        _explicit_unknown_resend=True,
    )
    return await _handle_channel_post(update, resend_ctx)


async def execute_queued_channel_task(
    application, task: ChannelTask
) -> TaskExecutionOutcome:
    """Replay one queued channel translation task using explicit per-post outcome."""
    config: BotConfig = application.bot_data[CONFIG_KEY]
    settings: ChatSettings = application.bot_data[CHAT_SETTINGS_KEY]
    queue = application.bot_data.get(CHANNEL_QUEUE_KEY)
    clock = getattr(queue, "_clock", time.time)
    if clock() >= task.expires_at:
        return TaskExecutionOutcome("expired", "queue_ttl_expired")
    if not settings.is_allowed(task.chat_id):
        return TaskExecutionOutcome("expired", "not_authorized")
    message = _QueuedChannelMessage(application.bot, task)
    if not _message_is_fresh(message, config.channel_max_age_seconds):
        return TaskExecutionOutcome("expired", "stale")
    update = _replay_update(
        message=message,
        chat_id=task.chat_id,
        chat_type=task.chat_type,
        update_id=task.update_id,
    )
    context = SimpleNamespace(
        args=[],
        bot=application.bot,
        application=application,
        _from_channel_queue=True,
        _queue_lease_id=task.lease_id,
        _queue_expires_at=task.expires_at,
        _queue_clock=clock,
    )
    outcome = await _handle_channel_post(update, context)
    if outcome.kind == "uncertain_delivery":
        # Never swallow TimedOut/unknown delivery as completed and never blind-resend.
        return TaskExecutionOutcome(
            "delivery_unknown", outcome.reason or "delivery_uncertain"
        )
    if outcome.kind == "permanent_skip":
        return TaskExecutionOutcome("failed", outcome.reason or "permanent_skip")
    return TaskExecutionOutcome(
        _TASK_STATE_BY_OUTCOME[outcome.kind], outcome.reason
    )
