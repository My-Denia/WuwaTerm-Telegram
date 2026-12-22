"""Telegram bot handlers."""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import re
import tempfile
import time
import traceback
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from urllib.parse import urlparse

from telegram import BotCommand, ChatMember, Message, MessageEntity, Update
from telegram.error import BadRequest, InvalidToken, NetworkError, TelegramError
from telegram.ext import (
    Application,
    ApplicationBuilder,
    ChatMemberHandler,
    CommandHandler,
    ContextTypes,
    ExtBot,
    MessageHandler,
    Updater,
    filters,
)

from wuwaterm.application import (
    DEFAULT_LLM_MAX_CONCURRENCY,
    DEFAULT_LLM_TIMEOUT_SECONDS,
    EMPTY_INPUT_MESSAGE,
    KIND_LLM,
    LLM_INPUT_CHAR_LIMIT,
    LLMTranslationError,
    MarkupTranslation,
    SentenceTranslator,
    SlidingWindowRateLimiter as PerChatRateLimiter,
    TermService,
    TranslationJob,
    TranslationOutcome,
    build_term_service,
    build_translator,
    error_code_for_llm_reason,
    input_too_long_message,
    llm_configured,
    translate_request_async,
)
from wuwaterm.logging_utils import redact_id, safe_error_type, safe_text_len
from wuwaterm.normalize import normalize_prose_text
from wuwaterm.segmentation import SEGMENT_LIMIT, segment_text

from .channel import (
    channel_post_handler,
    execute_queued_channel_task,
    resend_unknown_channel_post,
    send_with_flood_retry,
)
from .channel_operations import (
    CHANNEL_OPERATIONS_KEY,
    ChannelOperationRegistry,
)
from .channel_queue import (
    ChannelTaskQueue,
    ChannelTaskState,
    DEFAULT_DELIVERY_UNKNOWN_MAX_SIZE,
    DEFAULT_QUEUE_MAX_ATTEMPTS,
    DEFAULT_QUEUE_MAX_SIZE,
    DEFAULT_QUEUE_TTL_SECONDS,
    DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS,
)
from .channel_reply_index import ChannelReplyIndex
from .channel_reply_schema import ChannelReplyPayloadError, parse_channel_reply_payload
from .channel_runtime import ChannelRuntime
from .core_backend import (
    CoreBackend,
    CoreBackendError,
    CoreKnowledgeResult,
    CoreMeta,
    CoreModeSetting,
    DEFAULT_CORE_HTTP_TIMEOUT_SECONDS,
    DEFAULT_CORE_MODE,
    HttpCoreBackend,
    HttpReviewBackend,
    HTTP_KNOWLEDGE_QUERY_MAX_CHARS,
    HTTP_TERM_QUERY_MAX_CHARS,
    LocalCoreBackend,
    ResolvedCoreMode,
    redact_core_endpoint,
    resolve_core_mode,
)
from .core_compat import (
    source_to_chinese,
    strip_telegram_wrapper_noise,
    verify_core_compatibility,
    verify_dictionary,
)
from . import poll_health
from . import review_bot
from .runtime_keys import (
    ADMIN_CACHE_KEY,
    CHANNEL_QUEUE_KEY,
    CHANNEL_REPLY_INDEX_KEY,
    CHANNEL_RUNTIME_KEY,
    CHAT_SETTINGS_KEY,
    CONFIG_KEY,
    CORE_BACKEND_KEY,
    RATE_LIMITER_KEY,
    REJECT_LIMITER_KEY,
    SERVICE_KEY,
    TRANSLATOR_KEY,
)
from .settings import ChatSettings, ChatSettingsDurabilityError, ChatSettingsError
from .state_paths import state_paths
from .telegram_html import (
    HTML_CONTENT_FAILURE_REASONS,
    normalize_telegram_html,
    strip_telegram_html,
    translate_html_async,
    validate_telegram_html,
)
from .telegram_text import (
    TELEGRAM_TEXT_MESSAGE_LIMIT,
    split_telegram_text,
    telegram_text_units,
)
from .term_lookup import (
    KB_LOOKUP_UNAVAILABLE_NOTICE,
    KB_TOO_LONG_NOTICE,
    KB_USAGE_NOTICE,
    detect_source_lang,
    format_inspect_reply,
    format_kb_reply,
)
from .translation_input import (
    TranslationInput,
    command_body,
    parse_translation_body,
)
LOGGER = logging.getLogger(__name__)

# User-facing operational notices are bilingual: Chinese line first, then an
# English line (single "\n"), so non-Chinese readers in the group can read them.
# Each notice is a single source-of-truth constant. Owner-set env overrides
# (WUWATERM_GROUP_TR_REJECT_TEXT / WUWATERM_PRIVATE_TR_REJECT_TEXT) still win
# verbatim and are deliberately NOT auto-bilingual.
THROTTLE_NOTICE = (
    "本群消息过于频繁，请一分钟后再试。\n"
    "Rate limit reached for this chat. Try again in a minute."
)
DEFAULT_GROUP_TR_REJECT_TEXT = "仅群管理员可用 /tr\nOnly group admins can use /tr"
DEFAULT_PRIVATE_TR_REJECT_TEXT = (
    "此 bot 仅限群内由管理员使用\n"
    "This bot can only be used by admins inside a group."
)
# Usage hints (bilingual; also point out the reply-to-translate shortcut).
TERM_USAGE_NOTICE = (
    "用法：/tr [--to en|zh] <中文或英文>（默认自动判向；回复消息后可只发 /tr [--to en|zh]）\n"
    "Usage: /tr [--to en|zh] <Chinese or English> (auto by default; reply to a message with /tr [--to en|zh])"
)
SENTENCE_USAGE_NOTICE = (
    "用法：/sentence [--to en|zh] <中文或英文句子>（默认自动判向；回复消息后可只发 /sentence [--to en|zh]）\n"
    "Usage: /sentence [--to en|zh] <Chinese or English sentence> (auto by default; reply with /sentence [--to en|zh])"
)
DIRECTION_USAGE_NOTICE = (
    "翻译方向参数只支持一次 en 或 zh；用法：--to en / --to zh。\n"
    "Translation direction can be set once to en or zh; usage: --to en / --to zh."
)
# /public toggles whether non-admin members of a group can use the translate
# commands. Default is admin-only. The /public command itself is always
# admin-only (never bypassed by public mode), so a public group cannot have
# its switch flipped by a non-admin.
PUBLIC_USAGE_NOTICE = (
    "用法：/public on | off | status（仅群管理员）\n"
    "Usage: /public on | off | status (group admins only)"
)
PUBLIC_ENABLED_NOTICE = (
    "已对所有群成员开放翻译命令（/tr 等）\n"
    "Translate commands (/tr etc.) are now open to all members in this chat."
)
PUBLIC_DISABLED_NOTICE = (
    "翻译命令已恢复为仅群管理员可用\n"
    "Translate commands restricted to group admins again."
)
PUBLIC_STATUS_ON = (
    "当前状态：公开（所有群成员可用 /tr 等）\n"
    "Current state: public (all members may use /tr etc.)."
)
PUBLIC_STATUS_OFF = (
    "当前状态：仅群管理员可用\n"
    "Current state: admins-only."
)
PUBLIC_ONLY_GROUPS_NOTICE = (
    "/public 仅在群里有效\n"
    "/public only works in groups."
)
PUBLIC_REJECT_NOTICE = (
    "仅群管理员可用 /public\n"
    "Only group admins can use /public"
)
SETTINGS_SAVE_FAILED_NOTICE = (
    "设置保存失败，请稍后再试（状态未更改）。\n"
    "Could not save the setting, please try again later (state unchanged)."
)
SETTINGS_DENY_NOT_PERSISTED_NOTICE = (
    "设置已在当前进程中关闭，但未能持久化；重启后可能恢复，请稍后重试。\n"
    "The setting is disabled in this process but was not persisted; it may return after restart, so retry."
)
SETTINGS_DURABILITY_UNCERTAIN_NOTICE = (
    "设置已应用，但无法确认存储持久性；请检查当前状态并重试确认。\n"
    "The setting was applied, but storage durability is uncertain; check the current state and retry."
)
# Group authorization gate: shown once before the bot leaves a chat it was
# added to that is not authorized.
UNAUTHORIZED_GROUP_NOTICE = (
    "本 bot 未获授权在此群使用，需由 bot 主人授权；现在自动退出本群。\n"
    "This bot is not authorized for this chat. It needs the owner's "
    "authorization to stay, so it is leaving now."
)
GRANT_USAGE = (
    "用法 / Usage\n"
    "/grant           授权本群 / this chat\n"
    "/grant <chat_id> 按 id / by id\n"
    "/grant list      查看名单 / list"
)
REVOKE_USAGE = (
    "用法（仅 bot 主人）：群内发 /revoke 撤销本群授权；私聊发 /revoke <chat_id> 按 id 撤销。\n"
    "Usage (owner only): /revoke in a group to remove it; /revoke <chat_id> in "
    "private to remove by id."
)
# /help and /start answer with this list. It stays a literal string on purpose:
# the reply writes no state, makes no model call and reads no chat data, so a
# caller who is refused by the data-plane commands still learns what the bot
# does and who is allowed to do it. tests/test_bot.py checks that every
# registered command appears here, so the list cannot drift silently.
HELP_TEXT = (
    "wuwaterm 使用说明 / Help（/help、/start）\n"
    "\n"
    "翻译 / Translate\n"
    "/tr [--to en|zh] <文本> — 词典优先翻译 / dictionary-first translation\n"
    "/term — 同 /tr / same as /tr\n"
    "/sentence [--to en|zh] <句子> — 整句输入，处理与 /tr 相同 / whole-sentence input, "
    "same pipeline as /tr\n"
    "/sent — 同 /sentence / same as /sentence\n"
    "回复一条消息时只发 /tr 或 /sentence，即翻译那条消息。"
    "Reply to a message with just /tr or /sentence to translate it.\n"
    "私聊翻译仅 bot 主人可用 / translation in private chat is owner only\n"
    "\n"
    "术语与知识 / Terms & knowledge\n"
    "/kb <词条或名称> — 查官方术语（中英日韩）与相关知识，不调用模型 / look up an "
    "official term (zh/en/ja/ko) and related knowledge, no model call\n"
    "审校 / Review\n"
    "/review（/check）— 审校一段译文和它的原文 / review a translation against its source\n"
    "1) 回复原文消息，在命令后写译文 / reply to the source, write the translation "
    "after the command\n"
    "2) 一条消息里依次写原文、单独一行 ---、译文 / source, a line with only ---, "
    "then the translation\n"
    "3) 回复 30 分钟内的 /tr 译文 / reply to a /tr result from the last 30 minutes\n"
    "结果下的按钮可逐条处理、采纳建议并生成修订译文；/review last 回到上一条结果。"
    "The buttons step through the issues, accept suggestions and build a revised "
    "translation; /review last returns to the previous result.\n"
    "\n"
    "其它 / More\n"
    "/about — 词典来源、词条数与限额 / dictionary source, term count and limits\n"
    "/status — 运行状态，仅 bot 主人，其他人不回复（/status unknown 查看或处置未知投递，主人或本群管理员）/ runtime status, owner only "
    "(/status unknown inspects, resends, or discards unknown deliveries for owner/group admins)\n"
    "/public on|off|status — 是否允许全体群成员使用翻译命令，仅群管理员 / open the "
    "translate commands to all members, group admins only\n"
    "/grant — 授权本群（/grant list 查看名单），仅 bot 主人 / authorize this chat "
    "(/grant list lists them), owner only\n"
    "/revoke — 撤销授权，仅 bot 主人 / revoke authorization, owner only"
)
ADMIN_ALLOWED_STATUSES = frozenset({"creator", "administrator"})
ADMIN_STATUS_CACHE_TTL_SECONDS = 300.0
DEFAULT_CHANNEL_MAX_AGE_SECONDS = 24 * 60 * 60
DEFAULT_CHANNEL_OPERATION_MAX_SECONDS = 900.0
ADMIN_CACHE_MAX_ENTRIES = 1024
_TRUTHY_ENV_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSY_ENV_VALUES = frozenset({"0", "false", "no", "off"})


class BotConfigError(ValueError):
    """An environment setting cannot be parsed safely."""


class StateMigrationError(RuntimeError):
    """Legacy runtime state could not be copied into the configured state dir."""


class PollHealthBot(ExtBot):
    """Keep the normal SDK requests and observe only completed SDK polls."""

    __slots__ = ("_health_updater", "_health_warning_at")

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._health_updater = None
        self._health_warning_at = 0.0

    async def get_updates(self, *args, **kwargs):
        try:
            updates = await super().get_updates(*args, **kwargs)
        except InvalidToken:
            if self._health_updater is not None:
                self._health_updater._close_health_fd()
            raise
        updater = self._health_updater
        if updater is not None and updater.running and updater.health_fd is not None:
            try:
                poll_health.record_success(updater.health_fd)
            except (OSError, ValueError):
                now = time.monotonic()
                if now >= self._health_warning_at:
                    LOGGER.warning("Polling health record unavailable")
                    self._health_warning_at = now + 60
        return updates


class PollHealthUpdater(Updater):
    """Close a process-local sentinel as soon as polling stops."""

    __slots__ = ("_health_fd",)

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._health_fd = None

    @property
    def health_fd(self):
        return self._health_fd

    def _close_health_fd(self):
        fd, self._health_fd = self._health_fd, None
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                LOGGER.warning("Polling health sentinel could not be closed")

    async def start_polling(self, *args, **kwargs):
        if self.running:
            return await super().start_polling(*args, **kwargs)
        try:
            read_fd, write_fd = os.pipe()
            os.close(write_fd)
            self._health_fd = read_fd
        except OSError:
            LOGGER.warning("Polling health sentinel unavailable")
        try:
            return await super().start_polling(*args, **kwargs)
        except BaseException:
            self._close_health_fd()
            raise

    async def stop(self):
        if self.running:
            self._close_health_fd()
        try:
            return await super().stop()
        finally:
            self._close_health_fd()


def _env_int(
    name: str,
    default: int,
    *,
    minimum: int,
    maximum: int,
) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw)
    except ValueError:
        raise BotConfigError(
            f"{name} must be an integer between {minimum} and {maximum}"
        ) from None
    if not minimum <= value <= maximum:
        raise BotConfigError(
            f"{name} must be between {minimum} and {maximum}"
        )
    return value


def _env_float(
    name: str,
    default: float,
    *,
    minimum: float,
    maximum: float,
) -> float:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = float(raw)
    except ValueError:
        raise BotConfigError(
            f"{name} must be a number between {minimum} and {maximum}"
        ) from None
    if not math.isfinite(value) or not minimum <= value <= maximum:
        raise BotConfigError(
            f"{name} must be between {minimum} and {maximum}"
        )
    return value


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    normalized = raw.strip().lower()
    if normalized in _TRUTHY_ENV_VALUES:
        return True
    if normalized in _FALSY_ENV_VALUES:
        return False
    raise BotConfigError(
        f"{name} must be a boolean token such as true or false"
    )


@dataclass(frozen=True)
class BotConfig:
    rate_limit_per_minute: int = 10
    group_tr_reject_text: str = DEFAULT_GROUP_TR_REJECT_TEXT
    private_tr_reject_text: str = DEFAULT_PRIVATE_TR_REJECT_TEXT
    tr_reject_silent: bool = False
    owner_user_id: int | None = None
    channel_autotranslate: bool = True
    channel_min_cjk: int = 1
    channel_min_latin: int = 2
    channel_text_limit: int = 4096
    channel_caption_limit: int = 1024
    channel_max_age_seconds: int = DEFAULT_CHANNEL_MAX_AGE_SECONDS
    channel_operation_max_seconds: float = DEFAULT_CHANNEL_OPERATION_MAX_SECONDS
    channel_max_pending: int = 16
    channel_llm_calls_per_minute: int = 60
    channel_reply_index_path: str | None = None
    channel_samples_path: str | None = None
    channel_queue_max_size: int = DEFAULT_QUEUE_MAX_SIZE
    channel_queue_ttl_seconds: int = int(DEFAULT_QUEUE_TTL_SECONDS)
    channel_queue_max_attempts: int = DEFAULT_QUEUE_MAX_ATTEMPTS
    channel_queue_unknown_max_size: int = DEFAULT_DELIVERY_UNKNOWN_MAX_SIZE
    channel_shutdown_delivery_grace_seconds: float = (
        DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS
    )
    channel_queue_persist: bool = False
    channel_queue_path: str | None = None
    core_mode: CoreModeSetting = DEFAULT_CORE_MODE
    core_api_url: str | None = None
    core_api_token: str | None = None
    core_api_timeout_seconds: float = DEFAULT_CORE_HTTP_TIMEOUT_SECONDS
    llm_timeout_seconds: float = DEFAULT_LLM_TIMEOUT_SECONDS
    llm_max_concurrency: int = DEFAULT_LLM_MAX_CONCURRENCY

    def __post_init__(self) -> None:
        try:
            normalized_mode, _resolved, normalized_url = resolve_core_mode(
                self.core_mode, self.core_api_url
            )
        except ValueError as exc:
            raise BotConfigError(str(exc)) from None
        object.__setattr__(self, "core_mode", normalized_mode)
        object.__setattr__(self, "core_api_url", normalized_url)

    @property
    def resolved_core_mode(self) -> ResolvedCoreMode:
        _setting, resolved, _url = resolve_core_mode(
            self.core_mode, self.core_api_url
        )
        return resolved

    @classmethod
    def from_env(cls) -> "BotConfig":
        raw_core_mode = os.getenv("WUWATERM_CORE_MODE", "").strip() or DEFAULT_CORE_MODE
        raw_core_api_url = os.getenv("WUWATERM_CORE_API_URL", "").strip() or None
        try:
            core_mode, _resolved, core_api_url = resolve_core_mode(
                raw_core_mode, raw_core_api_url
            )
        except ValueError as exc:
            raise BotConfigError(str(exc)) from None
        return cls(
            rate_limit_per_minute=_env_int(
                "WUWATERM_RATE_LIMIT_PER_MINUTE",
                10,
                minimum=1,
                maximum=10000,
            ),
            group_tr_reject_text=os.getenv(
                "WUWATERM_GROUP_TR_REJECT_TEXT", DEFAULT_GROUP_TR_REJECT_TEXT
            ),
            private_tr_reject_text=os.getenv(
                "WUWATERM_PRIVATE_TR_REJECT_TEXT", DEFAULT_PRIVATE_TR_REJECT_TEXT
            ),
            tr_reject_silent=_env_bool(
                "WUWATERM_TR_REJECT_SILENT",
                False,
            ),
            owner_user_id=_owner_user_id_from_env(),
            channel_autotranslate=_env_bool(
                "WUWATERM_CHANNEL_AUTOTRANSLATE",
                True,
            ),
            channel_min_cjk=_env_int(
                "WUWATERM_CHANNEL_MIN_CJK",
                1,
                minimum=1,
                maximum=4096,
            ),
            channel_min_latin=_env_int(
                "WUWATERM_CHANNEL_MIN_LATIN",
                2,
                minimum=1,
                maximum=4096,
            ),
            channel_text_limit=_env_int(
                "WUWATERM_CHANNEL_TEXT_LIMIT",
                4096,
                minimum=1,
                maximum=4096,
            ),
            channel_caption_limit=_env_int(
                "WUWATERM_CHANNEL_CAPTION_LIMIT",
                1024,
                minimum=1,
                maximum=1024,
            ),
            channel_max_age_seconds=_env_int(
                "WUWATERM_CHANNEL_MAX_AGE_SECONDS",
                DEFAULT_CHANNEL_MAX_AGE_SECONDS,
                minimum=1,
                maximum=2592000,
            ),
            channel_operation_max_seconds=_env_float(
                "WUWATERM_CHANNEL_OPERATION_MAX_SECONDS",
                DEFAULT_CHANNEL_OPERATION_MAX_SECONDS,
                minimum=1.0,
                maximum=3600.0,
            ),
            channel_max_pending=_env_int(
                "WUWATERM_CHANNEL_MAX_PENDING",
                16,
                minimum=0,
                maximum=1024,
            ),
            channel_llm_calls_per_minute=_env_int(
                "WUWATERM_CHANNEL_LLM_CALLS_PER_MINUTE",
                60,
                minimum=1,
                maximum=10000,
            ),
            channel_reply_index_path=(
                os.getenv("WUWATERM_CHANNEL_REPLY_INDEX_PATH", "").strip() or None
            ),
            channel_samples_path=(
                os.getenv("WUWATERM_CHANNEL_SAMPLES_PATH", "").strip() or None
            ),
            channel_queue_max_size=_env_int(
                "WUWATERM_CHANNEL_QUEUE_MAX_SIZE",
                DEFAULT_QUEUE_MAX_SIZE,
                minimum=1,
                maximum=4096,
            ),
            channel_queue_ttl_seconds=_env_int(
                "WUWATERM_CHANNEL_QUEUE_TTL_SECONDS",
                int(DEFAULT_QUEUE_TTL_SECONDS),
                minimum=10,
                maximum=86400,
            ),
            channel_queue_max_attempts=_env_int(
                "WUWATERM_CHANNEL_QUEUE_MAX_ATTEMPTS",
                DEFAULT_QUEUE_MAX_ATTEMPTS,
                minimum=1,
                maximum=20,
            ),
            channel_queue_unknown_max_size=_env_int(
                "WUWATERM_CHANNEL_QUEUE_UNKNOWN_MAX_SIZE",
                DEFAULT_DELIVERY_UNKNOWN_MAX_SIZE,
                minimum=1,
                maximum=4096,
            ),
            channel_shutdown_delivery_grace_seconds=_env_float(
                "WUWATERM_CHANNEL_SHUTDOWN_DELIVERY_GRACE_SECONDS",
                DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS,
                minimum=0.1,
                maximum=9.0,
            ),
            channel_queue_persist=_env_bool(
                "WUWATERM_CHANNEL_QUEUE_PERSIST",
                False,
            ),
            channel_queue_path=(
                os.getenv("WUWATERM_CHANNEL_QUEUE_PATH", "").strip() or None
            ),
            core_mode=core_mode,
            core_api_url=core_api_url,
            core_api_token=(
                os.getenv("WUWATERM_CORE_API_TOKEN", "").strip() or None
            ),
            core_api_timeout_seconds=_env_float(
                "WUWATERM_CORE_API_TIMEOUT_SECONDS",
                DEFAULT_CORE_HTTP_TIMEOUT_SECONDS,
                minimum=0.5,
                maximum=300.0,
            ),
            llm_timeout_seconds=_env_float(
                "WUWATERM_LLM_TIMEOUT_SECONDS",
                DEFAULT_LLM_TIMEOUT_SECONDS,
                minimum=0.1,
                maximum=300.0,
            ),
            llm_max_concurrency=_env_int(
                "WUWATERM_LLM_MAX_CONCURRENCY",
                DEFAULT_LLM_MAX_CONCURRENCY,
                minimum=1,
                maximum=64,
            ),
        )


def _owner_user_id_from_env() -> int | None:
    raw = os.getenv("OWNER_USER_ID", "").strip()
    if raw:
        try:
            return int(raw)
        except ValueError:
            # Never echo the raw value: the owner id is quasi-sensitive.
            LOGGER.warning(
                "OWNER_USER_ID is set but not a valid integer; "
                "private /tr will reject everyone"
            )
            return None
    LOGGER.warning(
        "OWNER_USER_ID is not configured; private /tr will reject everyone"
    )
    return None


def _validate_llm_config_env() -> None:
    values = {
        "WUWATERM_OPENAI_BASE_URL": (
            os.getenv("WUWATERM_OPENAI_BASE_URL")
            or os.getenv("OPENAI_BASE_URL")
            or ""
        ).strip(),
        "WUWATERM_OPENAI_API_KEY": (
            os.getenv("WUWATERM_OPENAI_API_KEY")
            or os.getenv("OPENAI_API_KEY")
            or ""
        ).strip(),
        "WUWATERM_OPENAI_MODEL": os.getenv("WUWATERM_OPENAI_MODEL", "").strip(),
    }
    configured = [name for name, value in values.items() if value]
    if not configured:
        return
    if len(configured) != len(values):
        missing = ", ".join(name for name, value in values.items() if not value)
        raise BotConfigError(f"incomplete LLM configuration; missing: {missing}")
    parsed = urlparse(values["WUWATERM_OPENAI_BASE_URL"])
    if parsed.scheme not in {"http", "https"} or not parsed.netloc:
        raise BotConfigError(
            "WUWATERM_OPENAI_BASE_URL must be an absolute HTTP(S) URL"
        )


class AdminStatusCache:
    """Short-TTL cache of getChatMember admin verdicts per (chat, user)."""

    def __init__(
        self,
        ttl_seconds: float = ADMIN_STATUS_CACHE_TTL_SECONDS,
        *,
        max_entries: int = ADMIN_CACHE_MAX_ENTRIES,
    ):
        if max_entries < 1:
            raise ValueError("max_entries must be at least 1")
        self.ttl_seconds = ttl_seconds
        self.max_entries = max_entries
        self._entries: dict[tuple[int, int], tuple[float, bool]] = {}

    def get(self, chat_id: int, user_id: int, now: float | None = None) -> bool | None:
        now = time.monotonic() if now is None else now
        key = (chat_id, user_id)
        entry = self._entries.get(key)
        if entry is None:
            return None
        expires_at, verdict = entry
        if now >= expires_at:
            del self._entries[key]
            return None
        return verdict

    def put(self, chat_id: int, user_id: int, verdict: bool, now: float | None = None) -> None:
        now = time.monotonic() if now is None else now
        self._entries = {
            key: entry for key, entry in self._entries.items() if entry[0] > now
        }
        self._entries[(chat_id, user_id)] = (now + self.ttl_seconds, verdict)
        overflow = len(self._entries) - self.max_entries
        if overflow > 0:
            oldest = sorted(
                self._entries,
                key=lambda key: (self._entries[key][0], key[0], key[1]),
            )
            for key in oldest[:overflow]:
                self._entries.pop(key, None)

    def entry_count(self, now: float | None = None) -> int:
        now = time.monotonic() if now is None else now
        self._entries = {
            key: entry for key, entry in self._entries.items() if entry[0] > now
        }
        return len(self._entries)


def is_group_chat(update: Update) -> bool:
    chat = update.effective_chat
    return bool(chat and chat.type in {"group", "supergroup"})


def chat_id_for(update: Update) -> int | None:
    chat = update.effective_chat
    return int(chat.id) if chat else None


@dataclass(frozen=True)
class TranslationRequest:
    text: str
    html: str | None = None
    forced_to_chinese: bool | None = None
    is_caption: bool = False


@dataclass(frozen=True)
class TranslationActor:
    tier: str
    trusted: bool
    rate_limited: bool


@dataclass(frozen=True)
class TranslationReply:
    text: str
    parse_mode: str | None = None
    # Set only for an LLM-produced translation: the plain translated text (no
    # markup) and its target language. `/review` reads these; the reply that is
    # sent is unchanged.
    review_target: str | None = field(default=None, compare=False)
    review_direction: str | None = field(default=None, compare=False)
    # Internal signal only: the dictionary had no entry, so the interactive
    # reply may offer the `/kb` lookup button. Never rendered as text.
    dictionary_miss: bool = field(default=False, compare=False)


def _parse_translation_input(
    message, args: list[str] | None
) -> tuple[TranslationInput, int]:
    """Parse the command text, preferring the message over its tokenized args.

    `context.args` has already split the text on whitespace, so joining it back
    folds paragraph breaks and repeated spaces; the raw text keeps them.
    Updates without text (test doubles, non-text commands) use the args.
    Returns the parsed input and the offset of its text in message.text.
    """
    text = getattr(message, "text", None)
    if text:
        body, start = command_body(text)
    else:
        body, start = " ".join(args or []), 0
    parsed = parse_translation_body(body)
    return parsed, start + parsed.text_start


def _translation_request(
    update: Update, parsed: TranslationInput, text_start: int
) -> TranslationRequest:
    if parsed.text:
        html = _inline_translation_html(
            update.effective_message, parsed.text, text_start
        )
        return TranslationRequest(
            text=parsed.text,
            html=html,
            forced_to_chinese=parsed.forced_to_chinese,
        )
    return _replied_translation_request(
        update, forced_to_chinese=parsed.forced_to_chinese
    )


def _inline_translation_html(message, inline_text: str, start: int) -> str | None:
    """Telegram-HTML for formatted text typed inline after /tr or /sentence.

    `start` is where inline_text begins in message.text, in code points, and
    is the base the sender's entity offsets are shifted by.

    Preserves the sender's own formatting entities through translation. Fails
    safe: a mismatch between the raw tail and the parsed inline text, or an
    entity straddling the stripped prefix, returns None, which keeps today's
    plain-text behavior.
    """
    text = getattr(message, "text", None)
    entities = getattr(message, "entities", None) or ()
    date = getattr(message, "date", None)
    chat = getattr(message, "chat", None)
    if not text or not inline_text or not entities or date is None or chat is None:
        return None
    tail = text[start:]
    if tail.strip() != inline_text:
        return None
    # Telegram entity offsets/lengths are UTF-16 code units, not code points.
    start_units = len(text[:start].encode("utf-16-le")) // 2
    tail_units = len(tail.encode("utf-16-le")) // 2
    shifted: list[MessageEntity] = []
    for entity in entities:
        if entity.type == MessageEntity.BOT_COMMAND:
            continue
        if entity.offset + entity.length <= start_units:
            continue  # entirely inside the stripped command/flag prefix
        if entity.offset < start_units or (
            entity.offset + entity.length > start_units + tail_units
        ):
            return None  # straddles the prefix boundary; not preservable
        entity_kwargs = {
            "type": entity.type,
            "offset": entity.offset - start_units,
            "length": entity.length,
            "url": entity.url,
            "user": entity.user,
            "language": entity.language,
            "custom_emoji_id": entity.custom_emoji_id,
        }
        if hasattr(entity, "unix_time") and getattr(entity, "unix_time", None) is not None:
            entity_kwargs["unix_time"] = entity.unix_time
        if (
            hasattr(entity, "date_time_format")
            and getattr(entity, "date_time_format", None) is not None
        ):
            entity_kwargs["date_time_format"] = entity.date_time_format
        shifted.append(MessageEntity(**entity_kwargs))
    if not shifted:
        return None
    # A locally built Message renders entity HTML exactly like PTB does for
    # incoming messages (text_html), so the downstream pipeline is identical
    # to the reply-to-message path.
    rendered = Message(
        message_id=0,
        date=date,
        chat=chat,
        text=tail,
        entities=shifted,
    ).text_html
    if not isinstance(rendered, str):
        return None
    rendered = rendered.strip()
    if not rendered or not _telegram_html_has_tags(rendered):
        return None
    return rendered


def _replied_translation_request(
    update: Update, forced_to_chinese: bool | None = None
) -> TranslationRequest:
    """Content of the message a command replies to: text/caption plus HTML.

    Lets an authorized caller translate a message by replying to it with a bare
    command. Returns "" when there is no reply, or it carries nothing to
    translate (e.g. a sticker or an image without a caption).
    """
    message = update.effective_message
    if message is None:
        return TranslationRequest(text="", forced_to_chinese=forced_to_chinese)
    replied = getattr(message, "reply_to_message", None)
    if replied is None:
        return TranslationRequest(text="", forced_to_chinese=forced_to_chinese)
    has_text = bool(getattr(replied, "text", None))
    content = getattr(replied, "text", None) or getattr(replied, "caption", None)
    if not content:
        return TranslationRequest(text="", forced_to_chinese=forced_to_chinese)
    entities = ()
    html = getattr(replied, "text_html", None) if getattr(replied, "text", None) else None
    if html is not None:
        entities = getattr(replied, "entities", None) or ()
    if html is None:
        html = (
            getattr(replied, "caption_html", None)
            if getattr(replied, "caption", None)
            else None
        )
        if html is not None:
            entities = getattr(replied, "caption_entities", None) or ()
    text = content.strip()
    html = html.strip() if isinstance(html, str) else None
    return TranslationRequest(
        text=text,
        html=html if html and entities and _telegram_html_has_tags(html) else None,
        forced_to_chinese=forced_to_chinese,
        is_caption=not has_text,
    )


def _telegram_html_has_tags(html: str) -> bool:
    return re.search(r"</?[A-Za-z][^>]*>", html) is not None


async def reply_to_user(
    update: Update,
    text: str,
    *,
    parse_mode: str | None = None,
    retry_gate=None,
    reply_markup=None,
    quote: bool = True,
) -> list:
    """Send ``text`` as one or more replies; return the sent messages.

    ``reply_markup`` (an inline keyboard) is attached to the last chunk only.
    ``quote=False`` skips the reply-quote in groups (follow-up parts of one
    answer).
    """
    sent_messages: list = []
    message = update.effective_message
    if not message:
        return sent_messages
    chat = update.effective_chat
    chat_type = chat.type if chat else "unknown"
    chunks, delivery_parse_mode = _reply_chunks(text, parse_mode)
    first_reply_to_message_id = (
        message.message_id if quote and is_group_chat(update) else None
    )
    for index, chunk in enumerate(chunks):
        reply_to_message_id = first_reply_to_message_id if index == 0 else None
        chunk_markup = reply_markup if index == len(chunks) - 1 else None
        try:
            sent_message, sent_text = await _send_reply_chunk_with_html_fallback(
                message,
                chunk,
                reply_to_message_id=reply_to_message_id,
                parse_mode=delivery_parse_mode,
                retry_gate=retry_gate,
                reply_markup=chunk_markup,
            )
        except BadRequest as exc:
            if delivery_parse_mode is not None and _bad_request_is_html_parse_error(exc):
                # Final guard for future send paths; the chunk helper normally
                # strips invalid Telegram HTML before BadRequest escapes.
                LOGGER.warning(
                    "bot_reply fallback: HTML parse failed chat_type=%s "
                    "incoming_message=%s error_type=%s",
                    chat_type,
                    redact_id(message.message_id),
                    safe_error_type(exc),
                )
                return await reply_to_user(
                    update,
                    _strip_telegram_html(text),
                    retry_gate=retry_gate,
                    reply_markup=reply_markup,
                    quote=quote,
                )
            if (
                reply_to_message_id is None
                or not _bad_request_is_missing_reply_target(exc)
            ):
                raise
            LOGGER.warning(
                "bot_reply fallback: reply target missing chat_type=%s "
                "incoming_message=%s error_type=%s",
                chat_type,
                redact_id(message.message_id),
                safe_error_type(exc),
            )
            reply_to_message_id = None
            sent_message, sent_text = await _send_reply_chunk_with_html_fallback(
                message,
                chunk,
                reply_to_message_id=None,
                parse_mode=delivery_parse_mode,
                retry_gate=retry_gate,
                reply_markup=chunk_markup,
            )
        sent_messages.append(sent_message)
        LOGGER.info(
            "bot_reply chat_type=%s incoming_message=%s reply_message=%s "
            "reply_to_message=%s chunk=%s/%s parse_mode=%s text_len=%s",
            chat_type,
            redact_id(message.message_id),
            redact_id(getattr(sent_message, "message_id", None)),
            redact_id(reply_to_message_id),
            index + 1,
            len(chunks),
            delivery_parse_mode,
            safe_text_len(sent_text),
        )
    return sent_messages


async def _send_reply_chunk_with_html_fallback(
    message,
    text: str,
    *,
    reply_to_message_id: int | None,
    parse_mode: str | None,
    retry_gate=None,
    reply_markup=None,
):
    try:
        sent_message = await _send_reply_chunk(
            message,
            text,
            reply_to_message_id=reply_to_message_id,
            parse_mode=parse_mode,
            retry_gate=retry_gate,
            reply_markup=reply_markup,
        )
        return sent_message, text
    except BadRequest as exc:
        if parse_mode is None or not _bad_request_is_html_parse_error(exc):
            raise
        plain = _strip_telegram_html(text)
        sent_message = await _send_reply_chunk(
            message,
            plain,
            reply_to_message_id=reply_to_message_id,
            parse_mode=None,
            retry_gate=retry_gate,
            reply_markup=reply_markup,
        )
        return sent_message, plain


async def _send_reply_chunk(
    message,
    text: str,
    *,
    reply_to_message_id: int | None,
    parse_mode: str | None,
    retry_gate=None,
    reply_markup=None,
):
    kwargs = {}
    if parse_mode is not None:
        kwargs["parse_mode"] = parse_mode
    if reply_markup is not None:
        kwargs["reply_markup"] = reply_markup
    if reply_to_message_id is None:
        return await send_with_flood_retry(
            lambda: message.reply_text(text, do_quote=False, **kwargs),
            retry_gate=retry_gate,
        )
    return await send_with_flood_retry(
        lambda: message.reply_text(
            text, reply_to_message_id=reply_to_message_id, **kwargs
        ),
        retry_gate=retry_gate,
    )


def _bad_request_is_missing_reply_target(exc: BadRequest) -> bool:
    message = str(exc).casefold()
    return "not found" in message and (
        "replied" in message
        or "reply" in message
        or "reply_to_message" in message
    )


def _bad_request_is_html_parse_error(exc: BadRequest) -> bool:
    message = str(exc).casefold()
    if "parse" in message and (
        "entity" in message
        or "entities" in message
        or "html" in message
        or "tag" in message
    ):
        return True
    return any(
        needle in message
        for needle in (
            "find end of the entity",
            "entity starting at byte offset",
            "unsupported start tag",
            "unexpected end tag",
            "unclosed start tag",
        )
    )


def _reply_chunks(
    text: str, parse_mode: str | None, limit: int = TELEGRAM_TEXT_MESSAGE_LIMIT
) -> tuple[list[str], str | None]:
    if parse_mode == "HTML":
        text = normalize_telegram_html(text)
        if not _validate_telegram_html(text):
            return _telegram_text_chunks(_strip_telegram_html(text), limit), None
        visible = _strip_telegram_html(text)
        if telegram_text_units(visible) > limit:
            return _telegram_text_chunks(visible, limit), None
        return [text], parse_mode
    return _telegram_text_chunks(text, limit), parse_mode


def _telegram_text_chunks(text: str, limit: int = TELEGRAM_TEXT_MESSAGE_LIMIT) -> list[str]:
    """Split plain Telegram replies before Bot API rejects messages >4096 chars."""
    return split_telegram_text(text, limit=limit)


def _validate_telegram_html(text: str) -> bool:
    return validate_telegram_html(text)


def _strip_telegram_html(text: str) -> str:
    return strip_telegram_html(text)


BOT_COMMANDS = (
    BotCommand("tr", "翻译 / Translate"),
    BotCommand("sentence", "整句翻译 / Sentence translation"),
    BotCommand("kb", "术语与知识查证 / Term & knowledge lookup"),
    BotCommand("review", "审校译文 / Review translation"),
    BotCommand("help", "使用说明 / Help"),
    BotCommand("start", "开始 / Start"),
    BotCommand("about", "词典来源与限额 / Dictionary info"),
    BotCommand("status", "运行状态（主人） / Status (owner)"),
    BotCommand("public", "群翻译开关（管理员） / Group translation switch"),
    BotCommand("grant", "授权本群（主人） / Authorize this group"),
    BotCommand("revoke", "撤销本群（主人） / Revoke this group"),
)


async def _publish_commands(application: Application) -> None:
    """Best-effort Telegram command menu, Core probe, and channel queue startup."""
    try:
        await application.bot.set_my_commands(list(BOT_COMMANDS))
    except Exception as exc:  # noqa: BLE001 - startup must continue
        LOGGER.warning(
            "set_my_commands failed error_type=%s", safe_error_type(exc)
        )
    bot_data = getattr(application, "bot_data", None) or {}
    backend = bot_data.get(CORE_BACKEND_KEY)
    if isinstance(backend, HttpCoreBackend):
        try:
            meta = await backend.probe_capabilities(force=True)
            LOGGER.info(
                "core http backend probed version=%s capabilities=%s",
                meta.service_version,
                ",".join(sorted(meta.capabilities)) or "none",
            )
        except Exception as exc:  # noqa: BLE001 - lazy retry on demand
            LOGGER.warning(
                "core http capability probe failed error_type=%s",
                safe_error_type(exc),
            )
    queue = bot_data.get(CHANNEL_QUEUE_KEY)
    if isinstance(queue, ChannelTaskQueue):
        queue.start(lambda task: execute_queued_channel_task(application, task))


def create_application(
    token: str,
    db_path: str | Path,
    config: BotConfig | None = None,
    chat_settings: ChatSettings | None = None,
) -> Application:
    health_enabled = poll_health.enabled()
    config = config or BotConfig.from_env()
    effective_core_mode = config.resolved_core_mode
    if effective_core_mode == "local":
        _validate_llm_config_env()
    if chat_settings is None:
        chat_settings = ChatSettings(_chat_settings_path_from_env(db_path))
    LOGGER.info(
        "chat settings path=%s allowed=%d public=%d",
        chat_settings.path,
        chat_settings.allowed_count(),
        chat_settings.public_count(),
    )
    if health_enabled:
        health_bot = PollHealthBot(token=token)
        updater = PollHealthUpdater(bot=health_bot, update_queue=asyncio.Queue())
        health_bot._health_updater = updater
        builder = ApplicationBuilder().updater(updater)
    else:
        builder = ApplicationBuilder().token(token)
    builder = builder.post_init(_publish_commands)
    builder = builder.post_stop(_stop_channel_queue_on_stop)
    app = builder.post_shutdown(_close_translator_on_shutdown).build()
    app.bot_data[CONFIG_KEY] = config
    service: TermService | None = None
    translator: SentenceTranslator | None = None
    core_backend: CoreBackend
    if effective_core_mode == "http":
        assert config.core_api_url is not None
        core_backend = HttpCoreBackend(
            config.core_api_url,
            api_token=config.core_api_token,
            timeout_seconds=config.core_api_timeout_seconds,
        )
        LOGGER.info(
            "configured core backend core_mode=http endpoint=%s local_db=disabled",
            redact_core_endpoint(config.core_api_url),
        )
    else:
        service = build_term_service(db_path)
        app.bot_data[SERVICE_KEY] = service
        translator = build_translator(
            db_path,
            timeout=config.llm_timeout_seconds,
            max_concurrency=config.llm_max_concurrency,
        )
        app.bot_data[TRANSLATOR_KEY] = translator
        core_backend = LocalCoreBackend(
            service, translator, knowledge_db_path=_local_knowledge_db_path(db_path)
        )
        LOGGER.info("configured core backend core_mode=local")
    app.bot_data[CORE_BACKEND_KEY] = core_backend
    app.bot_data[RATE_LIMITER_KEY] = PerChatRateLimiter(config.rate_limit_per_minute)
    app.bot_data[REJECT_LIMITER_KEY] = PerChatRateLimiter(config.rate_limit_per_minute)
    app.bot_data[ADMIN_CACHE_KEY] = AdminStatusCache()
    app.bot_data[CHANNEL_REPLY_INDEX_KEY] = ChannelReplyIndex(
        ttl_seconds=config.channel_max_age_seconds,
        storage_path=_channel_reply_index_path(config, db_path),
    )
    app.bot_data[CHANNEL_RUNTIME_KEY] = ChannelRuntime(
        max_active=config.llm_max_concurrency,
        max_pending=config.channel_max_pending,
        llm_calls_per_minute=config.channel_llm_calls_per_minute,
    )
    app.bot_data[CHANNEL_OPERATIONS_KEY] = ChannelOperationRegistry()
    queue_storage_path = (
        _channel_queue_path(config, db_path) if config.channel_queue_persist else None
    )
    app.bot_data[CHANNEL_QUEUE_KEY] = ChannelTaskQueue(
        max_size=config.channel_queue_max_size,
        ttl_seconds=float(config.channel_queue_ttl_seconds),
        post_max_age_seconds=float(config.channel_max_age_seconds),
        max_attempts=config.channel_queue_max_attempts,
        unknown_max_size=config.channel_queue_unknown_max_size,
        shutdown_delivery_grace_seconds=config.channel_shutdown_delivery_grace_seconds,
        storage_path=queue_storage_path,
        reply_index=app.bot_data[CHANNEL_REPLY_INDEX_KEY],
    )
    app.bot_data[CHAT_SETTINGS_KEY] = chat_settings
    app.add_handler(CommandHandler(["tr", "term"], term_command, block=False))
    app.add_handler(CommandHandler(["sentence", "sent"], sentence_command, block=False))
    app.add_handler(CommandHandler("kb", kb_command, block=False))
    review_backend = (
        HttpReviewBackend(core_backend)
        if isinstance(core_backend, HttpCoreBackend)
        else None
    )
    review_bot.register_review(
        app, service, translator, backend=review_backend
    )
    app.add_handler(CommandHandler(["help", "start"], help_command))
    app.add_handler(CommandHandler("about", about_command))
    app.add_handler(CommandHandler("status", status_command))
    app.add_handler(CommandHandler("public", public_command))
    app.add_handler(CommandHandler("grant", grant_command))
    app.add_handler(CommandHandler("revoke", revoke_command))
    app.add_handler(
        MessageHandler(
            filters.IS_AUTOMATIC_FORWARD & filters.SenderChat.CHANNEL,
            channel_post_handler,
            block=False,
        )
    )
    app.add_handler(
        ChatMemberHandler(my_chat_member_handler, ChatMemberHandler.MY_CHAT_MEMBER)
    )
    app.add_error_handler(_log_update_error)
    return app


async def _log_update_error(
    update: object, context: ContextTypes.DEFAULT_TYPE
) -> None:
    """Observe otherwise-silent handler failures (e.g. transient NetworkError).

    Log-only, and deliberately frames-only: exception MESSAGES can carry
    quasi-sensitive values (a chat-id-keyed KeyError, an API echo), so only
    the error type name and the traceback frames (code paths) are logged.
    """
    error = getattr(context, "error", None)
    frames = ""
    if error is not None and error.__traceback__ is not None:
        frames = "".join(traceback.format_tb(error.__traceback__))
    failed_message = getattr(update, "effective_message", None)
    LOGGER.error(
        "update processing failed error_type=%s incoming_message=%s\n%s",
        safe_error_type(error),
        redact_id(getattr(failed_message, "message_id", None)),
        frames,
    )


async def _stop_channel_delivery_and_queue(bot_data: dict) -> None:
    """Stop claiming queued tasks, cancel translating ops, grace-wait delivering ops."""
    op_registry = bot_data.get(CHANNEL_OPERATIONS_KEY)
    queue = bot_data.get(CHANNEL_QUEUE_KEY)
    config = bot_data.get(CONFIG_KEY)
    grace = float(
        getattr(
            queue,
            "shutdown_delivery_grace_seconds",
            getattr(
                config,
                "channel_shutdown_delivery_grace_seconds",
                DEFAULT_SHUTDOWN_DELIVERY_GRACE_SECONDS,
            ),
        )
    )
    deadline = time.monotonic() + grace

    if isinstance(op_registry, ChannelOperationRegistry):
        op_registry.abort_translating(reason="shutdown")

    if isinstance(queue, ChannelTaskQueue):
        await queue.stop()

    if isinstance(op_registry, ChannelOperationRegistry):
        delivering_ops = op_registry.get_delivering()
        if delivering_ops:
            for op in delivering_ops:
                remaining = deadline - time.monotonic()
                if remaining > 0:
                    await op_registry.wait_released(op, timeout=remaining)
            still_delivering = op_registry.get_delivering()
            if still_delivering and isinstance(queue, ChannelTaskQueue):
                for op in still_delivering:
                    rec = queue.get_delivery_record(op.post_key[0], op.post_key[1])
                    if rec is not None and rec.state == ChannelTaskState.DELIVERING:
                        queue.mark_delivery_unknown(
                            op.post_key[0],
                            op.post_key[1],
                            reason="shutdown_timeout",
                            is_edit=rec.is_edit,
                            update_id=rec.update_id,
                            message_date_ts=rec.message_date_ts,
                            expected_chunks=rec.expected_chunks,
                            lease_id=rec.lease_id,
                            source=rec.source,
                            chat_type=rec.chat_type,
                            length_limit=rec.length_limit,
                        )


async def _stop_channel_queue_on_stop(application: Application) -> None:
    """Stop the background channel retry queue before PTB tears down Bot HTTP."""
    bot_data = getattr(application, "bot_data", None) or {}
    await _stop_channel_delivery_and_queue(bot_data)


async def _close_translator_on_shutdown(application: Application) -> None:
    bot_data = getattr(application, "bot_data", None) or {}
    first_error: BaseException | None = None

    def _record_error(exc: BaseException) -> None:
        nonlocal first_error
        if first_error is None:
            first_error = exc

    try:
        try:
            await _stop_channel_delivery_and_queue(bot_data)
        except Exception as exc:  # noqa: BLE001 - continue remaining cleanup
            _record_error(exc)
        backend = bot_data.get(CORE_BACKEND_KEY)
        translator = bot_data.get(TRANSLATOR_KEY)
        if isinstance(backend, (HttpCoreBackend, LocalCoreBackend)):
            try:
                await backend.aclose()
                # The local backend closes its own translator; do not close the
                # same object twice below.
                if isinstance(backend, LocalCoreBackend) and translator is backend.translator:
                    translator = None
            except Exception as exc:  # noqa: BLE001 - continue remaining cleanup
                _record_error(exc)
        if isinstance(translator, SentenceTranslator):
            try:
                await translator.aclose()
            except Exception as exc:  # noqa: BLE001 - continue remaining cleanup
                _record_error(exc)
    finally:
        # Independent of the cleanup steps above: flush queued snapshots
        # so replies remembered just before exit are durable; otherwise the
        # offloaded save task can be cancelled during loop teardown and
        # replayed posts would be retranslated on restart.
        reply_index = bot_data.get(CHANNEL_REPLY_INDEX_KEY)
        if isinstance(reply_index, ChannelReplyIndex):
            try:
                await reply_index.aflush()
            except Exception as exc:  # noqa: BLE001 - report original error below
                _record_error(exc)

    if first_error is not None:
        raise first_error


def _channel_queue_path(config: BotConfig, db_path: str | Path) -> Path:
    return _state_file_path(
        db_path,
        filename="channel_queue.json",
        explicit_path=config.channel_queue_path,
        label="channel retry queue",
    )


def _chat_settings_path_from_env(db_path: str | Path) -> Path:
    """Return the settings path with an optional state-dir migration.

    Custom explicit file paths are still respected. When the supported Docker
    layout sets WUWATERM_STATE_DIR, old DB-adjacent explicit paths are treated
    as legacy deployment configuration and copied once into the writable state
    directory.
    """
    return _state_file_path(
        db_path,
        filename="chat_settings.json",
        explicit_path=os.getenv("WUWATERM_SETTINGS_PATH", "").strip() or None,
        label="chat settings",
    )


def _channel_reply_index_path(config: BotConfig, db_path: str | Path) -> Path:
    return _state_file_path(
        db_path,
        filename="channel_replies.json",
        explicit_path=config.channel_reply_index_path,
        label="channel reply index",
    )


def _local_knowledge_db_path(db_path: str | Path) -> Path | None:
    """Companion ``knowledge.db`` for embedded local mode.

    Mirrors Core's own default: the file beside ``terms.db``, read only when it
    exists and revision-matched. ``WUWATERM_KNOWLEDGE_DB_PATH`` overrides the
    location, and an empty/off/none/disabled value keeps dictionary-only mode.
    A named path that is missing degrades safely inside the knowledge runtime.
    """
    raw = os.getenv("WUWATERM_KNOWLEDGE_DB_PATH")
    if raw is None:
        return Path(db_path).with_name("knowledge.db")
    value = raw.strip()
    if value.lower() in ("", "off", "none", "disabled"):
        return None
    return Path(value)


def _state_file_path(
    db_path: str | Path,
    *,
    filename: str,
    explicit_path: str | Path | None,
    label: str,
) -> Path:
    paths = state_paths(
        db_path,
        filename=filename,
        explicit_path=explicit_path,
        state_dir=os.getenv("WUWATERM_STATE_DIR", "").strip() or None,
    )
    if paths.migration_target is not None:
        _migrate_legacy_state_file(paths.legacy, paths.migration_target, label=label)
    return paths.effective


def _migrate_legacy_state_file(legacy: Path, target: Path, *, label: str) -> None:
    if target.exists():
        if legacy.exists():
            _validate_state_file(target, label=label)
        return
    if not legacy.exists():
        return
    if legacy.resolve(strict=False) == target.resolve(strict=False):
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(
        prefix=f".{target.name}.migrate.", dir=target.parent
    )
    tmp_path = Path(tmp)
    try:
        payload = legacy.read_bytes()
        with os.fdopen(fd, "wb") as file:
            file.write(payload)
            file.flush()
            os.fsync(file.fileno())
        _validate_state_file(tmp_path, label=label)
        try:
            os.link(tmp_path, target)
        except FileExistsError:
            _validate_state_file(target, label=label)
            return
        _fsync_state_parent(target)
    except OSError as exc:
        raise StateMigrationError(f"could not migrate legacy {label}") from exc
    finally:
        try:
            tmp_path.unlink()
        except OSError:
            pass
    LOGGER.info("migrated legacy %s into configured state dir", label)


def _validate_state_file(path: Path, *, label: str) -> None:
    if label == "chat settings":
        try:
            ChatSettings(path)._read_state(strict=True)
        except ChatSettingsError as exc:
            raise StateMigrationError(f"invalid {label} state file") from exc
        return
    try:
        with path.open(encoding="utf-8") as file:
            payload = json.load(file)
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise StateMigrationError(f"invalid {label} state file") from exc
    if label != "channel reply index":
        if not isinstance(payload, dict):
            raise StateMigrationError(f"invalid {label} state file")
        return
    try:
        parse_channel_reply_payload(payload)
    except ChannelReplyPayloadError as exc:
        raise StateMigrationError(f"invalid {label} state file") from exc


def _fsync_state_parent(path: Path) -> None:
    if os.name == "nt":
        return
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    fd = os.open(path.parent, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def run_bot(db_path: str | Path, token: str | None = None) -> None:
    verify_core_compatibility()
    logging.basicConfig(
        level=os.getenv("WUWATERM_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    for noisy_logger in ("httpx", "httpcore", "telegram", "telegram.ext"):
        logging.getLogger(noisy_logger).setLevel(logging.WARNING)
    config = BotConfig.from_env()
    if config.resolved_core_mode == "local":
        verify_dictionary(db_path)
    token = token or os.getenv("TELEGRAM_BOT_TOKEN")
    if not token:
        raise SystemExit(
            "wuwaterm-telegram: TELEGRAM_BOT_TOKEN is required; "
            "set it in the bot environment or .env"
        )
    app = create_application(token, db_path, config=config)
    app.run_polling()


async def term_command(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    await _translation_command(update, context, usage_notice=TERM_USAGE_NOTICE)


async def sentence_command(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    await _translation_command(update, context, usage_notice=SENTENCE_USAGE_NOTICE)


async def kb_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Look one term up in the official dictionary and the knowledge base.

    Same authorization gate as the translate commands, but no model call and
    no translation rate-limit token: this is a read-only Core lookup.
    """
    message = update.effective_message
    if not message:
        return
    actor = await _translation_actor_or_reject(update, context)
    if actor is None:
        return
    query = " ".join(context.args).strip() if context.args else ""
    if not query:
        replied = getattr(message, "reply_to_message", None)
        query = (
            getattr(replied, "text", None)
            or getattr(replied, "caption", None)
            or ""
        ).strip()
    if not query:
        await reply_to_user(update, KB_USAGE_NOTICE)
        return
    await _send_kb_lookup(update, context, query)


async def _send_kb_lookup(
    update: Update, context: ContextTypes.DEFAULT_TYPE, query: str
) -> None:
    """Query the backend bounded and answer with one escaped HTML reply."""
    query = " ".join(query.split())
    if not query:
        await reply_to_user(update, KB_USAGE_NOTICE)
        return
    if len(query) > HTTP_KNOWLEDGE_QUERY_MAX_CHARS:
        await reply_to_user(update, KB_TOO_LONG_NOTICE)
        return
    backend = context.application.bot_data.get(CORE_BACKEND_KEY)
    if backend is None:
        await reply_to_user(update, KB_LOOKUP_UNAVAILABLE_NOTICE)
        return
    text: str | None = None
    parse_mode: str | None = None
    terms_checked = len(query) <= HTTP_TERM_QUERY_MAX_CHARS
    inspect_lookup = getattr(backend, "inspect_knowledge", None)
    # The inspect answer already established that no knowledge base is
    # available: keep the dictionary fallback and do not ask again.
    knowledge_unavailable = False
    if terms_checked and callable(inspect_lookup):
        inspect = None
        try:
            inspect = await inspect_lookup(query, limit=2)
        except CoreBackendError as exc:
            # An inspect failure is not a lookup failure: the dictionary
            # endpoints below still answer exactly as they did before.
            LOGGER.info("kb inspect lookup failed code=%s", exc.code)
        if inspect is not None:
            empty_unavailable = (
                inspect.official is None
                and inspect.knowledge_status == "unavailable"
                and not (
                    inspect.dossiers
                    or inspect.senses
                    or inspect.phrases
                    or inspect.relations
                    or inspect.examples
                )
            )
            if empty_unavailable:
                # The inspect reply would say only that the base is missing,
                # hiding the dictionary's prefix and fuzzy candidates.
                knowledge_unavailable = True
            else:
                text, parse_mode = format_inspect_reply(query, inspect)
    if text is None:
        localized = ()
        terms = ()
        terms_failed = False
        if terms_checked:
            try:
                localized = await backend.lookup_localized_terms(
                    query, source_lang=detect_source_lang(query)
                )
            except CoreBackendError as exc:
                # Localized surfaces are an enhancement; zh/en lookup still runs.
                LOGGER.info("kb localized lookup failed code=%s", exc.code)
                localized = ()
            try:
                terms = await backend.lookup_terms(query)
            except CoreBackendError as exc:
                LOGGER.info("kb term lookup failed code=%s", exc.code)
                terms_failed = True
        knowledge: CoreKnowledgeResult | None
        if knowledge_unavailable:
            knowledge = CoreKnowledgeResult(available=False)
        else:
            try:
                knowledge = await backend.query_knowledge(query, top_k=3)
            except CoreBackendError as exc:
                LOGGER.info("kb knowledge lookup failed code=%s", exc.code)
                knowledge = None
        if knowledge is None and (terms_failed or not terms_checked):
            # Nothing was checked that could justify a result, so say the
            # lookup failed rather than implying the term is absent.
            text = KB_LOOKUP_UNAVAILABLE_NOTICE
        else:
            text, parse_mode = format_kb_reply(
                query,
                localized=localized,
                terms=terms,
                knowledge=knowledge,
                terms_checked=terms_checked,
                terms_failed=terms_failed,
            )
    # A slow backend or a flood-wait can outlive a /revoke or /public off:
    # re-check silently before delivering anything, and again before any
    # flood-wait retry inside reply_to_user.
    if not await _passes_delivery_gate(update, context):
        LOGGER.info(
            "kb reply skipped: authorization changed before delivery chat=%s",
            redact_id(chat_id_for(update)),
        )
        return
    await reply_to_user(
        update,
        text,
        parse_mode=parse_mode,
        retry_gate=lambda: _passes_delivery_gate(update, context),
    )


_LONG_TEXT_PROGRESS_MIN_INTERVAL_SECONDS = 1.5


def _long_text_segment_total(text: str, *, http: bool) -> int:
    """Segments the backend will translate, or 0 for one short call.

    Mirrors the segmentation each path already uses: ``HttpCoreBackend``
    slices with the cross-end ``SEGMENT_LIMIT``, while the embedded pipeline
    slices with its own long-text window. A missing helper on an older Core
    returns 0, which only means no progress message.
    """
    if len(text) <= LLM_INPUT_CHAR_LIMIT:
        return 0
    if http:
        return len(segment_text(text, limit=SEGMENT_LIMIT))
    try:
        from wuwaterm.application import resolve_translation_segment_limit
    except ImportError:  # pragma: no cover - old Core without a long window
        return 0
    return len(segment_text(text, limit=resolve_translation_segment_limit()))


class _LongTextProgress:
    """Best-effort in-place progress for a multi-segment interactive translation.

    One placeholder is sent on the first segment and edited at most once per
    interval. Every Telegram call is optional: a flood wait, a failed edit or a
    revoked authorization drops that update and never touches the translation
    itself. The count follows Core's call guard, so a corrective retry can
    advance it early; it is clamped to the total. ``finish`` removes the
    placeholder so no "translating" message outlives the answer; one segment
    sends nothing at all.
    """

    def __init__(
        self,
        update: Update,
        context: ContextTypes.DEFAULT_TYPE,
        *,
        clock=time.monotonic,
    ) -> None:
        self._update = update
        self._context = context
        self._clock = clock
        self._total = 0
        self._started = 0
        self._message_id: int | None = None
        self._last_update_at: float | None = None

    def expect(self, total: int) -> None:
        self._total = max(0, int(total))

    @property
    def _enabled(self) -> bool:
        chat = self._update.effective_chat
        return (
            self._total >= 2
            and chat is not None
            and chat.type in {"private", "group", "supergroup"}
        )

    def _text(self, index: int) -> str:
        return f"正在翻译长文（{index}/{self._total} 段）…"

    async def before_llm_call(self) -> None:
        """Per-segment guard: send once, then edit within the throttle."""
        if not self._enabled:
            return
        self._started += 1
        index = min(self._started, self._total)
        if self._message_id is None:
            await self._send(index)
            return
        now = self._clock()
        if (
            self._last_update_at is not None
            and now - self._last_update_at
            < _LONG_TEXT_PROGRESS_MIN_INTERVAL_SECONDS
        ):
            return
        await self._edit(index)

    async def _send(self, index: int) -> None:
        chat_id = chat_id_for(self._update)
        if chat_id is None:
            return
        if not await _passes_delivery_gate(self._update, self._context):
            return
        self._last_update_at = self._clock()
        try:
            sent = await self._context.bot.send_message(
                chat_id=chat_id, text=self._text(index)
            )
        except TelegramError as exc:
            LOGGER.info(
                "long-text progress send skipped error_type=%s",
                safe_error_type(exc),
            )
            return
        self._message_id = getattr(sent, "message_id", None)

    async def _edit(self, index: int) -> None:
        message_id = self._message_id
        chat_id = chat_id_for(self._update)
        if message_id is None or chat_id is None:
            return
        if not await _passes_delivery_gate(self._update, self._context):
            return
        self._last_update_at = self._clock()
        try:
            await self._context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text=self._text(index),
            )
        except TelegramError as exc:
            LOGGER.info(
                "long-text progress edit skipped error_type=%s",
                safe_error_type(exc),
            )

    async def finish(self, *, failed: bool = False) -> None:
        """Delete the placeholder; a failed delete is replaced, never left."""
        message_id, self._message_id = self._message_id, None
        chat_id = chat_id_for(self._update)
        if message_id is None or chat_id is None:
            return
        try:
            await self._context.bot.delete_message(
                chat_id=chat_id, message_id=message_id
            )
            return
        except TelegramError as exc:
            LOGGER.info(
                "long-text progress delete skipped error_type=%s",
                safe_error_type(exc),
            )
        try:
            await self._context.bot.edit_message_text(
                chat_id=chat_id,
                message_id=message_id,
                text="（翻译中断）" if failed else "（翻译完成）",
            )
        except TelegramError as exc:
            LOGGER.info(
                "long-text progress final edit skipped error_type=%s",
                safe_error_type(exc),
            )


async def _translation_command(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    *,
    usage_notice: str,
) -> None:
    message = update.effective_message
    if not message:
        return
    # Inline text wins; otherwise fall back to the replied-to message's content.
    parsed, text_start = _parse_translation_input(message, context.args)
    request = _translation_request(update, parsed, text_start)
    actor = await _translation_actor_or_reject(update, context)
    if actor is None:
        return
    if parsed.direction_error:
        await _reply_direction_usage(update, context)
        return
    if actor.rate_limited and not _consume_rate_limit(update, context):
        await reply_to_user(update, THROTTLE_NOTICE)
        return
    if not request.text:
        await reply_to_user(update, usage_notice)
        return
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    core_backend = context.application.bot_data.get(CORE_BACKEND_KEY)
    input_limit = _translation_input_limit(config, request, actor)
    progress = _LongTextProgress(update, context)
    try:
        if isinstance(core_backend, HttpCoreBackend):
            translated = await _http_translation_reply(
                core_backend, request, input_limit=input_limit, progress=progress
            )
        else:
            service: TermService = context.application.bot_data[SERVICE_KEY]
            translator: SentenceTranslator = context.application.bot_data[TRANSLATOR_KEY]
            translated = await telegram_translation_reply(
                service,
                translator,
                request,
                input_limit=input_limit,
                progress=progress,
            )
    except BaseException:
        # Cleanup is best-effort and must never mask the original error
        # (including a cancellation, where the next await may cancel again).
        try:
            await progress.finish(failed=True)
        except BaseException:
            LOGGER.info("long-text progress cleanup failed")
        raise
    await progress.finish()
    if not await _passes_delivery_gate(update, context):
        LOGGER.info(
            "translation reply skipped: authorization changed before delivery "
            "chat=%s incoming_message=%s",
            redact_id(chat_id_for(update)),
            redact_id(getattr(message, "message_id", None)),
        )
        return
    offer = review_bot.offer_translation_review(
        update,
        context,
        source=request.text,
        target=translated.review_target,
        direction=translated.review_direction,
        dictionary_miss=translated.dictionary_miss,
    )
    sent = await reply_to_user(
        update,
        translated.text,
        parse_mode=translated.parse_mode,
        # A flood-wait can outlive a /revoke or /public off; re-check before
        # the retry actually delivers the translation.
        retry_gate=lambda: _passes_delivery_gate(update, context),
        reply_markup=offer.markup if offer is not None else None,
    )
    if offer is not None:
        review_bot.attach_sent_messages(offer, sent)


async def public_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Admin-only switch: open translate commands to all group members, or
    restrict them back to admins. Works in groups only.

    Subcommands: on | off | status (empty = status). The /public command
    itself ALWAYS requires admin — public mode does not unlock it, so a
    non-admin can never flip it back off.
    """
    message = update.effective_message
    if not message:
        return
    if not is_group_chat(update):
        await reply_to_user(update, PUBLIC_ONLY_GROUPS_NOTICE)
        return
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    # Fresh admin check (no cache): a control-plane toggle must not honor a
    # stale positive verdict left by a just-demoted/removed admin.
    if not await _is_group_admin(update, context, use_cache=False):
        # Re-use the reject limiter so non-admin /public spam can't flood the
        # chat or starve translation budget; respect the silent override.
        if not config.tr_reject_silent and _consume_reject_limit(update, context):
            await reply_to_user(update, PUBLIC_REJECT_NOTICE)
        return
    # Deliberately NOT gated by the translation rate limiter: an admin must
    # always be able to close a busy/spammed public chat even when the per-chat
    # translation budget is exhausted.
    chat = update.effective_chat
    settings: ChatSettings = context.application.bot_data[CHAT_SETTINGS_KEY]
    arg = context.args[0].strip().lower() if context.args else ""
    if arg in {"on", "open", "enable"}:
        if await _persist_public(update, settings, chat.id, True):
            await reply_to_user(update, PUBLIC_ENABLED_NOTICE)
    elif arg in {"off", "close", "disable"}:
        if await _persist_public(update, settings, chat.id, False):
            await reply_to_user(update, PUBLIC_DISABLED_NOTICE)
    elif arg in {"", "status"}:
        await reply_to_user(
            update,
            PUBLIC_STATUS_ON if settings.is_public(chat.id) else PUBLIC_STATUS_OFF,
        )
    else:
        await reply_to_user(update, PUBLIC_USAGE_NOTICE)


async def _persist_public(
    update: Update, settings: ChatSettings, chat_id: int, value: bool
) -> bool:
    """Persist a public-mode change and surface storage failures.

    ChatSettings applies operation-specific fail-closed memory semantics before
    an error reaches this boundary; the command reports failure either way.
    """
    try:
        settings.set_public(chat_id, value)
        return True
    except ChatSettingsDurabilityError as exc:
        LOGGER.warning(
            "settings durability uncertain on /public error_type=%s",
            safe_error_type(exc),
        )
        await reply_to_user(update, SETTINGS_DURABILITY_UNCERTAIN_NOTICE)
        return False
    except OSError as exc:
        LOGGER.warning(
            "settings save failed on /public error_type=%s", safe_error_type(exc)
        )
        await reply_to_user(
            update,
            SETTINGS_SAVE_FAILED_NOTICE
            if value
            else SETTINGS_DENY_NOT_PERSISTED_NOTICE,
        )
        return False


def _chat_member_is_in(member) -> bool:
    """Whether a ChatMember object means the bot is actually IN the chat.

    RESTRICTED can be is_member True (in the chat) or False (not in it), so it
    must be classified by is_member rather than status alone; the other "in"
    statuses imply membership and left/kicked imply non-membership.
    """
    status = getattr(member, "status", None)
    if status in {ChatMember.MEMBER, ChatMember.ADMINISTRATOR, ChatMember.OWNER}:
        return True
    if status == ChatMember.RESTRICTED:
        return bool(getattr(member, "is_member", False))
    return False


def _is_owner(update: Update, config: BotConfig) -> bool:
    """True iff the sender is the configured bot owner (fail-closed when unset)."""
    user = update.effective_user
    return (
        user is not None
        and config.owner_user_id is not None
        and user.id == config.owner_user_id
    )


def _bot_added_to_chat(update: Update) -> bool:
    """True only on the genuine 'added' edge: the bot went from not-a-member to
    a-member.

    Membership is computed with is_member (a RESTRICTED member can be a
    non-member), so a restricted-non-member -> member transition counts as an
    add and a left -> restricted-non-member transition does not. Promotions,
    demotions, and removals inside a chat the bot already belongs to do NOT
    count — this protects an already-joined authorized group from being
    auto-left on an unrelated status change.
    """
    cmu = getattr(update, "my_chat_member", None)
    if cmu is None:
        return False
    return not _chat_member_is_in(cmu.old_chat_member) and _chat_member_is_in(
        cmu.new_chat_member
    )


async def _leave_chat_quietly(
    context: ContextTypes.DEFAULT_TYPE, chat_id: int
) -> None:
    """leave_chat that never raises — the bot may already be absent from the
    target chat (e.g. /revoke <id> for a chat it is not currently in)."""
    try:
        await context.bot.leave_chat(chat_id)
    except TelegramError as exc:
        LOGGER.warning(
            "leave_chat failed chat=%s error_type=%s",
            redact_id(chat_id),
            safe_error_type(exc),
        )


class _PersistenceOutcome(Enum):
    PERSISTED = "persisted"
    DURABILITY_UNCERTAIN = "durability-uncertain"
    FAILED = "failed"


def _try_persist(action, chat_id: int) -> _PersistenceOutcome:
    """Run a settings mutation and classify its commit visibility.

    A durability error means replace succeeded and the candidate is visible,
    while a normal OSError means the mutation did not reach that guarantee.
    """
    try:
        action(chat_id)
        return _PersistenceOutcome.PERSISTED
    except ChatSettingsDurabilityError as exc:
        LOGGER.warning(
            "settings durability uncertain chat=%s error_type=%s",
            redact_id(chat_id),
            safe_error_type(exc),
        )
        return _PersistenceOutcome.DURABILITY_UNCERTAIN
    except OSError as exc:
        LOGGER.warning(
            "settings write failed chat=%s error_type=%s",
            redact_id(chat_id),
            safe_error_type(exc),
        )
        return _PersistenceOutcome.FAILED


async def my_chat_member_handler(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    """Group authorization gate. When the bot is added to a chat that is not on
    the allowlist and was not added by the owner, send a bilingual notice then
    leave. Owner-added chats auto-authorize and stay; already-authorized chats
    stay silently."""
    if not _bot_added_to_chat(update):
        return
    chat = update.effective_chat
    if chat is None or chat.type not in {"group", "supergroup", "channel"}:
        return
    settings: ChatSettings = context.application.bot_data[CHAT_SETTINGS_KEY]
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    adder = getattr(update.my_chat_member, "from_user", None)
    if (
        config.owner_user_id is not None
        and adder is not None
        and adder.id == config.owner_user_id
    ):
        outcome = _try_persist(settings.allow, chat.id)
        if outcome is _PersistenceOutcome.FAILED:
            # Could not persist the authorization (disk full / read-only). Fail
            # closed: leave rather than stay in a chat we cannot remember
            # authorizing. The owner can re-add once the file is writable.
            LOGGER.warning(
                "owner-add authorization could not be persisted, leaving chat=%s",
                redact_id(chat.id),
            )
            await _leave_chat_quietly(context, chat.id)
            return
        if outcome is _PersistenceOutcome.DURABILITY_UNCERTAIN:
            LOGGER.warning(
                "owner-add authorization visible but durability uncertain chat=%s",
                redact_id(chat.id),
            )
            try:
                await context.bot.send_message(
                    chat.id, SETTINGS_DURABILITY_UNCERTAIN_NOTICE
                )
            except TelegramError as exc:
                LOGGER.warning(
                    "owner-add durability notice failed error_type=%s",
                    safe_error_type(exc),
                )
        LOGGER.info(
            "added by owner; chat authorized chat=%s type=%s",
            redact_id(chat.id),
            chat.type,
        )
        return
    if settings.is_allowed(chat.id):
        LOGGER.info(
            "added to authorized chat chat=%s type=%s", redact_id(chat.id), chat.type
        )
        return
    LOGGER.info(
        "added to unauthorized chat, leaving chat=%s type=%s",
        redact_id(chat.id),
        chat.type,
    )
    try:
        await context.bot.send_message(chat.id, UNAUTHORIZED_GROUP_NOTICE)
    except TelegramError as exc:
        LOGGER.warning(
            "unauthorized-leave notice failed error_type=%s", safe_error_type(exc)
        )
    await _leave_chat_quietly(context, chat.id)


def _grant_success_text(chat_id: int, *, current_chat: bool) -> str:
    heading = (
        "已授权本群\nThis chat is granted."
        if current_chat
        else "已授权\nGranted."
    )
    return f"{heading}\n\n{chat_id}"


def _grant_list_text(chat_ids: list[int]) -> str:
    body = "\n".join(str(cid) for cid in chat_ids) if chat_ids else "（空）"
    return (
        f"授权名单 · {len(chat_ids)}\n"
        f"Granted chats\n"
        f"\n"
        f"{body}\n"
        f"\n"
        f"{GRANT_USAGE}"
    )


async def grant_command(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    """Owner-only: add a chat to the group authorization allowlist. In a group,
    /grant allows the current chat; in private, /grant <chat_id> allows
    by id and /grant (or 'list') shows the list. Non-owners get no reply."""
    message = update.effective_message
    if not message:
        return
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    if not _is_owner(update, config):
        return  # owner-only; does not advertise itself to others
    settings: ChatSettings = context.application.bot_data[CHAT_SETTINGS_KEY]
    arg = context.args[0].strip().lower() if context.args else ""
    if is_group_chat(update) and not arg:
        cid = update.effective_chat.id
        outcome = _try_persist(settings.allow, cid)
        if outcome is _PersistenceOutcome.FAILED:
            await reply_to_user(update, SETTINGS_SAVE_FAILED_NOTICE)
            return
        if outcome is _PersistenceOutcome.DURABILITY_UNCERTAIN:
            await reply_to_user(update, SETTINGS_DURABILITY_UNCERTAIN_NOTICE)
            return
        await reply_to_user(update, _grant_success_text(cid, current_chat=True))
        return
    if arg in {"", "list"}:
        await reply_to_user(update, _grant_list_text(settings.allowed_chats()))
        return
    try:
        target = int(arg)
    except ValueError:
        await reply_to_user(update, GRANT_USAGE)
        return
    outcome = _try_persist(settings.allow, target)
    if outcome is _PersistenceOutcome.FAILED:
        await reply_to_user(update, SETTINGS_SAVE_FAILED_NOTICE)
        return
    if outcome is _PersistenceOutcome.DURABILITY_UNCERTAIN:
        await reply_to_user(update, SETTINGS_DURABILITY_UNCERTAIN_NOTICE)
        return
    await reply_to_user(update, _grant_success_text(target, current_chat=False))


async def revoke_command(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    """Owner-only: remove a chat from the allowlist AND make the bot leave it,
    so revoking actually stops service (the allowlist otherwise only gates
    joining). In a group, /revoke targets the current chat; in private,
    /revoke <chat_id> targets by id. Non-owners get no reply."""
    message = update.effective_message
    if not message:
        return
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    if not _is_owner(update, config):
        return
    settings: ChatSettings = context.application.bot_data[CHAT_SETTINGS_KEY]
    arg = context.args[0].strip().lower() if context.args else ""
    if is_group_chat(update) and not arg:
        cid = update.effective_chat.id
        outcome = _try_persist(settings.disallow, cid)
        if outcome is _PersistenceOutcome.PERSISTED:
            note = f"已撤销本群授权并退出本群（chat_id={cid}）\nRevoked; leaving this chat (chat_id={cid})."
        elif outcome is _PersistenceOutcome.DURABILITY_UNCERTAIN:
            note = (
                f"撤销已应用但持久性不确定，仍退出本群（chat_id={cid}）；请稍后重试确认。\n"
                f"Revocation is visible but durability is uncertain; leaving anyway (chat_id={cid}) — retry later."
            )
        else:
            note = (
                f"未能保存撤销，仍退出本群（chat_id={cid}）；请稍后重试 /revoke。\n"
                f"Couldn't persist the de-authorization; leaving anyway (chat_id={cid}) — please re-run /revoke later."
            )
        # Best-effort reply BEFORE leaving (the bot cannot post once it leaves);
        # the leave MUST still run even if the reply fails.
        try:
            await reply_to_user(update, note)
        except TelegramError as exc:
            LOGGER.warning(
                "revoke confirmation reply failed chat=%s error_type=%s",
                redact_id(cid),
                safe_error_type(exc),
            )
        await _leave_chat_quietly(context, cid)
        return
    try:
        target = int(arg)
    except ValueError:
        await reply_to_user(update, REVOKE_USAGE)
        return
    outcome = _try_persist(settings.disallow, target)
    await _leave_chat_quietly(context, target)
    if outcome is _PersistenceOutcome.PERSISTED:
        note = f"已撤销并退出 / Revoked and left chat_id={target}"
    elif outcome is _PersistenceOutcome.DURABILITY_UNCERTAIN:
        note = (
            "撤销已应用但持久性不确定；已退出，请稍后重试确认 / "
            f"Revocation is visible but durability is uncertain; left chat_id={target}, retry later."
        )
    else:
        note = (
            "已退出但未能保存撤销，请稍后重试 / "
            f"Left, but couldn't persist; re-run /revoke later (chat_id={target})."
        )
    await reply_to_user(update, note)


async def help_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """List the commands and who may use them. `/start` answers the same way.

    Informational only: no auth gate, no throttle, no state write, zero LLM
    calls. The text is a constant, so it cannot disclose chat data.
    """
    if update.effective_message is None:
        return
    await reply_to_user(update, HELP_TEXT)


async def about_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Read-only diagnostics: data source, pinned commit, term count, limits.

    No auth gate (anyone may ask), no throttle, zero LLM calls.
    """
    message = update.effective_message
    if not message:
        return
    service: TermService | None = context.application.bot_data.get(SERVICE_KEY)
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    remote_meta: CoreMeta | None = None
    core_backend = context.application.bot_data.get(CORE_BACKEND_KEY)
    if isinstance(core_backend, HttpCoreBackend):
        try:
            remote_meta = await core_backend.probe_capabilities()
        except CoreBackendError:
            remote_meta = core_backend.cached_meta
    await reply_to_user(update, _about_text(service, config, remote_meta=remote_meta))


UNKNOWN_DELIVERY_USAGE = (
    "用法 / Usage (owner or authorized group admin):\n"
    "/status unknown [list] — 查看未知投递记录 / list unknown deliveries\n"
    "/status unknown discard [chat_id] <message_id> — 显式丢弃未知记录 / discard record\n"
    "/status unknown resend [message_id] — 在群内回复原帖以显式重发 / reply to original post to resend"
)


async def _unknown_deliveries_command(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    """Admin-gated inspection and explicit resend/discard of DELIVERY_UNKNOWN records."""
    message = update.effective_message
    if not message:
        return
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    settings: ChatSettings = context.application.bot_data[CHAT_SETTINGS_KEY]
    is_owner = _is_owner(update, config)
    chat = update.effective_chat
    current_chat_id = chat.id if chat is not None else None
    if not is_owner:
        if not is_group_chat(update) or current_chat_id is None:
            return
        if not settings.is_allowed(current_chat_id):
            return
        # Fresh admin verification (no cache): revoked admins must be rejected.
        if not await _is_group_admin(update, context, use_cache=False):
            return

    queue = context.application.bot_data.get(CHANNEL_QUEUE_KEY)
    if not isinstance(queue, ChannelTaskQueue):
        await reply_to_user(
            update,
            "当前没有未知投递记录 / No unknown delivery records.",
        )
        return

    sub_args = [arg.strip() for arg in (context.args or [])[1:] if arg.strip()]
    action = sub_args[0].lower() if sub_args else "list"
    rest = sub_args[1:] if sub_args else []

    if action == "reset-corrupt":
        if not is_owner:
            return
        ok, status = queue.reset_corrupt_persistence(backup=True)
        if not ok:
            if status == "not_corrupt":
                await reply_to_user(
                    update,
                    "队列持久化文件当前正常，无需重置。\n"
                    "Queue persistence is healthy; no reset needed.",
                )
            else:
                await reply_to_user(
                    update,
                    f"重置损坏的持久化文件失败（{status}），原文件已保留且投递仍处于锁定状态。\n"
                    f"Failed to reset corrupt persistence ({status}); original file kept and delivery stays locked.",
                )
            return
        await reply_to_user(
            update,
            "已备份原损坏队列文件并重置队列，频道投递锁定已解除。\n"
            "Corrupt queue file backed up and queue reset; channel delivery lock cleared.",
        )
        return

    if queue.is_persistence_corrupt():
        err_code = queue.persistence_error() or "persistence_corrupt"
        if is_owner:
            await reply_to_user(
                update,
                f"频道队列持久化文件损坏（{err_code}），为防止重复投递已锁定所有频道投递且未覆盖原文件。"
                "请先核查/备份持久化文件，确认后可发送 /status unknown reset-corrupt 备份并重置队列。\n"
                f"Channel queue persistence is corrupt ({err_code}); all channel deliveries are fail-closed "
                "and the original file was preserved. Inspect it, then run /status unknown reset-corrupt.",
            )
        else:
            await reply_to_user(
                update,
                "频道队列持久化状态异常，已暂停频道自动投递，请联系 bot 主人核查。\n"
                "Channel queue persistence is locked due to a storage error; contact the bot owner.",
            )
        return

    if action == "list":
        scope_chat_id = None if (is_owner and not is_group_chat(update)) else current_chat_id
        if is_owner and rest:
            if rest[0].lower() == "all":
                scope_chat_id = None
            else:
                try:
                    scope_chat_id = int(rest[0])
                except ValueError:
                    await reply_to_user(update, UNKNOWN_DELIVERY_USAGE)
                    return
        records = queue.list_delivery_unknown(chat_id=scope_chat_id)
        qstats = queue.stats()
        if not records:
            if is_owner:
                await reply_to_user(
                    update,
                    f"当前没有未知投递记录（总计 {qstats.delivery_unknown}/{qstats.unknown_cap}）。\n"
                    f"No unknown delivery records (total {qstats.delivery_unknown}/{qstats.unknown_cap}).",
                )
            else:
                await reply_to_user(
                    update,
                    "当前本群没有未知投递记录。\n"
                    "No unknown delivery records for this chat.",
                )
            return
        now = queue._clock()
        if is_owner:
            header = f"未知投递记录 · {len(records)}（总计 {qstats.delivery_unknown}/{qstats.unknown_cap}）"
        else:
            header = f"本群未知投递记录 · {len(records)}"
        lines = [
            header,
            "Unknown deliveries (body never stored):",
        ]
        for index, rec in enumerate(records[:20], start=1):
            remaining = max(0, int(rec.expires_at - now))
            kind = "edit" if rec.is_edit else "post"
            if is_owner and scope_chat_id is None:
                lines.append(
                    f"{index}. chat={rec.chat_id} msg={rec.message_id} "
                    f"kind={kind} reason={rec.reason} ttl={remaining}s"
                )
            else:
                lines.append(
                    f"{index}. msg={rec.message_id} "
                    f"kind={kind} reason={rec.reason} ttl={remaining}s"
                )
        if len(records) > 20:
            lines.append(f"... 共 {len(records)} 条 / {len(records)} total")
        lines.append("")
        lines.append(UNKNOWN_DELIVERY_USAGE)
        await reply_to_user(update, "\n".join(lines))
        return

    replied = getattr(message, "reply_to_message", None)

    def _resolve_target() -> tuple[int | None, int | None, str | None]:
        if len(rest) == 0:
            if replied is not None and current_chat_id is not None:
                return current_chat_id, getattr(replied, "message_id", None), None
            return None, None, UNKNOWN_DELIVERY_USAGE
        if len(rest) == 1:
            if not is_group_chat(update) or current_chat_id is None:
                return None, None, UNKNOWN_DELIVERY_USAGE
            try:
                return current_chat_id, int(rest[0]), None
            except ValueError:
                return None, None, UNKNOWN_DELIVERY_USAGE
        if len(rest) == 2:
            try:
                req_chat_id = int(rest[0])
                req_msg_id = int(rest[1])
            except ValueError:
                return None, None, UNKNOWN_DELIVERY_USAGE
            if not is_owner and req_chat_id != current_chat_id:
                return None, None, "无权操作其他群的未知投递记录 / Cannot manage another chat."
            return req_chat_id, req_msg_id, None
        return None, None, UNKNOWN_DELIVERY_USAGE

    if action == "discard":
        target_chat_id, target_msg_id, err = _resolve_target()
        if err is not None or target_chat_id is None or target_msg_id is None:
            await reply_to_user(update, err or UNKNOWN_DELIVERY_USAGE)
            return
        ok, status = queue.discard_delivery_unknown(target_chat_id, target_msg_id)
        if not ok:
            if status == "persist_failed":
                await reply_to_user(
                    update,
                    "丢弃失败：持久化写入失败，状态未更改。\n"
                    "Discard failed: persistence write failed (state unchanged).",
                )
            else:
                await reply_to_user(
                    update,
                    f"未找到未知投递记录（msg={target_msg_id}）。\n"
                    f"Unknown delivery record not found (msg={target_msg_id}).",
                )
            return
        if is_owner:
            qstats = queue.stats()
            await reply_to_user(
                update,
                f"已显式丢弃未知投递记录（msg={target_msg_id}），当前剩余 {qstats.delivery_unknown}/{qstats.unknown_cap}。\n"
                f"Discarded unknown delivery record (msg={target_msg_id}); remaining {qstats.delivery_unknown}/{qstats.unknown_cap}.",
            )
        else:
            chat_remaining = len(queue.list_delivery_unknown(chat_id=current_chat_id))
            await reply_to_user(
                update,
                f"已显式丢弃本群未知投递记录（msg={target_msg_id}），本群剩余 {chat_remaining} 条。\n"
                f"Discarded unknown delivery record (msg={target_msg_id}); {chat_remaining} remaining in this chat.",
            )
        return

    if action == "resend":
        target_chat_id, target_msg_id, err = _resolve_target()
        if err is not None or target_chat_id is None or target_msg_id is None:
            await reply_to_user(update, err or UNKNOWN_DELIVERY_USAGE)
            return
        if not settings.is_allowed(target_chat_id):
            await reply_to_user(
                update,
                "目标群未授权，无法重发。\nTarget chat is not authorized.",
            )
            return
        rec = queue.get_delivery_unknown(target_chat_id, target_msg_id)
        if rec is None:
            await reply_to_user(
                update,
                f"未找到未知投递记录（msg={target_msg_id}），未发送。\n"
                f"Unknown delivery record not found (msg={target_msg_id}); nothing sent.",
            )
            return
        if (
            not is_group_chat(update)
            or current_chat_id != target_chat_id
            or replied is None
            or getattr(replied, "message_id", None) != target_msg_id
        ):
            await reply_to_user(
                update,
                "未知投递记录不保存帖子正文，无法自动重发。请在目标群内回复原频道帖发送 "
                "/status unknown resend 以显式重发，或使用 /status unknown discard 丢弃。\n"
                "Unknown records do not store message text. Reply to the original channel post "
                "in the group with /status unknown resend, or discard it with /status unknown discard.",
            )
            return
        outcome = await resend_unknown_channel_post(
            context,
            chat_id=target_chat_id,
            chat_type=chat.type if chat is not None else "supergroup",
            target_message=replied,
        )
        if outcome.kind == "delivered":
            await reply_to_user(
                update,
                f"显式重发已完成（msg={target_msg_id}）。\n"
                f"Explicit resend completed (msg={target_msg_id}).",
            )
        elif outcome.kind == "uncertain_delivery":
            await reply_to_user(
                update,
                f"显式重发结果仍未知（reason={outcome.reason}），记录已保留，不会自动重发。\n"
                f"Explicit resend outcome is still unknown (reason={outcome.reason}); record kept.",
            )
        else:
            await reply_to_user(
                update,
                f"显式重发未完成（kind={outcome.kind}, reason={outcome.reason}），未知记录已保留。\n"
                f"Explicit resend did not complete (kind={outcome.kind}, reason={outcome.reason}); record kept.",
            )
        return

    await reply_to_user(update, UNKNOWN_DELIVERY_USAGE)


async def status_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    """Owner-only runtime status (plus admin-gated /status unknown management)."""
    message = update.effective_message
    if not message:
        return
    if context.args and context.args[0].strip().lower() == "unknown":
        await _unknown_deliveries_command(update, context)
        return
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    if not _is_owner(update, config):
        return
    service: TermService | None = context.application.bot_data.get(SERVICE_KEY)
    settings: ChatSettings = context.application.bot_data[CHAT_SETTINGS_KEY]
    reply_index: ChannelReplyIndex = context.application.bot_data[
        CHANNEL_REPLY_INDEX_KEY
    ]
    channel_runtime = context.application.bot_data.get(CHANNEL_RUNTIME_KEY)
    if not isinstance(channel_runtime, ChannelRuntime):
        channel_runtime = ChannelRuntime(
            max_active=config.llm_max_concurrency,
            max_pending=config.channel_max_pending,
            llm_calls_per_minute=config.channel_llm_calls_per_minute,
        )
        context.application.bot_data[CHANNEL_RUNTIME_KEY] = channel_runtime
    channel_queue = context.application.bot_data.get(CHANNEL_QUEUE_KEY)
    if not isinstance(channel_queue, ChannelTaskQueue):
        channel_queue = None
    core_backend = context.application.bot_data.get(CORE_BACKEND_KEY)
    backend_kind = getattr(core_backend, "backend_kind", "local")
    remote_meta: CoreMeta | None = None
    if isinstance(core_backend, HttpCoreBackend):
        try:
            remote_meta = await core_backend.probe_capabilities()
        except CoreBackendError:
            remote_meta = core_backend.cached_meta
    await reply_to_user(
        update,
        _status_text(
            service,
            config,
            settings,
            reply_index,
            channel_runtime,
            channel_queue=channel_queue,
            backend_kind=backend_kind,
            remote_meta=remote_meta,
        ),
    )


def _about_text(
    service: TermService | None,
    config: BotConfig,
    *,
    remote_meta: CoreMeta | None = None,
) -> str:
    if remote_meta is not None:
        profile = remote_meta.source_profile or "unknown"
        commit = remote_meta.source_commit or "unknown (not recorded in DB)"
        term_count = remote_meta.term_count
        llm = "configured" if remote_meta.llm_configured else "not configured"
        source = profile
    elif service is not None:
        meta = service.metadata()
        profile = meta.get("source_profile") or "unknown"
        repo = meta.get("source_repo_url")
        commit = meta.get("wutheringdata_commit") or "unknown (not recorded in DB)"
        source = f"{profile} ({repo})" if repo else profile
        term_count = service.term_count()
        llm = "configured" if llm_configured() else "not configured"
    else:
        source = "unavailable (Core HTTP unreachable)"
        commit = "unknown"
        term_count = 0
        llm = "unknown"
    return (
        "wuwaterm /about\n"
        f"Data source: {source}\n"
        f"Pinned commit: {commit}\n"
        f"Dictionary terms: {term_count}\n"
        f"Rate limit: {config.rate_limit_per_minute}/min per chat\n"
        f"LLM: {llm}"
    )


def _status_text(
    service: TermService | None,
    config: BotConfig,
    settings: ChatSettings,
    reply_index: ChannelReplyIndex,
    channel_runtime: ChannelRuntime,
    *,
    channel_queue: ChannelTaskQueue | None = None,
    backend_kind: str = "local",
    remote_meta: CoreMeta | None = None,
) -> str:
    remote_lines = ""
    if remote_meta is not None:
        commit = remote_meta.source_commit or "unknown"
        profile = remote_meta.source_profile or "unknown"
        term_count = remote_meta.term_count
        llm = "yes" if remote_meta.llm_configured else "no"
        caps_summary = ",".join(sorted(remote_meta.capabilities)) or "none"
        remote_lines = f"Core service version: {remote_meta.service_version}\n"
        if remote_meta.dictionary_revision:
            remote_lines += f"Core dictionary revision: {remote_meta.dictionary_revision}\n"
        remote_lines += f"Core capabilities: {caps_summary}\n"
    elif service is not None:
        meta = service.metadata()
        commit = meta.get("wutheringdata_commit") or "unknown"
        profile = meta.get("source_profile") or "unknown"
        term_count = service.term_count()
        llm = "yes" if llm_configured() else "no"
    else:
        commit = "unknown"
        profile = "unknown"
        term_count = 0
        llm = "unknown"
    short_commit = commit[:12] if re.fullmatch(r"[0-9a-f]{40}", commit) else commit
    channel_auto = "on" if config.channel_autotranslate else "off"
    tracked_channel_posts = reply_index.entry_count()
    reply_index_persistence = "on" if reply_index.persistence_enabled() else "off"
    channel_snapshot = channel_runtime.snapshot()
    channel_outcomes = ",".join(
        f"{key}={value}" for key, value in channel_snapshot.outcomes.items()
    ) or "none"
    skipped = {
        key.split(":", 1)[1]: value
        for key, value in channel_snapshot.outcomes.items()
        if key.startswith("skipped:")
    }
    skipped_llm_budget = skipped.get("llm_budget", 0)
    skipped_queue_full = skipped.get("queue_full", 0)
    skipped_other = sum(
        count
        for reason, count in skipped.items()
        if reason not in ("llm_budget", "queue_full")
    )
    if channel_queue is not None:
        qstats = channel_queue.stats()
        queue_persist = "on" if qstats.persistence_enabled else "off"
        if not qstats.persistence_enabled:
            queue_persist_health = "not configured"
        elif qstats.persistence_corrupt:
            queue_persist_health = f"corrupt ({qstats.persistence_error})"
        else:
            queue_persist_health = "ok"
        unknown_reasons = (
            ",".join(f"{name}={count}" for name, count in qstats.unknown_reasons)
            or "none"
        )
        unknown_full = "yes" if qstats.unknown_full else "no"
        queue_unknown = f"{qstats.delivery_unknown}/{qstats.unknown_cap}"
        queue_failed = qstats.failed
        queue_lines = (
            f"Channel queue persistence: {queue_persist}\n"
            f"Channel queue persistence health: {queue_persist_health}\n"
            f"Channel queue pending: {qstats.pending}\n"
            f"Channel queue in-flight: {qstats.in_flight}\n"
            f"Channel queue translating: {qstats.translating}\n"
            f"Channel queue delivering: {qstats.delivering}\n"
            f"Channel queue completed: {qstats.completed}\n"
            f"Channel queue delivery unknown: {queue_unknown}\n"
            f"Channel queue delivery unknown full: {unknown_full}\n"
            f"Channel queue delivery unknown reasons: {unknown_reasons}\n"
            f"Channel queue dropped unknown cap: {qstats.dropped_unknown_cap}\n"
            f"Channel queue dropped persistence locked: {qstats.dropped_persistence_locked}\n"
            f"Channel queue failed: {queue_failed}\n"
            f"Channel queue expired: {qstats.expired}"
        )
    else:
        queue_unknown = f"0/{config.channel_queue_unknown_max_size}"
        queue_failed = 0
        queue_lines = (
            "Channel queue persistence: off\n"
            "Channel queue persistence health: not configured\n"
            "Channel queue pending: 0\n"
            "Channel queue in-flight: 0\n"
            "Channel queue translating: 0\n"
            "Channel queue delivering: 0\n"
            "Channel queue completed: 0\n"
            f"Channel queue delivery unknown: {queue_unknown}\n"
            "Channel queue delivery unknown full: no\n"
            "Channel queue delivery unknown reasons: none\n"
            "Channel queue dropped unknown cap: 0\n"
            "Channel queue dropped persistence locked: 0\n"
            "Channel queue failed: 0\n"
            "Channel queue expired: 0"
        )
    runtime_lines = (
        f"Core backend: {backend_kind}\n"
        f"{remote_lines}"
        f"Dictionary terms: {term_count}\n"
        f"Data profile: {profile}\n"
        f"Data commit: {short_commit}\n"
        f"LLM configured: {llm}\n"
        f"Authorized chats: {settings.allowed_count()}\n"
        f"Public chats: {settings.public_count()}\n"
        f"Rate limit: {config.rate_limit_per_minute}/min per chat\n"
        f"Public LLM input limit: {LLM_INPUT_CHAR_LIMIT}\n"
        f"Trusted/channel text limit: {config.channel_text_limit}\n"
        f"Trusted/channel caption limit: {config.channel_caption_limit}\n"
        f"Telegram reply limit: {TELEGRAM_TEXT_MESSAGE_LIMIT}"
    )
    delivery_lines = (
        f"Channel autotranslate: {channel_auto}\n"
        f"Tracked channel posts: {tracked_channel_posts}\n"
        f"Channel translation active: {channel_snapshot.active}\n"
        f"Channel translation pending: {channel_snapshot.pending}\n"
        f"Channel translation high-water: {channel_snapshot.high_water}\n"
        f"Channel translation outcomes: {channel_outcomes}\n"
        f"Channel skip reasons: llm_budget={skipped_llm_budget} "
        f"queue_full={skipped_queue_full} other={skipped_other}\n"
        f"Channel reply persistence: {reply_index_persistence}\n"
        f"Channel reply load failures: {reply_index.load_failure_count()}\n"
        f"Channel reply last load: {_reply_index_last_load_status(reply_index)}\n"
        f"Channel reply save failures: {reply_index.save_failure_count()}\n"
        f"Channel reply last save: {_reply_index_last_save_status(reply_index)}"
    )
    storage_lines = (
        f"{queue_lines}\n"
        f"Channel pending cap: {config.channel_max_pending}\n"
        f"Channel LLM call budget: {config.channel_llm_calls_per_minute}/min"
    )
    return (
        "wuwaterm /status\n"
        f"Key numbers: active {channel_snapshot.active} · "
        f"pending {channel_snapshot.pending} · "
        f"unknown deliveries {queue_unknown} · "
        f"skipped llm_budget={skipped_llm_budget} queue_full={skipped_queue_full} · "
        f"queue failed {queue_failed}\n"
        "\n"
        "运行概况 / Runtime\n"
        f"{runtime_lines}\n"
        "\n"
        "频道投递与跳过 / Channel delivery\n"
        f"{delivery_lines}\n"
        "\n"
        "队列与存储健康 / Queue & storage\n"
        f"{storage_lines}"
    )


def _reply_index_last_load_status(reply_index: ChannelReplyIndex) -> str:
    if not reply_index.persistence_enabled():
        return "not configured"
    last_load = reply_index.last_load_succeeded()
    if last_load is None:
        return "not attempted"
    return "ok" if last_load else "failed"


def _reply_index_last_save_status(reply_index: ChannelReplyIndex) -> str:
    if not reply_index.persistence_enabled():
        return "not configured"
    last_save = reply_index.last_save_succeeded()
    if last_save is None:
        return "not attempted"
    if last_save and reply_index.last_save_durable() is False:
        return "durability uncertain"
    return "ok" if last_save else "failed"


def _telegram_text(outcome: TranslationOutcome) -> str:
    """Telegram wording for a protocol-neutral outcome.

    The reply is the translation alone: a dictionary miss is an internal
    signal (it offers the ``/kb`` lookup button) and never a technical tail on
    text the user wants to read or forward.
    """
    return outcome.text


def _telegram_reply(outcome: TranslationOutcome) -> TranslationReply:
    text = _telegram_text(outcome)
    review_target: str | None = None
    review_direction: str | None = None
    if outcome.kind == KIND_LLM and outcome.text.strip():
        review_target = (
            _strip_telegram_html(outcome.text) if outcome.markup_used else outcome.text
        ).strip()
        review_direction = outcome.direction
    if outcome.markup_used:
        if _validate_telegram_html(text):
            return TranslationReply(
                text,
                "HTML",
                review_target=review_target,
                review_direction=review_direction,
                dictionary_miss=outcome.dictionary_miss,
            )
        return TranslationReply(
            _strip_telegram_html(text),
            review_target=review_target,
            review_direction=review_direction,
            dictionary_miss=outcome.dictionary_miss,
        )
    return TranslationReply(
        text,
        review_target=review_target,
        review_direction=review_direction,
        dictionary_miss=outcome.dictionary_miss,
    )


def _telegram_markup_translator(translator: SentenceTranslator):
    """Adapter hook: translate Telegram HTML with its markup preserved."""

    async def translate_markup(
        markup: str, *, to_chinese: bool, before_llm_call=None
    ) -> MarkupTranslation:
        if not llm_configured():
            # Without an LLM there is no markup-preserving call to make; the
            # plain path yields exactly the same term-locked text.
            return MarkupTranslation(fallback_to_plain=True)
        try:
            translated = await translate_html_async(
                translator, markup, to_chinese=to_chinese,
                before_llm_call=before_llm_call,
            )
        except LLMTranslationError as exc:
            reason = getattr(exc, "reason", "translation_unavailable")
            LOGGER.warning("tr html translation failed reason=%s", reason)
            if reason not in HTML_CONTENT_FAILURE_REASONS:
                return MarkupTranslation(
                    message=exc.user_message,
                    error_code=error_code_for_llm_reason(reason),
                )
            # The model broke the placeholder structure (or returned nothing).
            # A plain retry drops formatting but still answers the command.
            return MarkupTranslation(fallback_to_plain=True)
        return MarkupTranslation(text=translated)

    return translate_markup


def _resolve_direction_for_http(
    prepared: str, forced_to_chinese: bool | None
) -> bool:
    if forced_to_chinese is not None:
        return forced_to_chinese
    return source_to_chinese(prepared)


async def _http_translation_reply(
    backend: HttpCoreBackend,
    request: TranslationRequest,
    *,
    input_limit: int = LLM_INPUT_CHAR_LIMIT,
    progress: _LongTextProgress | None = None,
) -> TranslationReply:
    """Serve `/tr` and `/sentence` via an independent Core HTTP service."""
    prepared = strip_telegram_wrapper_noise(request.text, preserve_source=True)
    if not prepared.strip():
        return TranslationReply(EMPTY_INPUT_MESSAGE)
    if len(prepared) > input_limit:
        return TranslationReply(input_too_long_message(input_limit))
    # Resolve direction locally only where a local decision needs it (dictionary
    # side, markup call, long draft). A short plain request leaves it to Core,
    # which normalizes the prose text before choosing.
    direction_text = normalize_prose_text(prepared)
    to_chinese = _resolve_direction_for_http(direction_text, request.forced_to_chinese)

    # Exact dictionary hit takes precedence over markup (dictionary-first).
    if request.html and len(prepared) <= LLM_INPUT_CHAR_LIMIT:
        try:
            exact = await backend.lookup_exact(prepared, to_chinese=to_chinese)
        except CoreBackendError:
            exact = None
        if exact:
            return TranslationReply(exact)
        try:
            html_out, markup_used = await backend.translate_protected_html(
                request.html,
                to_chinese=to_chinese,
            )
            outcome = TranslationOutcome(
                kind=KIND_LLM,
                text=html_out,
                to_chinese=to_chinese,
                markup_used=markup_used,
            )
            return _telegram_reply(outcome)
        except LLMTranslationError as exc:
            reason = getattr(exc, "reason", "translation_unavailable")
            if reason not in HTML_CONTENT_FAILURE_REASONS:
                return TranslationReply(exc.user_message)

    # Direction comes from the folded view only for the local decisions above:
    # NFKC can change the CJK/Latin counts (full-width Latin folds to ASCII,
    # compatibility ideographs to CJK). The request text itself keeps its
    # source form, and a short plain request sends no direction at all.
    resolved_direction = (
        to_chinese
        if len(prepared) > LLM_INPUT_CHAR_LIMIT
        else request.forced_to_chinese
    )
    if progress is not None:
        progress.expect(_long_text_segment_total(prepared, http=True))
    outcome = await backend.translate_text(
        prepared,
        to_chinese=resolved_direction,
        before_llm_call=(
            progress.before_llm_call if progress is not None else None
        ),
    )
    return _telegram_reply(outcome)


async def telegram_translation_reply(
    service: TermService,
    translator: SentenceTranslator,
    request: TranslationRequest,
    *,
    input_limit: int = LLM_INPUT_CHAR_LIMIT,
    progress: _LongTextProgress | None = None,
) -> TranslationReply:
    """Run the shared pipeline with the Telegram markup hook."""
    # The wrapper is stripped from the plain text Core reads for the dictionary
    # stage, the size gate and the plain fallback; Core 0.13.0 no longer does
    # it. The text sent to Core keeps its source form (only marker spans are
    # removed); the caller's direction is passed through unchanged, and Core
    # normalizes the prose text when it has to choose one. The HTML payload
    # stays as written: the markup translator works on it alone, and stripping
    # there would delete brackets its placeholders need.
    prepared = strip_telegram_wrapper_noise(request.text, preserve_source=True)
    if not prepared.strip():
        return TranslationReply(EMPTY_INPUT_MESSAGE)
    if progress is not None:
        progress.expect(_long_text_segment_total(prepared, http=False))
    outcome = await translate_request_async(
        service,
        translator,
        TranslationJob(
            text=prepared,
            markup=request.html,
            forced_to_chinese=request.forced_to_chinese,
        ),
        input_limit=input_limit,
        markup_translator=_telegram_markup_translator(translator),
        before_llm_call=(
            progress.before_llm_call if progress is not None else None
        ),
        offload=asyncio.to_thread,
    )
    return _telegram_reply(outcome)


def _translation_input_limit(
    config: BotConfig, request: TranslationRequest, actor: TranslationActor
) -> int:
    if actor.trusted:
        return (
            config.channel_caption_limit
            if request.is_caption
            else config.channel_text_limit
        )
    return LLM_INPUT_CHAR_LIMIT


async def _reply_direction_usage(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> None:
    # Invalid flag replies are user-visible but should not spend translation
    # budget. Use the reject limiter so public chats cannot flood usage notices.
    if _consume_reject_limit(update, context):
        await reply_to_user(update, DIRECTION_USAGE_NOTICE)
    else:
        LOGGER.info(
            "direction usage notice suppressed (reject budget) chat=%s",
            redact_id(chat_id_for(update)),
        )


async def _translation_actor_or_reject(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> TranslationActor | None:
    actor = await _translation_actor(update, context)
    if actor is not None:
        return actor
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    # Rejection replies ride a SEPARATE per-chat budget: non-admin /tr spam can
    # neither starve the translation budget authorized callers depend on, nor
    # flood the chat. Within budget -> reply (respecting tr_reject_silent);
    # beyond budget -> silent. The translation limiter is never touched here.
    if not config.tr_reject_silent and _consume_reject_limit(update, context):
        reject_text = (
            config.group_tr_reject_text
            if is_group_chat(update)
            else config.private_tr_reject_text
        )
        await reply_to_user(update, reject_text)
    else:
        # Suppressed rejection (silent flag or reject budget exhausted): leave
        # a trace so rejection floods are visible in a log review.
        chat = update.effective_chat
        LOGGER.info(
            "tr rejected without reply chat=%s chat_type=%s silent_flag=%s",
            redact_id(chat_id_for(update)),
            chat.type if chat else "unknown",
            config.tr_reject_silent,
        )
    return None


async def _translation_actor(
    update: Update, context: ContextTypes.DEFAULT_TYPE, *, use_cache: bool = True
) -> TranslationActor | None:
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    if is_group_chat(update):
        chat = update.effective_chat
        if chat is None:
            return None
        settings: ChatSettings = context.application.bot_data[CHAT_SETTINGS_KEY]
        if not settings.is_allowed(chat.id):
            return None
        if _is_owner(update, config):
            return TranslationActor("owner", trusted=True, rate_limited=False)
        if await _is_group_admin(update, context, use_cache=use_cache):
            return TranslationActor("group_admin", trusted=True, rate_limited=False)
        message = update.effective_message
        if (
            update.effective_user is None
            or getattr(message, "sender_chat", None) is not None
        ):
            return None
        if settings.is_public(chat.id):
            return TranslationActor("public_member", trusted=False, rate_limited=True)
        return None
    chat = update.effective_chat
    if chat is None or chat.type != "private":
        # Channels and any other chat type are outside the command surface.
        return None
    if _is_owner(update, config):
        return TranslationActor("owner", trusted=True, rate_limited=False)
    return None


async def _passes_delivery_gate(
    update: Update, context: ContextTypes.DEFAULT_TYPE
) -> bool:
    """Silent pre-send auth check for non-blocking translation tasks.

    A slow LLM call can finish after /public off or /revoke has already changed
    the chat policy. Initial rejection remains user-visible; this late gate is
    deliberately silent and consumes no reject or translation budget.
    """
    if is_group_chat(update):
        chat = update.effective_chat
        if chat is None:
            return False
        settings: ChatSettings = context.application.bot_data[CHAT_SETTINGS_KEY]
        if not settings.is_allowed(chat.id):
            return False
        config: BotConfig = context.application.bot_data[CONFIG_KEY]
        if _is_owner(update, config):
            return True
        if await _is_group_admin(update, context, use_cache=False):
            return True
        message = update.effective_message
        if (
            update.effective_user is None
            or getattr(message, "sender_chat", None) is not None
        ):
            return False
        return settings.is_public(chat.id)
    chat = update.effective_chat
    if chat is None or chat.type != "private":
        return False
    config: BotConfig = context.application.bot_data[CONFIG_KEY]
    return _is_owner(update, config)


async def _is_group_admin(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    *,
    use_cache: bool = True,
) -> bool:
    """Pure admin check (no public-mode bypass).

    Used by /public itself — public mode must never let a non-admin flip
    the switch back off. Also used by _translation_actor and _passes_delivery_gate.

    Control-plane callers (the /public toggle) pass ``use_cache=False`` so a
    just-demoted admin cannot keep changing chat-wide access on a stale
    5-minute cache verdict. The data plane (/tr) keeps the cache for cost.
    """
    chat = update.effective_chat
    message = update.effective_message
    sender_chat = getattr(message, "sender_chat", None)
    if sender_chat is not None and chat is not None and sender_chat.id == chat.id:
        # Anonymous group admins post as the group itself.
        return True
    user = update.effective_user
    if chat is None or user is None:
        return False
    cache: AdminStatusCache = context.application.bot_data[ADMIN_CACHE_KEY]
    if use_cache:
        cached = cache.get(chat.id, user.id)
        if cached is not None:
            return cached
    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
    except NetworkError as exc:
        # A transient blip must not reject a real admin (or silently discard
        # an already-computed translation at the delivery gate): retry once,
        # then fail closed without caching. TimedOut subclasses NetworkError.
        LOGGER.warning(
            "get_chat_member failed error_type=%s; retrying once",
            safe_error_type(exc),
        )
        try:
            member = await context.bot.get_chat_member(chat.id, user.id)
        except TelegramError as retry_exc:
            LOGGER.warning(
                "get_chat_member retry failed error_type=%s",
                safe_error_type(retry_exc),
            )
            return False
    except TelegramError as exc:
        # Fail closed without caching; ids stay out of logs (quasi-sensitive).
        LOGGER.warning("get_chat_member failed error_type=%s", safe_error_type(exc))
        return False
    verdict = getattr(member, "status", None) in ADMIN_ALLOWED_STATUSES
    cache.put(chat.id, user.id, verdict)
    return verdict


def _consume_rate_limit(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    chat_id = chat_id_for(update)
    if chat_id is None:
        return True
    limiter: PerChatRateLimiter = context.application.bot_data[RATE_LIMITER_KEY]
    return limiter.allow(chat_id)


def _consume_reject_limit(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    """Per-chat budget for unauthorized-rejection replies, separate from the
    translation budget so reject spam cannot starve authorized translations."""
    chat_id = chat_id_for(update)
    if chat_id is None:
        return True
    limiter: PerChatRateLimiter = context.application.bot_data[REJECT_LIMITER_KEY]
    return limiter.allow(chat_id)
