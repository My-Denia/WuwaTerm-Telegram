"""Translation results, refusals and limits shared by the handlers."""

from __future__ import annotations

from dataclasses import dataclass


KIND_LLM = "llm"
KIND_ERROR = "error"

# Error codes of the Core HTTP API.
TRANSLATION_ERROR_CODES = frozenset(
    {
        "unauthorized",
        "forbidden",
        "rate_limited",
        "payload_too_large",
        "invalid_request",
        "input_too_long",
        "llm_unavailable",
        "llm_budget_exhausted",
        "knowledge_unavailable",
        "localized_terms_unavailable",
        "internal",
    }
)

LLM_INPUT_CHAR_LIMIT = 2000
DEFAULT_LLM_MAX_CONCURRENCY = 4

EMPTY_INPUT_MESSAGE = "Nothing to translate after removing metadata."
BUDGET_EXHAUSTED_NOTICE = (
    "本月翻译额度已用完,请稍后再试。\n"
    "This month's translation quota is used up. Please try again later."
)
TRANSLATION_UNAVAILABLE_NOTICE = (
    "翻译服务暂时不可用，请稍后再试。\n"
    "Translation service is temporarily unavailable. Please try again later."
)


def input_too_long_message(limit: int) -> str:
    return f"Input is too long for translation ({limit} character limit)."


@dataclass(frozen=True)
class TranslationOutcome:
    """What one translation request produced."""

    kind: str
    text: str
    to_chinese: bool = False
    dictionary_miss: bool = False
    markup_used: bool = False
    error_code: str | None = None

    @property
    def direction(self) -> str:
        return "zh" if self.to_chinese else "en"

    @property
    def failed(self) -> bool:
        return self.kind == KIND_ERROR


class LLMTranslationError(RuntimeError):
    """One translation attempt stopped; ``reason`` is a fixed code safe to log."""

    def __init__(self, user_message: str, *, reason: str = "translation_unavailable"):
        super().__init__(user_message)
        self.reason = reason
