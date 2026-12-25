"""Privacy-safe values for operational logs."""

from __future__ import annotations

import hashlib
import hmac
import os


REDACTION_SECRET_ENV = "WUWATERM_REDACTION_SECRET"


def redact_id(value: object) -> str:
    """A short stable alias for a chat, user or message id."""
    if value is None:
        return "none"
    payload = str(value).encode("utf-8")
    secret = os.environ.get(REDACTION_SECRET_ENV, "").encode("utf-8")
    digest = (
        hmac.new(secret, payload, hashlib.sha256)
        if secret
        else hashlib.sha256(payload)
    )
    return f"id:{digest.hexdigest()[:8]}"


def safe_text_len(text: str | None) -> int:
    return len(text or "")


def safe_error_type(exc: BaseException | None) -> str:
    return type(exc).__name__
