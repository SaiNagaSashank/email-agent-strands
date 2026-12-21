"""Structured logging with automatic redaction of secrets and sensitive content."""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping, MutableMapping, Sequence
from typing import Any

import structlog

REDACTED = "[REDACTED]"

SENSITIVE_KEY_TOKENS: frozenset[str] = frozenset(
    {
        "token",
        "secret",
        "password",
        "passwd",
        "api_key",
        "apikey",
        "access_key",
        "authorization",
        "bearer",
        "credential",
        "cookie",
        "session_token",
        # Conversation / prompt content must not leak into logs.
        "content",
        "prompt",
        "message_content",
        "raw_text",
        "memory_text",
        "query",
    }
)

_BEARER_PATTERN = re.compile(r"(?i)\b(bearer)\s+[A-Za-z0-9._\-+/=]{8,}")
_AWS_KEY_PATTERN = re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")


def _is_sensitive_key(key: str) -> bool:
    normalized = key.lower().replace("-", "_")
    if normalized in SENSITIVE_KEY_TOKENS:
        return True
    return any(
        token in normalized
        for token in ("token", "secret", "password", "api_key", "apikey", "access_key", "authorization")
    )


def _sanitize_value(value: Any, *, key: str | None = None) -> Any:
    if key is not None and _is_sensitive_key(key):
        return REDACTED
    if isinstance(value, str):
        sanitized = _BEARER_PATTERN.sub(r"\1 " + REDACTED, value)
        sanitized = _AWS_KEY_PATTERN.sub(REDACTED, sanitized)
        return sanitized
    if isinstance(value, Mapping):
        return {str(k): _sanitize_value(v, key=str(k)) for k, v in value.items()}
    if isinstance(value, list):
        return [_sanitize_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_sanitize_value(item) for item in value)
    if isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray)):
        return [_sanitize_value(item) for item in value]
    return value


def redact_sensitive_processor(
    logger: Any,
    method_name: str,
    event_dict: MutableMapping[str, Any],
) -> MutableMapping[str, Any]:
    """Structlog processor that redacts credentials and sensitive conversation fields."""
    for key in list(event_dict.keys()):
        if key in {"event", "timestamp", "level", "logger"}:
            event_dict[key] = _sanitize_value(event_dict[key])
        else:
            event_dict[key] = _sanitize_value(event_dict[key], key=key)
    return event_dict


def configure_logging(*, log_level: str = "INFO", log_format: str = "json") -> None:
    """Configure structlog and stdlib logging once for the application."""
    level = getattr(logging, log_level.upper(), logging.INFO)

    shared_processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        redact_sensitive_processor,
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]

    renderer: structlog.types.Processor = (
        structlog.processors.JSONRenderer()
        if log_format == "json"
        else structlog.dev.ConsoleRenderer(colors=False)
    )

    structlog.configure(
        processors=[*shared_processors, renderer],
        wrapper_class=structlog.stdlib.BoundLogger,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=True,
    )

    logging.basicConfig(format="%(message)s", level=level, force=True)


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    """Return a structured logger bound to ``name``."""
    return structlog.get_logger(name)
