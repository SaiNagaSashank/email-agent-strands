"""Structured logging redaction tests."""

from __future__ import annotations

from app.logging import REDACTED, redact_sensitive_processor


def test_redacts_secrets_and_sensitive_conversation_content() -> None:
    event = {
        "event": "test_event Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.abcdef",
        "aws_bearer_token_bedrock": "top-secret-token",
        "api_key": "sk-12345",
        "password": "my-password",
        "content": "private user conversation text",
        "prompt": "confidential prompt",
        "query": "sensitive search query",
        "nested": {
            "secret_value": "hidden",
            "safe_key": "visible",
            "aws_note": "leaked AKIA1234567890ABCDEF key",
        },
        "user_id": "usr_123",
    }

    sanitized = redact_sensitive_processor(None, "info", event)

    assert "eyJhbGciOiJIUzI1NiJ9" not in sanitized["event"]
    assert sanitized["aws_bearer_token_bedrock"] == REDACTED
    assert sanitized["api_key"] == REDACTED
    assert sanitized["password"] == REDACTED
    assert sanitized["content"] == REDACTED
    assert sanitized["prompt"] == REDACTED
    assert sanitized["query"] == REDACTED
    assert sanitized["nested"]["secret_value"] == REDACTED
    assert sanitized["nested"]["safe_key"] == "visible"
    assert "AKIA1234567890ABCDEF" not in sanitized["nested"]["aws_note"]
    assert sanitized["user_id"] == "usr_123"
