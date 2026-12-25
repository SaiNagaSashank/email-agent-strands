"""Email domain models: threads, messages, attachments, and sync checkpoints."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models.account import new_id, utc_now


class EmailConnectorCapabilities(BaseModel):
    """Declares capabilities of an email connector implementation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider: str = Field(min_length=1)
    is_mock: bool = Field(default=False)
    read_only: bool = Field(default=True)
    supports_incremental_sync: bool = Field(default=True)
    supports_attachments: bool = Field(default=True)
    required_scopes: list[str] = Field(default_factory=list)
    notes: str = Field(default="")


class EmailThread(BaseModel):
    """Email conversation thread scoped to ``(user_id, account_id)``."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    thread_id: str = Field(default_factory=lambda: new_id("thr"), min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    provider: str = Field(min_length=1, max_length=64)
    external_thread_id: str = Field(min_length=1, max_length=255)
    subject: str = Field(min_length=1, max_length=500)
    snippet: str = Field(default="", max_length=1000)
    participants: list[str] = Field(default_factory=list)
    message_count: int = Field(default=0, ge=0)
    last_message_at: datetime = Field(default_factory=utc_now)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class EmailMessage(BaseModel):
    """Cached email message scoped to ``(user_id, account_id)``."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    email_id: str = Field(default_factory=lambda: new_id("eml"), min_length=1)
    thread_id: str = Field(min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    provider: str = Field(min_length=1, max_length=64)
    external_message_id: str = Field(min_length=1, max_length=255)
    sender: str = Field(min_length=1, max_length=320)
    recipients: list[str] = Field(default_factory=list)
    subject: str = Field(min_length=1, max_length=500)
    body_text: str = Field(default="")
    body_html: str | None = Field(default=None)
    snippet: str = Field(default="", max_length=1000)
    labels: list[str] = Field(default_factory=list)
    is_unread: bool = Field(default=False)
    has_attachments: bool = Field(default=False)
    sent_at: datetime = Field(default_factory=utc_now)
    created_at: datetime = Field(default_factory=utc_now)


class EmailAttachment(BaseModel):
    """Email attachment metadata (and optional mock preview content) scoped to account."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    attachment_id: str = Field(default_factory=lambda: new_id("att"), min_length=1)
    email_id: str = Field(min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    external_attachment_id: str = Field(min_length=1, max_length=2048)
    filename: str = Field(min_length=1, max_length=255)
    content_type: str = Field(default="application/octet-stream", min_length=1, max_length=128)
    size_bytes: int = Field(ge=0)
    storage_artifact_id: str | None = Field(default=None)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)


class EmailSyncCheckpoint(BaseModel):
    """Resumable progressive + incremental sync checkpoint for one account."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    checkpoint_id: str = Field(default_factory=lambda: new_id("chk"), min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    provider: str = Field(min_length=1, max_length=64)
    cursor: str | None = Field(default=None, max_length=255)
    stage: str = Field(default="idle", max_length=32)
    page_token: str | None = Field(default=None, max_length=512)
    progress_percent: int = Field(default=0, ge=0, le=100)
    pending_emails: int = Field(default=0, ge=0)
    failed_count: int = Field(default=0, ge=0)
    coverage_label: str = Field(default="Not synced yet", max_length=255)
    status: str = Field(default="idle", max_length=32)
    paused: bool = Field(default=False)
    consecutive_failures: int = Field(default=0, ge=0)
    next_retry_at: datetime | None = Field(default=None)
    emails_synced: int = Field(default=0, ge=0)
    sync_window_days: int | None = Field(default=None, ge=1, le=3650)
    synced_window_days: int | None = Field(default=None, ge=1, le=3650)
    memory_window_days: int | None = Field(default=None, ge=0, le=3650)
    setup_completed: bool = Field(default=True)
    last_synced_at: datetime | None = Field(default=None)
    error_summary: str | None = Field(default=None, max_length=500)
    updated_at: datetime = Field(default_factory=utc_now)
