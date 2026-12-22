"""User and ConnectedAccount domain models.

Uses stable internal UUID identifiers (``user_id``, ``account_id``) rather than
email addresses as primary identity keys. Email is optional descriptive metadata.
"""

from __future__ import annotations

from datetime import datetime, timezone
from enum import StrEnum
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex}"


class AccountStatus(StrEnum):
    ACTIVE = "active"
    ARCHIVING = "archiving"
    ARCHIVED = "archived"
    RESTORING = "restoring"
    DISCONNECTED = "disconnected"
    CLEARING = "clearing"
    FAILED = "failed"


class WorkspaceState(StrEnum):
    ACTIVE = "active"
    ARCHIVING = "archiving"
    ARCHIVED = "archived"
    RESTORING = "restoring"
    CLEARING = "clearing"
    FAILED = "failed"


class CurrentAccountSwitchAction(StrEnum):
    ARCHIVE = "archive"
    CLEAR = "clear"


class TargetAccountSwitchAction(StrEnum):
    RESTORE = "restore"
    FRESH = "fresh"


class RetentionPolicy(StrEnum):
    RETAIN = "retain"
    PROMPT_ON_RECONNECT = "prompt_on_reconnect"
    CLEAR_ON_DISCONNECT = "clear_on_disconnect"


class RetentionAction(StrEnum):
    RETAIN = "retain"
    CLEAR = "clear"


class User(BaseModel):
    """Internal application user identified by a stable ``user_id``."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    user_id: str = Field(default_factory=lambda: new_id("usr"), min_length=1)
    display_name: str = Field(min_length=1, max_length=200)
    external_subject: str | None = Field(default=None, max_length=255)
    email: str | None = Field(default=None, max_length=320)
    is_active: bool = Field(default=True)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class ConnectedAccount(BaseModel):
    """An isolated account scope owned by a ``User``.

    All sessions, messages, memory namespaces, artifacts, and sync records are
    scoped to the pair ``(user_id, account_id)``.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    account_id: str = Field(default_factory=lambda: new_id("acct"), min_length=1)
    user_id: str = Field(min_length=1)
    provider: str = Field(default="local", min_length=1, max_length=64)
    external_account_id: str | None = Field(default=None, max_length=255)
    display_label: str = Field(min_length=1, max_length=200)
    email: str | None = Field(default=None, max_length=320)
    status: AccountStatus = Field(default=AccountStatus.ACTIVE)
    retention_policy: RetentionPolicy = Field(default=RetentionPolicy.PROMPT_ON_RECONNECT)
    active_memory_provider: str = Field(min_length=1, max_length=64)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)
    last_connected_at: datetime = Field(default_factory=utc_now)
    disconnected_at: datetime | None = Field(default=None)
