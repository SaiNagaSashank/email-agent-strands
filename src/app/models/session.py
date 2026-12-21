"""Agent session and message domain models."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models.account import new_id, utc_now


class SessionStatus(StrEnum):
    ACTIVE = "active"
    ARCHIVED = "archived"
    CLEARED = "cleared"


class MessageRole(StrEnum):
    SYSTEM = "system"
    USER = "user"
    ASSISTANT = "assistant"
    TOOL = "tool"


class AgentSession(BaseModel):
    """A conversation session strictly scoped to ``(user_id, account_id)``."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    session_id: str = Field(default_factory=lambda: new_id("sess"), min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    title: str = Field(default="New Session", min_length=1, max_length=240)
    active_memory_provider: str = Field(min_length=1, max_length=64)
    status: SessionStatus = Field(default=SessionStatus.ACTIVE)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class Message(BaseModel):
    """A message belonging to a scoped ``AgentSession``."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    message_id: str = Field(default_factory=lambda: new_id("msg"), min_length=1)
    session_id: str = Field(min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    role: MessageRole
    content: str = Field(min_length=1)
    memory_provider: str | None = Field(default=None, max_length=64)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)
