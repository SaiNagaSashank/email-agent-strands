"""Configurable AgentService interface, source citations, and streaming events."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models.memory import MemorySearchResult
from app.models.session import Message


class ProviderMode(StrEnum):
    MOCK = "mock"
    LIVE = "live"
    UNAVAILABLE = "unavailable"


class SourceReference(BaseModel):
    """Structured email/attachment provenance attached to assistant responses."""

    model_config = ConfigDict(extra="forbid")

    email_id: str = Field(min_length=1)
    thread_id: str = Field(min_length=1)
    subject: str = Field(min_length=1)
    sender: str = Field(min_length=1)
    sent_at: datetime
    attachment_id: str | None = Field(default=None)
    filename: str | None = Field(default=None)


class AgentStreamEvent(BaseModel):
    """One server-sent event yielded during ``stream_turn``."""

    model_config = ConfigDict(extra="forbid")

    event: str = Field(min_length=1)  # status | sources | delta | done | error
    data: dict[str, Any] = Field(default_factory=dict)


class AgentTurnResult(BaseModel):
    """Output of a single configurable agent turn."""

    model_config = ConfigDict(extra="forbid")

    user_message: Message
    assistant_message: Message
    recalled_memories: list[MemorySearchResult] = Field(default_factory=list)
    sources: list[SourceReference] = Field(default_factory=list)
    matched_email_subjects: list[str] = Field(default_factory=list)
    memory_provider: str = Field(min_length=1)
    namespace_key: str = Field(min_length=1)
    agent_provider: str = Field(min_length=1)
    agent_mode: ProviderMode


class AgentHealthStatus(BaseModel):
    """Sanitized readiness report for the configured AgentService."""

    model_config = ConfigDict(extra="forbid")

    provider_name: str = Field(min_length=1)
    mode: ProviderMode
    healthy: bool
    ready: bool
    status: str = Field(min_length=1)
    reason: str | None = Field(default=None)


class AgentService(ABC):
    """Provider-neutral interface for email assistant orchestration."""

    @property
    @abstractmethod
    def provider_name(self) -> str:
        """Agent implementation identifier (e.g., ``mock_agent``, ``strands_bedrock``)."""

    @property
    @abstractmethod
    def mode(self) -> ProviderMode:
        """Current provider mode (``mock``, ``live``, or ``unavailable``)."""

    @abstractmethod
    async def health_check(self) -> AgentHealthStatus:
        """Report readiness and sanitized diagnostics."""

    @abstractmethod
    async def run_turn(
        self,
        *,
        user_id: str,
        account_id: str,
        session_id: str,
        user_input: str,
        top_k: int = 5,
        remember_input: bool = True,
    ) -> AgentTurnResult:
        """Execute a complete turn and return the final result with sources."""

    @abstractmethod
    async def stream_turn(
        self,
        *,
        user_id: str,
        account_id: str,
        session_id: str,
        user_input: str,
        top_k: int = 5,
        remember_input: bool = True,
    ) -> AsyncIterator[AgentStreamEvent]:
        """Yield streaming events (``status``, ``sources``, ``delta``, ``done``)."""
