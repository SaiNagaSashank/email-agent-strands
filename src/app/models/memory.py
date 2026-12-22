"""Memory provider configuration, namespace, and provider-neutral memory models."""

from __future__ import annotations

import re
from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models.account import new_id, utc_now

_SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _sanitize_segment(value: str) -> str:
    cleaned = _SAFE_SEGMENT_RE.sub("_", value.strip())
    if not cleaned:
        raise ValueError("namespace segment must not be blank")
    return cleaned


def build_namespace_key(user_id: str, account_id: str, provider_name: str) -> str:
    """Build a deterministic, collision-resistant namespace key.

    Ensures strict separation across users, accounts, and memory providers.
    """
    return (
        f"u_{_sanitize_segment(user_id)}"
        f"__a_{_sanitize_segment(account_id)}"
        f"__p_{_sanitize_segment(provider_name)}"
    )


class NamespaceStatus(StrEnum):
    ACTIVE = "active"
    CLEARED = "cleared"
    ARCHIVED = "archived"


class OperationSupportMode(StrEnum):
    """How a provider implements a lifecycle operation."""

    NATIVE = "native"
    EMULATED = "application_emulated"
    UNSUPPORTED = "unsupported"


class MemoryScope(BaseModel):
    """Immutable boundary passed to every memory provider operation."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    provider_name: str = Field(min_length=1)
    namespace_key: str = Field(min_length=1)
    session_id: str | None = Field(default=None)

    @classmethod
    def create(
        cls,
        *,
        user_id: str,
        account_id: str,
        provider_name: str,
        session_id: str | None = None,
    ) -> MemoryScope:
        return cls(
            user_id=user_id,
            account_id=account_id,
            provider_name=provider_name,
            namespace_key=build_namespace_key(user_id, account_id, provider_name),
            session_id=session_id,
        )


class ProviderCapabilities(BaseModel):
    """Declares what operations and storage backends a memory provider supports."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider_name: str = Field(min_length=1)
    is_mock: bool = Field(default=False)
    supports_vector_store: bool = Field(default=True)
    supports_graph_store: bool = Field(default=False)
    supports_qdrant: bool = Field(default=False)
    supports_neo4j: bool = Field(default=False)
    supports_update: bool = Field(default=True)
    supports_delete: bool = Field(default=True)
    update_mode: OperationSupportMode = Field(default=OperationSupportMode.NATIVE)
    delete_mode: OperationSupportMode = Field(default=OperationSupportMode.NATIVE)
    supports_list: bool = Field(default=True)
    supports_scoped_clear: bool = Field(default=True)
    notes: str = Field(default="")


class MemoryProviderConfig(BaseModel):
    """Non-secret per-account configuration for a memory provider."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    config_id: str = Field(default_factory=lambda: new_id("mpc"), min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    provider_name: str = Field(min_length=1, max_length=64)
    enabled: bool = Field(default=True)
    backend_type: str = Field(default="mock", min_length=1, max_length=64)
    vector_backend: str | None = Field(default=None, max_length=64)
    graph_backend: str | None = Field(default=None, max_length=64)
    settings: dict[str, Any] = Field(default_factory=dict)
    is_default: bool = Field(default=False)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class MemoryNamespace(BaseModel):
    """Isolated namespace binding ``(user_id, account_id, provider_name)``."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    namespace_id: str = Field(default_factory=lambda: new_id("ns"), min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    provider_name: str = Field(min_length=1, max_length=64)
    namespace_key: str = Field(min_length=1, max_length=255)
    status: NamespaceStatus = Field(default=NamespaceStatus.ACTIVE)
    created_at: datetime = Field(default_factory=utc_now)
    cleared_at: datetime | None = Field(default=None)


class MemoryCreateRequest(BaseModel):
    """Input to add a memory item into a scoped provider namespace."""

    model_config = ConfigDict(extra="forbid")

    content: str = Field(min_length=1)
    metadata: dict[str, Any] = Field(default_factory=dict)
    tags: list[str] = Field(default_factory=list)


class MemoryUpdateRequest(BaseModel):
    """Input to update an existing scoped memory item."""

    model_config = ConfigDict(extra="forbid")

    content: str | None = Field(default=None, min_length=1)
    metadata: dict[str, Any] | None = Field(default=None)
    tags: list[str] | None = Field(default=None)


class MemoryRecord(BaseModel):
    """Provider-neutral representation of a stored memory item."""

    model_config = ConfigDict(extra="forbid")

    memory_id: str = Field(min_length=1)
    provider_name: str = Field(min_length=1)
    namespace_key: str = Field(min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    session_id: str | None = Field(default=None)
    content: str = Field(min_length=1)
    tags: list[str] = Field(default_factory=list)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class MemorySearchResult(BaseModel):
    """Ranked search hit returned by a memory provider."""

    model_config = ConfigDict(extra="forbid")

    record: MemoryRecord
    score: float = Field(ge=0.0)
    rank: int = Field(ge=1)


class MemoryHealthStatus(BaseModel):
    """Sanitized health status reported by a memory provider."""

    model_config = ConfigDict(extra="forbid")

    provider_name: str = Field(min_length=1)
    healthy: bool
    status: str = Field(min_length=1)
    is_mock: bool = Field(default=False)
    details: dict[str, Any] = Field(default_factory=dict)
