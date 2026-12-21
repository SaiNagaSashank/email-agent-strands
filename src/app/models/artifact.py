"""Artifact metadata domain model for S3-compatible object storage."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models.account import new_id, utc_now


class ArtifactMetadata(BaseModel):
    """Metadata record for an object stored in SeaweedFS (or mock storage).

    Every ``object_key`` is expected to live beneath the owning
    ``(user_id, account_id)`` prefix.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    artifact_id: str = Field(default_factory=lambda: new_id("art"), min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    session_id: str | None = Field(default=None)
    storage_provider: str = Field(min_length=1, max_length=64)
    bucket: str = Field(min_length=1, max_length=255)
    object_key: str = Field(min_length=1, max_length=1024)
    content_type: str = Field(default="application/octet-stream", min_length=1, max_length=128)
    size_bytes: int = Field(ge=0)
    checksum_sha256: str | None = Field(default=None, max_length=64)
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime = Field(default_factory=utc_now)
    deleted_at: datetime | None = Field(default=None)
