"""Provider synchronization and migration status model."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

from app.models.account import new_id, utc_now


class SyncState(StrEnum):
    IDLE = "idle"
    PENDING = "pending"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    OUT_OF_SYNC = "out_of_sync"
    FAILED = "failed"


class ProviderSyncStatus(BaseModel):
    """Tracks explicit synchronization status between two memory providers.

    Switching active providers never triggers automatic transfer or deletion.
    Instead, sync status records divergence until an explicit migration runs.
    """

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    sync_id: str = Field(default_factory=lambda: new_id("sync"), min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    source_provider: str = Field(min_length=1, max_length=64)
    target_provider: str = Field(min_length=1, max_length=64)
    namespace_id: str | None = Field(default=None)
    status: SyncState = Field(default=SyncState.IDLE)
    items_synced: int = Field(default=0, ge=0)
    items_failed: int = Field(default=0, ge=0)
    last_synced_at: datetime | None = Field(default=None)
    error_summary: str | None = Field(default=None, max_length=500)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)
