"""Background job tracking domain model."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models.account import new_id, utc_now


class JobStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"


class BackgroundJob(BaseModel):
    """Account-scoped background job metadata."""

    model_config = ConfigDict(extra="forbid", from_attributes=True)

    job_id: str = Field(default_factory=lambda: new_id("job"), min_length=1)
    user_id: str = Field(min_length=1)
    account_id: str = Field(min_length=1)
    job_type: str = Field(min_length=1, max_length=64)
    status: JobStatus = Field(default=JobStatus.QUEUED)
    progress: int = Field(default=0, ge=0, le=100)
    result_summary: dict[str, Any] = Field(default_factory=dict)
    error_summary: str | None = Field(default=None, max_length=500)
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)
    completed_at: datetime | None = Field(default=None)
