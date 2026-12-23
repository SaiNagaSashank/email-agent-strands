"""Account-scoped task and deadline extraction models."""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field

from app.models.account import new_id, utc_now


class TaskStatus(StrEnum):
    OPEN = "open"
    IN_PROGRESS = "in_progress"
    COMPLETED = "completed"
    DISMISSED = "dismissed"


class TaskPriority(StrEnum):
    LOW = "low"
    MEDIUM = "medium"
    HIGH = "high"
    URGENT = "urgent"


class EmailTask(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_id: str = Field(default_factory=lambda: new_id("task"))
    user_id: str
    account_id: str
    title: str = Field(min_length=1, max_length=500)
    description: str = ""
    due_at: datetime | None = None
    due_timezone: str | None = None
    status: TaskStatus = TaskStatus.OPEN
    priority: TaskPriority = TaskPriority.MEDIUM
    source_email_id: str | None = None
    source_thread_id: str | None = None
    source_evidence: str = ""
    confidence: float = Field(default=0.8, ge=0.0, le=1.0)
    uncertainty_reason: str | None = None
    dedupe_key: str = ""
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class TaskCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: str = Field(min_length=1, max_length=500)
    description: str = ""
    due_at: datetime | None = None
    due_timezone: str | None = None
    priority: TaskPriority = TaskPriority.MEDIUM
    source_email_id: str | None = None
    source_thread_id: str | None = None
    source_evidence: str = ""


class TaskUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: str | None = Field(default=None, min_length=1, max_length=500)
    description: str | None = None
    due_at: datetime | None = None
    due_timezone: str | None = None
    status: TaskStatus | None = None
    priority: TaskPriority | None = None


class TaskExtractionStatus(BaseModel):
    model_config = ConfigDict(extra="forbid")

    checkpoint_id: str
    user_id: str
    account_id: str
    last_processed_email_at: datetime | None = None
    last_email_id: str | None = None
    processed_count: int = 0
    extracted_count: int = 0
    skipped_count: int = 0
    failed_count: int = 0
    status: str = "idle"
    last_error: str | None = None
    updated_at: datetime = Field(default_factory=utc_now)
