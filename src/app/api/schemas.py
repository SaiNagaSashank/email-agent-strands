"""API request and response DTOs."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field

from app.models.account import (
    CurrentAccountSwitchAction,
    RetentionAction,
    RetentionPolicy,
    TargetAccountSwitchAction,
)
from app.models.session import MessageRole


class CreateUserRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    display_name: str = Field(min_length=1, max_length=200)
    email: str | None = Field(default=None, max_length=320)
    external_subject: str | None = Field(default=None, max_length=255)


class ConnectAccountRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    display_label: str = Field(min_length=1, max_length=200)
    provider: str = Field(default="local", min_length=1, max_length=64)
    external_account_id: str | None = Field(default=None, max_length=255)
    email: str | None = Field(default=None, max_length=320)
    retention_policy: RetentionPolicy = Field(default=RetentionPolicy.PROMPT_ON_RECONNECT)
    memory_provider: str | None = Field(default=None, min_length=1, max_length=64)
    set_active: bool = Field(default=True)


class ReconnectAccountRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    retention_action: RetentionAction = Field(default=RetentionAction.RETAIN)
    confirm_clear: bool = Field(default=False)


class RemoveAccountRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    retention_action: RetentionAction = Field(default=RetentionAction.RETAIN)
    confirm_clear: bool = Field(default=False)
    force: bool = Field(default=False)


class AgentTurnRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    user_input: str = Field(min_length=1)
    top_k: int = Field(default=5, ge=1, le=50)
    remember_input: bool = Field(default=True)


class GmailAuthorizeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_id: str | None = Field(default=None, min_length=1)
    redirect_uri: str | None = Field(default=None, min_length=1)


class GmailCallbackRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    code: str = Field(min_length=1)
    state: str = Field(min_length=1)
    display_label: str | None = Field(default=None, min_length=1, max_length=200)


class ConfirmGmailSwitchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pending_switch_id: str = Field(min_length=1)
    confirm_clear: bool = Field(default=False)
    current_account_action: CurrentAccountSwitchAction | None = Field(default=None)
    target_account_action: TargetAccountSwitchAction | None = Field(default=None)
    confirm_fresh: bool = Field(default=False)
    display_label: str | None = Field(default=None, min_length=1, max_length=200)


class DeleteSnapshotRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    confirm_delete: bool = Field(default=False)


class BedrockConsentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    account_id: str = Field(min_length=1)
    authorized: bool


class CreateSessionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    title: str = Field(default="New Session", min_length=1, max_length=240)
    memory_provider: str | None = Field(default=None, min_length=1, max_length=64)
    metadata: dict[str, object] = Field(default_factory=dict)


class RenameSessionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    title: str = Field(min_length=1, max_length=240)


class AddMessageRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    role: MessageRole
    content: str = Field(min_length=1)
    metadata: dict[str, object] = Field(default_factory=dict)


class SwitchProviderRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider_name: str = Field(min_length=1, max_length=64)
    session_id: str | None = Field(default=None, min_length=1)


class SearchMemoryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    query: str = Field(min_length=1)
    top_k: int = Field(default=5, ge=1, le=100)
    provider_name: str | None = Field(default=None, min_length=1)


class SyncWindowRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    window_days: int | None = Field(default=None, ge=1, le=3650)
    memory_window_days: int | None = Field(default=None, ge=0, le=3650)
    setup_completed: bool | None = Field(default=None)
