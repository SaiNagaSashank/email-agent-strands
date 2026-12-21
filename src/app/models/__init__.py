"""Foundational domain models."""

from app.models.account import (
    AccountStatus,
    ConnectedAccount,
    RetentionAction,
    RetentionPolicy,
    User,
)
from app.models.artifact import ArtifactMetadata
from app.models.email import (
    EmailAttachment,
    EmailConnectorCapabilities,
    EmailMessage,
    EmailSyncCheckpoint,
    EmailThread,
)
from app.models.job import BackgroundJob, JobStatus
from app.models.memory import (
    MemoryCreateRequest,
    MemoryHealthStatus,
    MemoryNamespace,
    MemoryProviderConfig,
    MemoryRecord,
    MemoryScope,
    MemorySearchResult,
    MemoryUpdateRequest,
    NamespaceStatus,
    ProviderCapabilities,
    build_namespace_key,
)
from app.models.session import AgentSession, Message, MessageRole, SessionStatus
from app.models.sync import ProviderSyncStatus, SyncState

__all__ = [
    "AccountStatus",
    "AgentSession",
    "ArtifactMetadata",
    "BackgroundJob",
    "ConnectedAccount",
    "EmailAttachment",
    "EmailConnectorCapabilities",
    "EmailMessage",
    "EmailSyncCheckpoint",
    "EmailThread",
    "JobStatus",
    "MemoryCreateRequest",
    "MemoryHealthStatus",
    "MemoryNamespace",
    "MemoryProviderConfig",
    "MemoryRecord",
    "MemoryScope",
    "MemorySearchResult",
    "MemoryUpdateRequest",
    "Message",
    "MessageRole",
    "NamespaceStatus",
    "ProviderCapabilities",
    "ProviderSyncStatus",
    "RetentionAction",
    "RetentionPolicy",
    "SessionStatus",
    "SyncState",
    "User",
    "build_namespace_key",
]
