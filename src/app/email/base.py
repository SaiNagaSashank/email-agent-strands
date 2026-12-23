"""Provider-neutral read-only email connector interface (Step 1A)."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime

from app.models.email import EmailConnectorCapabilities


@dataclass(frozen=True)
class ConnectorAttachmentPayload:
    external_attachment_id: str
    filename: str
    content_type: str
    size_bytes: int
    content_bytes: bytes = b""


@dataclass(frozen=True)
class ConnectorEmailPayload:
    external_message_id: str
    external_thread_id: str
    sender: str
    recipients: list[str]
    subject: str
    body_text: str
    snippet: str
    sent_at: datetime
    body_html: str | None = None
    labels: list[str] = field(default_factory=list)
    is_unread: bool = False
    attachments: list[ConnectorAttachmentPayload] = field(default_factory=list)


@dataclass(frozen=True)
class ConnectorThreadPayload:
    external_thread_id: str
    subject: str
    snippet: str
    participants: list[str]
    last_message_at: datetime
    messages: list[ConnectorEmailPayload] = field(default_factory=list)


@dataclass(frozen=True)
class ConnectorSyncBatch:
    threads: list[ConnectorThreadPayload]
    next_cursor: str | None


class EmailConnector(ABC):
    """Read-only email connector contract extensible for Gmail, Outlook, etc.

    Step 1A enforces read-only operations: connectors must never send, delete,
    archive, or modify external emails.
    """

    @property
    @abstractmethod
    def provider_name(self) -> str:
        """Connector provider identifier (e.g., ``mock_gmail``, ``gmail``)."""

    @property
    @abstractmethod
    def capabilities(self) -> EmailConnectorCapabilities:
        """Declare supported read-only capabilities and OAuth scopes."""

    @abstractmethod
    async def authorize_account(
        self,
        *,
        user_id: str,
        account_id: str,
        auth_code: str | None = None,
    ) -> dict[str, object]:
        """Authorize or validate read-only access for ``(user_id, account_id)``."""

    @abstractmethod
    async def disconnect_account(self, *, user_id: str, account_id: str) -> None:
        """Revoke or release connector credentials without deleting external emails."""

    @abstractmethod
    async def list_emails(
        self,
        *,
        user_id: str,
        account_id: str,
        limit: int = 50,
    ) -> list[ConnectorEmailPayload]:
        """List recent emails for the authorized account."""

    @abstractmethod
    async def get_email(
        self,
        *,
        user_id: str,
        account_id: str,
        external_message_id: str,
    ) -> ConnectorEmailPayload:
        """Retrieve full email content by external message ID."""

    @abstractmethod
    async def get_thread(
        self,
        *,
        user_id: str,
        account_id: str,
        external_thread_id: str,
    ) -> ConnectorThreadPayload:
        """Retrieve a full conversation thread."""

    @abstractmethod
    async def search_emails(
        self,
        *,
        user_id: str,
        account_id: str,
        query: str,
        limit: int = 25,
    ) -> list[ConnectorEmailPayload]:
        """Search emails within the authorized account."""

    @abstractmethod
    async def get_attachment(
        self,
        *,
        user_id: str,
        account_id: str,
        external_message_id: str,
        external_attachment_id: str,
    ) -> ConnectorAttachmentPayload:
        """Retrieve attachment metadata and bytes."""

    @abstractmethod
    async def sync_incremental(
        self,
        *,
        user_id: str,
        account_id: str,
        cursor: str | None = None,
    ) -> ConnectorSyncBatch:
        """Fetch threads/messages changed since ``cursor``."""
