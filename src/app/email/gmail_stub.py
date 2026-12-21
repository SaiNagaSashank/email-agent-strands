"""Gmail OAuth read-only connector stub (Step 1A).

Documents minimum required OAuth configuration and fails loudly when Gmail
OAuth credentials are not configured, without blocking application startup.
"""

from __future__ import annotations

from app.email.base import (
    ConnectorAttachmentPayload,
    ConnectorEmailPayload,
    ConnectorSyncBatch,
    ConnectorThreadPayload,
    EmailConnector,
)
from app.errors import ProviderUnavailableError
from app.models.email import EmailConnectorCapabilities


class GmailOAuthConnectorStub(EmailConnector):
    """Read-only Gmail OAuth2 connector contract stub."""

    GMAIL_READONLY_SCOPE = "https://www.googleapis.com/auth/gmail.readonly"

    def __init__(
        self,
        *,
        client_id: str | None = None,
        redirect_uri: str | None = None,
    ) -> None:
        self._client_id = client_id
        self._redirect_uri = redirect_uri
        self._capabilities = EmailConnectorCapabilities(
            provider="gmail",
            is_mock=False,
            read_only=True,
            supports_incremental_sync=True,
            supports_attachments=True,
            required_scopes=[self.GMAIL_READONLY_SCOPE],
            notes=(
                "Gmail OAuth2 connector is in stub mode. Configure GMAIL_CLIENT_ID, "
                "GMAIL_CLIENT_SECRET, and GMAIL_REDIRECT_URI before enabling live OAuth."
            ),
        )

    @property
    def provider_name(self) -> str:
        return "gmail"

    @property
    def capabilities(self) -> EmailConnectorCapabilities:
        return self._capabilities

    def is_configured(self) -> bool:
        return bool(self._client_id and self._redirect_uri)

    def _not_configured(self, operation: str) -> ProviderUnavailableError:
        return ProviderUnavailableError(
            f"Gmail OAuth connector '{operation}' is unavailable in Step 1A: "
            "live OAuth credentials are not configured."
        )

    async def authorize_account(
        self, *, user_id: str, account_id: str, auth_code: str | None = None
    ) -> dict[str, object]:
        raise self._not_configured("authorize_account")

    async def disconnect_account(self, *, user_id: str, account_id: str) -> None:
        return None

    async def list_emails(
        self, *, user_id: str, account_id: str, limit: int = 50
    ) -> list[ConnectorEmailPayload]:
        raise self._not_configured("list_emails")

    async def get_email(
        self, *, user_id: str, account_id: str, external_message_id: str
    ) -> ConnectorEmailPayload:
        raise self._not_configured("get_email")

    async def get_thread(
        self, *, user_id: str, account_id: str, external_thread_id: str
    ) -> ConnectorThreadPayload:
        raise self._not_configured("get_thread")

    async def search_emails(
        self, *, user_id: str, account_id: str, query: str, limit: int = 25
    ) -> list[ConnectorEmailPayload]:
        raise self._not_configured("search_emails")

    async def get_attachment(
        self,
        *,
        user_id: str,
        account_id: str,
        external_message_id: str,
        external_attachment_id: str,
    ) -> ConnectorAttachmentPayload:
        raise self._not_configured("get_attachment")

    async def sync_incremental(
        self, *, user_id: str, account_id: str, cursor: str | None = None
    ) -> ConnectorSyncBatch:
        raise self._not_configured("sync_incremental")
