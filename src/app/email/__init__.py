"""Provider-neutral email connector layer and sync service."""

from app.email.base import (
    ConnectorAttachmentPayload,
    ConnectorEmailPayload,
    ConnectorSyncBatch,
    ConnectorThreadPayload,
    EmailConnector,
)
from app.email.gmail import GmailOAuthConnector
from app.email.gmail_stub import GmailOAuthConnectorStub
from app.email.mock import MockEmailConnector
from app.email.sync import EmailSyncService

__all__ = [
    "ConnectorAttachmentPayload",
    "ConnectorEmailPayload",
    "ConnectorSyncBatch",
    "ConnectorThreadPayload",
    "EmailConnector",
    "EmailSyncService",
    "GmailOAuthConnector",
    "GmailOAuthConnectorStub",
    "MockEmailConnector",
]
