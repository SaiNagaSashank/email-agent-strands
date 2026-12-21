"""Functional mock email connector for Step 1A UI and isolation testing."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from app.email.base import (
    ConnectorAttachmentPayload,
    ConnectorEmailPayload,
    ConnectorSyncBatch,
    ConnectorThreadPayload,
    EmailConnector,
)
from app.errors import NotFoundError
from app.models.email import EmailConnectorCapabilities


def _dt(minutes_ago: int) -> datetime:
    return datetime(2026, 12, 21, 12, 0, tzinfo=timezone.utc) - timedelta(minutes=minutes_ago)


def _build_seed_threads(account_id: str, account_label: str) -> list[ConnectorThreadPayload]:
    """Generate distinct deterministic mock threads per account_id."""
    short = account_id[-6:]
    t1_msgs = [
        ConnectorEmailPayload(
            external_message_id=f"{account_id}_msg_1",
            external_thread_id=f"{account_id}_thr_1",
            sender=f"security-ops@enterprise-{short}.example",
            recipients=[f"owner+{short}@example.com"],
            subject=f"[{account_label}] Q4 Architecture Review & Bedrock Quota",
            body_text=(
                f"Hi team ({account_label}),\n\n"
                "Please confirm the us-east-1 Nemotron 120B endpoint and ap-south-1 "
                "Titan V2 1024-dim embedding throughput before Friday's readiness sign-off.\n\n"
                "Attached: architecture-checklist.txt"
            ),
            snippet="Please confirm the us-east-1 Nemotron 120B endpoint and ap-south-1 Titan V2...",
            sent_at=_dt(90),
            labels=["INBOX", "IMPORTANT"],
            is_unread=True,
            attachments=[
                ConnectorAttachmentPayload(
                    external_attachment_id=f"{account_id}_att_1",
                    filename="architecture-checklist.txt",
                    content_type="text/plain",
                    size_bytes=128,
                    content_bytes=(
                        f"Checklist for {account_label} ({account_id}):\n"
                        "1. Account isolation verified\n"
                        "2. Read-only Gmail scope only\n"
                    ).encode("utf-8"),
                )
            ],
        ),
        ConnectorEmailPayload(
            external_message_id=f"{account_id}_msg_2",
            external_thread_id=f"{account_id}_thr_1",
            sender=f"owner+{short}@example.com",
            recipients=[f"security-ops@enterprise-{short}.example"],
            subject=f"Re: [{account_label}] Q4 Architecture Review & Bedrock Quota",
            body_text=(
                f"Confirmed for {account_label}. Memory provider switching stays "
                "non-destructive and account data remains partitioned."
            ),
            snippet="Confirmed for account. Memory provider switching stays non-destructive...",
            sent_at=_dt(45),
            labels=["SENT"],
            is_unread=False,
        ),
    ]

    t2_msgs = [
        ConnectorEmailPayload(
            external_message_id=f"{account_id}_msg_3",
            external_thread_id=f"{account_id}_thr_2",
            sender=f"finance+{short}@vendor.example",
            recipients=[f"owner+{short}@example.com"],
            subject=f"[{account_label}] SeaweedFS Storage Sizing & Retention Policy",
            body_text=(
                f"Summary for {account_label}:\n"
                "Estimated monthly attachment volume is 42 GB. "
                "Retention policy requires explicit user confirmation before clearing."
            ),
            snippet="Estimated monthly attachment volume is 42 GB. Retention policy requires...",
            sent_at=_dt(15),
            labels=["INBOX"],
            is_unread=True,
            attachments=[
                ConnectorAttachmentPayload(
                    external_attachment_id=f"{account_id}_att_2",
                    filename="storage-estimate.csv",
                    content_type="text/csv",
                    size_bytes=64,
                    content_bytes=b"tier,gb,region\nhot,42,us-east-1\n",
                )
            ],
        )
    ]

    return [
        ConnectorThreadPayload(
            external_thread_id=f"{account_id}_thr_1",
            subject=t1_msgs[0].subject,
            snippet=t1_msgs[-1].snippet,
            participants=[f"security-ops@enterprise-{short}.example", f"owner+{short}@example.com"],
            last_message_at=t1_msgs[-1].sent_at,
            messages=t1_msgs,
        ),
        ConnectorThreadPayload(
            external_thread_id=f"{account_id}_thr_2",
            subject=t2_msgs[0].subject,
            snippet=t2_msgs[0].snippet,
            participants=[f"finance+{short}@vendor.example", f"owner+{short}@example.com"],
            last_message_at=t2_msgs[0].sent_at,
            messages=t2_msgs,
        ),
    ]


class MockEmailConnector(EmailConnector):
    """Simulated read-only email connector keyed strictly by ``account_id``."""

    def __init__(self, provider_name: str = "mock_gmail") -> None:
        self._provider_name = provider_name
        self._capabilities = EmailConnectorCapabilities(
            provider=provider_name,
            is_mock=True,
            read_only=True,
            supports_incremental_sync=True,
            supports_attachments=True,
            required_scopes=["https://www.googleapis.com/auth/gmail.readonly"],
            notes="Simulated read-only email connector for Step 1A foundation.",
        )
        self._account_labels: dict[str, str] = {}
        self._threads_by_account: dict[str, list[ConnectorThreadPayload]] = {}

    @property
    def provider_name(self) -> str:
        return self._provider_name

    @property
    def capabilities(self) -> EmailConnectorCapabilities:
        return self._capabilities

    def register_mock_account_label(self, account_id: str, label: str) -> None:
        self._account_labels[account_id] = label

    def _get_threads(self, account_id: str) -> list[ConnectorThreadPayload]:
        if account_id not in self._threads_by_account:
            label = self._account_labels.get(account_id, f"Account {account_id[-6:]}")
            self._threads_by_account[account_id] = _build_seed_threads(account_id, label)
        return self._threads_by_account[account_id]

    async def authorize_account(
        self,
        *,
        user_id: str,
        account_id: str,
        auth_code: str | None = None,
    ) -> dict[str, object]:
        self._get_threads(account_id)
        return {
            "provider": self._provider_name,
            "authorized": True,
            "simulated": True,
            "scopes": self._capabilities.required_scopes,
        }

    async def disconnect_account(self, *, user_id: str, account_id: str) -> None:
        # Never deletes external/source emails.
        return None

    async def list_emails(
        self,
        *,
        user_id: str,
        account_id: str,
        limit: int = 50,
    ) -> list[ConnectorEmailPayload]:
        msgs = [m for thr in self._get_threads(account_id) for m in thr.messages]
        msgs.sort(key=lambda m: m.sent_at, reverse=True)
        return msgs[:limit]

    async def get_email(
        self,
        *,
        user_id: str,
        account_id: str,
        external_message_id: str,
    ) -> ConnectorEmailPayload:
        for thr in self._get_threads(account_id):
            for msg in thr.messages:
                if msg.external_message_id == external_message_id:
                    return msg
        raise NotFoundError("External email message not found in mock connector")

    async def get_thread(
        self,
        *,
        user_id: str,
        account_id: str,
        external_thread_id: str,
    ) -> ConnectorThreadPayload:
        for thr in self._get_threads(account_id):
            if thr.external_thread_id == external_thread_id:
                return thr
        raise NotFoundError("External thread not found in mock connector")

    async def search_emails(
        self,
        *,
        user_id: str,
        account_id: str,
        query: str,
        limit: int = 25,
    ) -> list[ConnectorEmailPayload]:
        q = query.strip().lower()
        all_msgs = await self.list_emails(user_id=user_id, account_id=account_id, limit=500)
        if not q:
            return all_msgs[:limit]
        return [
            m
            for m in all_msgs
            if q in m.subject.lower() or q in m.body_text.lower() or q in m.sender.lower()
        ][:limit]

    async def get_attachment(
        self,
        *,
        user_id: str,
        account_id: str,
        external_message_id: str,
        external_attachment_id: str,
    ) -> ConnectorAttachmentPayload:
        msg = await self.get_email(
            user_id=user_id,
            account_id=account_id,
            external_message_id=external_message_id,
        )
        for att in msg.attachments:
            if att.external_attachment_id == external_attachment_id:
                return att
        raise NotFoundError("External attachment not found in mock connector")

    async def sync_incremental(
        self,
        *,
        user_id: str,
        account_id: str,
        cursor: str | None = None,
    ) -> ConnectorSyncBatch:
        threads = self._get_threads(account_id)
        next_cursor = f"mock_cursor_{len(threads)}_{sum(len(t.messages) for t in threads)}"
        return ConnectorSyncBatch(threads=threads, next_cursor=next_cursor)
