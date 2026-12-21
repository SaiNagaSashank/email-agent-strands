"""Account-scoped agent tools bound to a server-verified ``(user_id, account_id)``."""

from __future__ import annotations

from app.agents.base import SourceReference
from app.email.sync import EmailSyncService


class AccountScopedEmailTools:
    """Read-only email tools closed over an authenticated user and account.

    Tool methods intentionally do NOT accept ``user_id`` or ``account_id``
    arguments, preventing model- or caller-injected cross-account access.
    """

    def __init__(
        self,
        email_sync: EmailSyncService,
        *,
        user_id: str,
        account_id: str,
    ) -> None:
        self._email_sync = email_sync
        self._user_id = user_id
        self._account_id = account_id

    def search_emails(self, query: str, *, limit: int = 5) -> list[dict[str, object]]:
        messages = self._email_sync.list_messages(
            user_id=self._user_id,
            account_id=self._account_id,
            query=query,
        )[:limit]
        return [
            {
                "email_id": m.email_id,
                "thread_id": m.thread_id,
                "subject": m.subject,
                "sender": m.sender,
                "sent_at": m.sent_at.isoformat(),
                "snippet": m.snippet,
                "source": SourceReference(
                    email_id=m.email_id,
                    thread_id=m.thread_id,
                    subject=m.subject,
                    sender=m.sender,
                    sent_at=m.sent_at,
                ),
            }
            for m in messages
        ]

    def get_message(self, email_id: str) -> dict[str, object]:
        msg, attachments = self._email_sync.get_message_detail(
            user_id=self._user_id,
            account_id=self._account_id,
            email_id=email_id,
        )
        return {
            "email_id": msg.email_id,
            "thread_id": msg.thread_id,
            "subject": msg.subject,
            "sender": msg.sender,
            "recipients": msg.recipients,
            "body_text": msg.body_text,
            "sent_at": msg.sent_at.isoformat(),
            "attachments": [
                {
                    "attachment_id": a.attachment_id,
                    "filename": a.filename,
                    "content_type": a.content_type,
                    "size_bytes": a.size_bytes,
                }
                for a in attachments
            ],
            "source": SourceReference(
                email_id=msg.email_id,
                thread_id=msg.thread_id,
                subject=msg.subject,
                sender=msg.sender,
                sent_at=msg.sent_at,
            ),
        }

    def get_thread(self, thread_id: str) -> dict[str, object]:
        thread, messages, attachments_by_email = self._email_sync.get_thread_detail(
            user_id=self._user_id,
            account_id=self._account_id,
            thread_id=thread_id,
        )
        return {
            "thread_id": thread.thread_id,
            "subject": thread.subject,
            "participants": thread.participants,
            "message_count": len(messages),
            "messages": [
                {
                    "email_id": m.email_id,
                    "sender": m.sender,
                    "sent_at": m.sent_at.isoformat(),
                    "snippet": m.snippet,
                    "attachments": [
                        a.filename for a in attachments_by_email.get(m.email_id, [])
                    ],
                }
                for m in messages
            ],
        }

    async def get_attachment(self, attachment_id: str) -> dict[str, object]:
        att, content_bytes = await self._email_sync.get_attachment_with_content(
            user_id=self._user_id,
            account_id=self._account_id,
            attachment_id=attachment_id,
        )
        msg, _ = self._email_sync.get_message_detail(
            user_id=self._user_id,
            account_id=self._account_id,
            email_id=att.email_id,
        )
        return {
            "attachment_id": att.attachment_id,
            "email_id": att.email_id,
            "filename": att.filename,
            "content_type": att.content_type,
            "size_bytes": att.size_bytes,
            "preview_text": content_bytes.decode("utf-8", errors="replace")[:1000],
            "source": SourceReference(
                email_id=msg.email_id,
                thread_id=msg.thread_id,
                subject=msg.subject,
                sender=msg.sender,
                sent_at=msg.sent_at,
                attachment_id=att.attachment_id,
                filename=att.filename,
            ),
        }
