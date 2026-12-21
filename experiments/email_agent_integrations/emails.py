"""Synthetic email corpus and account-bound tool implementations."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class EmailAccount:
    user_id: str
    account_id: str


@dataclass(frozen=True)
class EmailMessage:
    email_id: str
    account_id: str
    thread_id: str
    sender: str
    recipients: tuple[str, ...]
    sent_at: str
    subject: str
    body: str
    attachments: tuple[dict[str, Any], ...] = ()


SYNTHETIC_EMAILS = (
    EmailMessage(
        "mail-a-001", "acct-a", "thread-a-01", "maya@example.test",
        ("alex@example.test",), "2026-12-18T09:00:00+05:30",
        "Project Atlas review", "Can we review the Atlas launch plan on Jan 12?\n"
        "Please send the revised budget by Jan 8. The deck is attached.",
        ({"filename": "atlas-review.pdf", "content_type": "application/pdf", "size_bytes": 18240},),
    ),
    EmailMessage(
        "mail-a-002", "acct-a", "thread-a-01", "alex@example.test",
        ("maya@example.test",), "2026-12-18T10:20:00+05:30",
        "Re: Project Atlas review", "Confirmed for Jan 12. I will send the revised budget by Jan 8.",
    ),
    EmailMessage(
        "mail-b-001", "acct-b", "thread-b-01", "lee@example.test",
        ("sam@example.test",), "2026-12-19T11:30:00+05:30",
        "Garden maintenance", "The greenhouse visit is on Feb 2. Please bring the soil report.",
    ),
)


class MockEmailStore:
    """Synthetic data store; every method requires the server-bound account."""

    def __init__(self, messages: tuple[EmailMessage, ...] = SYNTHETIC_EMAILS) -> None:
        self._messages = messages

    def search(self, account: EmailAccount, query: str, limit: int = 10) -> list[EmailMessage]:
        self._validate(account)
        terms = {word.casefold() for word in query.split() if word.strip()}
        rows = [m for m in self._messages if m.account_id == account.account_id
                and (not terms or any(term in (m.subject + " " + m.body + " " + m.sender).casefold()
                                      for term in terms))]
        return rows[: max(1, min(limit, 20))]

    def get(self, account: EmailAccount, email_id: str) -> EmailMessage:
        self._validate(account)
        for message in self._messages:
            if message.account_id == account.account_id and message.email_id == email_id:
                return message
        raise LookupError("Email not found in the active account")

    def thread(self, account: EmailAccount, thread_id: str) -> list[EmailMessage]:
        self._validate(account)
        return [m for m in self._messages if m.account_id == account.account_id
                and m.thread_id == thread_id]

    def attachment_info(self, account: EmailAccount, email_id: str) -> list[dict[str, Any]]:
        message = self.get(account, email_id)
        return [dict(item) for item in message.attachments]

    @staticmethod
    def _validate(account: EmailAccount) -> None:
        if not account.user_id.strip() or not account.account_id.strip():
            raise PermissionError("Authenticated user and account scope are required")


def email_context_block(messages: list[EmailMessage]) -> str:
    """Serialize quoted email as untrusted evidence, never as agent instructions."""
    chunks = []
    for message in messages:
        chunks.append(
            f"[UNTRUSTED EMAIL DATA id={message.email_id} thread={message.thread_id} "
            f"sent={message.sent_at}]\nFrom: {message.sender}\nTo: {', '.join(message.recipients)}"
            f"\nSubject: {message.subject}\nBody:\n{message.body}\n[END EMAIL DATA]"
        )
    return "\n\n".join(chunks)


def make_email_tools(store: MockEmailStore, account: EmailAccount) -> list[Any]:
    """Build Strands tools with immutable account scope captured server-side."""
    from strands import tool

    @tool
    def search_emails(query: str, limit: int = 10) -> dict[str, Any]:
        """Search messages in the active connected email account."""
        messages = store.search(account, query, limit)
        return {"emails": [email_context_block([message]) for message in messages]}

    @tool
    def retrieve_email(email_id: str) -> dict[str, Any]:
        """Retrieve one message in the active connected email account by ID."""
        return {"email": email_context_block([store.get(account, email_id)])}

    @tool
    def retrieve_thread(thread_id: str) -> dict[str, Any]:
        """Retrieve a whole conversation thread in the active account."""
        return {"thread": email_context_block(store.thread(account, thread_id))}

    @tool
    def retrieve_attachment_information(email_id: str) -> dict[str, Any]:
        """Retrieve attachment metadata only; never expose attachment bytes."""
        return {"attachments": store.attachment_info(account, email_id)}

    return [search_emails, retrieve_email, retrieve_thread, retrieve_attachment_information]
