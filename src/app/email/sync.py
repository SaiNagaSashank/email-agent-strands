"""Account-scoped email synchronization and cached inbox service."""

from __future__ import annotations

from app.db.base import DatabaseManager
from app.db.repositories import AccountRepository, BackgroundJobRepository, EmailRepository
from app.email.base import EmailConnector
from app.email.gmail import GmailOAuthConnector
from app.email.mock import MockEmailConnector
from app.errors import AccountInactiveError, ConflictError, NotFoundError
from app.logging import get_logger
from app.models.account import AccountStatus, utc_now
from app.models.email import (
    EmailAttachment,
    EmailMessage,
    EmailSyncCheckpoint,
    EmailThread,
)
from app.models.job import JobStatus

logger = get_logger(__name__)


class EmailSyncService:
    """Syncs emails into local scoped metadata using per-provider connectors."""

    def __init__(
        self,
        db: DatabaseManager,
        connector: EmailConnector,
        connectors: dict[str, EmailConnector] | None = None,
        *,
        batch_size: int = 25,
    ) -> None:
        self._db = db
        self._default_connector = connector
        self._connectors: dict[str, EmailConnector] = {connector.provider_name: connector}
        if connectors:
            self._connectors.update(connectors)
        self._batch_size = batch_size
        self._accounts = AccountRepository()
        self._repo = EmailRepository()
        self._jobs = BackgroundJobRepository()

    def get_connector(self, provider: str) -> EmailConnector:
        return self._connectors.get(provider, self._default_connector)

    def _require_active_account(self, db: object, *, user_id: str, account_id: str) -> str:
        account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)  # type: ignore[arg-type]
        if account is None:
            raise NotFoundError("Connected account not found in user scope")
        if account.status != AccountStatus.ACTIVE:
            raise AccountInactiveError("Account must be active for email operations")
        connector = self.get_connector(account.provider)
        if isinstance(connector, MockEmailConnector):
            connector.register_mock_account_label(account.account_id, account.display_label)
        return account.provider

    async def sync_account(
        self,
        *,
        user_id: str,
        account_id: str,
        batch_size: int | None = None,
        job_id: str | None = None,
    ) -> EmailSyncCheckpoint:
        """Run progressive/incremental sync strictly for ``(user_id, account_id)``.

        Guards against stale background writes by re-checking account active
        status and job cancellation before persisting fetched data.
        """
        with self._db.session() as db:
            provider = self._require_active_account(db, user_id=user_id, account_id=account_id)
            existing_chk = self._repo.get_checkpoint_scoped(
                db, user_id=user_id, account_id=account_id, provider=provider
            )
            cursor = existing_chk.cursor if existing_chk else None
            stage = existing_chk.stage if existing_chk else "idle"
            page_token = existing_chk.page_token if existing_chk else None
            prev_emails_synced = existing_chk.emails_synced if existing_chk else 0
            prev_failed = existing_chk.failed_count if existing_chk else 0

        connector = self.get_connector(provider)
        effective_batch = batch_size or self._batch_size
        if isinstance(connector, GmailOAuthConnector):
            res = await connector.sync_progressive_stage(
                user_id=user_id,
                account_id=account_id,
                stage=stage,
                page_token=page_token,
                cursor=cursor,
                batch_size=effective_batch,
            )
            threads_batch = res["threads"]
            next_cursor = res["next_cursor"]
            next_stage = res["next_stage"]
            next_page_token = res["next_page_token"]
            progress_percent = int(res["progress_percent"])
            pending_emails = int(res["pending_emails"])
            failed_count = prev_failed + int(res["failed_count"])
            coverage_label = str(res["coverage_label"])
        else:
            batch = await connector.sync_incremental(
                user_id=user_id,
                account_id=account_id,
                cursor=cursor,
            )
            threads_batch = batch.threads
            next_cursor = batch.next_cursor
            next_stage = "completed"
            next_page_token = None
            progress_percent = 100
            pending_emails = 0
            failed_count = prev_failed
            coverage_label = "Simulated inbox synced (100%)"

        batch_emails = 0
        with self._db.session() as db:
            # Stale-write guard: abort if account was deactivated/replaced or job cancelled.
            account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
            if account is None or account.status != AccountStatus.ACTIVE:
                raise ConflictError("Account is no longer active; stale sync write aborted")
            if job_id is not None:
                job = self._jobs.get_scoped(db, user_id=user_id, account_id=account_id, job_id=job_id)
                if job is None or job.status == JobStatus.CANCELLED:
                    raise ConflictError("Sync job was cancelled; stale write aborted")

            for thr_payload in threads_batch:
                thread = self._repo.upsert_thread(
                    db,
                    EmailThread(
                        user_id=user_id,
                        account_id=account_id,
                        provider=provider,
                        external_thread_id=thr_payload.external_thread_id,
                        subject=thr_payload.subject,
                        snippet=thr_payload.snippet,
                        participants=thr_payload.participants,
                        message_count=len(thr_payload.messages),
                        last_message_at=thr_payload.last_message_at,
                    ),
                )
                for msg_payload in thr_payload.messages:
                    msg = self._repo.upsert_message(
                        db,
                        EmailMessage(
                            thread_id=thread.thread_id,
                            user_id=user_id,
                            account_id=account_id,
                            provider=provider,
                            external_message_id=msg_payload.external_message_id,
                            sender=msg_payload.sender,
                            recipients=msg_payload.recipients,
                            subject=msg_payload.subject,
                            body_text=msg_payload.body_text,
                            snippet=msg_payload.snippet,
                            labels=msg_payload.labels,
                            is_unread=msg_payload.is_unread,
                            has_attachments=bool(msg_payload.attachments),
                            sent_at=msg_payload.sent_at,
                        ),
                    )
                    batch_emails += 1
                    for att_payload in msg_payload.attachments:
                        self._repo.upsert_attachment(
                            db,
                            EmailAttachment(
                                email_id=msg.email_id,
                                user_id=user_id,
                                account_id=account_id,
                                external_attachment_id=att_payload.external_attachment_id,
                                filename=att_payload.filename,
                                content_type=att_payload.content_type,
                                size_bytes=att_payload.size_bytes,
                                metadata={"simulated": provider != "gmail"},
                            ),
                        )

            total_synced = prev_emails_synced + batch_emails
            checkpoint = self._repo.upsert_checkpoint(
                db,
                EmailSyncCheckpoint(
                    user_id=user_id,
                    account_id=account_id,
                    provider=provider,
                    cursor=next_cursor,
                    stage=next_stage,
                    page_token=next_page_token,
                    progress_percent=progress_percent,
                    pending_emails=pending_emails,
                    failed_count=failed_count,
                    coverage_label=coverage_label,
                    status="synced" if next_stage == "completed" else "in_progress",
                    emails_synced=total_synced,
                    last_synced_at=utc_now(),
                ),
            )

        logger.info(
            "email_sync_completed",
            user_id=user_id,
            account_id=account_id,
            provider=provider,
            stage=next_stage,
            batch_emails=batch_emails,
            emails_synced=total_synced,
        )
        return checkpoint

    def list_threads(self, *, user_id: str, account_id: str) -> list[EmailThread]:
        with self._db.session() as db:
            return self._repo.list_threads_scoped(db, user_id=user_id, account_id=account_id)

    def get_thread_detail(
        self, *, user_id: str, account_id: str, thread_id: str
    ) -> tuple[EmailThread, list[EmailMessage], dict[str, list[EmailAttachment]]]:
        with self._db.session() as db:
            thread = self._repo.get_thread_scoped(
                db, user_id=user_id, account_id=account_id, thread_id=thread_id
            )
            if thread is None:
                raise NotFoundError("Email thread not found in account scope")
            messages = self._repo.list_messages_scoped(
                db, user_id=user_id, account_id=account_id, thread_id=thread_id
            )
            attachments_by_email: dict[str, list[EmailAttachment]] = {}
            for msg in messages:
                attachments_by_email[msg.email_id] = self._repo.list_attachments_for_email(
                    db, user_id=user_id, account_id=account_id, email_id=msg.email_id
                )
            return thread, messages, attachments_by_email

    def list_messages(
        self, *, user_id: str, account_id: str, query: str | None = None
    ) -> list[EmailMessage]:
        with self._db.session() as db:
            return self._repo.list_messages_scoped(
                db, user_id=user_id, account_id=account_id, query=query
            )

    def get_message_detail(
        self, *, user_id: str, account_id: str, email_id: str
    ) -> tuple[EmailMessage, list[EmailAttachment]]:
        with self._db.session() as db:
            msg = self._repo.get_message_scoped(
                db, user_id=user_id, account_id=account_id, email_id=email_id
            )
            if msg is None:
                raise NotFoundError("Email message not found in account scope")
            attachments = self._repo.list_attachments_for_email(
                db, user_id=user_id, account_id=account_id, email_id=email_id
            )
            return msg, attachments

    async def get_attachment_with_content(
        self, *, user_id: str, account_id: str, attachment_id: str
    ) -> tuple[EmailAttachment, bytes]:
        with self._db.session() as db:
            att = self._repo.get_attachment_scoped(
                db, user_id=user_id, account_id=account_id, attachment_id=attachment_id
            )
            if att is None:
                raise NotFoundError("Attachment not found in account scope")
            msg = self._repo.get_message_scoped(
                db, user_id=user_id, account_id=account_id, email_id=att.email_id
            )
            if msg is None:
                raise NotFoundError("Parent email not found in account scope")

        connector = self.get_connector(msg.provider)
        payload = await connector.get_attachment(
            user_id=user_id,
            account_id=account_id,
            external_message_id=msg.external_message_id,
            external_attachment_id=att.external_attachment_id,
        )
        return att, payload.content_bytes

    def get_sync_checkpoint(self, *, user_id: str, account_id: str) -> EmailSyncCheckpoint | None:
        with self._db.session() as db:
            account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
            if account is None:
                raise NotFoundError("Connected account not found in user scope")
            return self._repo.get_checkpoint_scoped(
                db, user_id=user_id, account_id=account_id, provider=account.provider
            )
