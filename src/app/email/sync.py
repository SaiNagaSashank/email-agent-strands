"""Account-scoped email synchronization and cached inbox service."""

from __future__ import annotations

from datetime import datetime, timezone
import asyncio
import time

from sqlalchemy import func, select

from app.auth.workspace import WorkspaceCoordinator
from app.db.base import DatabaseManager
from app.db.orm import EmailMessageORM
from app.db.repositories import AccountRepository, BackgroundJobRepository, EmailRepository
from app.email.base import EmailConnector
from app.email.gmail import GmailOAuthConnector
from app.email.mock import MockEmailConnector
from app.errors import AccountInactiveError, ConflictError, NotFoundError, ProviderUnavailableError, ScopeIsolationError
from app.integrations.live.ingestion import (
    EmailAttachmentInput,
    EmailBatch,
    EmailInput,
    EmailMemoryIngestor,
    IngestionCoverage,
)
from app.logging import get_logger
from app.memory.registry import MemoryProviderRegistry
from app.models.account import AccountStatus, utc_now
from app.models.email import (
    EmailAttachment,
    EmailMessage,
    EmailSyncCheckpoint,
    EmailThread,
)
from app.models.job import JobStatus
from app.models.memory import MemoryScope
from app.storage.base import build_account_object_key
from app.telemetry.ingestion import StageTimings, add_stage_ms, bind_timings, reset_timings

logger = get_logger(__name__)


def _utc_iso(dt: datetime) -> str:
    """Normalize naive or aware datetimes to UTC ISO-8601 strings."""
    return (dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)).isoformat()


class EmailSyncService:
    """Syncs emails into local scoped metadata and progressive memory ingestion."""

    def __init__(
        self,
        db: DatabaseManager,
        connector: EmailConnector,
        connectors: dict[str, EmailConnector] | None = None,
        *,
        batch_size: int = 25,
        workspace: WorkspaceCoordinator | None = None,
        ingestor: EmailMemoryIngestor | None = None,
        memory_registry: MemoryProviderRegistry | None = None,
        allow_live_llm_for_gmail: bool = False,
    ) -> None:
        self._db = db
        self._default_connector = connector
        self._connectors: dict[str, EmailConnector] = {connector.provider_name: connector}
        if connectors:
            self._connectors.update(connectors)
        self._batch_size = batch_size
        self._workspace = workspace
        self._ingestor = ingestor
        self._memory_registry = memory_registry
        self._allow_live_llm_for_gmail = allow_live_llm_for_gmail
        self._accounts = AccountRepository()
        self._repo = EmailRepository()
        self._jobs = BackgroundJobRepository()
        self._sync_locks: dict[tuple[str, str], asyncio.Lock] = {}

    def _get_sync_lock(self, *, user_id: str, account_id: str) -> asyncio.Lock:
        key = (user_id, account_id)
        lock = self._sync_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._sync_locks[key] = lock
        return lock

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
        ingest_memories: bool = True,
    ) -> EmailSyncCheckpoint:
        """Run progressive/incremental sync strictly for ``(user_id, account_id)``.

        Guards against stale background writes by re-checking account active
        status and job cancellation before persisting fetched data.
        """
        async with self._get_sync_lock(user_id=user_id, account_id=account_id):
            return await self._sync_account_locked(
                user_id=user_id,
                account_id=account_id,
                batch_size=batch_size,
                job_id=job_id,
                ingest_memories=ingest_memories,
            )

    async def _sync_account_locked(
        self,
        *,
        user_id: str,
        account_id: str,
        batch_size: int | None = None,
        job_id: str | None = None,
        ingest_memories: bool = True,
    ) -> EmailSyncCheckpoint:
        with self._db.session() as db:
            provider = self._require_active_account(db, user_id=user_id, account_id=account_id)
            account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
            assert account is not None
            active_memory_provider = account.active_memory_provider
            existing_chk = self._repo.get_checkpoint_scoped(
                db, user_id=user_id, account_id=account_id, provider=provider
            )
            cursor = existing_chk.cursor if existing_chk else None
            stage = existing_chk.stage if existing_chk else "idle"
            page_token = existing_chk.page_token if existing_chk else None
            prev_emails_synced = existing_chk.emails_synced if existing_chk else 0
            prev_failed = existing_chk.failed_count if existing_chk else 0

        lease = None
        if self._workspace is not None:
            lease = self._workspace.get_lease(user_id=user_id)
            if lease is None or lease.account_id != account_id:
                lease = self._workspace.mark_active_account(user_id=user_id, account_id=account_id)

        connector = self.get_connector(provider)
        effective_batch = batch_size or self._batch_size
        timings_token = bind_timings(StageTimings())
        t_ret = time.perf_counter()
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
        add_stage_ms("gmail_retrieval_ms", (time.perf_counter() - t_ret) * 1000.0)

        async def _persist_sync_batch() -> EmailSyncCheckpoint:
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

                batch_failures = 0
                for thr_payload in threads_batch:
                    try:
                        safe_thr_subject = (thr_payload.subject or "").strip()[:500] or "(No Subject)"
                        safe_thr_snippet = (thr_payload.snippet or "")[:1000]
                        thread = self._repo.upsert_thread(
                            db,
                            EmailThread(
                                user_id=user_id,
                                account_id=account_id,
                                provider=provider,
                                external_thread_id=(thr_payload.external_thread_id or "")[:255],
                                subject=safe_thr_subject,
                                snippet=safe_thr_snippet,
                                participants=thr_payload.participants,
                                message_count=len(thr_payload.messages),
                                last_message_at=thr_payload.last_message_at,
                            ),
                        )
                        for msg_payload in thr_payload.messages:
                            safe_subject = (msg_payload.subject or "").strip()[:500] or "(No Subject)"
                            safe_sender = (msg_payload.sender or "").strip()[:320] or "unknown@unknown"
                            safe_snippet = (msg_payload.snippet or "")[:1000]
                            msg = self._repo.upsert_message(
                                db,
                                EmailMessage(
                                    thread_id=thread.thread_id,
                                    user_id=user_id,
                                    account_id=account_id,
                                    provider=provider,
                                    external_message_id=(msg_payload.external_message_id or "")[:255],
                                    sender=safe_sender,
                                    recipients=msg_payload.recipients,
                                    subject=safe_subject,
                                    body_text=msg_payload.body_text,
                                    body_html=msg_payload.body_html,
                                    snippet=safe_snippet,
                                    labels=msg_payload.labels,
                                    is_unread=msg_payload.is_unread,
                                    has_attachments=bool(msg_payload.attachments),
                                    sent_at=msg_payload.sent_at,
                                ),
                            )
                            batch_emails += 1
                            for att_payload in msg_payload.attachments:
                                try:
                                    self._repo.upsert_attachment(
                                        db,
                                        EmailAttachment(
                                            email_id=msg.email_id,
                                            user_id=user_id,
                                            account_id=account_id,
                                            external_attachment_id=str(att_payload.external_attachment_id)[:2048],
                                            filename=(att_payload.filename or "attachment").strip()[:255] or "attachment",
                                            content_type=(att_payload.content_type or "application/octet-stream").strip()[:128] or "application/octet-stream",
                                            size_bytes=max(0, int(att_payload.size_bytes or 0)),
                                            metadata={"simulated": provider != "gmail"},
                                        ),
                                    )
                                except Exception as att_exc:
                                    batch_failures += 1
                                    logger.warning(
                                        "email_attachment_persist_skipped",
                                        account_id=account_id,
                                        error=type(att_exc).__name__,
                                    )
                    except Exception as thr_exc:
                        batch_failures += 1
                        logger.warning(
                            "email_thread_persist_skipped",
                            account_id=account_id,
                            error=type(thr_exc).__name__,
                        )

                failed_count_total = failed_count + batch_failures
                total_synced = int(
                    db.execute(
                        select(func.count(EmailMessageORM.email_id)).where(
                            EmailMessageORM.user_id == user_id,
                            EmailMessageORM.account_id == account_id,
                        )
                    ).scalar_one()
                    or 0
                )
                return self._repo.upsert_checkpoint(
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
                        failed_count=failed_count_total,
                        coverage_label=coverage_label,
                        status="synced" if next_stage == "completed" else "in_progress",
                        emails_synced=total_synced,
                        last_synced_at=utc_now(),
                    ),
                )

        if self._workspace is not None and lease is not None:
            checkpoint = await self._workspace.run_fenced_write(lease, _persist_sync_batch)
        else:
            checkpoint = await _persist_sync_batch()

        # Progressive memory + object storage ingestion for newly synced batch (optional so raw sync stays fast)
        if ingest_memories and self._ingestor is not None and self._memory_registry is not None and threads_batch:
            if self._memory_registry.has(active_memory_provider):
                mem_prov = self._memory_registry.get(active_memory_provider)
                if "Stub only" not in mem_prov.capabilities.notes:
                    allowed = True
                    if not mem_prov.capabilities.is_mock and self._workspace is not None:
                        try:
                            self._workspace.assert_ai_processing_allowed(
                                user_id=user_id,
                                account_id=account_id,
                                operation=f"progressive_ingestion:{active_memory_provider}",
                                allow_live_llm_for_gmail=self._allow_live_llm_for_gmail,
                            )
                        except ScopeIsolationError:
                            allowed = False
                    if allowed:
                        email_inputs: list[EmailInput] = []
                        for thr_payload in threads_batch:
                            for msg_payload in thr_payload.messages:
                                att_inputs = tuple(
                                    EmailAttachmentInput(
                                        attachment_id=a.external_attachment_id,
                                        filename=a.filename,
                                        data=a.content_bytes,
                                        content_type=a.content_type,
                                    )
                                    for a in msg_payload.attachments
                                )
                                email_inputs.append(
                                    EmailInput(
                                        message_id=msg_payload.external_message_id,
                                        thread_id=msg_payload.external_thread_id,
                                        subject=msg_payload.subject,
                                        sender=msg_payload.sender,
                                        sent_at=_utc_iso(msg_payload.sent_at),
                                        body=msg_payload.body_text,
                                        attachments=att_inputs,
                                    )
                                )
                        ingest_batch = EmailBatch(
                            account_id=account_id,
                            messages=tuple(email_inputs),
                            next_cursor=next_cursor,
                            complete=(next_stage == "completed"),
                        )
                        ingest_scope = MemoryScope.create(
                            user_id=user_id,
                            account_id=account_id,
                            provider_name=active_memory_provider,
                        )
                        if self._workspace is not None and lease is not None:
                            self._workspace._assert_lease_active(lease)
                        await self._ingestor.ingest(
                            user_id=user_id, scope=ingest_scope, batch=ingest_batch
                        )

        logger.info(
            "email_sync_completed",
            user_id=user_id,
            account_id=account_id,
            provider=provider,
            stage=next_stage,
            emails_synced=checkpoint.emails_synced,
        )
        reset_timings(timings_token)
        return checkpoint

    def list_threads(
        self,
        *,
        user_id: str,
        account_id: str,
        limit: int = 200,
        offset: int = 0,
    ) -> list[EmailThread]:
        with self._db.session() as db:
            return self._repo.list_threads_scoped(
                db,
                user_id=user_id,
                account_id=account_id,
                limit=limit,
                offset=offset,
            )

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

    async def search_emails_fast(
        self,
        *,
        user_id: str,
        account_id: str,
        query: str,
        allow_gmail_api: bool = True,
        limit: int = 10,
        gmail_timeout: float = 5.0,
    ) -> tuple[list[EmailMessage], list[EmailMessage], list[EmailMessage], bool]:
        """Search account-scoped local SQLite first, with bounded read-only Gmail API fallback."""
        from app.email.search import parse_email_lookup, search_local_emails_fast

        parsed = parse_email_lookup(query)
        all_local = self.list_messages(user_id=user_id, account_id=account_id, query=None)
        sender_hits, content_hits, combined = search_local_emails_fast(all_local, parsed, limit=limit)
        if combined or not allow_gmail_api:
            return sender_hits, content_hits, combined, False

        with self._db.session() as db:
            account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
        if account is None or account.provider != "gmail" or not self._connectors.get("gmail"):
            return sender_hits, content_hits, combined, False

        connector = self._connectors["gmail"]
        token_status_fn = getattr(connector, "get_token_status", None)
        if callable(token_status_fn) and token_status_fn(user_id=user_id, account_id=account_id) != "active":
            return sender_hits, content_hits, combined, False

        gmail_query = (
            f"from:{parsed.sender_terms[0]}"
            if parsed.sender_terms and not parsed.keyword_terms
            else parsed.search_query
        )
        try:
            payloads = await asyncio.wait_for(
                connector.search_emails(
                    user_id=user_id, account_id=account_id, query=gmail_query, limit=limit
                ),
                timeout=gmail_timeout,
            )
        except Exception:
            return sender_hits, content_hits, combined, True

        remote_msgs = [
            EmailMessage(
                email_id=p.external_message_id,
                user_id=user_id,
                account_id=account_id,
                thread_id=p.external_thread_id,
                provider="gmail",
                external_message_id=p.external_message_id,
                external_thread_id=p.external_thread_id,
                sender=p.sender,
                recipients=list(p.recipients),
                subject=p.subject,
                snippet=p.snippet,
                body_text=p.body_text,
                sent_at=p.sent_at,
                labels=list(p.labels),
                is_unread=p.is_unread,
            )
            for p in payloads
        ]
        s_hits, c_hits, r_combined = search_local_emails_fast(remote_msgs, parsed, limit=limit)
        return s_hits, c_hits, r_combined, True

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

    async def get_ingestion_coverage(
        self, *, user_id: str, account_id: str
    ) -> list[dict[str, object]]:
        """Return per-provider ingestion coverage for ``(user_id, account_id)``."""
        if self._ingestor is None or self._memory_registry is None:
            return []
        with self._db.session() as db:
            available = int(
                db.execute(
                    select(func.count(EmailMessageORM.email_id)).where(
                        EmailMessageORM.user_id == user_id,
                        EmailMessageORM.account_id == account_id,
                    )
                ).scalar_one()
                or 0
            )
        out: list[dict[str, object]] = []
        for name in self._memory_registry.list_names():
            prov = self._memory_registry.get(name)
            if "Stub only" in prov.capabilities.notes:
                continue
            cov: IngestionCoverage = await self._ingestor.coverage(
                user_id=user_id,
                account_id=account_id,
                provider_name=name,
                available=available,
            )
            out.append(
                {
                    "provider_name": cov.provider_name,
                    "processed": cov.processed,
                    "available": cov.available,
                    "pending": max(0, cov.available - cov.processed),
                    "complete": cov.complete,
                    "next_cursor": cov.next_cursor,
                    "is_mock": prov.capabilities.is_mock,
                    "artifacts_stored": cov.artifacts_stored,
                    "failed_count": cov.failed_count,
                    "retried_count": cov.retried_count,
                }
            )
        return out

    async def backfill_provider(
        self,
        *,
        user_id: str,
        account_id: str,
        provider_name: str | None = None,
    ) -> dict[str, int]:
        """Resume or backfill memory ingestion for ``provider_name`` without duplicates."""
        if self._ingestor is None or self._memory_registry is None:
            raise ProviderUnavailableError("Memory ingestor is not configured")
        with self._db.session() as db:
            self._require_active_account(db, user_id=user_id, account_id=account_id)
            account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
            assert account is not None
            target = provider_name or account.active_memory_provider
            messages = self._repo.list_messages_scoped(db, user_id=user_id, account_id=account_id)
            ext_threads = {
                t.thread_id: t.external_thread_id
                for t in self._repo.list_threads_scoped(db, user_id=user_id, account_id=account_id)
            }
            atts_by_email = {
                m.email_id: self._repo.list_attachments_for_email(
                    db, user_id=user_id, account_id=account_id, email_id=m.email_id
                )
                for m in messages
            }
            chk = self._repo.get_checkpoint_scoped(
                db, user_id=user_id, account_id=account_id, provider=account.provider
            )

        mem_prov = self._memory_registry.get(target)
        if "Stub only" in mem_prov.capabilities.notes:
            raise ProviderUnavailableError(f"Memory provider '{target}' is unavailable")
        if not mem_prov.capabilities.is_mock and self._workspace is not None:
            self._workspace.assert_ai_processing_allowed(
                user_id=user_id,
                account_id=account_id,
                operation=f"provider_backfill:{target}",
                allow_live_llm_for_gmail=self._allow_live_llm_for_gmail,
            )

        email_inputs: list[EmailInput] = []
        storage = getattr(self._ingestor, "_storage", None)
        for m in messages:
            att_inputs: list[EmailAttachmentInput] = []
            for att in atts_by_email.get(m.email_id, ()):
                data = b""
                if storage is not None:
                    key = build_account_object_key(
                        user_id,
                        account_id,
                        f"email/{m.external_message_id}/attachments/{att.external_attachment_id}/{att.filename}",
                    )
                    try:
                        data = await storage.get_object(
                            user_id=user_id, account_id=account_id, object_key=key
                        )
                    except Exception:
                        data = b""
                att_inputs.append(
                    EmailAttachmentInput(
                        attachment_id=att.external_attachment_id,
                        filename=att.filename,
                        data=data,
                        content_type=att.content_type,
                    )
                )
            email_inputs.append(
                EmailInput(
                    message_id=m.external_message_id,
                    thread_id=ext_threads.get(m.thread_id, m.thread_id),
                    subject=m.subject,
                    sender=m.sender,
                    sent_at=_utc_iso(m.sent_at),
                    body=m.body_text,
                    attachments=tuple(att_inputs),
                )
            )
        batch = EmailBatch(
            account_id=account_id,
            messages=tuple(email_inputs),
            next_cursor=chk.cursor if chk else None,
            complete=(chk.stage == "completed") if chk else False,
        )
        scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name=target)
        if self._workspace is not None:
            lease = self._workspace.get_lease(user_id=user_id)
            if lease is None or lease.account_id != account_id:
                lease = self._workspace.mark_active_account(user_id=user_id, account_id=account_id)
            return await self._workspace.run_fenced_write(
                lease,
                lambda: self._ingestor.ingest(user_id=user_id, scope=scope, batch=batch),  # type: ignore[union-attr]
            )
        return await self._ingestor.ingest(user_id=user_id, scope=scope, batch=batch)
