"""Account-scoped email synchronization and cached inbox service."""

from __future__ import annotations

from datetime import datetime, timezone
import asyncio
import time

from sqlalchemy import func, select

from app.auth.workspace import WorkspaceCoordinator, WorkspaceLease
from app.db.base import DatabaseManager, finish_db_operation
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
        self._backfill_locks: dict[tuple[str, str, str], asyncio.Lock] = {}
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
        respect_pause: bool = False,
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
                respect_pause=respect_pause,
            )

    async def _sync_account_locked(
        self,
        *,
        user_id: str,
        account_id: str,
        batch_size: int | None = None,
        job_id: str | None = None,
        ingest_memories: bool = True,
        respect_pause: bool = False,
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
            sync_window_days = existing_chk.sync_window_days if existing_chk else None
            synced_window_days = existing_chk.synced_window_days if existing_chk else None
            memory_window_days = existing_chk.memory_window_days if existing_chk else None
            setup_completed = existing_chk.setup_completed if existing_chk else True

        lease = None
        if self._workspace is not None:
            lease = self._workspace.get_lease(user_id=user_id)
            if provider == "gmail" and (lease is None or lease.account_id != account_id):
                raise ScopeIsolationError("Gmail workspace no longer owns the active generation")
            if lease is not None and lease.account_id != account_id:
                raise ScopeIsolationError("Workspace lease does not match the account")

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
                sync_window_days=sync_window_days,
                synced_window_days=synced_window_days,
            )
            threads_batch = res["threads"]
            next_cursor = res["next_cursor"]
            next_stage = res["next_stage"]
            next_page_token = res["next_page_token"]
            progress_percent = int(res["progress_percent"])
            pending_emails = int(res["pending_emails"])
            failed_count = prev_failed + int(res["failed_count"])
            coverage_label = str(res["coverage_label"])
            next_synced_window_days = res.get("next_synced_window_days", synced_window_days)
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
            next_synced_window_days = synced_window_days
        add_stage_ms("gmail_retrieval_ms", (time.perf_counter() - t_ret) * 1000.0)

        def _persist_sync_batch() -> EmailSyncCheckpoint:
            batch_emails = 0
            with self._db.session() as db:
                # Stale-write guard: abort if account was deactivated/replaced or job cancelled.
                account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
                if account is None or account.status != AccountStatus.ACTIVE:
                    raise ConflictError("Account is no longer active; stale sync write aborted")
                if respect_pause:
                    current = self._repo.get_checkpoint_scoped(
                        db, user_id=user_id, account_id=account_id, provider=provider,
                    )
                    if current is not None and current.paused:
                        return current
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
                latest_chk = self._repo.get_checkpoint_scoped(
                    db, user_id=user_id, account_id=account_id, provider=provider
                )
                eff_sync_window = latest_chk.sync_window_days if latest_chk is not None else sync_window_days
                eff_synced_window = (
                    latest_chk.synced_window_days
                    if (latest_chk is not None and latest_chk.sync_window_days != sync_window_days)
                    else next_synced_window_days
                )
                eff_memory_window = latest_chk.memory_window_days if latest_chk is not None else memory_window_days
                eff_setup_completed = latest_chk.setup_completed if latest_chk is not None else setup_completed
                eff_stage = next_stage
                eff_page_token = next_page_token
                eff_progress = progress_percent
                eff_pending = pending_emails
                eff_label = coverage_label
                eff_status = "synced" if next_stage == "completed" else "in_progress"
                if latest_chk is not None and latest_chk.sync_window_days != sync_window_days:
                    # User changed the sync window while this batch was in-flight: never clobber it!
                    eff_stage = latest_chk.stage
                    eff_page_token = latest_chk.page_token
                    eff_progress = latest_chk.progress_percent
                    eff_pending = latest_chk.pending_emails
                    eff_label = latest_chk.coverage_label
                    eff_status = latest_chk.status
                return self._repo.upsert_checkpoint(
                    db,
                    EmailSyncCheckpoint(
                        user_id=user_id,
                        account_id=account_id,
                        provider=provider,
                        cursor=next_cursor,
                        stage=eff_stage,
                        page_token=eff_page_token,
                        progress_percent=eff_progress,
                        pending_emails=eff_pending,
                        failed_count=failed_count_total,
                        coverage_label=eff_label,
                        status=eff_status,
                        emails_synced=total_synced,
                        sync_window_days=eff_sync_window,
                        synced_window_days=eff_synced_window,
                        memory_window_days=eff_memory_window,
                        setup_completed=eff_setup_completed,
                        last_synced_at=utc_now(),
                    ),
                    preserve_pause=respect_pause,
                )

        if self._workspace is not None and lease is not None:
            checkpoint = await self._workspace.run_fenced_write(lease, lambda: finish_db_operation(_persist_sync_batch))
        else:
            checkpoint = await finish_db_operation(_persist_sync_batch)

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
                        await self._ingest_fenced(lease, ingest_scope, ingest_batch)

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
        self, *, user_id: str, account_id: str, query: str | None = None,
        limit: int | None = None, offset: int = 0, unread: bool = False,
        with_attachments: bool = False, include_body: bool = True,
    ) -> list[EmailMessage]:
        with self._db.session() as db:
            return self._repo.list_messages_scoped(
                db, user_id=user_id, account_id=account_id, query=query, include_html=False,
                limit=limit, offset=offset, unread=unread, with_attachments=with_attachments,
                include_body=include_body,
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
        def search_local():
            fts_terms = [*parsed.sender_terms, *parsed.keyword_terms]
            fts_query = " ".join(fts_terms).strip() or parsed.search_query
            if fts_query:
                fts_candidates = self.list_messages(
                    user_id=user_id,
                    account_id=account_id,
                    query=fts_query,
                    limit=max(limit * 4, 25),
                )
                if not fts_candidates and len(fts_terms) > 1:
                    seen: dict[str, EmailMessage] = {}
                    for term in fts_terms[:4]:
                        for m in self.list_messages(
                            user_id=user_id, account_id=account_id, query=term, limit=max(limit * 4, 25)
                        ):
                            seen.setdefault(m.email_id, m)
                    fts_candidates = list(seen.values())
                if fts_candidates:
                    s_hits, c_hits, combined = search_local_emails_fast(fts_candidates, parsed, limit=limit)
                    if combined:
                        return s_hits, c_hits, combined
            all_local = self.list_messages(user_id=user_id, account_id=account_id)
            return search_local_emails_fast(all_local, parsed, limit=limit)

        sender_hits, content_hits, combined = await asyncio.to_thread(search_local)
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

    def set_sync_window(
        self,
        *,
        user_id: str,
        account_id: str,
        window_days: int | None,
        memory_window_days: int | None = None,
        update_memory_window: bool = False,
        setup_completed: bool | None = None,
    ) -> EmailSyncCheckpoint:
        """Update the rolling sync/memory windows without deleting data or restarting from zero."""
        with self._db.session() as db:
            provider = self._require_active_account(db, user_id=user_id, account_id=account_id)
            chk = self._repo.get_checkpoint_scoped(
                db, user_id=user_id, account_id=account_id, provider=provider
            )
            if chk is None:
                return self._repo.upsert_checkpoint(
                    db,
                    EmailSyncCheckpoint(
                        user_id=user_id,
                        account_id=account_id,
                        provider=provider,
                        stage="latest_100",
                        status="in_progress" if setup_completed else "idle",
                        paused=False if setup_completed else False,
                        sync_window_days=window_days,
                        synced_window_days=None,
                        memory_window_days=memory_window_days if update_memory_window else None,
                        setup_completed=True if setup_completed is None else setup_completed,
                        coverage_label=(
                            f"Window set to last {window_days} days"
                            if window_days is not None
                            else "Entire inbox selected"
                        ),
                    ),
                )

            new_stage = chk.stage
            new_page_token = chk.page_token
            new_progress = chk.progress_percent
            new_pending = chk.pending_emails
            new_status = chk.status
            new_paused = chk.paused
            new_synced_window = chk.synced_window_days
            new_memory_window = memory_window_days if update_memory_window else chk.memory_window_days
            new_setup_completed = chk.setup_completed if setup_completed is None else setup_completed
            if setup_completed:
                new_paused = False
                if new_stage in ("idle", ""):
                    new_stage = "latest_100"
                if new_status == "awaiting_setup":
                    new_status = "in_progress"
            new_label = chk.coverage_label

            if window_days is None:
                # Expanding to full inbox: only fetch older emails beyond what we already synced.
                if chk.stage == "completed" and chk.synced_window_days is not None:
                    new_stage = "historical"
                    new_page_token = None
                    new_progress = 70
                    new_pending = 1
                    new_status = "in_progress"
                    new_label = "Expanding to full inbox (fetching older emails only)..."
                elif chk.stage == "window_sync":
                    new_stage = "historical"
                    new_page_token = None
                    new_progress = 70
                    new_pending = max(1, chk.pending_emails)
                    new_status = "in_progress"
                    new_label = "Expanding to full inbox (fetching older emails only)..."
                else:
                    new_label = "Entire inbox selected (continuing from checkpoint)"
            else:
                already_covered = chk.synced_window_days or 0
                if chk.stage == "completed" and (
                    chk.synced_window_days is None or already_covered >= window_days
                ):
                    new_label = f"Last {window_days} days synced (incremental active)"
                elif chk.stage == "historical" and (
                    already_covered >= window_days or chk.emails_synced > 0
                ):
                    # User narrowed from full historical crawl to a rolling day window:
                    # stop fetching older years immediately, keep all already-synced emails.
                    new_stage = "completed"
                    new_page_token = None
                    new_progress = 100
                    new_pending = 0
                    new_status = "synced"
                    new_synced_window = max(already_covered, window_days)
                    new_label = f"Last {window_days} days synced (incremental active)"
                elif chk.stage == "completed" and already_covered < window_days:
                    # User expanded window (e.g. 10 -> 20 days): patch only missing older days!
                    new_stage = "window_expand"
                    new_page_token = None
                    new_progress = 70
                    new_pending = 1
                    new_status = "in_progress"
                    new_label = (
                        f"Expanding window: fetching missing days up to {window_days} days..."
                    )
                elif chk.stage in ("idle", ""):
                    new_stage = "latest_100"
                    new_page_token = None
                    new_label = f"Window set to last {window_days} days"
                else:
                    new_label = f"Syncing last {window_days} days..."

            return self._repo.upsert_checkpoint(
                db,
                chk.model_copy(
                    update={
                        "stage": new_stage,
                        "page_token": new_page_token,
                        "progress_percent": new_progress,
                        "pending_emails": new_pending,
                        "status": new_status,
                        "paused": new_paused,
                        "sync_window_days": window_days,
                        "synced_window_days": new_synced_window,
                        "memory_window_days": new_memory_window,
                        "setup_completed": new_setup_completed,
                        "coverage_label": new_label,
                    }
                ),
            )

    async def get_ingestion_coverage(
        self, *, user_id: str, account_id: str
    ) -> list[dict[str, object]]:
        """Return per-provider ingestion coverage for ``(user_id, account_id)``."""
        if self._ingestor is None or self._memory_registry is None:
            return []
        def count_messages() -> int:
            with self._db.session() as db:
                account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
                ckpt = (
                    self._repo.get_checkpoint_scoped(
                        db, user_id=user_id, account_id=account_id, provider=account.provider
                    )
                    if account is not None
                    else None
                )
                stmt = select(func.count(EmailMessageORM.email_id)).where(
                    EmailMessageORM.user_id == user_id,
                    EmailMessageORM.account_id == account_id,
                )
                mem_window = ckpt.memory_window_days if ckpt is not None else None
                if mem_window is not None and mem_window > 0:
                    from datetime import timedelta
                    cutoff = utc_now() - timedelta(days=mem_window)
                    stmt = stmt.where(EmailMessageORM.sent_at >= cutoff)
                elif mem_window == 0:
                    return 0
                return int(db.execute(stmt).scalar_one() or 0)
        available = await asyncio.to_thread(count_messages)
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
            effective_available = max(cov.available, cov.processed)
            pending = max(0, effective_available - cov.processed)
            out.append(
                {
                    "provider_name": cov.provider_name,
                    "processed": cov.processed,
                    "available": effective_available,
                    "pending": pending,
                    "complete": pending == 0,
                    "next_cursor": cov.next_cursor,
                    "is_mock": prov.capabilities.is_mock,
                    "artifacts_stored": cov.artifacts_stored,
                    "failed_count": cov.failed_count,
                    "retried_count": cov.retried_count,
                }
            )
        return out

    async def _ingest_fenced(
        self, lease: WorkspaceLease | None, scope: MemoryScope, batch: EmailBatch,
        *, active_provider_only: bool = False,
    ) -> dict[str, int]:
        async def write() -> dict[str, int]:
            with self._db.session() as db:
                self._require_active_account(db, user_id=scope.user_id, account_id=scope.account_id)
                account = self._accounts.get_scoped(db, user_id=scope.user_id, account_id=scope.account_id)
            if active_provider_only and account.active_memory_provider != scope.provider_name:
                return {"processed": 0, "duplicates_skipped": 0}
            provider = self._memory_registry.get(scope.provider_name)
            if not provider.capabilities.is_mock and self._workspace is not None:
                self._workspace.assert_ai_processing_allowed(
                    user_id=scope.user_id, account_id=scope.account_id,
                    operation=f"email_indexing:{scope.provider_name}",
                    allow_live_llm_for_gmail=self._allow_live_llm_for_gmail,
                )
            return await self._ingestor.ingest(user_id=scope.user_id, scope=scope, batch=batch)

        if self._workspace is None:
            return await write()
        if lease is not None:
            if lease.account_id != scope.account_id:
                raise ScopeIsolationError("Workspace lease does not match the account")
            return await self._workspace.run_fenced_write(lease, write)
        async with self._workspace._gate:
            if self._workspace.get_lease(user_id=scope.user_id) is not None:
                raise ScopeIsolationError("Workspace generation changed before indexing")
            return await write()

    async def backfill_provider(
        self, *, user_id: str, account_id: str, provider_name: str | None = None,
        batch_size: int = 3, max_batches: int | None = None,
    ) -> dict[str, int]:
        """Index bounded batches, releasing the workspace barrier between them."""
        if self._ingestor is None or self._memory_registry is None:
            raise ProviderUnavailableError("Memory ingestor is not configured")
        lease = self._workspace.get_lease(user_id=user_id) if self._workspace else None
        with self._db.session() as db:
            self._require_active_account(db, user_id=user_id, account_id=account_id)
            account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
            assert account is not None
            checkpoint = self._repo.get_checkpoint_scoped(
                db, user_id=user_id, account_id=account_id, provider=account.provider,
            )
        if account.provider == "gmail" and self._workspace and (lease is None or lease.account_id != account_id):
            raise ScopeIsolationError("Gmail workspace no longer owns the active generation")
        target = provider_name or account.active_memory_provider
        provider = self._memory_registry.get(target)
        if not provider.capabilities.is_mock and self._workspace is not None:
            self._workspace.assert_ai_processing_allowed(
                user_id=user_id, account_id=account_id, operation=f"email_indexing:{target}",
                allow_live_llm_for_gmail=self._allow_live_llm_for_gmail,
            )
        if "Stub only" in provider.capabilities.notes:
            raise ProviderUnavailableError(f"Memory provider '{target}' is unavailable")
        key = (user_id, account_id, target)
        lock = self._backfill_locks.setdefault(key, asyncio.Lock())
        if max_batches is not None and lock.locked():
            return {"processed": 0, "duplicates_skipped": 0}
        scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name=target)
        totals = {"processed": 0, "duplicates_skipped": 0}

        mem_window = checkpoint.memory_window_days if checkpoint is not None else None
        if provider_name is None and mem_window == 0:
            return {"processed": 0, "duplicates_skipped": 0}

        def pending_ids() -> tuple[list[str], int]:
            indexed = self._ingestor.indexed_sources(user_id, account_id, target)
            with self._db.session() as db:
                stmt = select(EmailMessageORM.email_id, EmailMessageORM.external_message_id).where(
                    EmailMessageORM.user_id == user_id,
                    EmailMessageORM.account_id == account_id,
                )
                if mem_window is not None and mem_window > 0:
                    from datetime import timedelta
                    cutoff = utc_now() - timedelta(days=mem_window)
                    stmt = stmt.where(EmailMessageORM.sent_at >= cutoff)
                rows = db.execute(
                    stmt.order_by(EmailMessageORM.sent_at.desc(), EmailMessageORM.email_id.desc())
                ).all()
            pending = [email_id for email_id, source in rows if source not in indexed]
            return pending, len(rows) - len(pending)

        def load_batch(ids: list[str]):
            with self._db.session() as db:
                records = self._repo.list_messages_scoped(
                    db, user_id=user_id, account_id=account_id, include_html=False, email_ids=ids,
                )
                return [(msg, self._repo.get_thread_scoped(
                            db, user_id=user_id, account_id=account_id, thread_id=msg.thread_id,
                        ), self._repo.list_attachments_for_email(
                            db, user_id=user_id, account_id=account_id, email_id=msg.email_id,
                        )) for msg in records]

        async with lock:
            ids, totals["duplicates_skipped"] = await asyncio.to_thread(pending_ids)
            for batch_index, start in enumerate(range(0, len(ids), batch_size)):
                if max_batches is not None and batch_index >= max_batches:
                    break
                if getattr(provider, "has_interactive_waiters", False):
                    await asyncio.sleep(0.05)
                inputs = []
                for msg, thread, attachments in await asyncio.to_thread(load_batch, ids[start:start + batch_size]):
                    stored = []
                    for attachment in attachments:
                        key = build_account_object_key(user_id, account_id,
                            f"email/{msg.external_message_id}/attachments/{attachment.external_attachment_id}/{attachment.filename}")
                        try:
                            data = await self._ingestor._storage.get_object(
                                user_id=user_id, account_id=account_id, object_key=key)
                        except Exception:
                            # Raw sync may not have archived the attachment bytes.
                            # Keep the locally persisted reference and never upload an empty replacement.
                            continue
                        stored.append(EmailAttachmentInput(
                            attachment_id=attachment.external_attachment_id, filename=attachment.filename,
                            data=data, content_type=attachment.content_type,
                        ))
                    inputs.append(EmailInput(
                        message_id=msg.external_message_id,
                        thread_id=thread.external_thread_id if thread else msg.thread_id,
                        subject=msg.subject, sender=msg.sender, sent_at=_utc_iso(msg.sent_at),
                        body=msg.body_text, attachments=tuple(stored),
                    ))
                batch = EmailBatch(
                    account_id=account_id, messages=tuple(inputs),
                    next_cursor=checkpoint.cursor if checkpoint else None,
                    complete=bool(checkpoint and checkpoint.stage == "completed" and start + batch_size >= len(ids)),
                )
                result = await self._ingest_fenced(
                    lease, scope, batch,
                    active_provider_only=provider_name is None,
                )
                for name in totals:
                    totals[name] += result[name]
                await asyncio.sleep(0)
        return totals
