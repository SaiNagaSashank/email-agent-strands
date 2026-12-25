"""Durable backend-owned automatic email sync, memory indexing, and task extraction scheduler."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any

from sqlalchemy import select

from app.db.base import DatabaseManager
from app.db.orm import ConnectedAccountORM, EmailSyncCheckpointORM
from app.db.repositories import AccountRepository, EmailRepository
from app.email.sync import EmailSyncService
from app.errors import AuthenticationError, ScopeIsolationError
from app.integrations.live.ingestion import EmailMemoryIngestor
from app.logging import get_logger
from app.memory.registry import MemoryProviderRegistry
from app.models.account import AccountStatus, utc_now
from app.models.email import EmailSyncCheckpoint

logger = get_logger(__name__)


def _as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _is_rate_limit_error(exc: Exception) -> bool:
    msg = f"{type(exc).__name__}: {exc}".lower()
    return "429" in msg or "rate limit" in msg or "ratelimit" in msg or "quota" in msg


def _compute_backoff_seconds(consecutive_failures: int, exc: Exception | None = None, *, base: float = 5.0, cap: float = 300.0) -> float:
    retry_after = getattr(exc, "retry_after", None) if exc is not None else None
    if isinstance(retry_after, (int, float)) and retry_after > 0:
        return min(cap, float(retry_after))
    exp = min(cap, base * (2 ** max(0, consecutive_failures - 1)))
    if exc is not None and _is_rate_limit_error(exc):
        return min(cap, max(exp, 30.0))
    return float(exp)


class SyncScheduler:
    """Schedules automatic raw email sync, incremental polling, and separate memory indexing."""

    def __init__(
        self,
        *,
        db: DatabaseManager,
        email_sync: EmailSyncService,
        ingestor: EmailMemoryIngestor | None = None,
        memory_registry: MemoryProviderRegistry | None = None,
        task_service: Any | None = None,
        workspace: Any | None = None,
        allow_live_llm_for_gmail: bool = False,
        poll_interval_seconds: float = 60.0,
        batch_size: int = 25,
        memory_batch_size: int = 3,
    ) -> None:
        self._db = db
        self._email_sync = email_sync
        self._ingestor = ingestor
        self._memory_registry = memory_registry
        self._task_service = task_service
        self._workspace = workspace
        self._allow_live_llm_for_gmail = allow_live_llm_for_gmail
        self._poll_interval = max(0.2, poll_interval_seconds)
        self._batch_size = max(1, batch_size)
        self._memory_batch_size = max(1, memory_batch_size)
        self._accounts = AccountRepository()
        self._repo = EmailRepository()
        self._tasks: dict[tuple[str, str], asyncio.Task[None]] = {}
        self._index_tasks: dict[tuple[str, str], asyncio.Task[None]] = {}
        self._index_retry: dict[tuple[str, str], tuple[int, float]] = {}
        self._wake_events: dict[tuple[str, str], asyncio.Event] = {}
        self._stopping = False

    def is_running(self, *, user_id: str, account_id: str) -> bool:
        task = self._tasks.get((user_id, account_id))
        return task is not None and not task.done()

    def start(self) -> None:
        self._stopping = False
        self.resume_eligible_on_startup()

    async def stop(self) -> None:
        self._stopping = True
        tasks = list(self._tasks.values()) + list(self._index_tasks.values())
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()
        self._index_tasks.clear()
        self._wake_events.clear()

    def resume_eligible_on_startup(self) -> list[tuple[str, str]]:
        """Resume active, non-paused accounts after application restart.

        If multiple local users share the same external Gmail address, only the
        most recently connected active workspace is resumed automatically so
        competing schedulers never contend on the same mailbox or worker pipe.
        """
        resumed: list[tuple[str, str]] = []
        seen_external: set[tuple[str, str]] = set()
        with self._db.session() as db:
            active_rows = db.execute(
                select(ConnectedAccountORM)
                .where(ConnectedAccountORM.status == AccountStatus.ACTIVE.value)
                .order_by(ConnectedAccountORM.last_connected_at.desc(), ConnectedAccountORM.created_at.desc())
            ).scalars().all()
            for acct in active_rows:
                chk = db.execute(
                    select(EmailSyncCheckpointORM).where(
                        EmailSyncCheckpointORM.user_id == acct.user_id,
                        EmailSyncCheckpointORM.account_id == acct.account_id,
                    )
                ).scalar_one_or_none()
                if chk is not None and chk.paused:
                    continue
                if acct.provider == "gmail" and acct.external_account_id:
                    ext_key = (acct.provider, acct.external_account_id.lower())
                    if ext_key in seen_external:
                        logger.warning(
                            "sync_scheduler_skipping_duplicate_active_mailbox",
                            user_id=acct.user_id,
                            account_id=acct.account_id,
                            provider=acct.provider,
                        )
                        continue
                    seen_external.add(ext_key)
                if chk is not None or acct.provider == "gmail":
                    resumed.append((acct.user_id, acct.account_id))
        for uid, aid in resumed:
            self.ensure_started(user_id=uid, account_id=aid)
        return resumed

    def ensure_started(self, *, user_id: str, account_id: str) -> bool:
        """Start background sync loop for account if not already running; returns True if newly started."""
        if self._stopping:
            return False
        key = (user_id, account_id)
        existing = self._tasks.get(key)
        if existing is not None and not existing.done():
            ev = self._wake_events.get(key)
            if ev is not None:
                ev.set()
            return False
        ev = asyncio.Event()
        ev.set()
        self._wake_events[key] = ev
        self._tasks[key] = asyncio.create_task(self._run_account_loop(user_id, account_id, ev))
        return True

    async def trigger_now(self, *, user_id: str, account_id: str) -> EmailSyncCheckpoint | None:
        """Ensure scheduler is running, unpause if needed, and wake immediately."""
        with self._db.session() as db:
            acct = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
            if acct is None:
                return None
            chk = self._repo.get_checkpoint_scoped(db, user_id=user_id, account_id=account_id, provider=acct.provider)
            if chk is not None and chk.paused:
                chk.paused = False
                chk.status = "resumed"
                chk.next_retry_at = None
                self._repo.upsert_checkpoint(db, chk)
        self.ensure_started(user_id=user_id, account_id=account_id)
        ev = self._wake_events.get((user_id, account_id))
        if ev is not None:
            ev.set()
        return self._email_sync.get_sync_checkpoint(user_id=user_id, account_id=account_id)

    async def pause(
        self, *, user_id: str, account_id: str, timeout_s: float | None = None
    ) -> EmailSyncCheckpoint | None:
        """Pause and drain before a workspace lifecycle transition."""
        checkpoint = self.request_pause(user_id=user_id, account_id=account_id)
        key = (user_id, account_id)
        for task in (self._tasks.get(key), self._index_tasks.get(key)):
            if task is not None and not task.done():
                task.cancel()
                try:
                    if timeout_s is not None:
                        await asyncio.wait_for(task, timeout=timeout_s)
                    else:
                        await task
                except (asyncio.CancelledError, asyncio.TimeoutError):
                    pass
        return checkpoint

    def request_pause(self, *, user_id: str, account_id: str) -> EmailSyncCheckpoint | None:
        """Acknowledge the requested pause without interrupting a storage write."""
        with self._db.session() as db:
            acct = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
            if acct is None:
                return None
            chk = self._repo.get_checkpoint_scoped(db, user_id=user_id, account_id=account_id, provider=acct.provider)
            if chk is None:
                chk = EmailSyncCheckpoint(
                    user_id=user_id,
                    account_id=account_id,
                    provider=acct.provider,
                    paused=True,
                    status="paused",
                )
            else:
                chk.paused = True
                chk.status = "paused"
            checkpoint = self._repo.upsert_checkpoint(db, chk)
        event = self._wake_events.get((user_id, account_id))
        if event is not None:
            event.set()
        return checkpoint

    async def resume(self, *, user_id: str, account_id: str) -> EmailSyncCheckpoint | None:
        return await self.trigger_now(user_id=user_id, account_id=account_id)

    async def retry_failures(self, *, user_id: str, account_id: str) -> EmailSyncCheckpoint | None:
        with self._db.session() as db:
            acct = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
            if acct is None:
                return None
            chk = self._repo.get_checkpoint_scoped(db, user_id=user_id, account_id=account_id, provider=acct.provider)
            if chk is not None:
                chk.paused = False
                chk.consecutive_failures = 0
                chk.next_retry_at = None
                chk.error_summary = None
                chk.status = "retrying"
                self._repo.upsert_checkpoint(db, chk)
        return await self.trigger_now(user_id=user_id, account_id=account_id)

    def get_scheduler_status(self, *, user_id: str, account_id: str) -> dict[str, object]:
        chk = self._email_sync.get_sync_checkpoint(user_id=user_id, account_id=account_id)
        return {
            "scheduler_running": self.is_running(user_id=user_id, account_id=account_id),
            "paused": chk.paused if chk is not None else False,
            "consecutive_failures": chk.consecutive_failures if chk is not None else 0,
            "next_retry_at": chk.next_retry_at.isoformat() if (chk is not None and chk.next_retry_at) else None,
            "last_error": chk.error_summary if chk is not None else None,
        }

    async def _run_account_loop(self, user_id: str, account_id: str, wake_event: asyncio.Event) -> None:
        try:
            while not self._stopping:
                try:
                    await asyncio.wait_for(wake_event.wait(), timeout=self._poll_interval)
                except asyncio.TimeoutError:
                    pass
                wake_event.clear()
                if self._stopping:
                    break

                with self._db.session() as db:
                    acct = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
                    if acct is None or acct.status != AccountStatus.ACTIVE:
                        break
                    chk = self._repo.get_checkpoint_scoped(db, user_id=user_id, account_id=account_id, provider=acct.provider)
                    if chk is not None and chk.paused:
                        break
                    if chk is not None and chk.next_retry_at is not None:
                        retry_at = _as_utc(chk.next_retry_at)
                        now = utc_now()
                        if retry_at > now:
                            continue

                try:
                    # Step 1: Raw email synchronization only (keeps raw search fast and unblocked).
                    checkpoint = await self._email_sync.sync_account(
                        user_id=user_id,
                        account_id=account_id,
                        batch_size=self._batch_size,
                        ingest_memories=False,
                        respect_pause=True,
                    )
                    if checkpoint.paused:
                        break
                    if checkpoint.consecutive_failures > 0 or checkpoint.next_retry_at is not None:
                        with self._db.session() as db:
                            checkpoint.consecutive_failures = 0
                            checkpoint.next_retry_at = None
                            checkpoint.error_summary = None
                            self._repo.upsert_checkpoint(db, checkpoint)

                    # Step 2: Low-priority incremental task extraction (local deterministic, no LLM required).
                    if self._task_service is not None:
                        try:
                            await self._task_service.extract_incremental(user_id=user_id, account_id=account_id)
                        except asyncio.CancelledError:
                            raise
                        except Exception as task_exc:
                            logger.warning("scheduler_task_extraction_error", account_id=account_id, error=type(task_exc).__name__)

                    # Step 3: Schedule memory indexing separately so slow LLM/Cognee batches
                    # never block raw Gmail sync or interactive email search.
                    self._schedule_indexing_task(user_id=user_id, account_id=account_id)

                    # If progressive sync still has pending historical batches, yield generously
                    # so interactive requests (inbox, search, health, reconnect) stay responsive
                    # and Gmail rate limits are respected.
                    if checkpoint.stage != "completed" and not checkpoint.paused:
                        await asyncio.sleep(1.5)
                        wake_event.set()
                except asyncio.CancelledError:
                    raise
                except AuthenticationError as exc:
                    # Genuine auth/reconnection failure: pause account sync instead of retrying forever.
                    with self._db.session() as db:
                        acct = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
                        if acct is not None:
                            chk = self._repo.get_checkpoint_scoped(db, user_id=user_id, account_id=account_id, provider=acct.provider)
                            if chk is not None:
                                chk.paused = True
                                chk.consecutive_failures += 1
                                chk.next_retry_at = None
                                chk.error_summary = f"{type(exc).__name__}: {str(exc)[:200]}"
                                chk.status = "reauth_required"
                                self._repo.upsert_checkpoint(db, chk)
                    logger.warning(
                        "sync_scheduler_paused_reauth_required",
                        account_id=account_id,
                        error=f"{type(exc).__name__}: {exc}"[:200],
                    )
                    break
                except Exception as exc:
                    with self._db.session() as db:
                        acct = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
                        if acct is not None:
                            chk = self._repo.get_checkpoint_scoped(db, user_id=user_id, account_id=account_id, provider=acct.provider)
                            if chk is not None:
                                chk.consecutive_failures += 1
                                delay = _compute_backoff_seconds(chk.consecutive_failures, exc)
                                chk.next_retry_at = utc_now() + timedelta(seconds=delay)
                                chk.error_summary = f"{type(exc).__name__}: {str(exc)[:200]}"
                                chk.status = "rate_limited" if _is_rate_limit_error(exc) else "retry_scheduled"
                                self._repo.upsert_checkpoint(db, chk)
                    logger.warning(
                        "sync_scheduler_batch_error",
                        account_id=account_id,
                        error=f"{type(exc).__name__}: {exc}"[:200],
                    )
        except asyncio.CancelledError:
            pass
        finally:
            self._tasks.pop((user_id, account_id), None)

    def _schedule_indexing_task(self, *, user_id: str, account_id: str) -> None:
        if self._stopping:
            return
        key = (user_id, account_id)
        if self._index_retry.get(key, (0, 0.0))[1] > asyncio.get_running_loop().time():
            return
        existing = self._index_tasks.get(key)
        if existing is not None and not existing.done():
            return
        self._index_tasks[key] = asyncio.create_task(
            self._run_indexing_background(user_id=user_id, account_id=account_id)
        )

    async def _run_indexing_background(self, *, user_id: str, account_id: str) -> None:
        key = (user_id, account_id)
        try:
            await self._index_missing_memories_step(user_id=user_id, account_id=account_id)
            self._index_retry.pop(key, None)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            failures = self._index_retry.get(key, (0, 0.0))[0] + 1
            delay = _compute_backoff_seconds(min(failures, 10), exc, base=15)
            self._index_retry[key] = (failures, asyncio.get_running_loop().time() + delay)
            logger.warning(
                "scheduler_memory_indexing_error",
                account_id=account_id,
                error=f"{type(exc).__name__}: {exc}"[:200],
            )
        finally:
            self._index_tasks.pop((user_id, account_id), None)

    async def _index_missing_memories_step(self, *, user_id: str, account_id: str) -> None:
        if self._ingestor is None or self._memory_registry is None:
            return
        checkpoint = self._email_sync.get_sync_checkpoint(user_id=user_id, account_id=account_id)
        if checkpoint is not None and checkpoint.paused:
            return
        try:
            await self._email_sync.backfill_provider(
                user_id=user_id, account_id=account_id,
                batch_size=self._memory_batch_size, max_batches=1,
            )
        except ScopeIsolationError:
            # Consent, provider selection or the captured generation changed.
            return
