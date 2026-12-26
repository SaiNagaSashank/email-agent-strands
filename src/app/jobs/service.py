"""Background job service enforcing explicit ``(user_id, account_id)`` scoping."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from app.db.base import DatabaseManager
from app.db.repositories import AccountRepository, BackgroundJobRepository
from app.errors import ConflictError, NotFoundError
from app.logging import get_logger
from app.models.account import utc_now
from app.models.job import BackgroundJob, JobStatus

logger = get_logger(__name__)


def _classify_job_error(exc: Exception) -> str:
    if getattr(exc, "retryable", None) is False or isinstance(exc, (PermissionError, ValueError, LookupError)):
        return f"permanent:{type(exc).__name__}"
    return f"retryable:{type(exc).__name__}"


class BackgroundJobService:
    """Tracks account-scoped background jobs with backpressure and cancellation."""

    def __init__(self, db: DatabaseManager, *, max_concurrent_jobs: int = 2) -> None:
        self._db = db
        self._accounts = AccountRepository()
        self._jobs = BackgroundJobRepository()
        self._sem = asyncio.Semaphore(max(1, max_concurrent_jobs))
        self._tasks: dict[str, asyncio.Task[Any]] = {}
        self._task_accounts: dict[str, tuple[str, str]] = {}

    def create_job(
        self,
        *,
        user_id: str,
        account_id: str,
        job_type: str,
    ) -> BackgroundJob:
        with self._db.session() as db:
            if self._accounts.get_scoped(db, user_id=user_id, account_id=account_id) is None:
                raise NotFoundError("Connected account not found in user scope")
            job = self._jobs.create(
                db,
                BackgroundJob(
                    user_id=user_id,
                    account_id=account_id,
                    job_type=job_type,
                    status=JobStatus.QUEUED,
                    progress=0,
                ),
            )
        logger.info(
            "background_job_created",
            user_id=user_id,
            account_id=account_id,
            job_id=job.job_id,
            job_type=job_type,
        )
        return job

    def enqueue_scoped_task(
        self,
        *,
        user_id: str,
        account_id: str,
        job_type: str,
        task_fn: Callable[[str], Awaitable[dict[str, object]]],
        max_queued_per_account: int = 3,
    ) -> BackgroundJob:
        """Queue an async background task with per-account backpressure and cancellation."""
        active_for_account = [
            j
            for j in self.list_jobs(user_id=user_id, account_id=account_id)
            if j.status in {JobStatus.QUEUED, JobStatus.RUNNING}
        ]
        existing = next((job for job in active_for_account
                         if job.job_type == job_type and job.job_id in self._tasks), None)
        if existing is not None and job_type.startswith("memory_backfill:"):
            return existing
        if len(active_for_account) >= max_queued_per_account:
            raise ConflictError(
                f"Backpressure limit reached ({max_queued_per_account} active/queued jobs for this account)."
            )

        job = self.create_job(user_id=user_id, account_id=account_id, job_type=job_type)

        async def _runner() -> None:
            try:
                async with self._sem:
                    if self.is_cancelled(user_id=user_id, account_id=account_id, job_id=job.job_id):
                        return
                    with self._db.session() as db:
                        self._jobs.update(
                            db,
                            user_id=user_id,
                            account_id=account_id,
                            job_id=job.job_id,
                            status=JobStatus.RUNNING,
                            progress=10,
                        )
                    summary = await task_fn(job.job_id)
                    if not self.is_cancelled(user_id=user_id, account_id=account_id, job_id=job.job_id):
                        with self._db.session() as db:
                            self._jobs.update(
                                db,
                                user_id=user_id,
                                account_id=account_id,
                                job_id=job.job_id,
                                status=JobStatus.COMPLETED,
                                progress=100,
                                result_summary=summary,
                                completed_at=utc_now(),
                            )
            except asyncio.CancelledError:
                with self._db.session() as db:
                    self._jobs.update(
                        db,
                        user_id=user_id,
                        account_id=account_id,
                        job_id=job.job_id,
                        status=JobStatus.CANCELLED,
                        progress=100,
                        completed_at=utc_now(),
                        error_summary="Cancelled",
                    )
            except Exception as exc:
                with self._db.session() as db:
                    self._jobs.update(
                        db,
                        user_id=user_id,
                        account_id=account_id,
                        job_id=job.job_id,
                        status=JobStatus.FAILED,
                        progress=100,
                        error_summary=_classify_job_error(exc),
                        completed_at=utc_now(),
                    )
            finally:
                self._tasks.pop(job.job_id, None)
                self._task_accounts.pop(job.job_id, None)

        task = asyncio.create_task(_runner())
        self._tasks[job.job_id] = task
        self._task_accounts[job.job_id] = (user_id, account_id)
        return job

    async def run_scoped_task(
        self,
        *,
        user_id: str,
        account_id: str,
        job_type: str,
        task_fn: Callable[[], Awaitable[dict[str, object]]],
    ) -> BackgroundJob:
        """Execute an async task under an account-scoped job record."""
        job = self.create_job(user_id=user_id, account_id=account_id, job_type=job_type)
        with self._db.session() as db:
            self._jobs.update(
                db,
                user_id=user_id,
                account_id=account_id,
                job_id=job.job_id,
                status=JobStatus.RUNNING,
                progress=10,
            )
        try:
            summary = await task_fn()
        except Exception as exc:
            with self._db.session() as db:
                failed = self._jobs.update(
                    db,
                    user_id=user_id,
                    account_id=account_id,
                    job_id=job.job_id,
                    status=JobStatus.FAILED,
                    progress=100,
                    error_summary=_classify_job_error(exc),
                    completed_at=utc_now(),
                )
            assert failed is not None
            raise

        with self._db.session() as db:
            completed = self._jobs.update(
                db,
                user_id=user_id,
                account_id=account_id,
                job_id=job.job_id,
                status=JobStatus.COMPLETED,
                progress=100,
                result_summary=summary,
                completed_at=utc_now(),
            )
        assert completed is not None
        return completed

    def get_job(self, *, user_id: str, account_id: str, job_id: str) -> BackgroundJob:
        with self._db.session() as db:
            job = self._jobs.get_scoped(
                db, user_id=user_id, account_id=account_id, job_id=job_id
            )
        if job is None:
            raise NotFoundError("Background job not found in account scope")
        return job

    def list_jobs(self, *, user_id: str, account_id: str) -> list[BackgroundJob]:
        with self._db.session() as db:
            return self._jobs.list_scoped(db, user_id=user_id, account_id=account_id)

    def cancel_job(self, *, user_id: str, account_id: str, job_id: str) -> BackgroundJob:
        """Cancel a specific queued/running job."""
        job = self.get_job(user_id=user_id, account_id=account_id, job_id=job_id)
        if job.status in {JobStatus.QUEUED, JobStatus.RUNNING}:
            with self._db.session() as db:
                updated = self._jobs.update(
                    db,
                    user_id=user_id,
                    account_id=account_id,
                    job_id=job_id,
                    status=JobStatus.CANCELLED,
                    progress=job.progress,
                    completed_at=utc_now(),
                    error_summary="Cancelled by user",
                )
                assert updated is not None
                job = updated
        task = self._tasks.get(job_id)
        if task is not None and not task.done():
            task.cancel()
        return job

    def cancel_all_for_account(self, *, user_id: str, account_id: str) -> int:
        """Invalidate and cancel all queued/running jobs for ``(user_id, account_id)``."""
        from sqlalchemy import update
        from app.db.orm import BackgroundJobORM

        for job_id, owner in list(self._task_accounts.items()):
            if owner == (user_id, account_id):
                task = self._tasks.get(job_id)
                if task is not None and not task.done():
                    task.cancel()

        with self._db.session() as db:
            res = db.execute(
                update(BackgroundJobORM)
                .where(
                    BackgroundJobORM.user_id == user_id,
                    BackgroundJobORM.account_id == account_id,
                    BackgroundJobORM.status.in_([JobStatus.QUEUED.value, JobStatus.RUNNING.value]),
                )
                .values(
                    status=JobStatus.CANCELLED.value,
                    completed_at=utc_now(),
                    updated_at=utc_now(),
                    error_summary="Cancelled due to account replacement or removal",
                )
            )
            return int(res.rowcount or 0)

    def is_cancelled(self, *, user_id: str, account_id: str, job_id: str) -> bool:
        with self._db.session() as db:
            job = self._jobs.get_scoped(
                db, user_id=user_id, account_id=account_id, job_id=job_id
            )
            return job is None or job.status == JobStatus.CANCELLED
