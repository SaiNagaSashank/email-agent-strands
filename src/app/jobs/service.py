"""Background job service enforcing explicit ``(user_id, account_id)`` scoping."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from app.db.base import DatabaseManager
from app.db.repositories import AccountRepository, BackgroundJobRepository
from app.errors import NotFoundError
from app.logging import get_logger
from app.models.account import utc_now
from app.models.job import BackgroundJob, JobStatus

logger = get_logger(__name__)


class BackgroundJobService:
    """Tracks account-scoped background jobs and prevents cross-account leakage."""

    def __init__(self, db: DatabaseManager) -> None:
        self._db = db
        self._accounts = AccountRepository()
        self._jobs = BackgroundJobRepository()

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
                    error_summary=type(exc).__name__,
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

    def cancel_all_for_account(self, *, user_id: str, account_id: str) -> int:
        """Invalidate and cancel all queued/running jobs for ``(user_id, account_id)``."""
        from sqlalchemy import update
        from app.db.orm import BackgroundJobORM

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
