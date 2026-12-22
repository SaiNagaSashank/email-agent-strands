"""Regression tests for ingestion reliability, retries, backpressure, and telemetry."""

from __future__ import annotations

import asyncio

import pytest

from app.db.base import DatabaseManager
from app.db.orm import UserORM
from app.errors import ConflictError
from app.integrations.live.ingestion import (
    EmailBatch,
    EmailInput,
    EmailMemoryIngestor,
)
from app.integrations.live.providers import (
    PermanentMemoryProviderError,
    RetryableMemoryProviderError,
)
from app.jobs.service import BackgroundJobService
from app.memory.base import MemoryProvider
from app.models.account import ConnectedAccount
from app.models.job import JobStatus
from app.models.memory import (
    MemoryCreateRequest,
    MemoryHealthStatus,
    MemoryRecord,
    MemoryScope,
    MemorySearchResult,
    MemoryUpdateRequest,
    ProviderCapabilities,
)
from app.storage.mock import InMemoryObjectStorage


class _FlakyProvider(MemoryProvider):
    def __init__(self, *, fail_times: int = 0, permanent: bool = False) -> None:
        self._fail_times = fail_times
        self._permanent = permanent
        self.calls = 0

    @property
    def provider_name(self) -> str:
        return "mock_cognee"

    @property
    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(provider_name="mock_cognee", is_mock=True)

    async def add_memory(self, scope: MemoryScope, request: MemoryCreateRequest) -> MemoryRecord:
        self.calls += 1
        if self._permanent:
            raise PermanentMemoryProviderError("invalid model")
        if self.calls <= self._fail_times:
            raise RetryableMemoryProviderError("transient timeout")
        return MemoryRecord(
            memory_id=f"mem_{self.calls}",
            provider_name=self.provider_name,
            namespace_key=scope.namespace_key,
            user_id=scope.user_id,
            account_id=scope.account_id,
            content=request.content,
        )

    async def search_memories(self, scope: MemoryScope, query: str, *, top_k: int = 5) -> list[MemorySearchResult]:
        return []

    async def list_memories(self, scope: MemoryScope, *, limit: int = 100) -> list[MemoryRecord]:
        return []

    async def update_memory(self, scope: MemoryScope, memory_id: str, request: MemoryUpdateRequest) -> MemoryRecord:
        raise NotImplementedError

    async def delete_memory(self, scope: MemoryScope, memory_id: str) -> bool:
        return False

    async def clear_namespace(self, scope: MemoryScope) -> int:
        return 0

    async def health_check(self) -> MemoryHealthStatus:
        return MemoryHealthStatus(provider_name=self.provider_name, healthy=True, status="ok", is_mock=True)


@pytest.mark.asyncio
async def test_ingestor_retries_transient_errors_and_records_metrics(tmp_path) -> None:
    prov = _FlakyProvider(fail_times=1)
    storage = InMemoryObjectStorage(bucket="test-bucket")
    ingestor = EmailMemoryIngestor(
        ledger_path=tmp_path / "ledger.sqlite3",
        storage=storage,
        providers={"mock_cognee": prov},
        max_retries=2,
        backoff_base=0.01,
    )
    scope = MemoryScope.create(user_id="u1", account_id="a1", provider_name="mock_cognee")
    batch = EmailBatch(
        account_id="a1",
        messages=(
            EmailInput(
                message_id="m1",
                thread_id="t1",
                subject="Hello",
                sender="a@b.com",
                sent_at="2026-12-22T00:00:00+00:00",
                body="World",
            ),
        ),
    )
    res = await ingestor.ingest(user_id="u1", scope=scope, batch=batch)
    assert res == {"processed": 1, "duplicates_skipped": 0}
    assert prov.calls == 2

    cov = await ingestor.coverage(user_id="u1", account_id="a1", provider_name="mock_cognee", available=1)
    assert cov.artifacts_stored == 1
    assert cov.retried_count == 1
    assert cov.failed_count == 0

    summary = ingestor.metrics.summarize("mock_cognee")
    assert summary.sample_size == 1
    assert summary.total_emails == 1
    assert summary.retry_count == 1
    assert "total_batch_ms" in summary.stages_p50_ms
    assert "total_batch_ms" in summary.stages_p95_ms


@pytest.mark.asyncio
async def test_ingestor_does_not_retry_permanent_error(tmp_path) -> None:
    prov = _FlakyProvider(permanent=True)
    storage = InMemoryObjectStorage(bucket="test-bucket")
    ingestor = EmailMemoryIngestor(
        ledger_path=tmp_path / "ledger.sqlite3",
        storage=storage,
        providers={"mock_cognee": prov},
        max_retries=3,
        backoff_base=0.01,
    )
    scope = MemoryScope.create(user_id="u1", account_id="a1", provider_name="mock_cognee")
    batch = EmailBatch(
        account_id="a1",
        messages=(
            EmailInput(
                message_id="m1",
                thread_id="t1",
                subject="Hello",
                sender="a@b.com",
                sent_at="2026-12-22T00:00:00+00:00",
                body="World",
            ),
        ),
    )
    with pytest.raises(PermanentMemoryProviderError):
        await ingestor.ingest(user_id="u1", scope=scope, batch=batch)
    assert prov.calls == 1
    cov = await ingestor.coverage(user_id="u1", account_id="a1", provider_name="mock_cognee", available=1)
    assert cov.failed_count == 1
    assert cov.retried_count == 0


@pytest.mark.asyncio
async def test_background_job_backpressure_and_cancellation(tmp_path) -> None:
    db = DatabaseManager(f"sqlite:///{(tmp_path / 'jobs.sqlite3').as_posix()}")
    db.create_schema()
    from app.db.repositories import AccountRepository

    with db.session() as session:
        session.add(UserORM(user_id="u1", display_name="User"))
        session.flush()
        AccountRepository().create(
            session,
            ConnectedAccount(
                account_id="a1",
                user_id="u1",
                provider="mock_gmail",
                external_account_id="a1@example.com",
                display_label="A1",
                active_memory_provider="mock_cognee",
            ),
        )

    jobs = BackgroundJobService(db, max_concurrent_jobs=1)
    started = asyncio.Event()
    release = asyncio.Event()

    async def _slow(_job_id: str) -> dict[str, object]:
        started.set()
        await release.wait()
        return {"ok": True}

    j1 = jobs.enqueue_scoped_task(user_id="u1", account_id="a1", job_type="sync", task_fn=_slow, max_queued_per_account=2)
    await started.wait()
    j2 = jobs.enqueue_scoped_task(user_id="u1", account_id="a1", job_type="sync", task_fn=_slow, max_queued_per_account=2)
    with pytest.raises(ConflictError, match="Backpressure"):
        jobs.enqueue_scoped_task(user_id="u1", account_id="a1", job_type="sync", task_fn=_slow, max_queued_per_account=2)

    cancelled = jobs.cancel_job(user_id="u1", account_id="a1", job_id=j1.job_id)
    assert cancelled.status == JobStatus.CANCELLED
    jobs.cancel_job(user_id="u1", account_id="a1", job_id=j2.job_id)
    release.set()
    await asyncio.sleep(0)
