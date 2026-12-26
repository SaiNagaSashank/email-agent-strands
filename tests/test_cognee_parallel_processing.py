"""Tests for Cognee parallel indexing queue, published read-store, and retrieval isolation."""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from app.errors import ScopeIsolationError
from app.integrations.live.cognee_parallel import (
    CogneeParallelCoordinator,
    HostResourceGuard,
    HostResourceSnapshot,
    PersistentCogneeQueue,
    PublishedReadStore,
)
from app.integrations.live.tombstones import MemoryTombstones
from app.integrations.live.worker import ManagedProviderState
from app.models.memory import (
    MemoryCreateRequest,
    MemoryHealthStatus,
    MemoryRecord,
    MemoryScope,
    MemorySearchResult,
    MemoryUpdateRequest,
)


class _FakeSubprocessWorker:
    def __init__(self, data_root: str, *, delay_s: float = 0.0, pid: int = 1001) -> None:
        self._config = type("Cfg", (), {"data_root": data_root})()
        self._tombstones = MemoryTombstones(":memory:")
        self._current_generation = lambda _scope: 1
        self._state = ManagedProviderState.READY
        self._epoch = 1
        self._pid = pid
        self._delay_s = delay_s
        self.writes: list[str] = []
        self.reads: list[str] = []
        self.closed = False

    @property
    def lifecycle_state(self) -> ManagedProviderState:
        return self._state

    @property
    def worker_pid(self) -> int | None:
        return self._pid

    @property
    def epoch(self) -> int:
        return self._epoch

    def confirm_handles_released(self) -> bool:
        return self.closed

    async def start(self) -> None:
        self.closed = False
        self._state = ManagedProviderState.READY

    async def quiesce(self) -> None:
        self._state = ManagedProviderState.DRAINING

    async def drain(self, *, timeout: float | None = None) -> None:
        return None

    async def close(self) -> None:
        self.closed = True
        self._state = ManagedProviderState.CLOSED

    async def reopen(self) -> None:
        self.closed = False
        self._state = ManagedProviderState.READY

    async def readiness_verification(self) -> MemoryHealthStatus:
        return MemoryHealthStatus(provider_name="cognee", healthy=True, status="ready")

    async def health_check(self) -> MemoryHealthStatus:
        return MemoryHealthStatus(provider_name="cognee", healthy=True, status="ready")

    async def add_memories_batch(
        self, scope: MemoryScope, requests: list[MemoryCreateRequest]
    ) -> list[MemoryRecord]:
        if self._delay_s:
            await asyncio.sleep(self._delay_s)
        out: list[MemoryRecord] = []
        for req in requests:
            sid = str(req.metadata.get("source_id") or req.content[:12])
            self.writes.append(sid)
            out.append(
                MemoryRecord(
                    memory_id=f"mem_{sid}",
                    user_id=scope.user_id,
                    account_id=scope.account_id,
                    provider_name="cognee",
                    namespace_key=scope.namespace_key,
                    content=req.content,
                    metadata={"source_id": sid},
                )
            )
        return out

    async def search_memories(
        self, scope: MemoryScope, query: str, *, top_k: int = 5
    ) -> list[MemorySearchResult]:
        self.reads.append(query)
        return [
            MemorySearchResult(
                record=MemoryRecord(
                    memory_id="mem_e1",
                    user_id=scope.user_id,
                    account_id=scope.account_id,
                    provider_name="cognee",
                    namespace_key=scope.namespace_key,
                    content="Published memory",
                    metadata={"source_id": "e1"},
                ),
                score=0.95,
                rank=1,
            ),
            MemorySearchResult(
                record=MemoryRecord(
                    memory_id="mem_deleted",
                    user_id=scope.user_id,
                    account_id=scope.account_id,
                    provider_name="cognee",
                    namespace_key=scope.namespace_key,
                    content="Deleted memory",
                    metadata={"source_id": "deleted_src"},
                ),
                score=0.90,
                rank=2,
            ),
        ]

    async def list_memories(self, scope: MemoryScope, *, limit: int = 200) -> list[MemoryRecord]:
        return [h.record for h in await self.search_memories(scope, "list", top_k=limit)]

    async def update_memory(
        self, scope: MemoryScope, memory_id: str, request: MemoryUpdateRequest
    ) -> MemoryRecord:
        return MemoryRecord(
            memory_id=memory_id,
            user_id=scope.user_id,
            account_id=scope.account_id,
            provider_name="cognee",
            namespace_key=scope.namespace_key,
            content=request.content,
        )

    async def delete_memory(self, scope: MemoryScope, memory_id: str) -> bool:
        return True

    async def clear_namespace(self, scope: MemoryScope) -> int:
        self.writes.clear()
        return 1

    async def reset_account(self, scope: MemoryScope) -> int:
        self.writes.clear()
        return 1


def test_persistent_queue_disjoint_claims_and_dedup(tmp_path: Path) -> None:
    q = PersistentCogneeQueue(tmp_path / "q.sqlite3")
    scope = MemoryScope.create(user_id="u1", account_id="a1", provider_name="cognee")
    b1 = [MemoryCreateRequest(content="email 1", metadata={"source_id": "s1"})]
    b2 = [MemoryCreateRequest(content="email 2", metadata={"source_id": "s2"})]

    j1, new1 = q.enqueue_batch(scope, b1)
    j1_dup, new_dup = q.enqueue_batch(scope, b1)
    j2, new2 = q.enqueue_batch(scope, b2)
    assert new1 is True
    assert new_dup is False and j1_dup == j1
    assert new2 is True

    c1 = q.claim_next("ext-0")
    c2 = q.claim_next("ext-1")
    c3 = q.claim_next("ext-0")
    assert c1 is not None and c2 is not None and c3 is None
    assert {c1.job_id, c2.job_id} == {j1, j2}

    q.mark_committed(c1.job_id, "ext-0")
    q.mark_failed(c2.job_id, "ext-1", "transient", retryable=True)
    reclaimed = q.claim_next("ext-0")
    assert reclaimed is not None and reclaimed.job_id == c2.job_id


def test_published_read_store_atomic_swap(tmp_path: Path) -> None:
    writer_root = tmp_path / "writer"
    (writer_root / "system" / "databases").mkdir(parents=True)
    (writer_root / "system" / "databases" / "cognee.db").write_text("v1", encoding="utf-8")
    (writer_root / "system" / "databases" / "cognee.db-wal").write_text("wal", encoding="utf-8")
    (writer_root / "system" / "databases" / "cognee.db.lock").write_text("lock", encoding="utf-8")

    store = PublishedReadStore(tmp_path / "read_store")
    (store.root / ".staging_interrupted").mkdir(parents=True)
    p1 = store.publish_from(writer_root)
    assert p1.exists()
    assert (p1 / "system" / "databases" / "cognee.db").read_text(encoding="utf-8") == "v1"
    assert (p1 / "system" / "databases" / "cognee.db-wal").read_text(encoding="utf-8") == "wal"
    assert not (p1 / "system" / "databases" / "cognee.db.lock").exists()
    assert store.active_path() == p1

    (writer_root / "system" / "databases" / "cognee.db").write_text("v2", encoding="utf-8")
    p2 = store.publish_from(writer_root)
    assert store.active_path() == p2
    assert not p1.exists()


@pytest.mark.asyncio
async def test_parallel_coordinator_concurrent_retrieval_tombstones_and_fencing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        HostResourceGuard,
        "sample",
        staticmethod(lambda: HostResourceSnapshot(cpu_count=8, total_ram_mb=8192.0, available_ram_mb=2048.0, available_pagefile_mb=4096.0, memory_load_percent=50)),
    )
    writer_root = tmp_path / "writer"
    (writer_root / "system" / "databases").mkdir(parents=True)
    (writer_root / "system" / "databases" / "data.txt").write_text("ok", encoding="utf-8")

    writer = _FakeSubprocessWorker(str(writer_root), delay_s=0.15, pid=111)
    readers: list[_FakeSubprocessWorker] = []
    gen = 1

    def make_reader(read_root: str) -> _FakeSubprocessWorker:
        r = _FakeSubprocessWorker(read_root, delay_s=0.0, pid=222)
        readers.append(r)
        return r

    tombstones = MemoryTombstones(tmp_path / "tombstones.sqlite3")
    scope = MemoryScope.create(user_id="u1", account_id="a1", provider_name="cognee")
    tombstones.begin(scope.namespace_key, "deleted_src")
    tombstones.finish(scope.namespace_key, "deleted_src")

    extract_barrier = asyncio.Barrier(2)

    async def concurrent_extract(_scope: MemoryScope, reqs_in: list[MemoryCreateRequest]) -> list[MemoryCreateRequest]:
        await asyncio.wait_for(extract_barrier.wait(), timeout=2.0)
        return reqs_in

    coord = CogneeParallelCoordinator(
        writer,  # type: ignore[arg-type]
        reader_factory=make_reader,  # type: ignore[arg-type]
        parallel_enabled=True,
        extraction_workers=2,
        dedicated_retrieval_worker=True,
        min_available_ram_mb=512,
        tombstones=tombstones,
        current_generation=lambda _s: gen,
        extract_fn=concurrent_extract,
    )

    pub = await coord.publish_read_store()
    assert pub is not None and len(readers) == 1
    assert coord.reader_pid == 222

    # Concurrent retrieval while writer is running a slow batch must NOT wait on writer
    reqs = [MemoryCreateRequest(content=f"mail {i}", metadata={"source_id": f"m{i}"}) for i in range(4)]
    write_task = asyncio.create_task(coord.add_memories_batch(scope, reqs))
    await asyncio.sleep(0.02)
    hits = await coord.search_memories(scope, "published", top_k=5)
    assert len(hits) == 1 and hits[0].record.memory_id == "mem_e1"
    assert readers[0].reads == ["published"]

    written = await write_task
    assert len(written) == 4
    assert sorted(writer.writes) == ["m0", "m1", "m2", "m3"]
    assert coord.max_concurrent_extractions >= 2
    assert coord.max_concurrent_writes == 1

    # Generation change during/after read is rejected immediately
    gen = 2
    coord._current_generation = lambda _s: 2
    # Simulate generation mismatch mid-read
    orig_gen = coord._current_generation
    calls = {"n": 0}

    def flipping_gen(_s: MemoryScope) -> int:
        calls["n"] += 1
        return 1 if calls["n"] == 1 else 2

    coord._current_generation = flipping_gen
    with pytest.raises(ScopeIsolationError):
        await coord.search_memories(scope, "after_switch", top_k=5)
    coord._current_generation = orig_gen

    # Safe shutdown closes both writer and reader and confirms handles released
    await coord.quiesce()
    await coord.drain()
    await coord.close()
    assert coord.confirm_handles_released() is True


def test_resource_guard_single_worker_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        HostResourceGuard,
        "sample",
        staticmethod(lambda: HostResourceSnapshot(cpu_count=8, total_ram_mb=8192.0, available_ram_mb=300.0, available_pagefile_mb=2048.0, memory_load_percent=96)),
    )
    workers, _snap, reason = HostResourceGuard.effective_worker_count(
        enabled=True, requested_workers=2, min_available_ram_mb=768
    )
    assert workers == 1
    assert reason is not None and reason.startswith("low_available_ram:")
