"""Cognee parallel indexing and independent retrieval coordinator.

Architecture (verified against Cognee 1.6.14):
- Embedded Ladybug (Kuzu) takes an exclusive process-level lock on ``db_path``,
  and embedded LanceDB + SQLite metadata do not support concurrent multi-process
  mutations.
- Therefore, this module uses:
  1. One shared persistent SQLite WAL ingestion queue (``PersistentCogneeQueue``)
     that prevents duplicate batch processing across workers.
  2. Up to N (default 2) parallel extraction/staging workers bounded by
     ``HostResourceGuard`` (available Windows RAM check) and a pluggable
     ``BedrockControllerHook`` (compatible with Codex's adaptive Bedrock load
     balancer, with interactive request priority preserved).
  3. One coordinated Cognee database writer (``CogneeSubprocessProvider``)
     serializing all Ladybug/LanceDB/SQLite mutations into one unified logical
     knowledge base.
  4. One dedicated Cognee retrieval worker (``CogneeSubprocessProvider``) reading
     from an atomically published read-store (``PublishedReadStore``) so
     assistant queries, Memory Explorer, and Memory Visualizer remain
     responsive during background indexing without partial graph/vector
     visibility or deleted-memory resurrection.
- Guarded behind ``cognee_parallel_processing_enabled`` with automatic
  single-worker fallback when disabled or when host RAM is constrained.
"""

from __future__ import annotations

import asyncio
import ctypes
import hashlib
import json
import os
import shutil
import sqlite3
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, AsyncIterator, Callable, Protocol

from app.errors import ScopeIsolationError
from app.integrations.live.operations import MemoryOperationJournal
from app.integrations.live.providers import RetryableMemoryProviderError
from app.integrations.live.tombstones import MemoryTombstones
from app.integrations.live.worker import (
    CogneeSubprocessProvider,
    CogneeWorkerConfig,
    ManagedProviderState,
)
from app.logging import get_logger
from app.memory.base import MemoryProvider
from app.models.account import new_id
from app.models.memory import (
    MemoryCreateRequest,
    MemoryHealthStatus,
    MemoryRecord,
    MemoryScope,
    MemorySearchResult,
    MemoryUpdateRequest,
    ProviderCapabilities,
)

logger = get_logger(__name__)


@dataclass(frozen=True)
class HostResourceSnapshot:
    cpu_count: int
    total_ram_mb: float
    available_ram_mb: float
    available_pagefile_mb: float
    memory_load_percent: int


class HostResourceGuard:
    """Inspect Windows/host RAM, pagefile, and CPU to prevent OS paging under parallel workers."""

    @staticmethod
    def sample() -> HostResourceSnapshot:
        cpus = os.cpu_count() or 1
        try:
            class _MEM(ctypes.Structure):
                _fields_ = [
                    ("dwLength", ctypes.c_ulong),
                    ("dwMemoryLoad", ctypes.c_ulong),
                    ("ullTotalPhys", ctypes.c_ulonglong),
                    ("ullAvailPhys", ctypes.c_ulonglong),
                    ("ullTotalPageFile", ctypes.c_ulonglong),
                    ("ullAvailPageFile", ctypes.c_ulonglong),
                    ("ullTotalVirtual", ctypes.c_ulonglong),
                    ("ullAvailVirtual", ctypes.c_ulonglong),
                    ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
                ]

            mem = _MEM()
            mem.dwLength = ctypes.sizeof(_MEM)
            if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(mem)):  # type: ignore[attr-defined]
                return HostResourceSnapshot(
                    cpu_count=cpus,
                    total_ram_mb=round(mem.ullTotalPhys / (1024 * 1024), 2),
                    available_ram_mb=round(mem.ullAvailPhys / (1024 * 1024), 2),
                    available_pagefile_mb=round(mem.ullAvailPageFile / (1024 * 1024), 2),
                    memory_load_percent=int(mem.dwMemoryLoad),
                )
        except Exception:
            pass
        return HostResourceSnapshot(
            cpu_count=cpus,
            total_ram_mb=0.0,
            available_ram_mb=4096.0,
            available_pagefile_mb=4096.0,
            memory_load_percent=0,
        )

    @classmethod
    def effective_worker_count(
        cls,
        *,
        enabled: bool,
        requested_workers: int,
        min_available_ram_mb: int,
        max_memory_load_percent: int = 88,
    ) -> tuple[int, HostResourceSnapshot, str | None]:
        snap = cls.sample()
        if not enabled:
            return 1, snap, "feature_flag_disabled"
        if snap.available_ram_mb < float(min_available_ram_mb):
            return 1, snap, f"low_available_ram:{snap.available_ram_mb}MB<{min_available_ram_mb}MB"
        if snap.memory_load_percent >= max_memory_load_percent:
            return 1, snap, f"high_memory_load:{snap.memory_load_percent}%>={max_memory_load_percent}%"
        return max(1, min(requested_workers, snap.cpu_count)), snap, None


class BedrockControllerHook(Protocol):
    """Compatibility seam for Codex's adaptive Bedrock load balancer."""

    @asynccontextmanager
    def slot(self, *, operation: str, priority: int = 1) -> AsyncIterator[None]: ...


class BedrockPriorityHook:
    """Propagate interactive/background priority into Codex's BedrockRequestController."""

    @asynccontextmanager
    async def slot(self, *, operation: str, priority: int = 1) -> AsyncIterator[None]:
        from app.integrations.live.bedrock_control import BEDROCK_REQUEST_PRIORITY

        token = BEDROCK_REQUEST_PRIORITY.set(priority)
        try:
            yield
        finally:
            BEDROCK_REQUEST_PRIORITY.reset(token)


class DefaultPassThroughBedrockHook:
    """No-op default controller when BedrockPriorityHook is not wired."""

    @asynccontextmanager
    async def slot(self, *, operation: str, priority: int = 1) -> AsyncIterator[None]:
        yield


@dataclass(frozen=True)
class QueuedCogneeBatch:
    job_id: str
    user_id: str
    account_id: str
    namespace_key: str
    batch_digest: str
    requests: list[MemoryCreateRequest]
    attempts: int


class PersistentCogneeQueue:
    """Durable SQLite WAL queue guaranteeing disjoint batch claims across workers."""

    def __init__(self, db_path: str | Path) -> None:
        self._path = str(db_path)
        if self._path != ":memory:":
            Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._path, timeout=15.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS cognee_parallel_queue (
                    job_id TEXT PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    account_id TEXT NOT NULL,
                    namespace_key TEXT NOT NULL,
                    batch_digest TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    worker_id TEXT,
                    lease_expires_at REAL,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    error TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    UNIQUE(namespace_key, batch_digest)
                )
                """
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS ix_cpq_status_created ON cognee_parallel_queue(status, created_at)"
            )

    @staticmethod
    def compute_digest(requests: list[MemoryCreateRequest]) -> str:
        canonical = [
            {
                "content": r.content,
                "metadata": r.metadata,
                "tags": r.tags,
            }
            for r in requests
        ]
        return hashlib.sha256(
            json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()

    def enqueue_batch(
        self,
        scope: MemoryScope,
        requests: list[MemoryCreateRequest],
        *,
        max_queue_size: int = 256,
    ) -> tuple[str, bool]:
        """Insert a batch idempotently. Returns ``(job_id, newly_enqueued)``."""
        digest = self.compute_digest(requests)
        now = time.time()
        payload = json.dumps([r.model_dump(mode="json") for r in requests])
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            existing = conn.execute(
                "SELECT job_id, status FROM cognee_parallel_queue WHERE namespace_key=? AND batch_digest=?",
                (scope.namespace_key, digest),
            ).fetchone()
            if existing is not None:
                if existing["status"] in ("pending", "leased", "committed"):
                    conn.execute("COMMIT")
                    return str(existing["job_id"]), False
                # Re-queue failed/cancelled batch
                conn.execute(
                    """
                    UPDATE cognee_parallel_queue
                    SET status='pending', worker_id=NULL, lease_expires_at=NULL, error=NULL, updated_at=?
                    WHERE job_id=?
                    """,
                    (now, existing["job_id"]),
                )
                conn.execute("COMMIT")
                return str(existing["job_id"]), True

            pending_count = int(
                conn.execute(
                    "SELECT COUNT(*) FROM cognee_parallel_queue WHERE status IN ('pending', 'leased')"
                ).fetchone()[0]
            )
            if pending_count >= max_queue_size:
                conn.execute("ROLLBACK")
                raise RetryableMemoryProviderError(
                    f"Cognee parallel queue full ({pending_count}/{max_queue_size})"
                )

            job_id = new_id("cpq")
            conn.execute(
                """
                INSERT INTO cognee_parallel_queue (
                    job_id, user_id, account_id, namespace_key, batch_digest,
                    payload_json, status, attempts, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?)
                """,
                (
                    job_id,
                    scope.user_id,
                    scope.account_id,
                    scope.namespace_key,
                    digest,
                    payload,
                    now,
                    now,
                ),
            )
            conn.execute("COMMIT")
            return job_id, True

    def claim_next(self, worker_id: str, *, lease_seconds: float = 120.0) -> QueuedCogneeBatch | None:
        """Atomically claim the next pending or expired-lease batch."""
        now = time.time()
        lease_until = now + lease_seconds
        with self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """
                SELECT * FROM cognee_parallel_queue
                WHERE status='pending' OR (status='leased' AND lease_expires_at < ?)
                ORDER BY created_at ASC
                LIMIT 1
                """,
                (now,),
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return None
            conn.execute(
                """
                UPDATE cognee_parallel_queue
                SET status='leased', worker_id=?, lease_expires_at=?, attempts=attempts+1, updated_at=?
                WHERE job_id=?
                """,
                (worker_id, lease_until, now, row["job_id"]),
            )
            conn.execute("COMMIT")
            reqs = [MemoryCreateRequest.model_validate(item) for item in json.loads(row["payload_json"])]
            return QueuedCogneeBatch(
                job_id=str(row["job_id"]),
                user_id=str(row["user_id"]),
                account_id=str(row["account_id"]),
                namespace_key=str(row["namespace_key"]),
                batch_digest=str(row["batch_digest"]),
                requests=reqs,
                attempts=int(row["attempts"]) + 1,
            )

    def mark_committed(self, job_id: str, worker_id: str) -> None:
        now = time.time()
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE cognee_parallel_queue
                SET status='committed', lease_expires_at=NULL, error=NULL, updated_at=?
                WHERE job_id=? AND worker_id=?
                """,
                (now, job_id, worker_id),
            )

    def mark_failed(self, job_id: str, worker_id: str, error: str, *, retryable: bool = True) -> None:
        now = time.time()
        new_status = "pending" if retryable else "failed"
        with self._connect() as conn:
            conn.execute(
                """
                UPDATE cognee_parallel_queue
                SET status=?, worker_id=NULL, lease_expires_at=NULL, error=?, updated_at=?
                WHERE job_id=? AND worker_id=?
                """,
                (new_status, error[:500], now, job_id, worker_id),
            )

    def cancel_account(self, user_id: str, account_id: str) -> int:
        now = time.time()
        with self._connect() as conn:
            cur = conn.execute(
                """
                UPDATE cognee_parallel_queue
                SET status='cancelled', lease_expires_at=NULL, updated_at=?
                WHERE user_id=? AND account_id=? AND status IN ('pending', 'leased')
                """,
                (now, user_id, account_id),
            )
            return int(cur.rowcount or 0)

    def clear_account(self, user_id: str, account_id: str) -> int:
        with self._connect() as conn:
            cur = conn.execute(
                "DELETE FROM cognee_parallel_queue WHERE user_id=? AND account_id=?",
                (user_id, account_id),
            )
            return int(cur.rowcount or 0)

    def stats(self) -> dict[str, int]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT status, COUNT(*) AS cnt FROM cognee_parallel_queue GROUP BY status"
            ).fetchall()
            return {str(r["status"]): int(r["cnt"]) for r in rows}


class PublishedReadStore:
    """Atomic versioned read-store for isolated Cognee retrieval."""

    def __init__(self, read_root: str | Path) -> None:
        self._root = Path(read_root)
        self._pointer = self._root / "CURRENT"
        self._version = 0

    @property
    def root(self) -> Path:
        return self._root

    def active_path(self) -> Path | None:
        if not self._pointer.exists():
            return None
        rel = self._pointer.read_text(encoding="utf-8").strip()
        if not rel:
            return None
        candidate = self._root / rel
        return candidate if candidate.exists() else None

    def publish_from(self, writer_data_root: str | Path) -> Path:
        """Copy committed writer DB tree to a staged directory and atomically publish."""
        src = Path(writer_data_root)
        self._root.mkdir(parents=True, exist_ok=True)
        self._version += 1
        version_name = f"v{self._version}_{int(time.time() * 1000)}"
        staging = self._root / f".staging_{version_name}"
        target = self._root / version_name
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)
        staging.mkdir(parents=True, exist_ok=True)

        for sub in ("system", "data_storage"):
            sub_src = src / sub
            if sub_src.exists():
                # Writer is quiesced, drained, and closed before copy; keep WAL files
                # if any exist rather than blindly excluding them, and clean stale staging.
                shutil.copytree(
                    sub_src,
                    staging / sub,
                    ignore=shutil.ignore_patterns("*.lock", "*.tmp"),
                    dirs_exist_ok=True,
                )
        env_file = src / ".env"
        if env_file.exists():
            shutil.copy2(env_file, staging / ".env")

        os.replace(staging, target)
        tmp_ptr = self._root / ".CURRENT.tmp"
        tmp_ptr.write_text(version_name, encoding="utf-8")
        os.replace(tmp_ptr, self._pointer)
        self._cleanup_old_versions(keep=version_name)
        return target

    def _cleanup_old_versions(self, *, keep: str) -> None:
        if not self._root.exists():
            return
        for child in self._root.iterdir():
            if child.is_dir() and child.name.startswith("v") and child.name != keep:
                shutil.rmtree(child, ignore_errors=True)

    def clear(self) -> None:
        if self._root.exists():
            shutil.rmtree(self._root, ignore_errors=True)


class CogneeParallelCoordinator(MemoryProvider):
    """Coordinates parallel extraction workers, single DB writer, and dedicated retrieval worker.

    Preserves the ``MemoryProvider`` + ``ManagedProviderLifecycle`` contracts so
    Strands, ingestion, Memory Explorer, Memory Visualizer, and SnapshotService
    work seamlessly.
    """

    provider_name = "cognee"
    capabilities = CogneeSubprocessProvider.capabilities

    def __init__(
        self,
        writer: CogneeSubprocessProvider,
        *,
        reader_factory: Callable[[str], CogneeSubprocessProvider] | None = None,
        queue_db_path: str | Path | None = None,
        read_store_root: str | Path | None = None,
        parallel_enabled: bool = False,
        extraction_workers: int = 2,
        dedicated_retrieval_worker: bool = True,
        min_available_ram_mb: int = 1024,
        max_queue_size: int = 256,
        bedrock_hook: BedrockControllerHook | None = None,
        tombstones: MemoryTombstones | None = None,
        current_generation: Callable[[MemoryScope], int | None] | None = None,
        extract_fn: Callable[[MemoryScope, list[MemoryCreateRequest]], Any] | None = None,
    ) -> None:
        self._writer = writer
        self._reader_factory = reader_factory
        self._parallel_enabled = parallel_enabled
        self._requested_workers = max(1, extraction_workers)
        self._dedicated_retrieval = dedicated_retrieval_worker
        self._min_available_ram_mb = min_available_ram_mb
        self._max_queue_size = max_queue_size
        self._bedrock = bedrock_hook or BedrockPriorityHook()
        self._tombstones = tombstones or writer._tombstones
        self._current_generation = current_generation or writer._current_generation
        self._extract_fn = extract_fn
        self.max_concurrent_extractions = 0
        self.max_concurrent_writes = 0
        self._inflight_extractions = 0
        self._inflight_writes = 0

        base_root = Path(writer._config.data_root)
        self._queue = PersistentCogneeQueue(queue_db_path or (base_root / "parallel_queue.sqlite3"))
        self._read_store = PublishedReadStore(read_store_root or (base_root.parent / f"{base_root.name}-read-store"))
        self._reader: CogneeSubprocessProvider | None = None
        self._publish_lock = asyncio.Lock()
        self._writer_commit_lock = asyncio.Lock()
        self._dirty_since_publish = False

    def resource_decision(self) -> tuple[int, HostResourceSnapshot, str | None]:
        return HostResourceGuard.effective_worker_count(
            enabled=self._parallel_enabled,
            requested_workers=self._requested_workers,
            min_available_ram_mb=self._min_available_ram_mb,
        )

    @property
    def lifecycle_state(self) -> ManagedProviderState:
        return self._writer.lifecycle_state

    @property
    def worker_pid(self) -> int | None:
        return self._writer.worker_pid

    @property
    def reader_pid(self) -> int | None:
        return self._reader.worker_pid if self._reader is not None else None

    @property
    def epoch(self) -> int:
        return self._writer.epoch

    def confirm_handles_released(self) -> bool:
        writer_ok = self._writer.confirm_handles_released()
        reader_ok = self._reader.confirm_handles_released() if self._reader is not None else True
        return writer_ok and reader_ok

    async def start(self) -> None:
        await self._writer.start()

    async def quiesce(self) -> None:
        await self._writer.quiesce()
        if self._reader is not None:
            await self._reader.quiesce()

    async def drain(self, *, timeout: float | None = None) -> None:
        await self._writer.drain(timeout=timeout)
        if self._reader is not None:
            await self._reader.drain(timeout=timeout)

    async def close(self) -> None:
        await self._writer.close()
        if self._reader is not None:
            await self._reader.close()
            self._reader = None

    async def reopen(self) -> None:
        await self._writer.reopen()
        if self._reader is not None:
            await self._reader.close()
            self._reader = None

    async def readiness_verification(self) -> MemoryHealthStatus:
        return await self._writer.readiness_verification()

    async def health_check(self) -> MemoryHealthStatus:
        return await self._writer.health_check()

    async def publish_read_store(self) -> Path | None:
        """Atomically publish committed writer state to the dedicated retrieval store."""
        if not (self._parallel_enabled and self._dedicated_retrieval and self._reader_factory is not None):
            return None
        async with self._publish_lock:
            # Briefly quiesce writer so Ladybug/LanceDB flush and close cleanly before snapshot copy.
            await self._writer.quiesce()
            await self._writer.drain(timeout=15.0)
            await self._writer.close()
            try:
                published_dir = await asyncio.to_thread(
                    self._read_store.publish_from, self._writer._config.data_root
                )
            finally:
                await self._writer.reopen()

            if self._reader is not None:
                await self._reader.close()
                self._reader = None
            self._reader = self._reader_factory(str(published_dir))
            await self._reader.start()
            self._dirty_since_publish = False
            return published_dir

    def _active_reader(self) -> CogneeSubprocessProvider:
        if (
            self._parallel_enabled
            and self._dedicated_retrieval
            and self._reader is not None
            and self._reader.lifecycle_state == ManagedProviderState.READY
        ):
            return self._reader
        return self._writer

    def _assert_scope_generation(self, scope: MemoryScope, gen_before: int | None) -> None:
        if gen_before is not None and self._current_generation(scope) != gen_before:
            raise ScopeIsolationError("Workspace generation changed during Cognee operation")

    async def add_memory(self, scope: MemoryScope, request: MemoryCreateRequest) -> MemoryRecord:
        async with self._bedrock.slot(operation="cognee_add", priority=1):
            async with self._writer_commit_lock:
                res = await self._writer.add_memory(scope, request)
                self._dirty_since_publish = True
                return res

    async def add_memories_batch(
        self, scope: MemoryScope, requests: list[MemoryCreateRequest]
    ) -> list[MemoryRecord]:
        if not requests:
            return []
        workers, snap, fallback_reason = self.resource_decision()
        if workers <= 1 or len(requests) <= 1:
            if fallback_reason:
                logger.debug(
                    "cognee_parallel_single_worker_fallback",
                    reason=fallback_reason,
                    available_ram_mb=snap.available_ram_mb,
                )
            async with self._bedrock.slot(operation="cognee_batch", priority=1):
                async with self._writer_commit_lock:
                    res = await self._writer.add_memories_batch(scope, requests)
                    self._dirty_since_publish = True
                    return res

        # Split into disjoint sub-batches enqueued into the shared persistent queue
        mid = max(1, (len(requests) + workers - 1) // workers)
        shards = [requests[i : i + mid] for i in range(0, len(requests), mid)]
        for shard in shards:
            self._queue.enqueue_batch(scope, shard, max_queue_size=self._max_queue_size)

        results: list[MemoryRecord] = []
        results_lock = asyncio.Lock()

        async def _worker_loop(worker_idx: int) -> None:
            worker_id = f"ext-{worker_idx}"
            while True:
                job = self._queue.claim_next(worker_id)
                if job is None:
                    return
                try:
                    async with self._bedrock.slot(operation="cognee_extract_and_write", priority=1):
                        # Stage 1: Parallel extraction/preparation (runs concurrently across workers)
                        self._inflight_extractions += 1
                        self.max_concurrent_extractions = max(
                            self.max_concurrent_extractions, self._inflight_extractions
                        )
                        try:
                            prepared_reqs = (
                                await self._extract_fn(scope, job.requests)
                                if self._extract_fn is not None
                                else job.requests
                            )
                        finally:
                            self._inflight_extractions -= 1

                        # Stage 2: Single coordinated writer serializes Ladybug + LanceDB mutations
                        async with self._writer_commit_lock:
                            self._inflight_writes += 1
                            self.max_concurrent_writes = max(
                                self.max_concurrent_writes, self._inflight_writes
                            )
                            try:
                                batch_recs = await self._writer.add_memories_batch(scope, prepared_reqs)
                            finally:
                                self._inflight_writes -= 1
                    self._queue.mark_committed(job.job_id, worker_id)
                    async with results_lock:
                        results.extend(batch_recs)
                except Exception as exc:
                    retryable = isinstance(exc, RetryableMemoryProviderError)
                    self._queue.mark_failed(job.job_id, worker_id, str(exc), retryable=retryable)
                    raise

        await asyncio.gather(*[_worker_loop(i) for i in range(len(shards))])
        self._dirty_since_publish = True
        return results

    async def search_memories(
        self, scope: MemoryScope, query: str, *, top_k: int = 5
    ) -> list[MemorySearchResult]:
        gen_before = self._current_generation(scope)
        reader = self._active_reader()
        async with self._bedrock.slot(operation="cognee_search", priority=0):
            hits = await reader.search_memories(scope, query, top_k=top_k)
        self._assert_scope_generation(scope, gen_before)
        # Filter out any tombstoned records so deleted memories never resurrect from read-store.
        return [
            h
            for h in hits
            if not self._tombstones.contains(scope.namespace_key, str(h.record.metadata.get("source_id") or h.record.memory_id))
        ]

    async def list_memories(
        self, scope: MemoryScope, *, limit: int = 200
    ) -> list[MemoryRecord]:
        gen_before = self._current_generation(scope)
        reader = self._active_reader()
        records = await reader.list_memories(scope, limit=limit)
        self._assert_scope_generation(scope, gen_before)
        return [
            r
            for r in records
            if not self._tombstones.contains(scope.namespace_key, str(r.metadata.get("source_id") or r.memory_id))
        ]

    async def update_memory(
        self, scope: MemoryScope, memory_id: str, request: MemoryUpdateRequest
    ) -> MemoryRecord:
        async with self._bedrock.slot(operation="cognee_update", priority=0):
            async with self._writer_commit_lock:
                rec = await self._writer.update_memory(scope, memory_id, request)
                self._dirty_since_publish = True
                return rec

    async def delete_memory(self, scope: MemoryScope, memory_id: str) -> bool:
        async with self._bedrock.slot(operation="cognee_delete", priority=0):
            async with self._writer_commit_lock:
                ok = await self._writer.delete_memory(scope, memory_id)
                self._dirty_since_publish = True
                return ok

    async def clear_namespace(self, scope: MemoryScope) -> int:
        self._queue.clear_account(scope.user_id, scope.account_id)
        async with self._writer_commit_lock:
            count = await self._writer.clear_namespace(scope)
        if self._reader is not None:
            await self._reader.close()
            self._reader = None
        self._read_store.clear()
        return count

    async def reset_account(self, scope: MemoryScope) -> int:
        self._queue.clear_account(scope.user_id, scope.account_id)
        async with self._writer_commit_lock:
            count = await self._writer.reset_account(scope)
        if self._reader is not None:
            await self._reader.close()
            self._reader = None
        self._read_store.clear()
        return count

    def queue_stats(self) -> dict[str, int]:
        return self._queue.stats()
