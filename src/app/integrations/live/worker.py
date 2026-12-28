"""Managed subprocess lifecycle wrapper for CogneeMemoryProvider.

Keeps all Cognee/Ladybug/LanceDB file handles isolated in a dedicated child
Python process while preserving the ``MemoryProvider`` contract for Strands,
ingestion, Memory Explorer, and API routes.
"""

from __future__ import annotations

import asyncio
import atexit
import hashlib
import json
import os
import shutil
import sys
import weakref
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, Callable, Protocol

from app.errors import ConflictError, NotFoundError, ScopeIsolationError
from app.integrations.live.operations import (
    MemoryOperationJournal,
    UncertainMemoryOperationError,
)
from app.integrations.live.providers import (
    PermanentMemoryProviderError,
    RetryableMemoryProviderError,
)
from app.integrations.live.tombstones import MemoryTombstones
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
    OperationSupportMode,
    ProviderCapabilities,
)
from app.telemetry.ingestion import add_stage_ms

logger = get_logger(__name__)

_ACTIVE_WORKERS: weakref.WeakSet["CogneeSubprocessProvider"] = weakref.WeakSet()


def _cleanup_workers_on_exit() -> None:
    for worker in list(_ACTIVE_WORKERS):
        worker._terminate_sync()


atexit.register(_cleanup_workers_on_exit)


class ManagedProviderState(StrEnum):
    STOPPED = "stopped"
    STARTING = "starting"
    READY = "ready"
    DRAINING = "draining"
    CLOSING = "closing"
    CLOSED = "closed"
    FAILED = "failed"


class ManagedProviderLifecycle(Protocol):
    """Lifecycle contract shared by managed out-of-process memory providers."""

    @property
    def lifecycle_state(self) -> ManagedProviderState: ...

    async def quiesce(self) -> None: ...

    async def drain(self, *, timeout: float | None = None) -> None: ...

    async def close(self) -> None: ...

    def confirm_handles_released(self) -> bool: ...

    async def reopen(self) -> None: ...

    async def readiness_verification(self) -> MemoryHealthStatus: ...


@dataclass(frozen=True)
class CogneeWorkerConfig:
    data_root: str
    llm_api_key: str | None
    embedding_api_key: str | None
    llm_model: str
    llm_region: str
    embedding_model: str
    embedding_region: str
    extraction_api_key: str | None = None
    extraction_model: str = "nvidia.nemotron-nano-3-30b"
    extraction_region: str = "ap-south-1"
    secondary_embedding_api_key: str | None = None
    secondary_embedding_model: str = "amazon.titan-embed-text-v2:0"
    secondary_embedding_region: str = "us-east-1"
    load_balancing_enabled: bool = False
    controller_database: str = "./data/native/bedrock-controller.sqlite3"
    endpoint_max_inflight: int = 4
    additional_embedding_endpoints: tuple[tuple[str, str, str], ...] = ()
    timeout: float = 180.0
    startup_timeout: float = 300.0
    shutdown_timeout: float = 15.0


def _reconstruct_error(err: dict[str, Any]) -> Exception:
    etype = str(err.get("error_type") or "RuntimeError")
    msg = str(err.get("message") or "Worker operation failed")
    if etype == "UncertainMemoryOperationError":
        return UncertainMemoryOperationError(str(err.get("operation_id") or ""), msg)
    if etype == "PermanentMemoryProviderError":
        return PermanentMemoryProviderError(msg)
    if etype == "RetryableMemoryProviderError":
        return RetryableMemoryProviderError(msg)
    if etype == "NotFoundError":
        return NotFoundError(msg)
    if etype == "ScopeIsolationError":
        return ScopeIsolationError(msg)
    if etype == "ValueError":
        return ValueError(msg)
    if etype in ("TimeoutError", "asyncio.TimeoutError"):
        return RetryableMemoryProviderError(f"Cognee worker timed out: {msg}")
    return RetryableMemoryProviderError(f"{etype}: {msg}")


class _PriorityRpcGate:
    """Async RPC lock that prioritizes interactive queries (priority=0) over ingestion (priority=1)."""

    def __init__(self) -> None:
        self._cond = asyncio.Condition()
        self._locked = False
        self._waiters: dict[int, int] = {0: 0, 1: 0}

    @property
    def has_priority_waiters(self) -> bool:
        return self._waiters.get(0, 0) > 0

    def prioritized(self, priority: int = 1) -> "_PriorityRpcCtx":
        return _PriorityRpcCtx(self, priority)

    async def __aenter__(self) -> "_PriorityRpcGate":
        await self.acquire(1)
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.release()

    async def acquire(self, priority: int = 1) -> None:
        prio = 0 if priority <= 0 else 1
        async with self._cond:
            self._waiters[prio] += 1
            try:
                while self._locked or (prio > 0 and self._waiters[0] > 0):
                    await self._cond.wait()
                self._locked = True
            finally:
                self._waiters[prio] -= 1

    async def release(self) -> None:
        async with self._cond:
            self._locked = False
            self._cond.notify_all()


class _PriorityRpcCtx:
    def __init__(self, gate: _PriorityRpcGate, priority: int) -> None:
        self._gate = gate
        self._priority = priority

    async def __aenter__(self) -> "_PriorityRpcCtx":
        await self._gate.acquire(self._priority)
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self._gate.release()


class CogneeSubprocessProvider(MemoryProvider):
    """Manages a dedicated Cognee worker subprocess with deterministic handle release."""

    def __init__(
        self,
        config: CogneeWorkerConfig,
        *,
        generation_fn: Callable[[str, str], int | None] | None = None,
    ) -> None:
        self._config = config
        self._generation_fn = generation_fn
        self._state = ManagedProviderState.STOPPED
        self._quiesced = False
        self._epoch = 0
        self._process: asyncio.subprocess.Process | None = None
        self._worker_pid: int | None = None
        self._rpc_lock = _PriorityRpcGate()
        self._lifecycle_lock = asyncio.Lock()
        self._inflight = 0
        self._drain_event = asyncio.Event()
        self._drain_event.set()
        self._tombstones = MemoryTombstones(Path(config.data_root) / "memory-tombstones.sqlite3")
        self._operations = MemoryOperationJournal(Path(config.data_root) / "memory-operations.sqlite3")
        self._capabilities = ProviderCapabilities(
            provider_name="cognee",
            is_mock=False,
            supports_vector_store=True,
            supports_graph_store=True,
            supports_qdrant=False,
            supports_neo4j=False,
            supports_update=True,
            supports_delete=True,
            supports_list=True,
            supports_scoped_clear=True,
            update_mode=OperationSupportMode.NATIVE,
            delete_mode=OperationSupportMode.NATIVE,
            notes="Cognee 1.6.14 (Ladybug + LanceDB + Bedrock) in managed worker subprocess.",
        )
        _ACTIVE_WORKERS.add(self)

    @property
    def provider_name(self) -> str:
        return "cognee"

    @property
    def capabilities(self) -> ProviderCapabilities:
        return self._capabilities

    @property
    def lifecycle_state(self) -> ManagedProviderState:
        return self._state

    @property
    def rpc_busy(self) -> bool:
        return self._inflight > 0

    @property
    def has_interactive_waiters(self) -> bool:
        return self._rpc_lock.has_priority_waiters

    @property
    def worker_pid(self) -> int | None:
        return self._process.pid if self._process is not None and self._process.returncode is None else None

    def _terminate_sync(self) -> None:
        proc = self._process
        if proc is not None and proc.returncode is None:
            try:
                proc.kill()
            except Exception:
                pass

    async def start(self) -> None:
        async with self._lifecycle_lock:
            await self._start_locked()

    async def _start_locked(self) -> None:
        if self._quiesced:
            raise ConflictError("Cognee worker is quiesced and cannot be started during maintenance")
        if self._process is not None:
            if self._process.returncode is None:
                if self._state == ManagedProviderState.READY:
                    return
                raise RuntimeError(
                    "Cognee worker may still be running; refusing to replace an unconfirmed process"
                )
            self._process = None
        self._state = ManagedProviderState.STARTING
        logger.info("cognee_worker_spawning", data_root=self._config.data_root)
        env = os.environ.copy()
        src_dir = str(Path(__file__).resolve().parents[3])
        existing_pp = env.get("PYTHONPATH", "")
        if src_dir not in existing_pp.split(os.pathsep):
            env["PYTHONPATH"] = f"{src_dir}{os.pathsep}{existing_pp}" if existing_pp else src_dir
        env["PYTHONUNBUFFERED"] = "1"
        env["PYTHONIOENCODING"] = "utf-8"

        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-u",
            "-m",
            "app.integrations.live.worker_process",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=None,
            env=env,
            limit=16 * 1024 * 1024,
        )
        self._process = proc
        self._worker_pid = proc.pid
        assert proc.stdin is not None and proc.stdout is not None

        init_payload = {
            "data_root": self._config.data_root,
            "llm_api_key": self._config.llm_api_key,
            "embedding_api_key": self._config.embedding_api_key,
            "llm_model": self._config.llm_model,
            "llm_region": self._config.llm_region,
            "embedding_model": self._config.embedding_model,
            "embedding_region": self._config.embedding_region,
            "extraction_api_key": self._config.extraction_api_key,
            "extraction_model": self._config.extraction_model,
            "extraction_region": self._config.extraction_region,
            "secondary_embedding_api_key": self._config.secondary_embedding_api_key,
            "secondary_embedding_model": self._config.secondary_embedding_model,
            "secondary_embedding_region": self._config.secondary_embedding_region,
            "load_balancing_enabled": self._config.load_balancing_enabled,
            "controller_database": self._config.controller_database,
            "endpoint_max_inflight": self._config.endpoint_max_inflight,
            "additional_embedding_endpoints": [
                {"model": model, "region": region, "api_key": api_key}
                for model, region, api_key in self._config.additional_embedding_endpoints
            ],
            "timeout": self._config.timeout,
        }
        try:
            proc.stdin.write((json.dumps(init_payload) + "\n").encode("utf-8"))
            await proc.stdin.drain()
            ready_line = await asyncio.wait_for(
                proc.stdout.readline(), timeout=self._config.startup_timeout
            )
            if not ready_line:
                raise RetryableMemoryProviderError(
                    f"Cognee worker exited before readiness handshake (code={proc.returncode})"
                )
            ready = json.loads(ready_line.decode("utf-8"))
            if ready.get("type") != "ready":
                raise RetryableMemoryProviderError(f"Unexpected Cognee worker handshake: {ready}")
            self._state = ManagedProviderState.READY
            self._epoch += 1
            logger.info("cognee_worker_started", pid=proc.pid, epoch=self._epoch)
        except (Exception, asyncio.CancelledError):
            self._state = ManagedProviderState.FAILED
            await self._force_stop_locked()
            raise

    async def quiesce(self) -> None:
        """Stop accepting new work without waiting for in-flight RPCs."""
        self._quiesced = True
        if self._state == ManagedProviderState.READY:
            self._state = ManagedProviderState.DRAINING

    async def drain(self, *, timeout: float | None = None) -> None:
        """Wait for all in-flight RPC operations to complete."""
        await self.quiesce()
        wait_timeout = timeout if timeout is not None else self._config.shutdown_timeout
        if self._inflight > 0:
            await asyncio.wait_for(self._drain_event.wait(), timeout=wait_timeout)

    def confirm_handles_released(self) -> bool:
        return self._process is None or self._process.returncode is not None

    async def _force_stop_locked(self) -> None:
        proc = self._process
        if proc is None:
            return
        if proc.returncode is None:
            try:
                proc.terminate()
            except Exception:
                # The process may have exited concurrently with terminate().
                # Only wait()/returncode can establish that fact.
                pass
            try:
                await asyncio.wait_for(asyncio.shield(proc.wait()), timeout=5.0)
            except Exception:
                if proc.returncode is None:
                    try:
                        proc.kill()
                    except Exception:
                        pass
                try:
                    await asyncio.wait_for(asyncio.shield(proc.wait()), timeout=5.0)
                except Exception:
                    pass
        if proc.returncode is None:
            self._state = ManagedProviderState.FAILED
            raise RuntimeError(
                "Could not confirm Cognee worker process termination; process reference retained"
            )
        if proc.stdin is not None and not proc.stdin.is_closing():
            proc.stdin.close()
        if self._process is proc:
            self._process = None

    async def close(self) -> None:
        """Quiesce, drain in-flight calls, shut down worker, and confirm OS exit."""
        async with self._lifecycle_lock:
            await self.drain(timeout=self._config.shutdown_timeout)
            self._state = ManagedProviderState.CLOSING
            proc = self._process
            if proc is not None and proc.returncode is None:
                try:
                    async with self._rpc_lock:
                        assert proc.stdin is not None and proc.stdout is not None
                        proc.stdin.write(
                            (json.dumps({"id": new_id("rpc"), "op": "shutdown"}) + "\n").encode("utf-8")
                        )
                        await proc.stdin.drain()
                        await asyncio.wait_for(
                            proc.stdout.readline(), timeout=self._config.shutdown_timeout
                        )
                    await asyncio.wait_for(proc.wait(), timeout=self._config.shutdown_timeout)
                except Exception as exc:
                    logger.warning("cognee_worker_graceful_shutdown_failed", error=str(exc))
                    await self._force_stop_locked()
            if proc is not None and proc.returncode is None:
                await self._force_stop_locked()
            if proc is not None and proc.returncode is None:
                self._state = ManagedProviderState.FAILED
                raise RuntimeError("Cognee worker process failed to terminate")
            self._process = None
            self._state = ManagedProviderState.CLOSED
            logger.info("cognee_worker_closed", pid=self._worker_pid)

    async def reopen(self) -> None:
        """Clear quiesce gate and restart worker against current/restored data_root."""
        async with self._lifecycle_lock:
            if not self.confirm_handles_released():
                await self._force_stop_locked()
            self._quiesced = False
            self._tombstones = MemoryTombstones(
                Path(self._config.data_root) / "memory-tombstones.sqlite3"
            )
            self._operations = MemoryOperationJournal(
                Path(self._config.data_root) / "memory-operations.sqlite3"
            )
            await self._start_locked()

    async def force_restart(self) -> None:
        """Force-terminate any busy worker process so cancelled RPCs unblock, then reopen."""
        self._quiesced = True
        self._state = ManagedProviderState.CLOSING
        self._epoch += 1
        async with self._lifecycle_lock:
            await self._force_stop_locked()
        await self.reopen()

    async def readiness_verification(self) -> MemoryHealthStatus:
        return await self.health_check()

    def _current_generation(self, scope: MemoryScope) -> int | None:
        if self._generation_fn is None:
            return None
        return self._generation_fn(scope.user_id, scope.account_id)

    async def _call_worker(
        self,
        op: str,
        payload: dict[str, Any],
        *,
        scope: MemoryScope | None = None,
        timeout: float | None = None,
        priority: int = 1,
    ) -> Any:
        if self._quiesced or self._state in (
            ManagedProviderState.DRAINING,
            ManagedProviderState.CLOSING,
            ManagedProviderState.CLOSED,
        ):
            raise RetryableMemoryProviderError(
                f"Cognee worker is {self._state.value} for workspace maintenance"
            )

        gen_before = self._current_generation(scope) if scope is not None else None
        epoch_before = self._epoch

        self._inflight += 1
        self._drain_event.clear()
        try:
            if self._process is None or self._process.returncode is not None:
                await self.start()
                epoch_before = self._epoch

            call_timeout = timeout if timeout is not None else self._config.timeout
            async with self._rpc_lock.prioritized(priority):
                if self._quiesced or self._epoch != epoch_before:
                    raise RetryableMemoryProviderError("Cognee worker epoch changed during request")
                proc = self._process
                if proc is None or proc.returncode is not None or proc.stdin is None or proc.stdout is None:
                    raise RetryableMemoryProviderError("Cognee worker process is not running")

                if scope is not None and self._current_generation(scope) != gen_before:
                    raise ScopeIsolationError("Workspace generation changed before Cognee operation")

                async def exchange():
                    req_id = new_id("rpc")
                    wire = json.dumps({"id": req_id, "op": op, **payload}) + "\n"
                    proc.stdin.write(wire.encode("utf-8"))
                    await proc.stdin.drain()
                    while True:
                        raw_line = await proc.stdout.readline()
                        if not raw_line:
                            self._state = ManagedProviderState.FAILED
                            raise RetryableMemoryProviderError("Cognee worker closed its response pipe")
                        response = json.loads(raw_line.decode("utf-8"))
                        if response.get("id") == req_id:
                            return response

                # Once sent, cancellation cannot release the RPC or workspace
                # fence while the worker could still be writing.
                pending = asyncio.create_task(asyncio.wait_for(exchange(), timeout=call_timeout))
                cancelled = False
                try:
                    while True:
                        try:
                            resp = await asyncio.shield(pending)
                            break
                        except asyncio.CancelledError:
                            if pending.cancelled():
                                self._state = ManagedProviderState.FAILED
                                self._epoch += 1
                                await self._force_stop_locked()
                                raise
                            cancelled = True
                except asyncio.TimeoutError:
                    if op not in {"search_memories", "list_memories", "health_check"} or proc.returncode is not None:
                        self._state = ManagedProviderState.FAILED
                        self._epoch += 1
                        await self._force_stop_locked()
                    raise
                except (OSError, ValueError, RetryableMemoryProviderError):
                    self._state = ManagedProviderState.FAILED
                    self._epoch += 1
                    # The RPC gate owns the process currently executing this
                    # operation. Close may be waiting for us under lifecycle_lock.
                    await self._force_stop_locked()
                    raise
                if cancelled:
                    raise asyncio.CancelledError

            if scope is not None and gen_before is not None:
                gen_after = self._current_generation(scope)
                if gen_after != gen_before:
                    raise ScopeIsolationError(
                        "Workspace generation changed during Cognee worker operation"
                    )

            for stage_key, ms in (resp.get("timings_ms") or {}).items():
                if ms:
                    add_stage_ms(stage_key, float(ms))

            if not resp.get("ok"):
                raise _reconstruct_error(resp.get("error") or {})
            return resp.get("result")
        except asyncio.TimeoutError as exc:
            logger.error("cognee_worker_rpc_timeout", op=op, timeout=timeout or self._config.timeout)
            raise RetryableMemoryProviderError(f"Cognee worker timed out during {op}") from exc
        finally:
            self._inflight -= 1
            if self._inflight == 0:
                self._drain_event.set()

    async def add_memory(self, scope: MemoryScope, request: MemoryCreateRequest) -> MemoryRecord:
        raw = await self._call_worker(
            "add_memory",
            {"scope": scope.model_dump(mode="json"), "request": request.model_dump(mode="json")},
            scope=scope,
        )
        return MemoryRecord.model_validate(raw)

    async def add_memories_batch(
        self, scope: MemoryScope, requests: list[MemoryCreateRequest]
    ) -> list[MemoryRecord]:
        if not requests:
            return []
        batch_timeout = max(self._config.timeout, 60.0 * len(requests))
        raw = await self._call_worker(
            "add_memories_batch",
            {
                "scope": scope.model_dump(mode="json"),
                "requests": [r.model_dump(mode="json") for r in requests],
            },
            scope=scope,
            timeout=batch_timeout,
        )
        return [MemoryRecord.model_validate(item) for item in raw]

    async def search_memories(
        self, scope: MemoryScope, query: str, *, top_k: int = 5
    ) -> list[MemorySearchResult]:
        raw = await self._call_worker(
            "search_memories",
            {"scope": scope.model_dump(mode="json"), "query": query, "top_k": top_k},
            scope=scope,
            timeout=min(self._config.timeout, 30.0),
            priority=0,
        )
        return [MemorySearchResult.model_validate(item) for item in raw]

    async def update_memory(
        self, scope: MemoryScope, memory_id: str, request: MemoryUpdateRequest
    ) -> MemoryRecord:
        raw = await self._call_worker(
            "update_memory",
            {
                "scope": scope.model_dump(mode="json"),
                "memory_id": memory_id,
                "request": request.model_dump(mode="json"),
            },
            scope=scope,
        )
        return MemoryRecord.model_validate(raw)

    async def delete_memory(self, scope: MemoryScope, memory_id: str) -> bool:
        return bool(
            await self._call_worker(
                "delete_memory",
                {"scope": scope.model_dump(mode="json"), "memory_id": memory_id},
                scope=scope,
            )
        )

    async def list_memories(self, scope: MemoryScope, *, limit: int = 100) -> list[MemoryRecord]:
        raw = await self._call_worker(
            "list_memories",
            {"scope": scope.model_dump(mode="json"), "limit": limit},
            scope=scope,
            timeout=min(self._config.timeout, 25.0),
            priority=0,
        )
        return [MemoryRecord.model_validate(item) for item in raw]

    async def clear_namespace(self, scope: MemoryScope) -> int:
        target_dataset = "email_" + hashlib.sha256(scope.namespace_key.encode("utf-8")).hexdigest()[:32]
        try:
            datasets = await self._call_worker("dataset_names", {}, scope=scope, priority=0)
        except Exception:
            datasets = None
        if isinstance(datasets, list):
            if target_dataset not in datasets:
                return 0
            if len(datasets) == 1 and datasets[0] == target_dataset:
                try:
                    existing = await self.list_memories(scope, limit=10000)
                    count = len(existing)
                except Exception:
                    count = 0
                await self.close()
                root = Path(self._config.data_root)
                for sub in ("system/databases", "data_storage"):
                    target_dir = root / sub
                    if target_dir.exists():
                        shutil.rmtree(target_dir, ignore_errors=True)
                await self.reopen()
                return count
        try:
            return int(
                await self._call_worker(
                    "clear_namespace",
                    {"scope": scope.model_dump(mode="json")},
                    scope=scope,
                    timeout=min(self._config.timeout, 30.0),
                )
            )
        except RetryableMemoryProviderError:
            # Ladybug dataset_forget can exceed 180s on large mailboxes. Fall back
            # to clean worker shutdown + storage reset so account removal completes.
            await self.close()
            root = Path(self._config.data_root)
            for sub in ("system/databases", "data_storage"):
                target_dir = root / sub
                if target_dir.exists():
                    shutil.rmtree(target_dir, ignore_errors=True)
            await self.reopen()
            return 0

    async def health_check(self) -> MemoryHealthStatus:
        if self._quiesced or self._state in (
            ManagedProviderState.DRAINING,
            ManagedProviderState.CLOSING,
            ManagedProviderState.CLOSED,
        ):
            return MemoryHealthStatus(
                provider_name=self.provider_name,
                healthy=False,
                status=self._state.value,
                is_mock=False,
                details={"worker_pid": self._worker_pid, "quiesced": self._quiesced},
            )
        try:
            raw = await self._call_worker("health_check", {}, timeout=30.0, priority=0)
            status = MemoryHealthStatus.model_validate(raw)
            status.details["worker_pid"] = self._worker_pid
            status.details["worker_epoch"] = self._epoch
            return status
        except Exception as exc:
            return MemoryHealthStatus(
                provider_name=self.provider_name,
                healthy=False,
                status="error",
                is_mock=False,
                details={"error": str(exc), "worker_pid": self._worker_pid},
            )
