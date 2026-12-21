"""Async adapters for Cognee 1.6.14 and Mem0 2.2.1.

Every call validates the application namespace before reaching an SDK. SDK
calls that block are moved off the event loop and bounded by a deadline.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from app.memory.base import MemoryProvider
from app.models.memory import (MemoryCreateRequest,
    MemoryHealthStatus, MemoryRecord, MemoryScope, MemorySearchResult,
    MemoryUpdateRequest, ProviderCapabilities, build_namespace_key)


def _validate(scope: MemoryScope, provider: str) -> None:
    if (scope.provider_name != provider or not scope.user_id or not scope.account_id
            or scope.namespace_key != build_namespace_key(scope.user_id, scope.account_id, provider)):
        raise PermissionError("Memory scope does not match the provider and account identity")


def _run_sync(call: Any, *args: Any, timeout: float = 60, **kwargs: Any) -> Any:
    return call(*args, **kwargs)


class _ProviderBase(MemoryProvider):
    def __init__(self, name: str, timeout: float = 60) -> None:
        self._name, self._timeout = name, timeout

    @property
    def provider_name(self) -> str:
        return self._name

    def _scope(self, scope: MemoryScope) -> None:
        _validate(scope, self.provider_name)

    async def _call(self, function: Any, *args: Any, **kwargs: Any) -> Any:
        if asyncio.iscoroutinefunction(function):
            task = asyncio.create_task(function(*args, **kwargs))
        else:
            task = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
        try:
            result = await asyncio.wait_for(asyncio.shield(task), self._timeout)
        except asyncio.TimeoutError:
            # `to_thread` cannot stop a running SDK write. Drain it before the
            # timeout reaches the workspace gate so reset cannot race it.
            await task
            raise
        except asyncio.CancelledError:
            await task
            raise
        if asyncio.iscoroutine(result):
            async_task = asyncio.create_task(result)
            try: return await asyncio.wait_for(asyncio.shield(async_task), self._timeout)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                await async_task
                raise
        return result

    @property
    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(provider_name=self.provider_name, supports_vector_store=True,
            supports_graph_store=self.provider_name == "cognee", supports_qdrant=self.provider_name == "mem0",
            supports_scoped_clear=True, notes="Native live provider; account scope validated on every operation.")

    def _record(self, scope: MemoryScope, memory_id: str, content: str,
                metadata: dict[str, Any], tags: list[str], created: datetime | None = None) -> MemoryRecord:
        return MemoryRecord(memory_id=memory_id, provider_name=self.provider_name,
            namespace_key=scope.namespace_key, user_id=scope.user_id, account_id=scope.account_id,
            session_id=scope.session_id, content=content, tags=tags, metadata=metadata,
            created_at=created or datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc))


class Mem0MemoryProvider(_ProviderBase):
    """Mem0 OSS over embedded Qdrant; never opens a remote Qdrant endpoint."""
    def __init__(self, memory: Any, *, timeout: float = 60) -> None:
        super().__init__("mem0", timeout)
        self._memory = memory
        self._lock = asyncio.Lock()

    async def close(self) -> None:
        """Release both Mem0's primary and telemetry Qdrant local handles."""
        seen: set[int] = set()
        for store in (getattr(self._memory, "vector_store", None),
                      getattr(self._memory, "_telemetry_vector_store", None)):
            client = getattr(store, "client", None)
            if client is not None and id(client) not in seen:
                seen.add(id(client))
                close = getattr(client, "close", None)
                if close:
                    await asyncio.to_thread(close)

    @classmethod
    def from_env(cls, *, timeout: float = 60) -> "Mem0MemoryProvider":
        path = os.environ.get("MEM0_QDRANT_PATH")
        if not path:
            raise RuntimeError("MEM0_QDRANT_PATH must point to a dedicated persistent local directory")
        # Mem0 2.2.1 stores its schema migration lock beneath ~/.mem0 by
        # default. Keep that lock in the configured POC root, avoiding shared
        # user-profile state and permission/contention issues on Windows.
        mem0_dir = Path(os.getenv("MEM0_DIR", str(Path(path) / ".mem0")))
        mem0_dir.mkdir(parents=True, exist_ok=True)
        os.environ["MEM0_DIR"] = str(mem0_dir)
        from mem0 import Memory
        config = {
            "version": "v1.1", "vector_store": {"provider": "qdrant",
                "config": {"collection_name": os.getenv("MEM0_COLLECTION", "email_memories"),
                           "path": path, "embedding_model_dims": 1024}},
            "embedder": {"provider": "aws_bedrock", "config": {
                "model": os.getenv("TITAN_EMBEDDING_MODEL", "amazon.titan-embed-text-v2:0"),
                "aws_region": os.getenv("TITAN_REGION", "ap-south-1"), "embedding_dims": 1024}},
            "llm": {"provider": "aws_bedrock", "config": {
                "model": os.getenv("BEDROCK_MODEL_ID", "nvidia.nemotron-super-3-120b"),
                "aws_region": os.getenv("BEDROCK_REGION", "us-east-1"), "temperature": 0,
                "max_tokens": 256, "provider_override": "anthropic"}},
            "history_db_path": os.getenv("MEM0_HISTORY_DB", str(Path(path) / "history.db")),
        }
        return cls(Memory.from_config(config), timeout=timeout)

    async def add_memory(self, scope: MemoryScope, request: MemoryCreateRequest) -> MemoryRecord:
        self._scope(scope)
        metadata = {**request.metadata, "tags": request.tags,
            "account_id": scope.account_id, "provider_name": self.provider_name,
            "namespace_key": scope.namespace_key, "session_id": scope.session_id or ""}
        source_id = str(metadata.get("source_id") or hashlib.sha256(request.content.encode()).hexdigest())
        metadata["source_id"] = source_id
        async with self._lock:
            existing = await self.list_memories(scope, limit=10000)
            found = next((r for r in existing if r.metadata.get("source_id") == source_id), None)
            if found:
                return found
            receipt = await self._call(self._memory.add, [{"role": "user", "content": request.content}],
                user_id=scope.user_id, agent_id="email-assistant", run_id=scope.session_id,
                metadata=metadata)
        rows = receipt.get("results", []) if isinstance(receipt, dict) else []
        if not rows or not rows[0].get("id"):
            raise RuntimeError("Mem0 did not confirm the memory write")
        return self._record(scope, str(rows[0]["id"]), request.content, metadata, request.tags)

    async def search_memories(self, scope: MemoryScope, query: str, *, top_k: int = 5) -> list[MemorySearchResult]:
        self._scope(scope)
        data = await self._call(self._memory.search, query, top_k=top_k,
            filters={"user_id": scope.user_id, "agent_id": "email-assistant",
                "account_id": scope.account_id, "provider_name": self.provider_name,
                "namespace_key": scope.namespace_key})
        rows = data.get("results", []) if isinstance(data, dict) else data
        out = []
        for row in rows:
            meta = row.get("metadata") or {}
            if row.get("user_id") != scope.user_id or meta.get("account_id") != scope.account_id or meta.get("namespace_key") != scope.namespace_key:
                continue
            record = self._record(scope, str(row.get("id", "")), str(row.get("memory", row.get("text", ""))), {**meta, "user_id": scope.user_id}, list(meta.get("tags", [])))
            out.append(MemorySearchResult(record=record, score=max(0.0, float(row.get("score", 0.0))), rank=len(out)+1))
        return out

    async def list_memories(self, scope: MemoryScope, *, limit: int = 100) -> list[MemoryRecord]:
        self._scope(scope)
        data = await self._call(self._memory.get_all, filters={"user_id": scope.user_id,
            "agent_id": "email-assistant", "account_id": scope.account_id,
            "provider_name": self.provider_name, "namespace_key": scope.namespace_key}, top_k=limit)
        rows = data.get("results", []) if isinstance(data, dict) else data
        return [self._record(scope, str(r["id"]), str(r.get("memory", r.get("text", ""))),
            {**(r.get("metadata") or {}), "user_id": scope.user_id}, list((r.get("metadata") or {}).get("tags", [])))
            for r in rows if r.get("id") and r.get("user_id") == scope.user_id and (r.get("metadata") or {}).get("account_id") == scope.account_id and (r.get("metadata") or {}).get("namespace_key") == scope.namespace_key][:limit]

    async def _get(self, scope: MemoryScope, memory_id: str) -> dict[str, Any] | None:
        self._scope(scope)
        row = await self._call(self._memory.get, memory_id)
        return row if isinstance(row, dict) and row.get("user_id") == scope.user_id and (row.get("metadata") or {}).get("account_id") == scope.account_id and (row.get("metadata") or {}).get("namespace_key") == scope.namespace_key else None

    async def update_memory(self, scope: MemoryScope, memory_id: str, request: MemoryUpdateRequest) -> MemoryRecord:
        row = await self._get(scope, memory_id)
        if row is None: raise LookupError("Memory not found in this account namespace")
        old = row.get("metadata") or {}; content = request.content or str(row.get("memory", ""))
        meta = {**old, **(request.metadata or {}), "tags": request.tags if request.tags is not None else old.get("tags", [])}
        await self._call(self._memory.update, memory_id, text=content, metadata=meta)
        return self._record(scope, memory_id, content, meta, list(meta.get("tags", [])))

    async def delete_memory(self, scope: MemoryScope, memory_id: str) -> bool:
        if await self._get(scope, memory_id) is None: return False
        await self._call(self._memory.delete, memory_id); return True

    async def clear_namespace(self, scope: MemoryScope) -> int:
        self._scope(scope); rows = await self.list_memories(scope, limit=10000)
        if len(rows) >= 10000: raise RuntimeError("Refusing capped Mem0 reset; enumeration incomplete")
        for row in rows: await self.delete_memory(scope, row.memory_id)
        if await self.list_memories(scope, limit=1): raise RuntimeError("Mem0 reset verification failed")
        return len(rows)

    async def health_check(self) -> MemoryHealthStatus:
        try:
            await self._call(self._memory.get_all, top_k=1, timeout=5)
            return MemoryHealthStatus(provider_name=self.provider_name, healthy=True, status="ready")
        except Exception as exc:
            return MemoryHealthStatus(provider_name=self.provider_name, healthy=False, status="unavailable", details={"error_type": type(exc).__name__})


class CogneeMemoryProvider(_ProviderBase):
    """Cognee 1.6.14 with native LanceDB and Ladybug storage."""
    def __init__(self, sdk: Any, *, timeout: float = 180) -> None:
        super().__init__("cognee", timeout); self._sdk = sdk

    async def close(self) -> None:
        """Dispose SDK-owned database resources when Cognee exposes them.

        Cognee 1.6.14 has no public top-level shutdown method. Closing global
        engines is therefore best-effort, and the dedicated process should be
        allowed to exit before its workspace is deleted.
        """
        for name in ("engine", "async_engine"):
            resource = getattr(self._sdk, name, None)
            dispose = getattr(resource, "dispose", None)
            if dispose:
                result = dispose()
                if asyncio.iscoroutine(result): await asyncio.wait_for(result, self._timeout)

    @classmethod
    async def initialize(cls, *, data_root: str, timeout: float = 180) -> "CogneeMemoryProvider":
        root = Path(data_root).expanduser().resolve()
        root.mkdir(parents=True, exist_ok=True)
        os.environ.setdefault("VECTOR_DB_PROVIDER", "lancedb")
        os.environ.setdefault("GRAPH_DATABASE_PROVIDER", "ladybug")
        # The SDK-level ACL relies on a Cognee request/user context that the
        # current app contract does not carry. POC access is guarded by the
        # app's explicit account scope, opaque dataset names and single-process
        # workspace fence. Do not expose the Cognee SDK directly to clients.
        os.environ.setdefault("ENABLE_BACKEND_ACCESS_CONTROL", "false")
        os.environ.setdefault("DB_PROVIDER", "sqlite")
        os.environ.setdefault("DB_PATH", str(root / "db"))
        os.environ.setdefault("DB_NAME", "email_memory")
        os.environ.setdefault("SYSTEM_ROOT_DIRECTORY", str(root / "system"))
        os.environ.setdefault("DATA_ROOT_DIRECTORY", str(root / "data"))
        os.environ.setdefault("GRAPH_DATABASE_URL", str(root / "graph"))
        os.environ.setdefault("GRAPH_DATASET_DATABASE_HANDLER", "")
        os.environ.setdefault("VECTOR_DB_URL", str(root / "vectors.lance.db"))
        os.environ.setdefault("VECTOR_DATASET_DATABASE_HANDLER", "")
        os.environ.setdefault("LLM_PROVIDER", "bedrock")
        os.environ.setdefault("LLM_MODEL", "bedrock/nvidia.nemotron-super-3-120b")
        os.environ.setdefault("EMBEDDING_PROVIDER", "bedrock")
        os.environ.setdefault("EMBEDDING_MODEL", "bedrock/amazon.titan-embed-text-v2:0")
        os.environ.setdefault("EMBEDDING_DIMENSIONS", "1024")
        import cognee
        provider = cls(cognee, timeout=timeout)
        return provider

    @property
    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(provider_name=self.provider_name, supports_graph_store=True,
            supports_vector_store=True, supports_scoped_clear=True, supports_update=False,
            supports_delete=False, notes="Cognee native LanceDB + Ladybug; item update/delete unsupported")

    def _dataset(self, scope: MemoryScope) -> str:
        self._scope(scope)
        return "email_" + hashlib.sha256(scope.namespace_key.encode()).hexdigest()[:32]

    async def add_memory(self, scope: MemoryScope, request: MemoryCreateRequest) -> MemoryRecord:
        dataset = self._dataset(scope); source = str(request.metadata.get("source_id") or hashlib.sha256(request.content.encode()).hexdigest())
        memory_id = hashlib.sha256((dataset + "\0" + source).encode()).hexdigest()[:32]
        envelope = json.dumps({"content": request.content, "source_id": source,
            "scope": {"user_id": scope.user_id, "account_id": scope.account_id,
                      "provider_name": self.provider_name, "namespace_key": scope.namespace_key},
            "metadata": request.metadata, "tags": request.tags}, ensure_ascii=False)
        # Cognee's supported V1 public path handles string data reliably on
        # Windows; DataItem literal_text currently triggers a tokenizer path
        # that cannot resolve Bedrock Titan's model name in Cognee 1.6.14.
        await self._call(self._sdk.add, envelope, dataset_name=dataset, data_cache=False)
        await self._call(self._sdk.cognify, datasets=[dataset], data_cache=False)
        return self._record(scope, memory_id, request.content, {**request.metadata, "source_id": source}, request.tags)

    async def search_memories(self, scope: MemoryScope, query: str, *, top_k: int = 5) -> list[MemorySearchResult]:
        dataset = self._dataset(scope)
        existing = await self._call(self._sdk.datasets.list_datasets)
        if not any(item.name == dataset for item in existing): return []
        try: from cognee import SearchType
        except ImportError: from cognee.modules.search.types import SearchType
        data = await self._call(self._sdk.search, query_text=query, query_type=SearchType.CHUNKS,
            datasets=[dataset], top_k=top_k, only_context=True, include_references=True)
        results = []
        for index, item in enumerate(data):
            content = str(item)
            rec = self._record(scope, hashlib.sha256(content.encode()).hexdigest()[:32], content, {"source": "cognee"}, [])
            results.append(MemorySearchResult(record=rec, score=1.0 / (index + 1), rank=index + 1))
        return results

    async def list_memories(self, scope: MemoryScope, *, limit: int = 100) -> list[MemoryRecord]:
        dataset = self._dataset(scope); datasets = await self._call(self._sdk.datasets.list_datasets)
        target = next((d for d in datasets if d.name == dataset), None)
        if target is None: return []
        rows = await self._call(self._sdk.datasets.list_data, target.id)
        out = []
        for row in rows[:limit]:
            meta = getattr(row, "external_metadata", {}) or {}
            if meta.get("namespace_key") != scope.namespace_key: continue
            content = str(getattr(row, "content", "[Cognee source record]"))
            out.append(self._record(scope, str(row.id), content or "[Cognee source record]", meta, []))
        return out

    async def update_memory(self, scope: MemoryScope, memory_id: str, request: MemoryUpdateRequest) -> MemoryRecord:
        if not request.content: raise ValueError("Cognee update requires replacement content")
        raise NotImplementedError("Cognee dataset items do not support safe in-place updates; delete and re-ingest with a new source revision")

    async def delete_memory(self, scope: MemoryScope, memory_id: str) -> bool:
        raise NotImplementedError("Cognee does not expose a verified item deletion API in this adapter")

    async def clear_namespace(self, scope: MemoryScope) -> int:
        dataset = self._dataset(scope); rows = await self._call(self._sdk.datasets.list_datasets)
        if not any(d.name == dataset for d in rows): return 0
        ds = next(d for d in rows if d.name == dataset)
        items = await self._call(self._sdk.datasets.list_data, ds.id)
        forget = getattr(self._sdk, "forget", None)
        if forget is None: raise RuntimeError("Cognee forget(dataset) is unavailable; refusing incomplete reset")
        await self._call(forget, dataset=dataset, clean_history=True)
        remaining = await self._call(self._sdk.datasets.list_datasets)
        if any(d.name == dataset for d in remaining): raise RuntimeError("Cognee reset did not remove account dataset")
        return len(items)

    async def health_check(self) -> MemoryHealthStatus:
        try:
            await self._call(self._sdk.datasets.list_datasets, timeout=10)
            return MemoryHealthStatus(provider_name=self.provider_name, healthy=True, status="ready")
        except Exception as exc:
            return MemoryHealthStatus(provider_name=self.provider_name, healthy=False, status="unavailable", details={"error_type": type(exc).__name__})
