"""In-memory mock memory provider for Step 1 architecture validation."""

from __future__ import annotations

import re

from app.errors import NotFoundError, ScopeIsolationError
from app.memory.base import MemoryProvider
from app.models.account import new_id, utc_now
from app.models.memory import (
    MemoryCreateRequest,
    MemoryHealthStatus,
    MemoryRecord,
    MemoryScope,
    MemorySearchResult,
    MemoryUpdateRequest,
    ProviderCapabilities,
    build_namespace_key,
)

_TOKEN_RE = re.compile(r"[a-z0-9]+")


def _tokenize(text: str) -> set[str]:
    return set(_TOKEN_RE.findall(text.lower()))


class MockMemoryProvider(MemoryProvider):
    """Independent in-memory provider isolated per ``namespace_key``.

    Each instance maintains its own private storage dictionary, so multiple
    mock providers (e.g., ``mock_cognee`` and ``mock_mem0``) never share state.
    """

    def __init__(
        self,
        provider_name: str,
        *,
        supports_graph_store: bool = False,
        notes: str = "In-memory mock provider for Step 1 testing (no live backend).",
    ) -> None:
        self._provider_name = provider_name
        self._capabilities = ProviderCapabilities(
            provider_name=provider_name,
            is_mock=True,
            supports_vector_store=True,
            supports_graph_store=supports_graph_store,
            supports_qdrant=False,
            supports_neo4j=False,
            supports_update=True,
            supports_delete=True,
            supports_list=True,
            supports_scoped_clear=True,
            notes=notes,
        )
        # namespace_key -> {memory_id -> MemoryRecord}
        self._store: dict[str, dict[str, MemoryRecord]] = {}
        self._tombstones: dict[str, set[str]] = {}

    @property
    def provider_name(self) -> str:
        return self._provider_name

    @property
    def capabilities(self) -> ProviderCapabilities:
        return self._capabilities

    def _validate_scope(self, scope: MemoryScope) -> str:
        if scope.provider_name != self._provider_name:
            raise ScopeIsolationError(
                f"Scope provider mismatch: expected {self._provider_name}, got {scope.provider_name}"
            )
        expected_key = build_namespace_key(scope.user_id, scope.account_id, self._provider_name)
        if scope.namespace_key != expected_key:
            raise ScopeIsolationError("Scope namespace_key does not match user/account/provider identity")
        return scope.namespace_key

    async def add_memory(
        self,
        scope: MemoryScope,
        request: MemoryCreateRequest,
    ) -> MemoryRecord:
        ns_key = self._validate_scope(scope)
        content = request.content.strip()
        if not content:
            raise ValueError("Memory content must not be blank")
        now = utc_now()
        record = MemoryRecord(
            memory_id=new_id("mem"),
            provider_name=self._provider_name,
            namespace_key=ns_key,
            user_id=scope.user_id,
            account_id=scope.account_id,
            session_id=scope.session_id,
            content=content,
            tags=list(request.tags),
            metadata=dict(request.metadata),
            created_at=now,
            updated_at=now,
        )
        bucket = self._store.setdefault(ns_key, {})
        bucket[record.memory_id] = record
        return record.model_copy(deep=True)

    async def search_memories(
        self,
        scope: MemoryScope,
        query: str,
        *,
        top_k: int = 5,
    ) -> list[MemorySearchResult]:
        ns_key = self._validate_scope(scope)
        if not query.strip():
            raise ValueError("Search query must not be blank")
        if top_k <= 0:
            raise ValueError("top_k must be positive")
        bucket = self._store.get(ns_key, {})
        query_tokens = _tokenize(query)
        scored: list[tuple[float, MemoryRecord]] = []
        for record in bucket.values():
            record_tokens = _tokenize(record.content + " " + " ".join(record.tags))
            if query_tokens:
                overlap = len(query_tokens & record_tokens)
                score = overlap / len(query_tokens)
            else:
                score = 0.0
            if score > 0 or query.lower() in record.content.lower():
                scored.append((max(score, 0.01), record))
        scored.sort(key=lambda item: (-item[0], item[1].created_at))
        return [
            MemorySearchResult(record=rec.model_copy(deep=True), score=round(score, 4), rank=idx)
            for idx, (score, rec) in enumerate(scored[:top_k], start=1)
        ]

    async def update_memory(
        self,
        scope: MemoryScope,
        memory_id: str,
        request: MemoryUpdateRequest,
    ) -> MemoryRecord:
        ns_key = self._validate_scope(scope)
        bucket = self._store.get(ns_key, {})
        existing = bucket.get(memory_id)
        if existing is None:
            raise NotFoundError(f"Memory record not found in scoped namespace: {memory_id}")
        updated = existing.model_copy(
            update={
                "content": request.content.strip() if request.content is not None else existing.content,
                "metadata": dict(request.metadata) if request.metadata is not None else existing.metadata,
                "tags": list(request.tags) if request.tags is not None else existing.tags,
                "updated_at": utc_now(),
            }
        )
        bucket[memory_id] = updated
        return updated.model_copy(deep=True)

    async def delete_memory(self, scope: MemoryScope, memory_id: str) -> bool:
        ns_key = self._validate_scope(scope)
        bucket = self._store.get(ns_key, {})
        removed = bucket.pop(memory_id, None)
        if removed is not None:
            source_id = str(removed.metadata.get("source_id") or memory_id)
            self._tombstones.setdefault(ns_key, set()).add(source_id)
            return True
        return False

    def list_tombstones(self, scope: MemoryScope) -> set[str]:
        ns_key = self._validate_scope(scope)
        return set(self._tombstones.get(ns_key, set()))

    def add_tombstones(self, scope: MemoryScope, source_ids: set[str]) -> None:
        ns_key = self._validate_scope(scope)
        if source_ids:
            self._tombstones.setdefault(ns_key, set()).update(source_ids)

    async def list_memories(
        self,
        scope: MemoryScope,
        *,
        limit: int = 100,
    ) -> list[MemoryRecord]:
        ns_key = self._validate_scope(scope)
        if limit <= 0:
            raise ValueError("limit must be positive")
        bucket = self._store.get(ns_key, {})
        records = sorted(bucket.values(), key=lambda rec: rec.created_at)
        return [rec.model_copy(deep=True) for rec in records[:limit]]

    async def clear_namespace(self, scope: MemoryScope) -> int:
        ns_key = self._validate_scope(scope)
        bucket = self._store.pop(ns_key, None)
        return len(bucket) if bucket else 0

    async def health_check(self) -> MemoryHealthStatus:
        total_records = sum(len(bucket) for bucket in self._store.values())
        return MemoryHealthStatus(
            provider_name=self._provider_name,
            healthy=True,
            status="ok",
            is_mock=True,
            details={
                "namespace_count": len(self._store),
                "record_count": total_records,
            },
        )
