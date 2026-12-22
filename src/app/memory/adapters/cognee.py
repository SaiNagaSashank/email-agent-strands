"""Cognee memory adapter stub (Step 1: no live connections).

Future implementation (Step 2+) can reuse bedrock regional routing patterns
from the evaluation POC (`f:\\mark\\cognee\\src\\providers\\bedrock_routing.py`)
and `cognee[neo4j]` / `qdrant-client` after resolving Python 3.11 vs 3.14 alignment.
"""

from __future__ import annotations

from app.errors import ProviderUnavailableError
from app.memory.base import MemoryProvider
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


class CogneeMemoryAdapter(MemoryProvider):
    """Contract stub declaring Cognee capabilities without live backend I/O."""

    def __init__(self, provider_name: str = "cognee") -> None:
        self._provider_name = provider_name
        self._capabilities = ProviderCapabilities(
            provider_name=provider_name,
            is_mock=False,
            supports_vector_store=True,
            supports_graph_store=True,
            supports_qdrant=True,
            supports_neo4j=True,
            supports_update=False,
            supports_delete=False,
            update_mode=OperationSupportMode.UNSUPPORTED,
            delete_mode=OperationSupportMode.UNSUPPORTED,
            supports_list=True,
            supports_scoped_clear=True,
            notes=(
                "Stub only in Step 1. Live Cognee integration requires resolving "
                "cognee 1.1.2 (global Py3.14) vs 1.6.14 (POC Py3.11) and configuring "
                "dataset-level isolation + Qdrant/Neo4j adapters."
            ),
        )

    @property
    def provider_name(self) -> str:
        return self._provider_name

    @property
    def capabilities(self) -> ProviderCapabilities:
        return self._capabilities

    def _not_enabled(self, operation: str) -> ProviderUnavailableError:
        return ProviderUnavailableError(
            f"Cognee live adapter operation '{operation}' is disabled in Step 1 foundation."
        )

    async def add_memory(self, scope: MemoryScope, request: MemoryCreateRequest) -> MemoryRecord:
        raise self._not_enabled("add_memory")

    async def search_memories(
        self, scope: MemoryScope, query: str, *, top_k: int = 5
    ) -> list[MemorySearchResult]:
        raise self._not_enabled("search_memories")

    async def update_memory(
        self, scope: MemoryScope, memory_id: str, request: MemoryUpdateRequest
    ) -> MemoryRecord:
        raise self._not_enabled("update_memory")

    async def delete_memory(self, scope: MemoryScope, memory_id: str) -> bool:
        raise self._not_enabled("delete_memory")

    async def list_memories(self, scope: MemoryScope, *, limit: int = 100) -> list[MemoryRecord]:
        raise self._not_enabled("list_memories")

    async def clear_namespace(self, scope: MemoryScope) -> int:
        raise self._not_enabled("clear_namespace")

    async def health_check(self) -> MemoryHealthStatus:
        return MemoryHealthStatus(
            provider_name=self._provider_name,
            healthy=False,
            status="disabled_stub",
            is_mock=False,
            details={"reason": "Live Cognee integration is deferred beyond Step 1."},
        )
