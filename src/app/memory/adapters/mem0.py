"""Mem0 memory adapter stub (Step 1: no live connections).

Future implementation (Step 2+) can reuse Bedrock configuration and Qdrant
scoping patterns from the sibling POCs once `mem0ai` and `qdrant-client` are
installed in the target Python runtime.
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


class Mem0MemoryAdapter(MemoryProvider):
    """Contract stub declaring Mem0 capabilities without live backend I/O."""

    def __init__(self, provider_name: str = "mem0") -> None:
        self._provider_name = provider_name
        self._capabilities = ProviderCapabilities(
            provider_name=provider_name,
            is_mock=False,
            supports_vector_store=True,
            supports_graph_store=False,
            supports_qdrant=True,
            supports_neo4j=False,
            supports_update=False,
            supports_delete=False,
            update_mode=OperationSupportMode.UNSUPPORTED,
            delete_mode=OperationSupportMode.UNSUPPORTED,
            supports_list=True,
            supports_scoped_clear=True,
            notes=(
                "Stub only in Step 1. Mem0 OSS is not installed in the global Py3.14 "
                "environment (present as mem0ai 2.2.1 in the POC Py3.11 venv). "
                "Graph store support is not assumed identical to Cognee."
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
            f"Mem0 live adapter operation '{operation}' is disabled in Step 1 foundation."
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
            details={"reason": "Live Mem0 integration is deferred beyond Step 1."},
        )
