"""Provider-neutral async interface for pluggable memory providers."""

from __future__ import annotations

from abc import ABC, abstractmethod

from app.models.memory import (
    MemoryCreateRequest,
    MemoryHealthStatus,
    MemoryRecord,
    MemoryScope,
    MemorySearchResult,
    MemoryUpdateRequest,
    ProviderCapabilities,
)


class MemoryProvider(ABC):
    """Contract implemented by all memory providers (Mock, Cognee, Mem0).

    Every operation accepts an explicit ``MemoryScope`` containing stable
    ``user_id``, ``account_id``, ``provider_name``, and ``namespace_key`` so
    providers cannot accidentally leak across users, accounts, or providers.
    """

    @property
    @abstractmethod
    def provider_name(self) -> str:
        """Unique registered identifier for this provider instance."""

    @property
    @abstractmethod
    def capabilities(self) -> ProviderCapabilities:
        """Declare supported operations and storage backends."""

    @abstractmethod
    async def add_memory(
        self,
        scope: MemoryScope,
        request: MemoryCreateRequest,
    ) -> MemoryRecord:
        """Persist a memory record strictly inside ``scope``."""

    @abstractmethod
    async def search_memories(
        self,
        scope: MemoryScope,
        query: str,
        *,
        top_k: int = 5,
    ) -> list[MemorySearchResult]:
        """Search memories strictly inside ``scope`` and return ranked hits."""

    @abstractmethod
    async def update_memory(
        self,
        scope: MemoryScope,
        memory_id: str,
        request: MemoryUpdateRequest,
    ) -> MemoryRecord:
        """Update an existing memory record inside ``scope``."""

    @abstractmethod
    async def delete_memory(
        self,
        scope: MemoryScope,
        memory_id: str,
    ) -> bool:
        """Delete a single memory record inside ``scope``."""

    @abstractmethod
    async def list_memories(
        self,
        scope: MemoryScope,
        *,
        limit: int = 100,
    ) -> list[MemoryRecord]:
        """List memories stored inside ``scope``."""

    @abstractmethod
    async def clear_namespace(self, scope: MemoryScope) -> int:
        """Delete all memories strictly belonging to ``scope``."""

    @abstractmethod
    async def health_check(self) -> MemoryHealthStatus:
        """Report provider availability with sanitized details."""
