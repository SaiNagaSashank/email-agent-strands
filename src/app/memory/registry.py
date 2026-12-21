"""Explicit registry for memory provider implementations."""

from __future__ import annotations

from app.errors import DuplicateProviderError, UnknownProviderError
from app.memory.base import MemoryProvider
from app.models.memory import MemoryHealthStatus, ProviderCapabilities


class MemoryProviderRegistry:
    """Stores independent memory provider instances keyed by name.

    Registering or selecting a provider never mutates or migrates data stored
    in any other registered provider.
    """

    def __init__(self) -> None:
        self._providers: dict[str, MemoryProvider] = {}

    def register(self, provider: MemoryProvider) -> None:
        if not isinstance(provider, MemoryProvider):
            raise TypeError("provider must implement MemoryProvider")
        name = provider.provider_name.strip()
        if not name or name != provider.provider_name:
            raise ValueError("provider_name must be non-empty without surrounding whitespace")
        if name in self._providers:
            raise DuplicateProviderError(f"Memory provider already registered: {name}")
        self._providers[name] = provider

    def replace(self, provider: MemoryProvider) -> None:
        """Register or replace an existing provider (e.g. upgrading a stub to live)."""
        if not isinstance(provider, MemoryProvider):
            raise TypeError("provider must implement MemoryProvider")
        name = provider.provider_name.strip()
        if not name or name != provider.provider_name:
            raise ValueError("provider_name must be non-empty without surrounding whitespace")
        self._providers[name] = provider

    def get(self, name: str) -> MemoryProvider:
        try:
            return self._providers[name]
        except KeyError:
            raise UnknownProviderError(f"Unknown memory provider: {name}") from None

    def has(self, name: str) -> bool:
        return name in self._providers

    def list_names(self) -> tuple[str, ...]:
        return tuple(sorted(self._providers))

    def list_capabilities(self) -> list[ProviderCapabilities]:
        return [self._providers[name].capabilities for name in self.list_names()]

    async def health_checks(self) -> dict[str, MemoryHealthStatus]:
        return {
            name: await self._providers[name].health_check()
            for name in self.list_names()
        }
