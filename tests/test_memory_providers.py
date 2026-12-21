"""Memory provider registration, switching, and independent state tests."""

from __future__ import annotations

import pytest

from app.api.deps import AppContainer
from app.errors import (
    DuplicateProviderError,
    ProviderUnavailableError,
    ScopeIsolationError,
    UnknownProviderError,
)
from app.memory.adapters.cognee import CogneeMemoryAdapter
from app.memory.adapters.mem0 import Mem0MemoryAdapter
from app.memory.mock import MockMemoryProvider
from app.memory.registry import MemoryProviderRegistry
from app.models.memory import (
    MemoryCreateRequest,
    MemoryScope,
    MemoryUpdateRequest,
)
from app.models.sync import SyncState


def test_provider_registration_validation() -> None:
    registry = MemoryProviderRegistry()
    cognee_stub = CogneeMemoryAdapter()
    mem0_stub = Mem0MemoryAdapter()

    registry.register(cognee_stub)
    registry.register(mem0_stub)
    assert registry.list_names() == ("cognee", "mem0")

    # Capabilities are not assumed identical
    assert registry.get("cognee").capabilities.supports_neo4j is True
    assert registry.get("mem0").capabilities.supports_neo4j is False

    with pytest.raises(DuplicateProviderError):
        registry.register(MockMemoryProvider("cognee"))

    with pytest.raises(UnknownProviderError):
        registry.get("nonexistent")

    with pytest.raises(TypeError):
        registry.register("not-a-provider")  # type: ignore[arg-type]


async def test_live_adapter_stubs_fail_explicitly_without_connecting() -> None:
    scope = MemoryScope.create(
        user_id="usr_1",
        account_id="acct_1",
        provider_name="cognee",
    )
    with pytest.raises(ProviderUnavailableError):
        await CogneeMemoryAdapter().add_memory(scope, MemoryCreateRequest(content="hello"))

    mem0_scope = MemoryScope.create(
        user_id="usr_1",
        account_id="acct_1",
        provider_name="mem0",
    )
    with pytest.raises(ProviderUnavailableError):
        await Mem0MemoryAdapter().search_memories(mem0_scope, "hello")


async def test_mock_provider_crud_and_scope_guard() -> None:
    provider = MockMemoryProvider("mock_alpha")
    scope = MemoryScope.create(user_id="usr_a", account_id="acct_a", provider_name="mock_alpha")
    wrong_scope = MemoryScope.create(user_id="usr_a", account_id="acct_a", provider_name="mock_beta")

    rec = await provider.add_memory(scope, MemoryCreateRequest(content="Prefers Python 3.11", tags=["lang"]))
    hits = await provider.search_memories(scope, "python")
    assert len(hits) == 1
    assert hits[0].record.memory_id == rec.memory_id
    assert hits[0].rank == 1

    updated = await provider.update_memory(
        scope, rec.memory_id, MemoryUpdateRequest(content="Prefers Python 3.11 and FastAPI")
    )
    assert "FastAPI" in updated.content

    assert await provider.delete_memory(scope, rec.memory_id) is True
    assert await provider.list_memories(scope) == []

    with pytest.raises(ScopeIsolationError):
        await provider.add_memory(wrong_scope, MemoryCreateRequest(content="bad"))


async def test_provider_switching_preserves_independent_states(container: AppContainer) -> None:
    user = container.accounts.create_user(display_name="Dana")
    acct = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Primary",
        memory_provider="mock_cognee",
    )

    # Add memories under mock_cognee
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id,
        account_id=acct.account_id,
        request=MemoryCreateRequest(content="Cognee memory: Q3 roadmap uses Strands"),
    )
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id,
        account_id=acct.account_id,
        request=MemoryCreateRequest(content="Cognee memory: Neo4j graph enabled"),
    )

    # Switch to mock_mem0 — must NOT copy, merge, or delete Cognee memories
    ns_mem0 = container.memory_lifecycle.switch_account_provider(
        user_id=user.user_id,
        account_id=acct.account_id,
        target_provider="mock_mem0",
    )
    assert ns_mem0.provider_name == "mock_mem0"
    assert (
        await container.memory_lifecycle.list_memories(
            user_id=user.user_id, account_id=acct.account_id
        )
        == []
    )

    # Sync status records OUT_OF_SYNC instead of silently migrating
    statuses = container.sync_service.list_statuses(
        user_id=user.user_id, account_id=acct.account_id
    )
    assert len(statuses) == 1
    assert statuses[0].source_provider == "mock_cognee"
    assert statuses[0].target_provider == "mock_mem0"
    assert statuses[0].status == SyncState.OUT_OF_SYNC

    # Add distinct memory under mock_mem0
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id,
        account_id=acct.account_id,
        request=MemoryCreateRequest(content="Mem0 memory: concise bullet answers"),
    )

    # Switch back to mock_cognee — original 2 memories intact, Mem0 item absent
    container.memory_lifecycle.switch_account_provider(
        user_id=user.user_id,
        account_id=acct.account_id,
        target_provider="mock_cognee",
    )
    cognee_records = await container.memory_lifecycle.list_memories(
        user_id=user.user_id, account_id=acct.account_id
    )
    assert len(cognee_records) == 2
    assert all("Cognee memory" in r.content for r in cognee_records)

    # Explicit read of mock_mem0 still shows its independent 1 memory
    mem0_records = await container.memory_lifecycle.list_memories(
        user_id=user.user_id,
        account_id=acct.account_id,
        provider_name="mock_mem0",
    )
    assert [r.content for r in mem0_records] == ["Mem0 memory: concise bullet answers"]

    # Explicit migration remains disabled in Step 1
    with pytest.raises(ProviderUnavailableError):
        await container.sync_service.start_migration(
            user_id=user.user_id,
            account_id=acct.account_id,
            source_provider="mock_cognee",
            target_provider="mock_mem0",
        )
