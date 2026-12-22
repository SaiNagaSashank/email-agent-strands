from __future__ import annotations

from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.integrations.live.providers import (
    CogneeMemoryProvider, PermanentMemoryProviderError, RetryableMemoryProviderError,
)
from app.integrations.live.operations import content_digest
from app.integrations.live.operations import operation_id
from app.models.memory import MemoryCreateRequest, MemoryScope, MemoryUpdateRequest


class _CogneeDatasets:
    def __init__(self, row: SimpleNamespace) -> None:
        self.dataset = SimpleNamespace(id=uuid4(), name="")
        self.rows = [row]
        self.available = True
        self.delete_fault: str | None = None

    async def list_datasets(self) -> list[SimpleNamespace]:
        return [self.dataset] if self.available else []

    async def list_data(self, _: object) -> list[SimpleNamespace]:
        return list(self.rows)

    async def delete_data(self, *, dataset_id: object, data_id: object) -> dict[str, object]:
        if self.delete_fault == "before":
            raise TimeoutError("injected before delete mutation")
        self.rows = [row for row in self.rows if row.id != data_id]
        if self.delete_fault == "after":
            raise TimeoutError("injected after delete mutation")
        return {"status": "success", "dataset_id": str(dataset_id), "data_id": str(data_id),
                "data_record_found": True, "data_remaining": False}


class _CogneeSdk:
    def __init__(self, row: SimpleNamespace) -> None:
        self.datasets = _CogneeDatasets(row)
        self.update_call: dict[str, object] | None = None
        self.add_calls = 0
        self.add_fault: str | None = None
        self.update_fault: str | None = None

    async def update(self, **kwargs: object) -> dict[str, str]:
        if self.update_fault == "before":
            raise TimeoutError("injected before update mutation")
        self.update_call = kwargs
        item = kwargs["data"]
        self.datasets.rows[0].external_metadata = item.external_metadata
        self.datasets.rows[0].content = item.data
        if self.update_fault == "after":
            raise TimeoutError("injected after update mutation")
        return {"status": "incremental"}

    async def add(self, item: object, **__: object) -> None:
        if self.add_fault == "before":
            raise TimeoutError("injected before create mutation")
        self.add_calls += 1
        self.datasets.rows.append(SimpleNamespace(id=item.data_id, content=item.data,
            external_metadata=item.external_metadata))
        if self.add_fault == "after":
            raise TimeoutError("injected after create mutation")

    async def cognify(self, *_: object, **__: object) -> None:
        return None

    async def forget(self, *, dataset: str, clean_history: bool) -> None:
        assert clean_history is True
        assert dataset == self.datasets.dataset.name
        self.datasets.available = False

    async def search(self, **_: object) -> list[SimpleNamespace]:
        row = self.datasets.rows[0]
        content = str(row.content)
        return [SimpleNamespace(
            context=content,
            evidence=[],
            result_object=[{"id": "chunk-1", "document_id": str(row.id), "text": content}],
        )]


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["before", "after"])
async def test_cognee_create_timeout_reconciles_actual_storage_and_retrieval(tmp_path, fault: str) -> None:
    scope = MemoryScope.create(user_id="user-1", account_id="account-1", provider_name="cognee")
    sdk = _CogneeSdk(SimpleNamespace(id=uuid4(), external_metadata={}, content=""))
    sdk.datasets.rows.clear()
    provider = CogneeMemoryProvider(sdk, operation_path=tmp_path / "operations.sqlite3")
    dataset = "email_" + __import__("hashlib").sha256(scope.namespace_key.encode()).hexdigest()[:32]
    sdk.datasets.dataset.name = dataset
    request = MemoryCreateRequest(content="Synthetic source says the launch is Friday.",
        metadata={"source_id": "create-fault-source"})
    sdk.add_fault = fault
    if fault == "before":
        with pytest.raises(RetryableMemoryProviderError):
            await provider.add_memory(scope, request)
        create_op = operation_id(scope.namespace_key, "create", "create-fault-source", 1,
                                 content_digest(request.content))
        assert provider._operations.get(scope.namespace_key, create_op)["status"] == "failed"
        sdk.add_fault = None
        created = await provider.add_memory(scope, request)
    else:
        created = await provider.add_memory(scope, request)
    assert created.metadata["source_id"] == "create-fault-source"
    assert len(sdk.datasets.rows) == 1
    assert (await provider.search_memories(scope, "launch Friday", top_k=5))[0].record.metadata["source_id"] == "create-fault-source"
    create_op = operation_id(scope.namespace_key, "create", "create-fault-source", 1,
                             content_digest(request.content))
    assert provider._operations.get(scope.namespace_key, create_op)["status"] == "succeeded"


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["before", "after"])
async def test_cognee_update_timeout_reconciles_version_and_retrieval(tmp_path, fault: str) -> None:
    scope = MemoryScope.create(user_id="user-1", account_id="account-1", provider_name="cognee")
    row = SimpleNamespace(id=uuid4(), external_metadata={
        "namespace_key": scope.namespace_key, "source_id": "update-fault-source",
        "memory_version": 1, "memory_content_digest": content_digest("Old source text"),
    }, content="Old source text")
    sdk = _CogneeSdk(row)
    provider = CogneeMemoryProvider(sdk, operation_path=tmp_path / "operations.sqlite3")
    dataset = "email_" + __import__("hashlib").sha256(scope.namespace_key.encode()).hexdigest()[:32]
    sdk.datasets.dataset.name = dataset
    item_id = provider._stable_memory_id(dataset, "update-fault-source")
    sdk.update_fault = fault
    if fault == "before":
        with pytest.raises(RetryableMemoryProviderError):
            await provider.update_memory(scope, item_id, MemoryUpdateRequest(content="New source text"))
        update_op = operation_id(scope.namespace_key, "update", "update-fault-source", 2,
                                 content_digest("New source text"))
        assert provider._operations.get(scope.namespace_key, update_op)["status"] == "failed"
        sdk.update_fault = None
    updated = await provider.update_memory(scope, item_id, MemoryUpdateRequest(content="New source text"))
    assert updated.metadata["memory_version"] == 2
    assert updated.content == "New source text"
    update_op = operation_id(scope.namespace_key, "update", "update-fault-source", 2,
                             content_digest("New source text"))
    assert provider._operations.get(scope.namespace_key, update_op)["status"] == "succeeded"
    reverted = await provider.update_memory(scope, item_id, MemoryUpdateRequest(content="Old source text"))
    assert reverted.metadata["memory_version"] == 3
    assert reverted.content == "Old source text"
    revert_op = operation_id(scope.namespace_key, "update", "update-fault-source", 3,
                             content_digest("Old source text"))
    assert provider._operations.get(scope.namespace_key, revert_op)["status"] == "succeeded"


@pytest.mark.asyncio
@pytest.mark.parametrize("fault", ["before", "after"])
async def test_cognee_delete_timeout_reconciles_tombstone_and_source_state(tmp_path, fault: str) -> None:
    scope = MemoryScope.create(user_id="user-1", account_id="account-1", provider_name="cognee")
    row = SimpleNamespace(id=uuid4(), external_metadata={
        "namespace_key": scope.namespace_key, "source_id": "delete-fault-source", "memory_version": 1,
    }, content="Synthetic source for deletion.")
    sdk = _CogneeSdk(row)
    provider = CogneeMemoryProvider(sdk, tombstone_path=tmp_path / "tombstones.sqlite3",
                                    operation_path=tmp_path / "operations.sqlite3")
    dataset = "email_" + __import__("hashlib").sha256(scope.namespace_key.encode()).hexdigest()[:32]
    sdk.datasets.dataset.name = dataset
    item_id = provider._stable_memory_id(dataset, "delete-fault-source")
    sdk.datasets.delete_fault = fault
    if fault == "before":
        with pytest.raises(RetryableMemoryProviderError):
            await provider.delete_memory(scope, item_id)
        delete_op = operation_id(scope.namespace_key, "delete", "delete-fault-source", 1, None)
        assert provider._operations.get(scope.namespace_key, delete_op)["status"] == "failed"
        sdk.datasets.delete_fault = None
        assert await provider.delete_memory(scope, item_id) is True
    else:
        assert await provider.delete_memory(scope, item_id) is True
    assert await provider.delete_memory(scope, item_id) is True
    delete_op = operation_id(scope.namespace_key, "delete", "delete-fault-source", 1, None)
    assert provider._operations.get(scope.namespace_key, delete_op)["status"] == "succeeded"
    with pytest.raises(PermanentMemoryProviderError):
        await provider.add_memory(scope, MemoryCreateRequest(content="replay", metadata={"source_id": "delete-fault-source"}))


@pytest.mark.asyncio
async def test_cognee_update_uses_native_api_and_delete_tombstone_blocks_replay(tmp_path) -> None:
    scope = MemoryScope.create(user_id="user-1", account_id="account-1", provider_name="cognee")
    data_id = uuid4()
    row = SimpleNamespace(id=data_id, external_metadata={
        "namespace_key": scope.namespace_key,
        "source_id": "synthetic-message-1",
        "memory_version": 1,
        "tags": ["initial"],
    }, content="[Cognee source record]")
    sdk = _CogneeSdk(row)
    provider = CogneeMemoryProvider(sdk, tombstone_path=tmp_path / "tombstones.sqlite3")
    dataset = "email_" + __import__("hashlib").sha256(scope.namespace_key.encode()).hexdigest()[:32]
    sdk.datasets.dataset.name = dataset

    record = await provider.update_memory(
        scope, provider._stable_memory_id(dataset, "synthetic-message-1"),
        MemoryUpdateRequest(content="The due date is Thursday.", tags=["updated"]),
    )
    assert record.content == "The due date is Thursday."
    assert record.metadata["memory_version"] == 2
    assert sdk.update_call is not None
    assert sdk.update_call["dataset_id"] == sdk.datasets.dataset.id
    assert sdk.update_call["data_id"] == data_id
    assert sdk.datasets.rows[0].external_metadata["tags"] == ["updated"]

    assert await provider.delete_memory(scope, record.memory_id) is True
    with pytest.raises(PermanentMemoryProviderError, match="intentionally deleted"):
        await provider.add_memory(
            scope,
            MemoryCreateRequest(content="Replay must not resurrect this source.",
                                metadata={"source_id": "synthetic-message-1"}),
        )
    assert sdk.add_calls == 0


@pytest.mark.asyncio
async def test_cognee_item_ids_resolve_legacy_and_native_ids(tmp_path) -> None:
    scope = MemoryScope.create(user_id="user-1", account_id="account-1", provider_name="cognee")
    data_id = uuid4()
    row = SimpleNamespace(id=data_id, external_metadata={
        "namespace_key": scope.namespace_key, "source_id": "stable-source",
    }, content="synthetic content")
    sdk = _CogneeSdk(row)
    provider = CogneeMemoryProvider(sdk, tombstone_path=tmp_path / "tombstones.sqlite3")
    dataset = "email_" + __import__("hashlib").sha256(scope.namespace_key.encode()).hexdigest()[:32]
    sdk.datasets.dataset.name = dataset

    legacy_id = provider._stable_memory_id(dataset, "stable-source")
    listed = await provider.list_memories(scope)
    assert listed[0].memory_id == legacy_id
    assert (await provider._resolve_item(scope, legacy_id))[1].id == data_id
    assert (await provider._resolve_item(scope, str(data_id)))[1].id == data_id


@pytest.mark.asyncio
async def test_cognee_sync_replay_does_not_overwrite_a_superseding_update(tmp_path) -> None:
    scope = MemoryScope.create(user_id="user-1", account_id="account-1", provider_name="cognee")
    row = SimpleNamespace(id=uuid4(), external_metadata={
        "namespace_key": scope.namespace_key, "source_id": "stable-source", "memory_version": 2,
        "tags": ["edited"],
    }, content="[Cognee source record]")
    sdk = _CogneeSdk(row)
    provider = CogneeMemoryProvider(sdk, tombstone_path=tmp_path / "tombstones.sqlite3")
    dataset = "email_" + __import__("hashlib").sha256(scope.namespace_key.encode()).hexdigest()[:32]
    sdk.datasets.dataset.name = dataset

    record = await provider.add_memory(
        scope, MemoryCreateRequest(content="stale replay input", metadata={"source_id": "stable-source"})
    )
    assert record.metadata["memory_version"] == 2
    assert sdk.add_calls == 0


@pytest.mark.asyncio
async def test_deleted_source_tombstone_survives_provider_workspace_reset(tmp_path) -> None:
    scope = MemoryScope.create(user_id="user-1", account_id="account-1", provider_name="cognee")
    row = SimpleNamespace(id=uuid4(), external_metadata={
        "namespace_key": scope.namespace_key, "source_id": "deleted-source",
    }, content="synthetic deleted source")
    sdk = _CogneeSdk(row)
    dataset = "email_" + __import__("hashlib").sha256(scope.namespace_key.encode()).hexdigest()[:32]
    sdk.datasets.dataset.name = dataset
    provider = CogneeMemoryProvider(sdk, tombstone_path=tmp_path / "tombstones.sqlite3")
    provider._tombstones.begin(scope.namespace_key, "deleted-source")
    provider._tombstones.finish(scope.namespace_key, "deleted-source")

    # Provider reset removes derived data. It must not erase intentional delete
    # markers, because an incremental/full sync can replay the source afterward.
    assert await provider.clear_namespace(scope) == 1
    assert provider._tombstones.contains(scope.namespace_key, "deleted-source")


@pytest.mark.asyncio
async def test_cognee_chunk_search_collects_native_data_id_provenance(tmp_path) -> None:
    scope = MemoryScope.create(user_id="user-1", account_id="account-1", provider_name="cognee")
    data_id = uuid4()
    row = SimpleNamespace(id=data_id, external_metadata={
        "namespace_key": scope.namespace_key, "source_id": "stable-source", "tags": ["synthetic"],
    }, content="[Cognee source record]")
    sdk = _CogneeSdk(row)
    provider = CogneeMemoryProvider(sdk, tombstone_path=tmp_path / "tombstones.sqlite3")
    dataset = "email_" + __import__("hashlib").sha256(scope.namespace_key.encode()).hexdigest()[:32]
    sdk.datasets.dataset.name = dataset

    hits = await provider.search_memories(scope, "synthetic", top_k=1)
    assert len(hits) == 1
    assert hits[0].record.memory_id == provider._stable_memory_id(dataset, "stable-source")
    assert hits[0].record.metadata["source_id"] == "stable-source"
