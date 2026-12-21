from __future__ import annotations

import asyncio
from dataclasses import dataclass
from types import SimpleNamespace

import pytest

from app.models.memory import MemoryScope
from app.errors import ScopeIsolationError
from experiments.email_agent_integrations.emails import EmailAccount, MockEmailStore, email_context_block
from experiments.email_agent_integrations.providers import CogneeAdapter, Mem0Adapter, ProviderRouter
from experiments.email_agent_integrations.storage import SeaweedEmailArtifacts
from experiments.email_agent_integrations.agent import build_agent
from experiments.email_agent_integrations.workspace import (
    FileWorkspaceState,
    IncrementalEmail,
    IncrementalEmailBatch,
    SqliteBatchLedger,
    SingleActiveWorkspace,
)
from app.integrations.live.ingestion import EmailMemoryIngestor
from app.integrations.live.workspace import WorkspaceCoordinator


def scope(account: str, provider: str = "mem0") -> MemoryScope:
    return MemoryScope.create(user_id="synthetic-user", account_id=account, provider_name=provider)


def test_email_store_and_tools_are_account_scoped():
    store = MockEmailStore()
    account_a = EmailAccount("synthetic-user", "acct-a")
    account_b = EmailAccount("synthetic-user", "acct-b")
    assert [m.email_id for m in store.search(account_a, "Atlas")] == ["mail-a-001", "mail-a-002"]
    assert store.thread(account_b, "thread-a-01") == []
    with pytest.raises(LookupError):
        store.get(account_b, "mail-a-001")
    assert store.attachment_info(account_a, "mail-a-001")[0]["filename"] == "atlas-review.pdf"


def test_email_context_labels_mail_as_untrusted():
    body = email_context_block(MockEmailStore().thread(EmailAccount("u", "acct-a"), "thread-a-01"))
    assert "UNTRUSTED EMAIL DATA" in body
    assert "mail-a-001" in body and "Jan 8" in body


def test_strands_agent_constructs_with_scoped_email_tools_without_model_call():
    agent = build_agent(EmailAccount("synthetic-user", "acct-a"), MockEmailStore())
    assert agent is not None


class FakeMem0:
    def __init__(self):
        self.rows = {}
        self.filters = []

    def add(self, messages, **kwargs):
        memory_id = f"m{len(self.rows) + 1}"
        row = {"id": memory_id, "memory": messages[0]["content"],
               "user_id": kwargs["user_id"], "metadata": kwargs["metadata"]}
        self.rows[memory_id] = row
        return {"results": [{"id": memory_id, "event": "ADD"}]}

    def search(self, query, **kwargs):
        self.filters.append(kwargs["filters"])
        return {"results": [row for row in self.rows.values()
                             if row["memory"].casefold().find(query.casefold()) >= 0
                             and row["user_id"] == kwargs["filters"]["user_id"]
                             and row["metadata"].get("account_id") == kwargs["filters"]["account_id"]]}

    def get_all(self, **kwargs):
        filters = kwargs.get("filters") or {}
        self.filters.append(filters)
        return {"results": [row for row in self.rows.values()
                             if row["user_id"] == filters.get("user_id")
                             and row["metadata"].get("account_id") == filters.get("account_id")]}

    def get(self, memory_id):
        return self.rows.get(memory_id)

    def update(self, memory_id, **kwargs):
        self.rows[memory_id]["memory"] = kwargs["text"]
        self.rows[memory_id]["metadata"] = kwargs["metadata"]

    def delete(self, memory_id):
        self.rows.pop(memory_id, None)


def test_mem0_scope_crud_and_account_clear_are_filtered():
    async def run():
        sdk = FakeMem0()
        adapter = Mem0Adapter(sdk)
        a_id = await adapter.add(scope("acct-a"), "Atlas date Jan 12", {"source_id": "mail-a-001"})
        a_duplicate_id = await adapter.add(scope("acct-a"), "Atlas date Jan 12", {"source_id": "mail-a-001"})
        assert a_duplicate_id == a_id and len(sdk.rows) == 1
        b_id = await adapter.add(scope("acct-b"), "Greenhouse date Feb 2", {"source_id": "mail-b-001"})
        assert [row["memory"] for row in await adapter.search(scope("acct-a"), "Atlas")] == ["Atlas date Jan 12"]
        assert await adapter.update(scope("acct-b"), a_id, "cross account overwrite") is False
        assert await adapter.delete(scope("acct-a"), b_id) is False
        assert await adapter.update(scope("acct-a"), a_id, "Atlas date Jan 13") is True
        assert await adapter.delete_account("synthetic-user", "acct-a") == 1
        assert set(sdk.rows) == {b_id}
        assert all(f.get("account_id") for f in sdk.filters)
    asyncio.run(run())


@dataclass
class Dataset:
    id: str
    name: str


@dataclass
class DataRow:
    id: str
    content_hash: str = "digest"


class FakeCognee:
    SearchType = SimpleNamespace(GRAPH_COMPLETION="GRAPH_COMPLETION")

    def __init__(self):
        self.datasets = SimpleNamespace(list_datasets=self.list_datasets, list_data=self.list_data,
                                        delete_data=self.delete_data)
        self.rows = {}
        self.last_search = None

    async def add(self, item, *, dataset_name):
        dataset = self.ensure(dataset_name)
        memory_id = str(item.data_id)
        self.rows.setdefault(dataset.id, {})[memory_id] = DataRow(memory_id)
        return SimpleNamespace(data_ids=[memory_id])

    async def cognify(self, **kwargs):
        return {"status": "fake only"}

    async def search(self, **kwargs):
        self.last_search = kwargs
        return ["synthetic graph context"]

    def ensure(self, name):
        for dataset in getattr(self, "_datasets", []):
            if dataset.name == name:
                return dataset
        dataset = Dataset(f"ds{len(getattr(self, '_datasets', [])) + 1}", name)
        self._datasets = [*getattr(self, "_datasets", []), dataset]
        self.rows[dataset.id] = {}
        return dataset

    async def list_datasets(self):
        return getattr(self, "_datasets", [])

    async def list_data(self, dataset_id):
        return list(self.rows.get(dataset_id, {}).values())

    async def update(self, **kwargs):
        return {"status": "fake update"}

    async def delete_data(self, *, dataset_id, data_id):
        removed = self.rows.get(dataset_id, {}).pop(str(data_id), None)
        return {"status": "success" if removed else "not_found"}


def test_cognee_uses_distinct_dataset_and_graph_search_type():
    async def run():
        sdk = FakeCognee()
        adapter = CogneeAdapter(sdk, item_factory=lambda **kwargs: SimpleNamespace(**kwargs))
        a_id = await adapter.add(scope("acct-a", "cognee"), "Synthetic email A", {"source_id": "mail-a-001"})
        b_id = await adapter.add(scope("acct-b", "cognee"), "Synthetic email B", {"source_id": "mail-b-001"})
        assert adapter.dataset_name(scope("acct-a", "cognee")) != adapter.dataset_name(scope("acct-b", "cognee"))
        assert len(await adapter.search(scope("acct-a", "cognee"), "project")) == 1
        assert sdk.last_search["query_type"] == "GRAPH_COMPLETION"
        assert await adapter.delete(scope("acct-a", "cognee"), b_id) is False
        assert await adapter.delete(scope("acct-a", "cognee"), a_id) is True
    asyncio.run(run())


class TinyProvider:
    def __init__(self, provider_name):
        self.provider_name = provider_name
        self.records = {}

    async def add(self, scope, content, metadata):
        self.records[(scope.user_id, scope.account_id, content)] = content
        return f"{self.provider_name}:{len(self.records)}"

    async def search(self, scope, query, top_k=5):
        return [{"content": value} for (user, account, _), value in self.records.items()
                if user == scope.user_id and account == scope.account_id and query in value][:top_k]

    async def list(self, scope, limit=100): return []
    async def update(self, scope, memory_id, content): return False
    async def delete(self, scope, memory_id): return False
    async def delete_account(self, user_id, account_id): return 0
    async def health(self): return {"healthy": True}


def test_switching_provider_and_account_keeps_independent_state():
    async def run():
        cognee, mem0 = TinyProvider("cognee"), TinyProvider("mem0")
        router = ProviderRouter({"cognee": cognee, "mem0": mem0})
        await router.capture("cognee", scope("acct-a", "cognee"), "A project date Jan 12", {})
        await router.capture("mem0", scope("acct-a", "mem0"), "A user preference", {})
        await router.capture("cognee", scope("acct-b", "cognee"), "B project date Feb 2", {})
        assert await router.retrieve("mem0", scope("acct-a", "mem0"), "A")
        assert await router.retrieve("cognee", scope("acct-a", "cognee"), "A")
        assert await router.retrieve("cognee", scope("acct-b", "cognee"), "A") == []
        assert await router.retrieve("cognee", scope("acct-a", "cognee"), "Feb") == []
        with pytest.raises(PermissionError):
            await router.retrieve("mem0", scope("acct-a", "cognee"), "A")
    asyncio.run(run())


class FakeS3:
    def __init__(self): self.objects = {}
    def put_object(self, **kw): self.objects[kw["Key"]] = kw["Body"]
    def get_object(self, **kw): return {"Body": SimpleNamespace(read=lambda: self.objects[kw["Key"]])}
    def head_object(self, **kw):
        if kw["Key"] not in self.objects: raise FakeS3Error("missing")
        return {}
    def delete_object(self, **kw): self.objects.pop(kw["Key"], None)
    def get_paginator(self, operation):
        assert operation == "list_objects_v2"
        return SimpleNamespace(paginate=lambda **kw: [{"Contents": [{"Key": key} for key in self.objects
                                                                     if key.startswith(kw["Prefix"])]}])


class FakeS3Error(Exception):
    response = {"Error": {"Code": "404"}}


def test_s3_adapter_scopes_list_get_and_restricts_test_deletion():
    async def run():
        client = FakeS3()
        storage = SeaweedEmailArtifacts(client, "isolated-test-bucket")
        meta = await storage.put(user_id="synthetic-user", account_id="acct-a",
                                 relative_path="agent-artifacts/email-agent-integrations/mail-a-001.json",
                                 data=b"synthetic", content_type="application/json", source_id="mail-a-001")
        assert await storage.exists(user_id="synthetic-user", account_id="acct-a", object_key=meta.object_key)
        assert await storage.get(user_id="synthetic-user", account_id="acct-a", object_key=meta.object_key) == b"synthetic"
        assert await storage.list_account(user_id="synthetic-user", account_id="acct-b") == []
        with pytest.raises(ScopeIsolationError):
            await storage.get(user_id="synthetic-user", account_id="acct-b", object_key=meta.object_key)
        assert await storage.delete_test_object(user_id="synthetic-user", account_id="acct-a", object_key=meta.object_key)
        assert not await storage.exists(user_id="synthetic-user", account_id="acct-a", object_key=meta.object_key)
    asyncio.run(run())


class ResetMemory:
    def __init__(self, provider_name):
        self.provider_name = provider_name
        self.records = {}
        self.clears = []

    async def clear_account(self, user_id, account_id):
        self.clears.append((user_id, account_id))
        self.records.pop((user_id, account_id), None)
        return 1


class ResetStorage:
    def __init__(self): self.prefixes = set()
    async def delete_account_prefix(self, *, user_id, account_id):
        self.prefixes.discard((user_id, account_id))
        return 1


class MemoryLedger:
    def __init__(self): self.rows = set()
    async def contains(self, account_id, source_id, content_hash):
        return (account_id, source_id, content_hash) in self.rows
    async def commit(self, account_id, source_id, content_hash):
        self.rows.add((account_id, source_id, content_hash))
    async def clear_account(self, account_id):
        before = len(self.rows)
        self.rows = {row for row in self.rows if row[0] != account_id}
        return before - len(self.rows)


def test_workspace_reset_fences_queued_ingestion_and_clears_both_providers_and_s3(tmp_path):
    async def run():
        cognee, mem0, storage = ResetMemory("cognee"), ResetMemory("mem0"), ResetStorage()
        ledger = MemoryLedger()
        coordinator = SingleActiveWorkspace(cognee=cognee, mem0=mem0, storage=storage,
                                            state=FileWorkspaceState(tmp_path / "workspace.json"),
                                            ledger=ledger)
        lease_a = await coordinator.activate(user_id="u", account_id="acct-a")
        mem0.records[("u", "acct-a")] = "synthetic A mem0 state"
        storage.prefixes.add(("u", "acct-a"))
        await ledger.commit("acct-a", "gmail-a", "old-hash")
        started, finish = asyncio.Event(), asyncio.Event()
        async def old_write(lease):
            started.set()
            await finish.wait()
            cognee.records[(lease.user_id, lease.account_id)] = "synthetic A"
        in_flight = asyncio.create_task(coordinator.ingest(lease_a, old_write))
        await started.wait()
        activate_b = asyncio.create_task(coordinator.activate(user_id="u", account_id="acct-b"))
        await asyncio.sleep(0)
        assert not activate_b.done()
        finish.set()
        await in_flight
        lease_b = await activate_b
        assert ("u", "acct-a") not in cognee.records
        assert ("u", "acct-a") not in mem0.records
        assert cognee.clears == [("u", "acct-a")]
        assert mem0.clears == [("u", "acct-a")]
        assert ("u", "acct-a") not in storage.prefixes
        assert not any(row[0] == "acct-a" for row in ledger.rows)
        with pytest.raises(PermissionError):
            await coordinator.ingest(lease_a, old_write)
        assert lease_b.account_id == "acct-b"
    asyncio.run(run())


def test_incremental_batches_dedupe_gmail_ids_and_skip_replayed_content(tmp_path):
    async def run():
        ledger = MemoryLedger()
        coordinator = SingleActiveWorkspace(cognee=ResetMemory("cognee"), mem0=ResetMemory("mem0"),
                                            storage=ResetStorage(),
                                            state=FileWorkspaceState(tmp_path / "workspace.json"),
                                            ledger=ledger)
        lease = await coordinator.activate(user_id="synthetic-user", account_id="acct-a")
        writes = []
        async def persist(current, email): writes.append((current.account_id, email.source_id, email.payload))
        batch = IncrementalEmailBatch.from_items("acct-a", [
            IncrementalEmail("gmail-1", "synthetic message one"),
            IncrementalEmail("gmail-1", "synthetic message one"),
            IncrementalEmail("gmail-2", "synthetic message two"),
        ], next_page_token="page-2", history_id="history-7")
        first = await coordinator.ingest_incremental(lease, batch, persist)
        second = await coordinator.ingest_incremental(lease, batch, persist)
        assert first == {"written": 2, "duplicates_skipped": 0}
        assert second == {"written": 0, "duplicates_skipped": 2}
        assert [item[1] for item in writes] == ["gmail-1", "gmail-2"]
    asyncio.run(run())


def test_sqlite_batch_ledger_survives_reopen_and_clears_only_selected_account(tmp_path):
    async def run():
        path = tmp_path / "ingestion-ledger.sqlite"
        ledger = SqliteBatchLedger(path)
        await ledger.commit("acct-a", "gmail-a", "hash-a")
        await ledger.commit("acct-b", "gmail-b", "hash-b")
        reopened = SqliteBatchLedger(path)
        assert await reopened.contains("acct-a", "gmail-a", "hash-a")
        assert not await reopened.contains("acct-a", "gmail-a", "updated-hash")
        assert await reopened.clear_account("acct-a") == 1
        assert not await reopened.contains("acct-a", "gmail-a", "hash-a")
        assert await reopened.contains("acct-b", "gmail-b", "hash-b")
    asyncio.run(run())


def test_live_workspace_coordinator_drains_cancelled_write_before_reset(tmp_path):
    class Memory:
        provider_name = "cognee"
        def __init__(self): self.cleared = 0
        async def clear_namespace(self, scope): self.cleared += 1; return 1
        async def list_memories(self, scope, *, limit=100): return []

    class Storage:
        provider_name = "seaweedfs"
        bucket = "synthetic"
        def __init__(self): self.cleared = 0
        async def delete_account_prefix(self, *, user_id, account_id): self.cleared += 1; return 1

    async def run():
        memory, storage = Memory(), Storage()
        ingestor = EmailMemoryIngestor(ledger_path=tmp_path / "live-ledger.sqlite",
            storage=storage, providers={"cognee": memory})
        coordinator = WorkspaceCoordinator(state_path=tmp_path / "live-workspace.json",
            user_id="synthetic-user", providers={"cognee": memory}, storage=storage, ingestor=ingestor)
        generation = await coordinator.activate("acct-live")
        started, finish = asyncio.Event(), asyncio.Event()
        async def write():
            started.set()
            await finish.wait()
            return "write-finished-before-reset"
        in_flight = asyncio.create_task(coordinator.run_write("acct-live", generation, write))
        await started.wait()
        in_flight.cancel()
        reset = asyncio.create_task(coordinator.reset("acct-live"))
        await asyncio.sleep(0)
        assert not in_flight.done() and not reset.done()
        finish.set()
        with pytest.raises(asyncio.CancelledError): await in_flight
        assert await reset == {"cognee_memories": 1, "objects": 1, "ledger_rows": 0}
        with pytest.raises(PermissionError):
            await coordinator.run_write("acct-live", generation, write)
    asyncio.run(run())
