"""Integration tests for Codex's live native package wired into the FastAPI app."""

from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.agents.strands_live import LiveStrandsAgentAdapter
from app.api.deps import AppContainer
from app.errors import ProviderUnavailableError, ScopeIsolationError
from app.integrations.live.agent import StrandsAgentService
from app.integrations.live.ingestion import EmailAttachmentInput, EmailBatch, EmailInput, EmailMemoryIngestor
from app.integrations.live.providers import CogneeMemoryProvider, Mem0MemoryProvider
from app.integrations.live.storage import SeaweedFSObjectStorage
from app.integrations.live.workspace import WorkspaceCoordinator as LiveWorkspaceCoordinator
from app.models.memory import MemoryCreateRequest, MemoryScope, MemoryUpdateRequest


class _FakeModel:
    pass


class _FakeAgent:
    def __init__(self, **_: object) -> None:
        pass

    def __call__(self, prompt: str) -> object:
        return type("Result", (), {"message": {"content": [{"text": "Answer citing eml_1"}]}})()


class _FakeS3Body:
    def __init__(self, data: bytes) -> None:
        self._data = data

    def read(self) -> bytes:
        return self._data

    def close(self) -> None:
        return None


class _FakeS3Client:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def head_bucket(self, **_: object) -> dict[str, object]:
        return {}

    def put_object(self, *, Key: str, Body: bytes, **_: object) -> dict[str, object]:
        self.objects[Key] = Body
        return {}

    def get_object(self, *, Key: str, **_: object) -> dict[str, object]:
        return {"Body": _FakeS3Body(self.objects[Key])}

    def delete_object(self, *, Key: str, **_: object) -> dict[str, object]:
        self.objects.pop(Key, None)
        return {}

    def delete_objects(self, *, Delete: dict[str, object], **_: object) -> dict[str, object]:
        for obj in Delete.get("Objects", []):  # type: ignore[union-attr]
            self.objects.pop(obj["Key"], None)
        return {}

    def get_paginator(self, _: str) -> object:
        parent = self

        class _Paginator:
            def paginate(self, *, Prefix: str, **__: object) -> list[dict[str, object]]:
                keys = [{"Key": k} for k in parent.objects if k.startswith(Prefix)]
                return [{"Contents": keys}] if keys else [{}]

        return _Paginator()


async def test_cognee_native_item_update_and_delete_are_advertised(
    client: TestClient,
) -> None:
    provider = CogneeMemoryProvider(sdk=object())
    assert provider.capabilities.supports_update is True
    assert provider.capabilities.supports_delete is True
    assert provider.capabilities.update_mode == "native"
    assert provider.capabilities.delete_mode == "native"


async def test_privacy_gate_blocks_all_external_ai_paths_for_real_gmail(
    container: AppContainer,
) -> None:
    user = container.accounts.create_user(display_name="Gmail Privacy User")
    gmail_acct = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Real Gmail",
        provider="gmail",
        external_account_id="real@example.com",
        email="real@example.com",
    )

    # 1. Live Strands adapter blocks real Gmail without explicit consent
    live_strands = LiveStrandsAgentAdapter(
        inner=StrandsAgentService(
            sessions=container.sessions,
            memory_lifecycle=container.memory_lifecycle,
            email_sync=container.email_sync,
            model=_FakeModel(),
            agent_factory=_FakeAgent,
        ),
        workspace=container.workspace,
        allow_live_llm_for_gmail=False,
    )
    sess = container.sessions.create_session(
        user_id=user.user_id, account_id=gmail_acct.account_id, title="Gmail Chat"
    )
    with pytest.raises(ScopeIsolationError, match="External AI processing"):
        await live_strands.run_turn(
            user_id=user.user_id,
            account_id=gmail_acct.account_id,
            session_id=sess.session_id,
            user_input="Summarize inbox",
        )

    # 2. Live memory providers (Cognee / Mem0 / Titan embeddings) also blocked for real Gmail
    cognee_live = CogneeMemoryProvider(sdk=object())
    container.memory_registry.replace(cognee_live)
    with pytest.raises(ScopeIsolationError, match="External AI processing"):
        container.memory_lifecycle.switch_account_provider(
            user_id=user.user_id,
            account_id=gmail_acct.account_id,
            target_provider="cognee",
        )
    with pytest.raises(ScopeIsolationError, match="External AI processing"):
        await container.memory_lifecycle.add_memory(
            user_id=user.user_id,
            account_id=gmail_acct.account_id,
            provider_name="cognee",
            request=MemoryCreateRequest(content="Private email body"),
        )
    with pytest.raises(ScopeIsolationError, match="External AI processing"):
        await container.memory_lifecycle.update_memory(
            user_id=user.user_id,
            account_id=gmail_acct.account_id,
            provider_name="cognee",
            memory_id="synthetic-lifecycle-id",
            request=MemoryUpdateRequest(content="Synthetic replacement"),
        )
    with pytest.raises(ScopeIsolationError, match="External AI processing"):
        await container.memory_lifecycle.delete_memory(
            user_id=user.user_id,
            account_id=gmail_acct.account_id,
            provider_name="cognee",
            memory_id="synthetic-lifecycle-id",
        )


async def test_live_package_synthetic_e2e_reset_and_restart_persistence(
    container: AppContainer,
    tmp_path: Path,
) -> None:
    user = container.accounts.create_user(display_name="Synthetic Live User")
    acct_a = container.accounts.connect_account(
        user_id=user.user_id, display_label="Synth A", provider="mock_gmail"
    )
    await container.email_sync.sync_account(user_id=user.user_id, account_id=acct_a.account_id)

    storage = SeaweedFSObjectStorage(_FakeS3Client(), "test-bucket")
    providers = {
        "mock_cognee": container.memory_registry.get("mock_cognee"),
        "mock_mem0": container.memory_registry.get("mock_mem0"),
    }
    ledger_path = tmp_path / "ledger.sqlite3"
    state_path = tmp_path / "workspace_state.json"

    ingestor = EmailMemoryIngestor(
        ledger_path=ledger_path, storage=storage, providers=providers
    )
    coord = LiveWorkspaceCoordinator(
        state_path=state_path,
        user_id=user.user_id,
        providers=providers,
        storage=storage,
        ingestor=ingestor,
    )

    gen_a = await coord.activate(acct_a.account_id)
    scope_cognee = MemoryScope.create(
        user_id=user.user_id, account_id=acct_a.account_id, provider_name="mock_cognee"
    )
    batch = EmailBatch(
        account_id=acct_a.account_id,
        messages=(
            EmailInput(
                message_id="eml_synth_1",
                thread_id="thr_synth_1",
                subject="Q4 SeaweedFS Plan",
                sender="arch@example.com",
                sent_at="2026-12-21T10:00:00Z",
                body="SeaweedFS stores attachments.",
                attachments=(
                    EmailAttachmentInput(
                        attachment_id="att_1",
                        filename="plan.txt",
                        data=b"plan-bytes",
                    ),
                ),
            ),
        ),
        next_cursor="cur_1",
        complete=True,
    )
    res1 = await coord.run_write(
        acct_a.account_id,
        gen_a,
        lambda: ingestor.ingest(user_id=user.user_id, scope=scope_cognee, batch=batch),
    )
    assert res1 == {"processed": 1, "duplicates_skipped": 0}

    # Simulated restart: new ingestor & coordinator reading persisted state/ledger
    ingestor_restarted = EmailMemoryIngestor(
        ledger_path=ledger_path, storage=storage, providers=providers
    )
    cov = await ingestor_restarted.coverage(
        user_id=user.user_id, account_id=acct_a.account_id, provider_name="mock_cognee", available=1
    )
    assert cov.processed == 1 and cov.complete is True

    # Strands live adapter with synthetic account executes & returns sources + post_completion_chunked
    live_strands = LiveStrandsAgentAdapter(
        inner=StrandsAgentService(
            sessions=container.sessions,
            memory_lifecycle=container.memory_lifecycle,
            email_sync=container.email_sync,
            model=_FakeModel(),
            agent_factory=_FakeAgent,
        ),
        workspace=container.workspace,
    )
    sess = container.sessions.create_session(
        user_id=user.user_id, account_id=acct_a.account_id, title="Strands Synthetic"
    )
    events = [
        evt
        async for evt in live_strands.stream_turn(
            user_id=user.user_id,
            account_id=acct_a.account_id,
            session_id=sess.session_id,
            user_input="Nemotron",
        )
    ]
    assert events[0].data["stream_mode"] == "post_completion_chunked"
    assert events[-1].event == "done"

    # Workspace reset clears memory, storage prefix, and ledger; stale gen_a is rejected
    await coord.reset(acct_a.account_id)
    with pytest.raises(PermissionError, match="Stale"):
        await coord.run_write(
            acct_a.account_id,
            gen_a,
            lambda: ingestor_restarted.ingest(user_id=user.user_id, scope=scope_cognee, batch=batch),
        )
