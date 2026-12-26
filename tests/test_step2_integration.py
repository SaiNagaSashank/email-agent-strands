"""Step 2 integration tests: Alembic, WorkspaceCoordinator, Bedrock consent, and full E2E flow."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from fastapi.testclient import TestClient

from app.agents.base import ProviderMode
from app.agents.strands_stub import StrandsAgentBoundaryService
from app.agents.tools import AccountScopedEmailTools
from app.api.deps import AppContainer
from app.api.main import create_app
from app.config import AppEnvironment, Settings
from app.errors import ProviderUnavailableError, ScopeIsolationError


def test_alembic_upgrade_head_on_fresh_sqlite_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    db_path = tmp_path / "alembic_test.sqlite3"
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{db_path.as_posix()}")

    from app.config import get_settings

    get_settings.cache_clear()
    try:
        cfg = Config("alembic.ini")
        command.upgrade(cfg, "head")
    finally:
        get_settings.cache_clear()

    conn = sqlite3.connect(db_path)
    tables = {
        r[0]
        for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()
    }
    conn.close()
    assert "workspace_leases" in tables
    assert "pending_account_switches" in tables
    assert "email_sync_checkpoints" in tables
    assert "alembic_version" in tables


async def test_workspace_coordinator_fences_stale_leases(container: AppContainer) -> None:
    user = container.accounts.create_user(display_name="Lease User")
    acct_a = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Gmail A",
        provider="gmail",
        external_account_id="a@example.com",
        email="a@example.com",
    )
    lease_a = container.workspace.get_lease(user_id=user.user_id)
    assert lease_a is not None
    assert lease_a.account_id == acct_a.account_id

    async def _noop_write() -> str:
        return "ok"

    assert await container.workspace.run_fenced_write(lease_a, _noop_write) == "ok"

    # Replace A with B -> lease_a generation becomes stale and must be rejected
    await container.accounts.replace_active_gmail_account(
        user_id=user.user_id,
        previous_account_id=acct_a.account_id,
        new_email_address="b@example.com",
    )
    with pytest.raises(ScopeIsolationError, match="stale"):
        await container.workspace.run_fenced_write(lease_a, _noop_write)


async def test_bedrock_privacy_consent_endpoint_and_no_silent_fallback(
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    u = client.post("/api/v1/users", json={"display_name": "Consent User"}).json()
    token = u["access_token"]
    headers = {"Authorization": f"Bearer {token}"}

    # Default consent is False
    c_get = client.get("/api/v1/auth/bedrock-consent", headers=headers)
    assert c_get.status_code == 200
    assert c_get.json()["bedrock_gmail_authorized"] is False

    # Explicit consent is bound to a selected Gmail workspace.
    account = client.post("/api/v1/accounts", headers=headers, json={
        "display_label": "Consent Gmail", "provider": "gmail",
    }).json()
    assert client.post("/api/v1/auth/bedrock-consent", headers=headers,
                       json={"account_id": "another-account", "authorized": True}).status_code == 409
    c_set = client.post(
        "/api/v1/auth/bedrock-consent",
        headers=headers,
        json={"account_id": account["account_id"], "authorized": True},
    )
    assert c_set.status_code == 200
    assert c_set.json()["bedrock_gmail_authorized"] is True

    # Live agent mode must NOT silently fall back to mock when live Strands fails
    from app.integrations.live.agent import StrandsAgentService

    def _failing_agent(**_: object) -> object:
        raise RuntimeError("Simulated Bedrock transport failure")

    monkeypatch.setattr(
        StrandsAgentService,
        "from_bedrock",
        classmethod(lambda cls, **kw: cls(model=object(), agent_factory=_failing_agent, **kw)),
    )

    settings = Settings(
        _env_file=None,
        app_env=AppEnvironment.TEST,
        database_url="sqlite:///:memory:",
        agent_provider_mode="live",
        bedrock_load_balancing_enabled=True,
        aws_bearer_token_bedrock="synthetic-test-token",
        bedrock_embedding_api_key="synthetic-test-key",
        bedrock_extraction_api_key="synthetic-test-key",
        bedrock_secondary_embedding_api_key="synthetic-test-key",
        log_level="WARNING",
    )
    app = create_app(settings)
    with TestClient(app) as live_client:
        lu = live_client.post("/api/v1/users", json={"display_name": "Live User"}).json()
        ltok = lu["access_token"]
        acct = live_client.post(
            "/api/v1/accounts",
            headers={"Authorization": f"Bearer {ltok}"},
            json={"display_label": "Synth", "provider": "mock_gmail"},
        ).json()
        lh = {"Authorization": f"Bearer {ltok}", "X-Account-Id": acct["account_id"]}
        sess = live_client.post("/api/v1/sessions", headers=lh, json={"title": "Live"}).json()
        turn = live_client.post(
            f"/api/v1/sessions/{sess['session_id']}/turns",
            headers=lh,
            json={"user_input": "Hello"},
        )
        assert turn.status_code == 503


async def test_complete_synthetic_e2e_flow_and_provider_switching(
    container: AppContainer,
) -> None:
    user = container.accounts.create_user(display_name="E2E User")
    acct = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Synth E2E",
        provider="mock_gmail",
        memory_provider="mock_cognee",
    )

    # 1. Email synchronization
    chk = await container.email_sync.sync_account(user_id=user.user_id, account_id=acct.account_id)
    assert chk.emails_synced == 3

    # 2. Object storage artifact persistence under account prefix
    tools = AccountScopedEmailTools(
        container.email_sync, user_id=user.user_id, account_id=acct.account_id
    )
    hits = tools.search_emails("Nemotron")
    msg = tools.get_message(str(hits[0]["email_id"]))
    att_id = str(msg["attachments"][0]["attachment_id"])
    att_data = await tools.get_attachment(att_id)
    artifact = await container.storage.put_object(
        user_id=user.user_id,
        account_id=acct.account_id,
        relative_path=f"attachments/{att_data['filename']}",
        data=str(att_data["preview_text"]).encode("utf-8"),
    )
    assert artifact.object_key.startswith(f"users/{user.user_id}/accounts/{acct.account_id}/")

    # 3. Session + AgentService turn -> Memory ingestion + Source references
    sess = container.sessions.create_session(
        user_id=user.user_id, account_id=acct.account_id, title="E2E Session"
    )
    t1 = await container.orchestrator.handle_turn(
        user_id=user.user_id,
        account_id=acct.account_id,
        session_id=sess.session_id,
        user_input="Nemotron",
    )
    assert len(t1.sources) >= 1

    # 4. Retrieval + SSE streaming
    events = []
    async for evt in container.orchestrator.stream_turn(
        user_id=user.user_id,
        account_id=acct.account_id,
        session_id=sess.session_id,
        user_input="Nemotron",
    ):
        events.append(evt.event)
    assert events[0] == "status"
    assert "sources" in events
    assert "delta" in events
    assert events[-1] == "done"

    # 5. Switch memory provider mock_cognee -> mock_mem0 without deleting Cognee memories
    container.memory_lifecycle.switch_account_provider(
        user_id=user.user_id,
        account_id=acct.account_id,
        target_provider="mock_mem0",
        session_id=sess.session_id,
    )
    cognee_mems = await container.memory_lifecycle.list_memories(
        user_id=user.user_id, account_id=acct.account_id, provider_name="mock_cognee"
    )
    mem0_mems = await container.memory_lifecycle.list_memories(
        user_id=user.user_id, account_id=acct.account_id, provider_name="mock_mem0"
    )
    assert len(cognee_mems) >= 1
    assert len(mem0_mems) == 0
