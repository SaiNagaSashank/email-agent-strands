"""End-to-end tests for AgentService, scoped email tools, streaming SSE, and provider states."""

from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from app.agents.base import ProviderMode
from app.agents.strands_stub import StrandsAgentBoundaryService
from app.agents.tools import AccountScopedEmailTools
from app.api.deps import AppContainer
from app.api.main import create_app
from app.config import AppEnvironment, Settings
from app.errors import NotFoundError, ProviderUnavailableError, ScopeIsolationError


def test_providers_status_reports_mock_live_and_unavailable_states(client: TestClient) -> None:
    resp = client.get("/api/v1/providers/status")
    assert resp.status_code == 200
    body = resp.json()

    assert body["agent"]["provider_name"] == "mock_agent"
    assert body["agent"]["mode"] == "mock"
    assert body["agent"]["ready"] is True

    assert body["memory"]["mock_cognee"]["mode"] == "mock"
    assert body["memory"]["mock_cognee"]["ready"] is True
    assert body["memory"]["cognee"]["mode"] == "unavailable"
    assert body["memory"]["cognee"]["ready"] is False
    assert body["memory"]["mem0"]["mode"] == "unavailable"
    assert body["memory"]["mem0"]["ready"] is False

    assert body["object_storage"]["mode"] == "mock"
    assert body["object_storage"]["ready"] is True


def test_streaming_turn_and_source_references_end_to_end(client: TestClient) -> None:
    u = client.post("/api/v1/users", json={"display_name": "Stream User"}).json()
    token = u["access_token"]

    acct_a = client.post(
        "/api/v1/accounts",
        headers={"Authorization": f"Bearer {token}"},
        json={"display_label": "Synth A", "provider": "mock_gmail", "memory_provider": "mock_cognee"},
    ).json()
    acct_b = client.post(
        "/api/v1/accounts",
        headers={"Authorization": f"Bearer {token}"},
        json={"display_label": "Synth B", "provider": "mock_gmail", "memory_provider": "mock_cognee"},
    ).json()

    h_a = {"Authorization": f"Bearer {token}", "X-Account-Id": acct_a["account_id"]}
    h_b = {"Authorization": f"Bearer {token}", "X-Account-Id": acct_b["account_id"]}

    assert client.post("/api/v1/email/sync", headers=h_a).status_code == 200
    assert client.post("/api/v1/email/sync", headers=h_b).status_code == 200

    # The mock-account fixture creates two independent namespaces for this
    # routing test. Rebind its coordinator lease to A before A-scoped writes.
    client.app.state.container.workspace.mark_active_account(
        user_id=u["user_id"], account_id=acct_a["account_id"]
    )

    sess_a = client.post("/api/v1/sessions", headers=h_a, json={"title": "SSE Chat"}).json()

    # Synchronous turn returns source citations
    sync_turn = client.post(
        f"/api/v1/sessions/{sess_a['session_id']}/turns",
        headers=h_a,
        json={"user_input": "Nemotron"},
    )
    assert sync_turn.status_code == 201
    sync_body = sync_turn.json()
    assert len(sync_body["sources"]) >= 1
    assert sync_body["agent_mode"] == "mock"

    # Streaming SSE turn yields status, sources, delta, and done events
    with client.stream(
        "POST",
        f"/api/v1/sessions/{sess_a['session_id']}/turns/stream",
        headers=h_a,
        json={"user_input": "SeaweedFS"},
    ) as stream_resp:
        assert stream_resp.status_code == 200
        raw = "".join(stream_resp.iter_text())

    events = []
    for frame in raw.strip().split("\n\n"):
        lines = frame.split("\n")
        ev = lines[0].replace("event:", "").strip()
        data = json.loads(lines[1].replace("data:", "").strip())
        events.append((ev, data))

    event_names = [e[0] for e in events]
    assert "status" in event_names
    assert "sources" in event_names
    assert "delta" in event_names
    assert event_names[-1] == "done"
    done_payload = events[-1][1]
    assert len(done_payload["sources"]) >= 1
    assert done_payload["sources"][0]["email_id"]

    # Account B cannot access Account A's session stream
    forbidden_stream = client.post(
        f"/api/v1/sessions/{sess_a['session_id']}/turns/stream",
        headers=h_b,
        json={"user_input": "Nemotron"},
    )
    assert forbidden_stream.status_code == 200
    assert "event: error" in forbidden_stream.text


async def test_scoped_email_tools_block_cross_account_access(container: AppContainer) -> None:
    user = container.accounts.create_user(display_name="Tools User")
    acct_a = container.accounts.connect_account(user_id=user.user_id, display_label="A")
    acct_b = container.accounts.connect_account(user_id=user.user_id, display_label="B")

    await container.email_sync.sync_account(user_id=user.user_id, account_id=acct_a.account_id)
    await container.email_sync.sync_account(user_id=user.user_id, account_id=acct_b.account_id)

    tools_a = AccountScopedEmailTools(
        container.email_sync, user_id=user.user_id, account_id=acct_a.account_id
    )
    tools_b = AccountScopedEmailTools(
        container.email_sync, user_id=user.user_id, account_id=acct_b.account_id
    )

    hits_a = tools_a.search_emails("Nemotron")
    assert len(hits_a) >= 1
    msg_a = tools_a.get_message(str(hits_a[0]["email_id"]))
    assert msg_a["attachments"]
    att_id_a = str(msg_a["attachments"][0]["attachment_id"])
    att_a = await tools_a.get_attachment(att_id_a)
    assert "Account isolation verified" in str(att_a["preview_text"])

    # Account B's tools cannot fetch Account A's message, thread, or attachment
    with pytest.raises(NotFoundError):
        tools_b.get_message(str(msg_a["email_id"]))
    with pytest.raises(NotFoundError):
        tools_b.get_thread(str(msg_a["thread_id"]))
    with pytest.raises(NotFoundError):
        await tools_b.get_attachment(att_id_a)


async def test_gmail_privacy_gate_and_unverified_memory_provider_blocked(
    container: AppContainer,
) -> None:
    user = container.accounts.create_user(display_name="Privacy User")
    gmail_acct = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Real Gmail",
        provider="gmail",
        external_account_id="real@example.com",
        email="real@example.com",
    )

    # Unverified Cognee/Mem0 cannot be enabled for real Gmail data
    with pytest.raises(ProviderUnavailableError, match="Unverified memory provider"):
        container.memory_lifecycle.switch_account_provider(
            user_id=user.user_id,
            account_id=gmail_acct.account_id,
            target_provider="cognee",
        )

    # Strands/Bedrock boundary blocks sending real Gmail contents without explicit authorization
    boundary = StrandsAgentBoundaryService(
        db=container.db,
        mode=ProviderMode.LIVE,
        allow_live_llm_for_gmail=False,
    )
    with pytest.raises(ScopeIsolationError, match="Bedrock privacy authorization"):
        await boundary.run_turn(
            user_id=user.user_id,
            account_id=gmail_acct.account_id,
            session_id="sess_any",
            user_input="Summarize my Gmail",
        )


def test_unavailable_agent_mode_reports_not_ready() -> None:
    settings = Settings(
        _env_file=None,
        app_env=AppEnvironment.TEST,
        database_url="sqlite:///:memory:",
        agent_provider_mode="unavailable",
        log_level="WARNING",
    )
    app = create_app(settings)
    with TestClient(app) as c:
        res = c.get("/api/v1/providers/status").json()
        assert res["agent"]["mode"] == "unavailable"
        assert res["agent"]["ready"] is False
