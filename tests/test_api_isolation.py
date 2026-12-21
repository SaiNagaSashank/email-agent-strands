"""End-to-end API tests verifying authentication, account, session, and provider isolation."""

from __future__ import annotations

from fastapi.testclient import TestClient


def test_api_account_and_memory_provider_isolation(client: TestClient) -> None:
    user_resp = client.post("/api/v1/users", json={"display_name": "API User"})
    assert user_resp.status_code == 201
    user_id = user_resp.json()["user_id"]
    token = user_resp.json()["access_token"]

    # Unauthenticated or bare X-User-Id header without Bearer token must be rejected
    assert client.get("/api/v1/accounts", headers={"X-User-Id": user_id}).status_code == 401

    acct_a = client.post(
        "/api/v1/accounts",
        headers={"Authorization": f"Bearer {token}"},
        json={"display_label": "Account A", "memory_provider": "mock_cognee"},
    ).json()
    acct_b = client.post(
        "/api/v1/accounts",
        headers={"Authorization": f"Bearer {token}"},
        json={"display_label": "Account B", "memory_provider": "mock_cognee"},
    ).json()

    headers_a = {"Authorization": f"Bearer {token}", "X-Account-Id": acct_a["account_id"]}
    headers_b = {"Authorization": f"Bearer {token}", "X-Account-Id": acct_b["account_id"]}

    # Add session & memory to Account A
    sess_a = client.post("/api/v1/sessions", headers=headers_a, json={"title": "A1"})
    assert sess_a.status_code == 201
    mem_a = client.post(
        "/api/v1/memory/items",
        headers=headers_a,
        json={"content": "Only Account A knows the launch code"},
    )
    assert mem_a.status_code == 201

    # Account B cannot see Account A's session or memories
    assert client.get("/api/v1/sessions", headers=headers_b).json() == []
    assert (
        client.get(f"/api/v1/sessions/{sess_a.json()['session_id']}", headers=headers_b).status_code
        == 404
    )
    assert client.get("/api/v1/memory/items", headers=headers_b).json() == []

    # Switch Account A from mock_cognee to mock_mem0
    sw = client.post(
        "/api/v1/memory/switch",
        headers=headers_a,
        json={"provider_name": "mock_mem0"},
    )
    assert sw.status_code == 200
    assert client.get("/api/v1/memory/items", headers=headers_a).json() == []

    # Switch back — Account A's mock_cognee memory is preserved
    sw_back = client.post(
        "/api/v1/memory/switch",
        headers=headers_a,
        json={"provider_name": "mock_cognee"},
    )
    assert sw_back.status_code == 200
    items = client.get("/api/v1/memory/items", headers=headers_a).json()
    assert len(items) == 1
    assert "launch code" in items[0]["content"]

    # Sync status recorded divergence without auto-migration
    sync_rows = client.get("/api/v1/memory/sync-status", headers=headers_a).json()
    assert any(row["status"] == "out_of_sync" for row in sync_rows)

    # Attempting to call live stub provider returns 503 explicitly
    live_try = client.post(
        "/api/v1/memory/items?provider_name=cognee",
        headers=headers_a,
        json={"content": "should fail"},
    )
    assert live_try.status_code == 503
