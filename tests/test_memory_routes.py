"""Regression tests for memory item update/delete API routes and capability handling."""

from __future__ import annotations

from fastapi.testclient import TestClient


def test_memory_item_update_and_delete_routes(client: TestClient) -> None:
    u = client.post("/api/v1/users", json={"display_name": "Mem User"}).json()
    tok = u["access_token"]
    acct = client.post(
        "/api/v1/accounts",
        headers={"Authorization": f"Bearer {tok}"},
        json={"display_label": "Mem Acct", "provider": "mock_gmail", "memory_provider": "mock_mem0"},
    ).json()
    h = {"Authorization": f"Bearer {tok}", "X-Account-Id": acct["account_id"]}

    created = client.post("/api/v1/memory/items", headers=h, json={"content": "Original note"}).json()
    mem_id = created["memory_id"]

    updated = client.patch(f"/api/v1/memory/items/{mem_id}", headers=h, json={"content": "Updated note"})
    assert updated.status_code == 200
    assert updated.json()["content"] == "Updated note"

    deleted = client.delete(f"/api/v1/memory/items/{mem_id}", headers=h)
    assert deleted.status_code == 200
    assert deleted.json()["deleted"] is True
