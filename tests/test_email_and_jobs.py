"""End-to-end tests for email sync, cross-account isolation, jobs, and reconnect clear."""

from __future__ import annotations

from fastapi.testclient import TestClient


def test_email_sync_cross_account_isolation_and_jobs(client: TestClient) -> None:
    u1 = client.post("/api/v1/users", json={"display_name": "Alice"}).json()
    u2 = client.post("/api/v1/users", json={"display_name": "Eve"}).json()
    token_1 = u1["access_token"]
    token_2 = u2["access_token"]

    acct_a = client.post(
        "/api/v1/accounts",
        headers={"Authorization": f"Bearer {token_1}"},
        json={"display_label": "Work Gmail", "provider": "mock_gmail"},
    ).json()
    acct_b = client.post(
        "/api/v1/accounts",
        headers={"Authorization": f"Bearer {token_1}"},
        json={"display_label": "Personal Gmail", "provider": "mock_gmail"},
    ).json()

    headers_a = {"Authorization": f"Bearer {token_1}", "X-Account-Id": acct_a["account_id"]}
    headers_b = {"Authorization": f"Bearer {token_1}", "X-Account-Id": acct_b["account_id"]}
    headers_intruder = {"Authorization": f"Bearer {token_2}", "X-Account-Id": acct_a["account_id"]}

    # Sync Account A — creates scoped threads, emails, attachments, checkpoint, and job
    sync_a = client.post("/api/v1/email/sync", headers=headers_a)
    assert sync_a.status_code == 200
    assert sync_a.json()["job"]["status"] == "completed"
    assert sync_a.json()["checkpoint"]["emails_synced"] == 3

    threads_a = client.get("/api/v1/email/threads", headers=headers_a).json()
    assert len(threads_a) == 2
    thread_id_a = threads_a[0]["thread_id"]

    # Account B has empty inbox and no access to Account A's threads or jobs
    assert client.get("/api/v1/email/threads", headers=headers_b).json() == []
    assert client.get(f"/api/v1/email/threads/{thread_id_a}", headers=headers_b).status_code == 404
    assert client.get("/api/v1/jobs", headers=headers_b).json() == []

    # Another user supplying Account A's ID is rejected by ownership verification
    assert client.get("/api/v1/email/threads", headers=headers_intruder).status_code == 404

    # Simulated AI email assistant turn uses Account A's scoped emails
    sess_a = client.post(
        "/api/v1/sessions", headers=headers_a, json={"title": "Email QA"}
    ).json()
    turn = client.post(
        f"/api/v1/sessions/{sess_a['session_id']}/turns",
        headers=headers_a,
        json={"user_input": "Nemotron"},
    )
    assert turn.status_code == 201
    assert "[simulated-email-assistant]" in turn.json()["assistant_message"]["content"]
    assert len(turn.json()["matched_email_subjects"]) >= 1

    # Reconnect with CLEAR without confirm_clear=True is rejected (409)
    client.post(
        f"/api/v1/accounts/{acct_a['account_id']}/disconnect",
        headers={"Authorization": f"Bearer {token_1}"},
    )
    rejected = client.post(
        f"/api/v1/accounts/{acct_a['account_id']}/reconnect",
        headers={"Authorization": f"Bearer {token_1}"},
        json={"retention_action": "clear", "confirm_clear": False},
    )
    assert rejected.status_code == 409

    # Reconnect with confirm_clear=True clears local cached emails/threads/jobs
    confirmed = client.post(
        f"/api/v1/accounts/{acct_a['account_id']}/reconnect",
        headers={"Authorization": f"Bearer {token_1}"},
        json={"retention_action": "clear", "confirm_clear": True},
    )
    assert confirmed.status_code == 200
    assert confirmed.json()["clear_summary"]["emails_deleted"] == 3
    assert confirmed.json()["clear_summary"]["threads_deleted"] == 2
    assert confirmed.json()["clear_summary"]["jobs_deleted"] == 1
    assert client.get("/api/v1/email/threads", headers=headers_a).json() == []
