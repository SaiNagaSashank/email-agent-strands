"""Regression tests for Codex review fixes: ingestion wiring, fencing, recovery, and backfill."""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from app.api.deps import AppContainer
from app.errors import ConflictError, ScopeIsolationError
from app.integrations.live.providers import CogneeMemoryProvider
from app.models.memory import MemoryCreateRequest, MemoryScope


def test_sync_wires_ingestor_and_provider_switch_backfill_is_idempotent(
    client: TestClient,
) -> None:
    u = client.post("/api/v1/users", json={"display_name": "Backfill User"}).json()
    token = u["access_token"]
    acct = client.post(
        "/api/v1/accounts",
        headers={"Authorization": f"Bearer {token}"},
        json={"display_label": "Synth", "provider": "mock_gmail", "memory_provider": "mock_cognee"},
    ).json()
    headers = {"Authorization": f"Bearer {token}", "X-Account-Id": acct["account_id"]}

    # 1. Sync Inbox -> automatically ingests into mock_cognee via EmailMemoryIngestor
    sync_res = client.post("/api/v1/email/sync", headers=headers)
    assert sync_res.status_code == 200

    cov_1 = client.get("/api/v1/memory/coverage", headers=headers).json()
    by_name_1 = {c["provider_name"]: c for c in cov_1}
    assert by_name_1["mock_cognee"]["processed"] == 3
    assert by_name_1["mock_cognee"]["available"] == 3
    assert by_name_1["mock_cognee"]["pending"] == 0
    assert by_name_1["mock_mem0"]["processed"] == 0
    assert by_name_1["mock_mem0"]["pending"] == 3

    # 2. Switch to mock_mem0 -> preserves mock_cognee, shows mock_mem0 pending=3
    sw = client.post(
        "/api/v1/memory/switch",
        headers=headers,
        json={"provider_name": "mock_mem0"},
    )
    assert sw.status_code == 200
    assert len(client.get("/api/v1/memory/items?provider_name=mock_cognee", headers=headers).json()) == 3
    assert len(client.get("/api/v1/memory/items?provider_name=mock_mem0", headers=headers).json()) == 0

    # 3. Backfill mock_mem0 -> processes 3; second backfill skips 3 duplicates
    bf1 = client.post("/api/v1/memory/backfill", headers=headers)
    assert bf1.status_code == 200
    assert bf1.json() == {"processed": 3, "duplicates_skipped": 0}

    bf2 = client.post("/api/v1/memory/backfill", headers=headers)
    assert bf2.status_code == 200
    assert bf2.json() == {"processed": 0, "duplicates_skipped": 3}

    cov_2 = client.get("/api/v1/memory/coverage", headers=headers).json()
    by_name_2 = {c["provider_name"]: c for c in cov_2}
    assert by_name_2["mock_cognee"]["processed"] == 3
    assert by_name_2["mock_mem0"]["processed"] == 3
    assert by_name_2["mock_mem0"]["complete"] is True


async def test_unauthorized_gmail_backfill_rejected_with_403(
    container: AppContainer,
) -> None:
    user = container.accounts.create_user(display_name="Gmail Backfill User")
    gmail_acct = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Real Gmail",
        provider="gmail",
        external_account_id="real@example.com",
        email="real@example.com",
    )
    cognee_live = CogneeMemoryProvider(sdk=object())
    container.memory_registry.replace(cognee_live)
    container.ingestor._providers["cognee"] = cognee_live

    # Explicit backfill against live cognee on unauthorized Gmail must fail closed
    with pytest.raises(ScopeIsolationError, match="External AI processing"):
        await container.email_sync.backfill_provider(
            user_id=user.user_id,
            account_id=gmail_acct.account_id,
            provider_name="cognee",
        )


async def test_stale_memory_write_and_reset_failure_recovery(
    container: AppContainer,
) -> None:
    user = container.accounts.create_user(display_name="Recovery User")
    acct_a = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Gmail A",
        provider="gmail",
        external_account_id="a@example.com",
        email="a@example.com",
    )
    lease_a = container.workspace.get_lease(user_id=user.user_id)
    assert lease_a is not None

    # Add memory via lifecycle (fenced)
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id,
        account_id=acct_a.account_id,
        provider_name="mock_cognee",
        request=MemoryCreateRequest(content="A memory"),
    )

    # Simulate reset failure -> pending_reset_account_id remains set & blocks new activation
    async def failing_clear(**_: object) -> dict[str, int]:
        raise RuntimeError("Transient clear failure")

    orig = container.accounts._memory_lifecycle.clear_account_memories
    container.accounts._memory_lifecycle.clear_account_memories = failing_clear  # type: ignore[method-assign]
    try:
        with pytest.raises(ConflictError, match="cleanup failed"):
            await container.accounts.replace_active_gmail_account(
                user_id=user.user_id,
                previous_account_id=acct_a.account_id,
                new_email_address="b@example.com",
            )
        assert container.workspace.has_pending_reset(user_id=user.user_id) == acct_a.account_id
        with pytest.raises(ConflictError, match="incomplete"):
            container.workspace.mark_active_account(user_id=user.user_id, account_id="acct_new")
        with pytest.raises(ScopeIsolationError, match="stale"):
            await container.workspace.run_fenced_write(lease_a, lambda: pytest.fail("must not run"))  # type: ignore[arg-type]
    finally:
        container.accounts._memory_lifecycle.clear_account_memories = orig  # type: ignore[method-assign]

    # Recover incomplete reset -> clears pending marker and allows activating Account B
    recovered = await container.accounts.recover_incomplete_reset(user_id=user.user_id)
    assert recovered == acct_a.account_id
    assert container.workspace.has_pending_reset(user_id=user.user_id) is None
    assert (
        await container.memory_registry.get("mock_cognee").list_memories(
            MemoryScope.create(user_id=user.user_id, account_id=acct_a.account_id, provider_name="mock_cognee")
        )
        == []
    )
