"""Tests for Phase 5 workspace archive, snapshot restore, privacy, and failure safety."""

from __future__ import annotations

import json

import pytest
from fastapi.testclient import TestClient

from app.api.main import create_app
from app.config import Settings
from app.models.account import AccountStatus
from app.models.memory import MemoryCreateRequest, MemoryScope


def _make_client(tmp_path) -> tuple[TestClient, object]:
    db_path = tmp_path / "archive_test.sqlite3"
    ledger_path = tmp_path / "ledger_test.sqlite3"
    settings = Settings(
        database_url=f"sqlite:///{db_path.as_posix()}",
        ingestion_ledger_path=str(ledger_path),
        agent_provider_mode="mock",
        memory_provider_mode="mock",
        object_storage_mode="mock",
        default_memory_provider="mock_cognee",
        allow_live_llm_for_gmail=False,
    )
    app = create_app(settings)
    client = TestClient(app)
    client.__enter__()
    return client, app.state.container


def _auth_headers(token: str, account_id: str | None = None) -> dict[str, str]:
    headers = {"Authorization": f"Bearer {token}"}
    if account_id is not None:
        headers["X-Account-Id"] = account_id
    return headers


@pytest.mark.asyncio
async def test_archive_switch_restore_and_privacy_isolation(tmp_path) -> None:
    client, container = _make_client(tmp_path)

    # 1. Create User A and Account A (Gmail)
    user = client.post("/api/v1/users", json={"display_name": "Alice", "email": "alice@example.com"}).json()
    token = user["access_token"]
    user_id = user["user_id"]

    acct_a = container.accounts.connect_account(
        user_id=user_id,
        display_label="Gmail (alice@gmail.com)",
        provider="gmail",
        external_account_id="alice@gmail.com",
        email="alice@gmail.com",
        memory_provider="mock_cognee",
    )
    container.gmail_connector.save_account_tokens(
        user_id=user_id,
        account_id=acct_a.account_id,
        external_account_id="alice@gmail.com",
        access_token="secret-oauth-access-a",
        refresh_token="secret-oauth-refresh-a",
        scope="https://www.googleapis.com/auth/gmail.readonly",
        expires_at=None,
    )
    # Authorize Bedrock AI for A, sync synthetic emails, create conversation & memory & artifact
    container.workspace.set_bedrock_gmail_authorized(user_id=user_id, authorized=True)
    await container.storage.put_object(
        user_id=user_id,
        account_id=acct_a.account_id,
        relative_path="attachments/spec.txt",
        data=b"Archive spec payload",
        content_type="text/plain",
    )
    sess = client.post(
        "/api/v1/sessions",
        headers=_auth_headers(token, acct_a.account_id),
        json={"title": "Project Cedar Chat"},
    ).json()
    client.post(
        f"/api/v1/sessions/{sess['session_id']}/messages",
        headers=_auth_headers(token, acct_a.account_id),
        json={"role": "user", "content": "Summarize Project Cedar"},
    )
    scope_a = MemoryScope.create(user_id=user_id, account_id=acct_a.account_id, provider_name="mock_cognee")
    await container.memory_lifecycle.add_memory(
        user_id=user_id,
        account_id=acct_a.account_id,
        request=MemoryCreateRequest(
            content="Project Cedar deadline is Friday.",
            metadata={"source_id": "src-cedar-1"},
        ),
        provider_name="mock_cognee",
    )
    # Also add a memory to mock_mem0 to verify multi-provider preservation
    await container.memory_lifecycle.add_memory(
        user_id=user_id,
        account_id=acct_a.account_id,
        request=MemoryCreateRequest(
            content="Mem0 note for Cedar.",
            metadata={"source_id": "src-mem0-1"},
        ),
        provider_name="mock_mem0",
    )
    # Delete one memory before archiving to verify tombstone prevents resurrection
    to_delete = await container.memory_lifecycle.add_memory(
        user_id=user_id,
        account_id=acct_a.account_id,
        request=MemoryCreateRequest(
            content="Secret deleted memory.",
            metadata={"source_id": "src-deleted-1"},
        ),
        provider_name="mock_cognee",
    )
    del_res = client.delete(
        f"/api/v1/memory/items/{to_delete.memory_id}",
        headers=_auth_headers(token, acct_a.account_id),
    )
    assert del_res.status_code == 200 and del_res.json()["deleted"] is True

    lease_before_archive = container.workspace.get_lease(user_id=user_id)
    assert lease_before_archive is not None

    # 2. Archive Account A
    arch_res = client.post(
        f"/api/v1/accounts/{acct_a.account_id}/archive",
        headers=_auth_headers(token),
    )
    assert arch_res.status_code == 200, arch_res.text
    snap = arch_res.json()
    assert snap["status"] == "archived"
    assert snap["size_bytes"] > 0

    # Verify OAuth tokens & AI consent are NOT in snapshot bundle
    raw_bundle = await container.storage.get_snapshot_object(snapshot_key=snap["object_key"])
    assert b"secret-oauth-access-a" not in raw_bundle
    assert b"secret-oauth-refresh-a" not in raw_bundle
    assert b"bedrock_gmail_authorized" not in raw_bundle

    # Archived account cannot be accessed by active agent
    blocked = client.get("/api/v1/sessions", headers=_auth_headers(token, acct_a.account_id))
    assert blocked.status_code == 403

    # Stale lease from before archive must be rejected
    with pytest.raises(Exception):
        await container.workspace.run_fenced_write(lease_before_archive, lambda: _noop())

    # 3. Activate Account B while A is archived
    acct_b = container.accounts.connect_account(
        user_id=user_id,
        display_label="Gmail (bob@gmail.com)",
        provider="gmail",
        external_account_id="bob@gmail.com",
        email="bob@gmail.com",
        memory_provider="mock_cognee",
    )
    # Cannot restore A while B is active
    conflict_restore = client.post(
        f"/api/v1/accounts/snapshots/{snap['snapshot_id']}/restore",
        headers=_auth_headers(token),
    )
    assert conflict_restore.status_code == 409

    # Clear B so we can restore A
    await container.accounts.remove_account(
        user_id=user_id,
        account_id=acct_b.account_id,
        retention_action="clear",
        confirm_clear=True,
    )

    # 4. Restore Account A
    rest_res = client.post(
        f"/api/v1/accounts/snapshots/{snap['snapshot_id']}/restore",
        headers=_auth_headers(token),
    )
    assert rest_res.status_code == 200, rest_res.text
    rest_body = rest_res.json()
    assert rest_body["account"]["status"] == "active"
    # Privacy: Bedrock Gmail AI consent must remain FALSE after restore
    assert rest_body["bedrock_gmail_authorized"] is False
    assert container.workspace.is_bedrock_gmail_authorized(user_id=user_id) is False

    # Verify conversations, SeaweedFS attachment, and both providers' memories recovered
    sessions_after = client.get("/api/v1/sessions", headers=_auth_headers(token, acct_a.account_id)).json()
    assert len(sessions_after) == 1 and sessions_after[0]["title"] == "Project Cedar Chat"
    msgs_after = client.get(
        f"/api/v1/sessions/{sess['session_id']}/messages",
        headers=_auth_headers(token, acct_a.account_id),
    ).json()
    assert any("Summarize Project Cedar" in m["content"] for m in msgs_after)

    restored_obj = await container.storage.get_object(
        user_id=user_id,
        account_id=acct_a.account_id,
        object_key=f"users/{user_id}/accounts/{acct_a.account_id}/attachments/spec.txt",
    )
    assert restored_obj == b"Archive spec payload"

    cognee_items = client.get(
        "/api/v1/memory/items",
        headers=_auth_headers(token, acct_a.account_id),
    ).json()
    sources = {item["metadata"].get("source_id") for item in cognee_items}
    assert "src-cedar-1" in sources
    assert "src-deleted-1" not in sources

    # Switch provider to mock_mem0 and verify Mem0 memories survived too
    sw = client.post(
        "/api/v1/memory/switch",
        headers=_auth_headers(token, acct_a.account_id),
        json={"provider_name": "mock_mem0"},
    )
    assert sw.status_code == 200
    mem0_items = client.get(
        "/api/v1/memory/items?provider_name=mock_mem0",
        headers=_auth_headers(token, acct_a.account_id),
    ).json()
    assert any(item["metadata"].get("source_id") == "src-mem0-1" for item in mem0_items)

    # New generation must be higher than before archive
    lease_after_restore = container.workspace.get_lease(user_id=user_id)
    assert lease_after_restore is not None
    assert lease_after_restore.generation > lease_before_archive.generation


async def _noop() -> None:
    return None


@pytest.mark.asyncio
async def test_archive_failure_preserves_workspace_and_corrupt_restore_fails_closed(tmp_path) -> None:
    client, container = _make_client(tmp_path)
    user = client.post("/api/v1/users", json={"display_name": "Carol", "email": "carol@example.com"}).json()
    token = user["access_token"]
    user_id = user["user_id"]

    acct = container.accounts.connect_account(
        user_id=user_id,
        display_label="Carol Mock",
        provider="mock_gmail",
        external_account_id="carol@example.com",
        email="carol@example.com",
        memory_provider="mock_cognee",
    )
    await container.memory_lifecycle.add_memory(
        user_id=user_id,
        account_id=acct.account_id,
        request=MemoryCreateRequest(content="Keep this safe", metadata={"source_id": "src-safe"}),
        provider_name="mock_cognee",
    )

    # Inject storage failure during archive upload
    orig_put = container.storage.put_snapshot_object

    async def failing_put(**kwargs):
        raise RuntimeError("Simulated SeaweedFS outage")

    container.storage.put_snapshot_object = failing_put  # type: ignore[method-assign]
    fail_arch = client.post(f"/api/v1/accounts/{acct.account_id}/archive", headers=_auth_headers(token))
    assert fail_arch.status_code == 409
    container.storage.put_snapshot_object = orig_put  # type: ignore[method-assign]

    # Previous workspace must still be ACTIVE and intact
    acct_after = container.accounts.get_account(user_id=user_id, account_id=acct.account_id)
    assert acct_after.status == AccountStatus.ACTIVE
    items = client.get("/api/v1/memory/items", headers=_auth_headers(token, acct.account_id)).json()
    assert len(items) == 1

    # Now succeed archive, then corrupt the stored zip bytes and verify restore fails closed
    ok_arch = client.post(f"/api/v1/accounts/{acct.account_id}/archive", headers=_auth_headers(token))
    assert ok_arch.status_code == 200
    snap = ok_arch.json()

    await container.storage.put_snapshot_object(
        snapshot_key=snap["object_key"],
        data=b"corrupted-zip-bytes",
        content_type="application/zip",
    )
    bad_restore = client.post(
        f"/api/v1/accounts/snapshots/{snap['snapshot_id']}/restore",
        headers=_auth_headers(token),
    )
    assert bad_restore.status_code == 409
    assert container.workspace.get_lease(user_id=user_id) is None
    assert container.accounts.get_account(user_id=user_id, account_id=acct.account_id).status == AccountStatus.ARCHIVED

    # Unauthorized user cannot access or delete snapshot
    other = client.post("/api/v1/users", json={"display_name": "Mallory", "email": "mallory@example.com"}).json()
    other_token = other["access_token"]
    assert (
        client.post(
            f"/api/v1/accounts/snapshots/{snap['snapshot_id']}/restore",
            headers=_auth_headers(other_token),
        ).status_code
        == 403
    )
    assert (
        client.request(
            "DELETE",
            f"/api/v1/accounts/snapshots/{snap['snapshot_id']}",
            headers=_auth_headers(other_token),
            json={"confirm_delete": True},
        ).status_code
        == 403
    )

    # Permanent delete requires confirm_delete=true
    no_confirm = client.request(
        "DELETE",
        f"/api/v1/accounts/snapshots/{snap['snapshot_id']}",
        headers=_auth_headers(token),
        json={"confirm_delete": False},
    )
    assert no_confirm.status_code == 409
    ok_del = client.request(
        "DELETE",
        f"/api/v1/accounts/snapshots/{snap['snapshot_id']}",
        headers=_auth_headers(token),
        json={"confirm_delete": True},
    )
    assert ok_del.status_code == 200 and ok_del.json()["deleted"] is True


@pytest.mark.asyncio
async def test_older_snapshot_restore_cannot_resurrect_deleted_memory(tmp_path) -> None:
    client, container = _make_client(tmp_path)
    user = client.post("/api/v1/users", json={"display_name": "Dave", "email": "dave@example.com"}).json()
    token = user["access_token"]
    user_id = user["user_id"]

    acct = container.accounts.connect_account(
        user_id=user_id,
        display_label="Dave Mock",
        provider="mock_gmail",
        external_account_id="dave@example.com",
        email="dave@example.com",
        memory_provider="mock_cognee",
    )
    mem_keep = await container.memory_lifecycle.add_memory(
        user_id=user_id,
        account_id=acct.account_id,
        request=MemoryCreateRequest(content="Keep memory", metadata={"source_id": "src-keep"}),
        provider_name="mock_cognee",
    )
    mem_del = await container.memory_lifecycle.add_memory(
        user_id=user_id,
        account_id=acct.account_id,
        request=MemoryCreateRequest(content="Will delete later", metadata={"source_id": "src-later-del"}),
        provider_name="mock_cognee",
    )
    # Take an older snapshot BEFORE mem_del is deleted
    older_snap = client.post(
        f"/api/v1/accounts/{acct.account_id}/archive",
        headers=_auth_headers(token),
    ).json()
    # Restore it, then delete mem_del via API (recording authoritative tombstone)
    client.post(
        f"/api/v1/accounts/snapshots/{older_snap['snapshot_id']}/restore",
        headers=_auth_headers(token),
    )
    items_before_del = client.get("/api/v1/memory/items", headers=_auth_headers(token, acct.account_id)).json()
    del_target = next(i for i in items_before_del if i["metadata"].get("source_id") == "src-later-del")
    client.delete(f"/api/v1/memory/items/{del_target['memory_id']}", headers=_auth_headers(token, acct.account_id))

    # Clear active workspace and restore the OLDER snapshot again
    await container.accounts.remove_account(
        user_id=user_id,
        account_id=acct.account_id,
        retention_action="clear",
        confirm_clear=True,
    )
    # Re-mark older_snap archived for test restoration
    res = client.post(
        f"/api/v1/accounts/snapshots/{older_snap['snapshot_id']}/restore",
        headers=_auth_headers(token),
    )
    assert res.status_code == 200
    items_after = client.get("/api/v1/memory/items", headers=_auth_headers(token, acct.account_id)).json()
    sources = {i["metadata"].get("source_id") for i in items_after}
    assert "src-keep" in sources
    assert "src-later-del" not in sources
    assert mem_keep.memory_id != mem_del.memory_id
