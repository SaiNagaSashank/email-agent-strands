"""Regression tests for removing the last Gmail account (retain & clear)."""

from __future__ import annotations

from datetime import timedelta

import pytest
from fastapi.testclient import TestClient

from app.api.deps import AppContainer
from app.db.orm import OAuthTokenORM, WorkspaceLeaseORM
from app.email.gmail import GMAIL_READONLY_SCOPE
from app.models.account import utc_now


@pytest.mark.asyncio
async def test_remove_only_gmail_account_retain_and_clear_and_reconnect(
    client: TestClient,
) -> None:
    container: AppContainer = client.app.state.container  # type: ignore[attr-defined]
    u = client.post("/api/v1/users", json={"display_name": "Solo", "email": "solo@example.com"}).json()
    headers = {"Authorization": f"Bearer {u['access_token']}"}

    # 1. Connect single Gmail account + save OAuth token + activate workspace lease
    acct = container.accounts.connect_account(
        user_id=u["user_id"],
        display_label="Gmail (solo@example.com)",
        provider="gmail",
        external_account_id="solo@example.com",
        email="solo@example.com",
    )
    container.workspace.mark_active_account(user_id=u["user_id"], account_id=acct.account_id)
    container.workspace.set_bedrock_gmail_authorized(user_id=u["user_id"], authorized=True)
    container.gmail_connector.save_account_tokens(
        user_id=u["user_id"],
        account_id=acct.account_id,
        external_account_id="solo@example.com",
        access_token="tok-a",
        refresh_token="rtok-a",
        scope=GMAIL_READONLY_SCOPE,
        expires_at=utc_now() + timedelta(hours=1),
    )

    # 2. Remove with RETAIN -> archives account, clears lease & token, stops scheduler
    r = client.request(
        "DELETE",
        f"/api/v1/accounts/{acct.account_id}",
        headers=headers,
        json={"retention_action": "retain", "confirm_clear": False},
    )
    assert r.status_code == 200
    assert r.json()["outcome"] == "archived_data_retained"
    assert not container.sync_scheduler.is_running(user_id=u["user_id"], account_id=acct.account_id)

    with container.db.session() as db:
        lease = db.get(WorkspaceLeaseORM, u["user_id"])
        assert lease is not None
        assert lease.active_account_id is None
        assert lease.bedrock_gmail_authorized is False
        tok = db.query(OAuthTokenORM).filter_by(account_id=acct.account_id).first()
        assert tok is None

    # Restart with zero active Gmail accounts -> resume-demo returns 404 (no mock selected)
    res_demo = client.post("/api/v1/auth/resume-demo")
    assert res_demo.status_code == 404

    # 3. Connect a fresh Gmail account after removal, then CLEAR it permanently
    acct2 = container.accounts.connect_account(
        user_id=u["user_id"],
        display_label="Gmail (new@example.com)",
        provider="gmail",
        external_account_id="new@example.com",
        email="new@example.com",
    )
    container.workspace.mark_active_account(user_id=u["user_id"], account_id=acct2.account_id)
    r2 = client.request(
        "DELETE",
        f"/api/v1/accounts/{acct2.account_id}",
        headers=headers,
        json={"retention_action": "clear", "confirm_clear": True},
    )
    assert r2.status_code == 200
    assert r2.json()["outcome"] == "cleared_and_deleted"

    with container.db.session() as db:
        lease = db.get(WorkspaceLeaseORM, u["user_id"])
        assert lease is not None
        assert lease.active_account_id is None
