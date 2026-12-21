"""Tests for the read-only Gmail OAuth2 connector using mocked HTTP transport."""

from __future__ import annotations

import base64
import json
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select

from app.api.deps import AppContainer
from app.auth.security import TokenCipher
from app.db.orm import OAuthTokenORM
from app.email.gmail import GMAIL_READONLY_SCOPE, GmailOAuthConnector
from app.errors import AuthenticationError, ProviderUnavailableError, ScopeIsolationError


def _b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode("utf-8")).decode("ascii").rstrip("=")


def _make_mock_gmail_transport(*, revoke_on_refresh: bool = False) -> httpx.MockTransport:
    state = {"refresh_count": 0, "access_valid": True}

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url == "https://oauth2.googleapis.com/token":
            body = request.content.decode("utf-8")
            if "grant_type=authorization_code" in body:
                return httpx.Response(
                    200,
                    json={
                        "access_token": "ya29.initial-access-token",
                        "refresh_token": "1//refresh-token-secret",
                        "expires_in": 3600,
                        "scope": GMAIL_READONLY_SCOPE,
                        "token_type": "Bearer",
                    },
                )
            if "grant_type=refresh_token" in body:
                state["refresh_count"] += 1
                if revoke_on_refresh:
                    return httpx.Response(400, json={"error": "invalid_grant"})
                return httpx.Response(
                    200,
                    json={
                        "access_token": "ya29.refreshed-access-token",
                        "expires_in": 3600,
                        "token_type": "Bearer",
                    },
                )

        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/profile"):
            return httpx.Response(
                200,
                json={"emailAddress": "alice.gmail@example.com", "historyId": "9001"},
            )

        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/threads?"):
            return httpx.Response(200, json={"threads": [{"id": "gthr_1"}]})

        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/threads/gthr_1"):
            return httpx.Response(
                200,
                json={
                    "id": "gthr_1",
                    "messages": [
                        {
                            "id": "gmsg_1",
                            "threadId": "gthr_1",
                            "snippet": "Hello from Gmail",
                            "internalDate": "1766318400000",
                            "labelIds": ["INBOX", "UNREAD"],
                            "payload": {
                                "headers": [
                                    {"name": "From", "value": "boss@example.com"},
                                    {"name": "To", "value": "alice.gmail@example.com"},
                                    {"name": "Subject", "value": "Quarterly Report"},
                                ],
                                "parts": [
                                    {
                                        "mimeType": "text/plain",
                                        "body": {"data": _b64("Please review the attached Q4 report.")},
                                    },
                                    {
                                        "filename": "q4.txt",
                                        "mimeType": "text/plain",
                                        "body": {"attachmentId": "gatt_1", "size": 19},
                                    },
                                ],
                            },
                        }
                    ],
                },
            )

        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/messages?"):
            if "pageToken=page2" in url:
                return httpx.Response(200, json={"messages": [{"id": "gmsg_2"}]})
            return httpx.Response(
                200, json={"messages": [{"id": "gmsg_1"}], "nextPageToken": "page2"}
            )

        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/messages/gmsg_1/attachments/gatt_1"):
            return httpx.Response(200, json={"size": 19, "data": _b64("Q4 summary contents")})

        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/messages/gmsg_"):
            mid = "gmsg_2" if "gmsg_2" in url else "gmsg_1"
            return httpx.Response(
                200,
                json={
                    "id": mid,
                    "threadId": "gthr_1",
                    "snippet": f"Snippet for {mid}",
                    "internalDate": "1766318400000",
                    "labelIds": ["INBOX"],
                    "payload": {
                        "headers": [
                            {"name": "From", "value": "sender@example.com"},
                            {"name": "To", "value": "alice.gmail@example.com"},
                            {"name": "Subject", "value": f"Subject {mid}"},
                        ],
                        "mimeType": "text/plain",
                        "body": {"data": _b64(f"Body for {mid}")},
                    },
                },
            )

        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/history"):
            return httpx.Response(
                200,
                json={
                    "historyId": "9005",
                    "history": [{"messagesAdded": [{"message": {"id": "gmsg_1", "threadId": "gthr_1"}}]}],
                },
            )

        return httpx.Response(404, json={"error": "not_found"})

    return httpx.MockTransport(handler)


def test_gmail_authorize_without_credentials_returns_503(client: TestClient) -> None:
    u = client.post("/api/v1/users", json={"display_name": "NoCreds"}).json()
    resp = client.post(
        "/api/v1/email/gmail/authorize",
        headers={"Authorization": f"Bearer {u['access_token']}"},
    )
    assert resp.status_code == 503


async def test_gmail_oauth_flow_encryption_refresh_and_sync(container: AppContainer) -> None:
    user = container.accounts.create_user(display_name="Gmail User")
    other_user = container.accounts.create_user(display_name="Intruder")
    cipher = TokenCipher("test-secret-for-gmail-encryption")
    mock_client = httpx.AsyncClient(transport=_make_mock_gmail_transport())

    gmail = GmailOAuthConnector(
        db=container.db,
        cipher=cipher,
        client_id="client-id-123",
        client_secret="client-secret-456",
        redirect_uri="http://127.0.0.1:5173/oauth/gmail/callback",
        http_client=mock_client,
    )

    # 1. Initiate OAuth -> state stored server-side, readonly scope
    from urllib.parse import unquote_plus

    auth = gmail.initiate_authorization(user_id=user.user_id)
    assert GMAIL_READONLY_SCOPE in unquote_plus(str(auth["authorization_url"]))
    state = str(auth["state"])

    # Cross-user state hijack must fail
    with pytest.raises(ScopeIsolationError):
        await gmail.complete_oauth_callback(
            user_id=other_user.user_id, code="code-1", state=state
        )

    # 2. Complete OAuth callback -> verifies identity & saves encrypted tokens
    oauth_res = await gmail.complete_oauth_callback(
        user_id=user.user_id, code="code-1", state=state
    )
    assert oauth_res["email_address"] == "alice.gmail@example.com"

    # Reusing the same state must fail (single-use)
    with pytest.raises(AuthenticationError, match="already been used"):
        await gmail.complete_oauth_callback(user_id=user.user_id, code="code-2", state=state)

    acct = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Alice Gmail",
        provider="gmail",
        external_account_id=str(oauth_res["email_address"]),
        email=str(oauth_res["email_address"]),
    )
    gmail.save_account_tokens(
        user_id=user.user_id,
        account_id=acct.account_id,
        external_account_id=str(oauth_res["email_address"]),
        access_token=str(oauth_res["access_token"]),
        refresh_token=str(oauth_res["refresh_token"]),
        scope=str(oauth_res["scope"]),
        expires_at=oauth_res["expires_at"],
    )

    # Raw tokens must NEVER be stored in plaintext in the DB
    with container.db.session() as db:
        row = db.execute(
            select(OAuthTokenORM).where(OAuthTokenORM.account_id == acct.account_id)
        ).scalar_one()
        assert "ya29.initial-access-token" not in row.encrypted_access_token
        assert "1//refresh-token-secret" not in (row.encrypted_refresh_token or "")

    # 3. Listing + pagination + attachment + incremental sync
    page1, next_tok = await gmail.list_emails_paginated(
        user_id=user.user_id, account_id=acct.account_id, limit=1
    )
    assert len(page1) == 1 and next_tok == "page2"
    page2, next_tok2 = await gmail.list_emails_paginated(
        user_id=user.user_id, account_id=acct.account_id, limit=1, page_token=next_tok
    )
    assert len(page2) == 1 and next_tok2 is None

    att = await gmail.get_attachment(
        user_id=user.user_id,
        account_id=acct.account_id,
        external_message_id="gmsg_1",
        external_attachment_id="gatt_1",
    )
    assert att.content_bytes == b"Q4 summary contents"

    batch_init = await gmail.sync_incremental(user_id=user.user_id, account_id=acct.account_id)
    assert batch_init.next_cursor == "9001"
    assert len(batch_init.threads) == 1

    batch_inc = await gmail.sync_incremental(
        user_id=user.user_id, account_id=acct.account_id, cursor="9001"
    )
    assert batch_inc.next_cursor == "9005"

    # 4. Expired access token triggers automatic refresh
    with container.db.session() as db:
        row = db.execute(
            select(OAuthTokenORM).where(OAuthTokenORM.account_id == acct.account_id)
        ).scalar_one()
        row.expires_at = datetime.now(timezone.utc) - timedelta(minutes=5)

    refreshed_token = await gmail._get_valid_access_token(
        user_id=user.user_id, account_id=acct.account_id
    )
    assert refreshed_token == "ya29.refreshed-access-token"

    # 5. Revoked refresh token marks reauth_required gracefully
    revoked_gmail = GmailOAuthConnector(
        db=container.db,
        cipher=cipher,
        client_id="client-id-123",
        client_secret="client-secret-456",
        http_client=httpx.AsyncClient(transport=_make_mock_gmail_transport(revoke_on_refresh=True)),
    )
    with pytest.raises(AuthenticationError, match="expired or revoked"):
        await revoked_gmail._refresh_access_token(user_id=user.user_id, account_id=acct.account_id)
    assert revoked_gmail.get_token_status(user_id=user.user_id, account_id=acct.account_id) == "reauth_required"


async def test_gmail_transient_read_error_retries_and_sync_is_idempotent(
    container: AppContainer,
) -> None:
    user = container.accounts.create_user(display_name="Retry User")
    cipher = TokenCipher("test-secret-for-retry")
    attempts = {"thread_calls": 0}

    def flaky_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/profile"):
            return httpx.Response(200, json={"emailAddress": "retry@example.com", "historyId": "100"})
        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/threads?"):
            return httpx.Response(200, json={"threads": [{"id": "gthr_retry"}]})
        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/threads/gthr_retry"):
            attempts["thread_calls"] += 1
            if attempts["thread_calls"] <= 2:
                raise httpx.ReadError("Simulated transient TLS read drop", request=request)
            return httpx.Response(
                200,
                json={
                    "id": "gthr_retry",
                    "messages": [
                        {
                            "id": "gmsg_retry_1",
                            "threadId": "gthr_retry",
                            "snippet": "Retry succeeded",
                            "internalDate": "1766318400000",
                            "labelIds": ["INBOX"],
                            "payload": {
                                "headers": [
                                    {"name": "From", "value": "sender@example.com"},
                                    {"name": "To", "value": "retry@example.com"},
                                    {"name": "Subject", "value": "Idempotent Sync"},
                                ],
                                "mimeType": "text/plain",
                                "body": {"data": _b64("No duplicates on retry.")},
                            },
                        }
                    ],
                },
            )
        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/history"):
            return httpx.Response(200, json={"historyId": "101", "history": []})
        return httpx.Response(404)

    gmail = GmailOAuthConnector(
        db=container.db,
        cipher=cipher,
        client_id="cid",
        client_secret="csec",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(flaky_handler)),
    )
    acct = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Retry Gmail",
        provider="gmail",
        external_account_id="retry@example.com",
        email="retry@example.com",
    )
    gmail.save_account_tokens(
        user_id=user.user_id,
        account_id=acct.account_id,
        external_account_id="retry@example.com",
        access_token="ya29.valid",
        refresh_token="1//refresh",
        scope=GMAIL_READONLY_SCOPE,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    from app.email.sync import EmailSyncService

    sync_svc = EmailSyncService(db=container.db, connector=gmail, connectors={"gmail": gmail})
    chk1 = await sync_svc.sync_account(user_id=user.user_id, account_id=acct.account_id)
    assert chk1.emails_synced == 1
    assert attempts["thread_calls"] == 3

    # Second sync advances progressive stage without creating duplicate emails
    chk2 = await sync_svc.sync_account(user_id=user.user_id, account_id=acct.account_id)
    assert chk2.stage == "historical"
    msgs = sync_svc.list_messages(user_id=user.user_id, account_id=acct.account_id)
    assert len(msgs) == 1


async def test_multi_gmail_accounts_switching_disconnect_reconnect_and_remove(
    container: AppContainer,
) -> None:
    from urllib.parse import unquote_plus

    from app.email.sync import EmailSyncService
    from app.models.account import AccountStatus, RetentionAction
    from app.models.memory import MemoryCreateRequest

    user = container.accounts.create_user(display_name="Multi Gmail User")
    cipher = TokenCipher("test-secret-multi-gmail")

    def multi_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        auth_hdr = request.headers.get("Authorization", "")
        is_bob = "bob" in auth_hdr
        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/profile"):
            return httpx.Response(
                200,
                json={
                    "emailAddress": "bob.gmail@example.com" if is_bob else "alice.gmail@example.com",
                    "historyId": "200" if is_bob else "100",
                },
            )
        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/threads?"):
            tid = "thr_bob_1" if is_bob else "thr_alice_1"
            return httpx.Response(200, json={"threads": [{"id": tid}]})
        if "/users/me/threads/thr_alice_1" in url:
            return httpx.Response(
                200,
                json={
                    "id": "thr_alice_1",
                    "messages": [
                        {
                            "id": "msg_alice_1",
                            "threadId": "thr_alice_1",
                            "snippet": "Alice confidential",
                            "internalDate": "1766318400000",
                            "labelIds": ["INBOX"],
                            "payload": {
                                "headers": [
                                    {"name": "From", "value": "ceo@example.com"},
                                    {"name": "To", "value": "alice.gmail@example.com"},
                                    {"name": "Subject", "value": "Alice Secret Project"},
                                ],
                                "mimeType": "text/plain",
                                "body": {"data": _b64("Alice-only body")},
                            },
                        }
                    ],
                },
            )
        if "/users/me/threads/thr_bob_1" in url:
            return httpx.Response(
                200,
                json={
                    "id": "thr_bob_1",
                    "messages": [
                        {
                            "id": "msg_bob_1",
                            "threadId": "thr_bob_1",
                            "snippet": "Bob confidential",
                            "internalDate": "1766318400000",
                            "labelIds": ["INBOX"],
                            "payload": {
                                "headers": [
                                    {"name": "From", "value": "ops@example.com"},
                                    {"name": "To", "value": "bob.gmail@example.com"},
                                    {"name": "Subject", "value": "Bob Ops Update"},
                                ],
                                "mimeType": "text/plain",
                                "body": {"data": _b64("Bob-only body")},
                            },
                        }
                    ],
                },
            )
        return httpx.Response(404)

    gmail = GmailOAuthConnector(
        db=container.db,
        cipher=cipher,
        client_id="cid",
        client_secret="csec",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(multi_handler)),
    )
    auth_info = gmail.initiate_authorization(user_id=user.user_id)
    assert "select_account" in unquote_plus(str(auth_info["authorization_url"]))

    acct_alice = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Alice Gmail",
        provider="gmail",
        external_account_id="alice.gmail@example.com",
        email="alice.gmail@example.com",
    )
    gmail.save_account_tokens(
        user_id=user.user_id,
        account_id=acct_alice.account_id,
        external_account_id="alice.gmail@example.com",
        access_token="ya29.alice",
        refresh_token="1//alice",
        scope=GMAIL_READONLY_SCOPE,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    sync_svc = EmailSyncService(db=container.db, connector=gmail, connectors={"gmail": gmail})
    await sync_svc.sync_account(user_id=user.user_id, account_id=acct_alice.account_id)
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id,
        account_id=acct_alice.account_id,
        request=MemoryCreateRequest(content="Alice memory only"),
    )

    assert [m.subject for m in sync_svc.list_messages(user_id=user.user_id, account_id=acct_alice.account_id)] == [
        "Alice Secret Project"
    ]
    assert [
        m.content
        for m in await container.memory_lifecycle.list_memories(
            user_id=user.user_id, account_id=acct_alice.account_id
        )
    ] == ["Alice memory only"]

    # Disconnect Alice -> Reconnect with RETAIN preserves Alice's Gmail emails & memory
    disconnected = container.accounts.disconnect_account(
        user_id=user.user_id, account_id=acct_alice.account_id
    )
    assert disconnected.status == AccountStatus.DISCONNECTED
    reconnected, summary = await container.accounts.reconnect_account(
        user_id=user.user_id,
        account_id=acct_alice.account_id,
        retention_action=RetentionAction.RETAIN,
    )
    assert summary is None
    assert reconnected.status == AccountStatus.ACTIVE
    assert len(sync_svc.list_messages(user_id=user.user_id, account_id=acct_alice.account_id)) == 1

    # Replace Alice with Bob atomically: cancels jobs, clears Alice, activates Bob
    acct_bob, clear_summary = await container.accounts.replace_active_gmail_account(
        user_id=user.user_id,
        previous_account_id=acct_alice.account_id,
        new_email_address="bob.gmail@example.com",
        display_label="Bob Gmail",
    )
    assert clear_summary.emails_deleted == 1
    gmail.save_account_tokens(
        user_id=user.user_id,
        account_id=acct_bob.account_id,
        external_account_id="bob.gmail@example.com",
        access_token="ya29.bob",
        refresh_token="1//bob",
        scope=GMAIL_READONLY_SCOPE,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    await sync_svc.sync_account(user_id=user.user_id, account_id=acct_bob.account_id)
    assert [m.subject for m in sync_svc.list_messages(user_id=user.user_id, account_id=acct_bob.account_id)] == [
        "Bob Ops Update"
    ]
    assert [a.account_id for a in container.accounts.list_accounts(user_id=user.user_id)] == [
        acct_bob.account_id
    ]
