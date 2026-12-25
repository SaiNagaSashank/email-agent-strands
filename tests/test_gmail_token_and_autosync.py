"""Regression tests for Gmail token lifecycle, 403 rate-limit handling, and automatic sync/indexing."""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from app.auth.security import TokenCipher
from app.auth.service import AccountService
from app.db.base import DatabaseManager
from app.db.orm import ConnectedAccountORM, EmailMessageORM, EmailSyncCheckpointORM, OAuthTokenORM
from app.db.repositories import EmailRepository
from app.email.gmail import GMAIL_READONLY_SCOPE, GmailOAuthConnector
from app.email.scheduler import SyncScheduler
from app.email.sync import EmailSyncService
from app.errors import AuthenticationError, ProviderUnavailableError
from app.models.account import utc_now
from app.models.email import EmailMessage, EmailSyncCheckpoint, EmailThread


def _make_db(tmp_path: Path) -> DatabaseManager:
    db = DatabaseManager(f"sqlite:///{tmp_path / 'test.sqlite3'}")
    db.create_schema()
    return db


class _NoopMemoryLifecycle:
    def ensure_namespace(self, **kwargs: Any) -> None:
        return None


def _make_svc(db: DatabaseManager) -> AccountService:
    return AccountService(db, _NoopMemoryLifecycle(), None, default_memory_provider="cognee")  # type: ignore[arg-type]


@pytest.mark.asyncio
async def test_gmail_403_rate_limit_does_not_mark_reauth_required(tmp_path: Path) -> None:
    db = _make_db(tmp_path)
    cipher = TokenCipher("stable-test-key-1234567890")
    svc = _make_svc(db)
    user = svc.create_user(display_name="Rate Limit User", email="rl@example.com")
    acct = svc.connect_account(
        user_id=user.user_id,
        display_label="Gmail",
        provider="gmail",
        external_account_id="rl@example.com",
        email="rl@example.com",
    )

    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(
            403,
            json={
                "error": {
                    "code": 403,
                    "message": "User-rate limit exceeded.",
                    "errors": [{"reason": "userRateLimitExceeded"}],
                }
            },
            headers={"Retry-After": "0.5"},
        )

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        conn = GmailOAuthConnector(
            db=db,
            cipher=cipher,
            client_id="cid",
            client_secret="csec",
            http_client=client,
        )
        conn.save_account_tokens(
            user_id=user.user_id,
            account_id=acct.account_id,
            external_account_id="rl@example.com",
            access_token="valid-access",
            refresh_token="valid-refresh",
            scope=GMAIL_READONLY_SCOPE,
            expires_at=utc_now() + timedelta(hours=1),
        )
        with pytest.raises(ProviderUnavailableError):
            await conn._gmail_get(
                user_id=user.user_id,
                account_id=acct.account_id,
                path="/users/me/threads/t1",
            )
        assert conn.get_token_status(user_id=user.user_id, account_id=acct.account_id) == "active"
        assert calls >= 2


@pytest.mark.asyncio
async def test_gmail_concurrent_401_refreshes_once_and_preserves_refresh_token(tmp_path: Path) -> None:
    db = _make_db(tmp_path)
    cipher = TokenCipher("stable-test-key-1234567890")
    svc = _make_svc(db)
    user = svc.create_user(display_name="Refresh User", email="ref@example.com")
    acct = svc.connect_account(
        user_id=user.user_id,
        display_label="Gmail",
        provider="gmail",
        external_account_id="ref@example.com",
        email="ref@example.com",
    )

    refresh_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal refresh_calls
        if "oauth2.googleapis.com/token" in str(request.url):
            refresh_calls += 1
            return httpx.Response(200, json={"access_token": "new-access-tok", "expires_in": 3600})
        auth = request.headers.get("Authorization", "")
        if auth == "Bearer expired-access":
            return httpx.Response(401, json={"error": {"message": "Invalid Credentials"}})
        return httpx.Response(200, json={"emailAddress": "ref@example.com", "historyId": "123"})

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        conn = GmailOAuthConnector(
            db=db,
            cipher=cipher,
            client_id="cid",
            client_secret="csec",
            http_client=client,
        )
        conn.save_account_tokens(
            user_id=user.user_id,
            account_id=acct.account_id,
            external_account_id="ref@example.com",
            access_token="expired-access",
            refresh_token="orig-refresh-token",
            scope=GMAIL_READONLY_SCOPE,
            expires_at=utc_now() - timedelta(minutes=5),
        )
        r1, r2 = await asyncio.gather(
            conn._gmail_get(user_id=user.user_id, account_id=acct.account_id, path="/users/me/profile"),
            conn._gmail_get(user_id=user.user_id, account_id=acct.account_id, path="/users/me/profile"),
        )
        assert r1[0] == 200 and r2[0] == 200
        assert refresh_calls == 1

        # Re-saving without a new refresh token must preserve the existing one.
        conn.save_account_tokens(
            user_id=user.user_id,
            account_id=acct.account_id,
            external_account_id="ref@example.com",
            access_token="another-access",
            refresh_token=None,
            scope=GMAIL_READONLY_SCOPE,
            expires_at=utc_now() + timedelta(hours=1),
        )
        with db.session() as session:
            row = session.query(OAuthTokenORM).filter_by(account_id=acct.account_id).one()
            assert cipher.decrypt(row.encrypted_refresh_token) == "orig-refresh-token"


@pytest.mark.asyncio
async def test_gmail_revoked_refresh_token_pauses_scheduler(tmp_path: Path) -> None:
    db = _make_db(tmp_path)
    cipher = TokenCipher("stable-test-key-1234567890")
    svc = _make_svc(db)
    user = svc.create_user(display_name="Revoked User", email="rev@example.com")
    acct = svc.connect_account(
        user_id=user.user_id,
        display_label="Gmail",
        provider="gmail",
        external_account_id="rev@example.com",
        email="rev@example.com",
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if "oauth2.googleapis.com/token" in str(request.url):
            return httpx.Response(400, json={"error": "invalid_grant"})
        return httpx.Response(401, json={"error": "unauthorized"})

    transport = httpx.MockTransport(handler)
    async with httpx.AsyncClient(transport=transport) as client:
        conn = GmailOAuthConnector(
            db=db,
            cipher=cipher,
            client_id="cid",
            client_secret="csec",
            http_client=client,
        )
        conn.save_account_tokens(
            user_id=user.user_id,
            account_id=acct.account_id,
            external_account_id="rev@example.com",
            access_token="bad-access",
            refresh_token="revoked-refresh",
            scope=GMAIL_READONLY_SCOPE,
            expires_at=utc_now() - timedelta(minutes=1),
        )
        email_sync = EmailSyncService(db, conn)
        with db.session() as session:
            EmailRepository().upsert_checkpoint(
                session,
                EmailSyncCheckpoint(
                    user_id=user.user_id,
                    account_id=acct.account_id,
                    provider="gmail",
                    stage="recent_30d",
                    status="in_progress",
                    next_retry_at=datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(seconds=10),
                ),
            )
        scheduler = SyncScheduler(db=db, email_sync=email_sync, poll_interval_seconds=0.2)
        scheduler.ensure_started(user_id=user.user_id, account_id=acct.account_id)
        await asyncio.sleep(0.4)
        await scheduler.stop()

        assert conn.get_token_status(user_id=user.user_id, account_id=acct.account_id) == "reauth_required"
        chk = email_sync.get_sync_checkpoint(user_id=user.user_id, account_id=acct.account_id)
        assert chk is not None
        assert chk.paused is True
        assert chk.status == "reauth_required"


@pytest.mark.asyncio
async def test_scheduler_indexes_messages_using_thread_id_and_naive_retry_at(tmp_path: Path) -> None:
    db = _make_db(tmp_path)
    svc = _make_svc(db)
    user = svc.create_user(display_name="Idx User", email="idx@example.com")
    acct = svc.connect_account(
        user_id=user.user_id,
        display_label="Gmail",
        provider="gmail",
        external_account_id="idx@example.com",
        email="idx@example.com",
    )
    repo = EmailRepository()
    with db.session() as session:
        thr = repo.upsert_thread(
            session,
            EmailThread(
                user_id=user.user_id,
                account_id=acct.account_id,
                provider="gmail",
                external_thread_id="ext_t1",
                subject="Hello",
                snippet="Hi",
                participants=["a@example.com"],
                message_count=1,
                last_message_at=utc_now(),
            ),
        )
        repo.upsert_message(
            session,
            EmailMessage(
                thread_id=thr.thread_id,
                user_id=user.user_id,
                account_id=acct.account_id,
                provider="gmail",
                external_message_id="ext_m1",
                sender="a@example.com",
                recipients=["idx@example.com"],
                subject="Hello",
                body_text="Body text",
                snippet="Hi",
                labels=["INBOX"],
                is_unread=True,
                has_attachments=False,
                sent_at=utc_now(),
            ),
        )

    ingested_ids: list[tuple[str, str]] = []

    class _FakeIngestor:
        def indexed_sources(self, user_id: str, account_id: str, provider: str) -> set[str]:
            return set()

        async def ingest(self, *, user_id: str, scope: Any, batch: Any) -> dict[str, int]:
            for m in batch.messages:
                ingested_ids.append((m.message_id, m.thread_id))
            return {"processed": len(batch.messages), "duplicates_skipped": 0}

    class _FakeProv:
        class _Caps:
            is_mock = True
            notes = "ok"

        capabilities = _Caps()

    class _FakeRegistry:
        def has(self, name: str) -> bool:
            return True

        def get(self, name: str) -> Any:
            return _FakeProv()

    class _DummyConn:
        provider_name = "gmail"

    ingestor = _FakeIngestor()
    registry = _FakeRegistry()
    email_sync = EmailSyncService(
        db, _DummyConn(), ingestor=ingestor, memory_registry=registry,  # type: ignore[arg-type]
    )
    scheduler = SyncScheduler(
        db=db, email_sync=email_sync,
        ingestor=ingestor, memory_registry=registry,  # type: ignore[arg-type]
    )
    await scheduler._index_missing_memories_step(user_id=user.user_id, account_id=acct.account_id)
    assert len(ingested_ids) == 1
    assert ingested_ids[0][0] == "ext_m1"
    assert ingested_ids[0][1] == "ext_t1"


@pytest.mark.asyncio
async def test_scheduler_deduplicates_duplicate_active_gmail_mailboxes_on_startup(tmp_path: Path) -> None:
    db = _make_db(tmp_path)
    svc = _make_svc(db)
    u1 = svc.create_user(display_name="Old User", email="old@example.com")
    a1 = svc.connect_account(
        user_id=u1.user_id,
        display_label="Gmail Old",
        provider="gmail",
        external_account_id="shared@example.com",
        email="shared@example.com",
    )
    u2 = svc.create_user(display_name="Current User", email="cur@example.com")
    a2 = svc.connect_account(
        user_id=u2.user_id,
        display_label="Gmail Current",
        provider="gmail",
        external_account_id="shared@example.com",
        email="shared@example.com",
    )

    class _DummyConn:
        provider_name = "gmail"

    email_sync = EmailSyncService(db, _DummyConn())  # type: ignore[arg-type]
    scheduler = SyncScheduler(db=db, email_sync=email_sync, poll_interval_seconds=60.0)
    resumed = scheduler.resume_eligible_on_startup()
    await scheduler.stop()

    assert resumed == [(u2.user_id, a2.account_id)]
    assert (u1.user_id, a1.account_id) not in resumed


def test_email_attachment_accepts_long_gmail_attachment_id() -> None:
    from app.models.email import EmailAttachment

    long_id = "ANGjdJ-" + ("A" * 420)
    att = EmailAttachment(
        email_id="eml_1",
        user_id="usr_1",
        account_id="acct_1",
        external_attachment_id=long_id,
        filename="report.pdf",
        content_type="application/pdf",
        size_bytes=1234,
    )
    assert att.external_attachment_id == long_id
    assert len(att.external_attachment_id) == 427
