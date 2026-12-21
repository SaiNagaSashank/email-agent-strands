"""Tests for single-active-Gmail replacement, cleanup gating, and progressive sync."""

from __future__ import annotations

import base64
from datetime import datetime, timedelta, timezone

import httpx
import pytest

from app.api.deps import AppContainer
from app.auth.security import TokenCipher
from app.email.gmail import GMAIL_READONLY_SCOPE, GmailOAuthConnector
from app.email.sync import EmailSyncService
from app.errors import ConflictError
from app.models.account import AccountStatus
from app.models.job import JobStatus


def _b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode("utf-8")).decode("ascii").rstrip("=")


async def test_single_active_gmail_enforcement_and_cleanup_failure_blocks_new_account(
    container: AppContainer,
) -> None:
    user = container.accounts.create_user(display_name="Single Gmail User")
    acct_a = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Gmail A",
        provider="gmail",
        external_account_id="a@example.com",
        email="a@example.com",
    )

    # Connecting a second active Gmail account directly must be blocked
    with pytest.raises(ConflictError, match="Only one real Gmail account"):
        container.accounts.connect_account(
            user_id=user.user_id,
            display_label="Gmail B",
            provider="gmail",
            external_account_id="b@example.com",
            email="b@example.com",
        )

    # Running job for Account A gets cancelled during replacement
    job_a = container.jobs.create_job(
        user_id=user.user_id, account_id=acct_a.account_id, job_type="email_incremental_sync"
    )
    assert job_a.status == JobStatus.QUEUED

    # Simulate cleanup failure -> new workspace must remain blocked
    async def failing_clear(**_: object) -> dict[str, int]:
        raise RuntimeError("Simulated storage cleanup failure")

    orig_clear = container.accounts._memory_lifecycle.clear_account_memories
    container.accounts._memory_lifecycle.clear_account_memories = failing_clear  # type: ignore[method-assign]
    try:
        with pytest.raises(ConflictError, match="cleanup failed"):
            await container.accounts.replace_active_gmail_account(
                user_id=user.user_id,
                previous_account_id=acct_a.account_id,
                new_email_address="b@example.com",
            )
        # Job was cancelled and Account A is blocked in CLEARING; Account B was NOT created
        assert container.jobs.get_job(
            user_id=user.user_id, account_id=acct_a.account_id, job_id=job_a.job_id
        ).status == JobStatus.CANCELLED
        assert container.accounts.get_account(
            user_id=user.user_id, account_id=acct_a.account_id
        ).status == AccountStatus.CLEARING
        assert len(container.accounts.list_accounts(user_id=user.user_id)) == 1
    finally:
        container.accounts._memory_lifecycle.clear_account_memories = orig_clear  # type: ignore[method-assign]


async def test_progressive_three_stage_sync_and_stale_write_guard(
    container: AppContainer,
) -> None:
    user = container.accounts.create_user(display_name="Progressive User")
    cipher = TokenCipher("test-secret-progressive")

    def progressive_handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/profile"):
            return httpx.Response(200, json={"emailAddress": "prog@example.com", "historyId": "500"})
        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/threads?"):
            if "newer_than%3A30d" in url or "newer_than:30d" in url:
                return httpx.Response(
                    200, json={"threads": [{"id": "thr_30d"}], "resultSizeEstimate": 1}
                )
            if "older_than%3A30d" in url or "older_than:30d" in url:
                return httpx.Response(
                    200, json={"threads": [{"id": "thr_hist"}], "resultSizeEstimate": 1}
                )
            return httpx.Response(
                200, json={"threads": [{"id": "thr_latest"}], "resultSizeEstimate": 3}
            )
        if "/users/me/threads/thr_" in url:
            tid = url.split("/threads/")[1].split("?")[0]
            return httpx.Response(
                200,
                json={
                    "id": tid,
                    "messages": [
                        {
                            "id": f"msg_{tid}",
                            "threadId": tid,
                            "snippet": f"Snippet {tid}",
                            "internalDate": "1766318400000",
                            "labelIds": ["INBOX"],
                            "payload": {
                                "headers": [
                                    {"name": "From", "value": "sender@example.com"},
                                    {"name": "To", "value": "prog@example.com"},
                                    {"name": "Subject", "value": f"Subject {tid}"},
                                ],
                                "mimeType": "text/plain",
                                "body": {"data": _b64(f"Body {tid}")},
                            },
                        }
                    ],
                },
            )
        if url.startswith("https://gmail.googleapis.com/gmail/v1/users/me/history"):
            return httpx.Response(200, json={"historyId": "501", "history": []})
        return httpx.Response(404)

    gmail = GmailOAuthConnector(
        db=container.db,
        cipher=cipher,
        client_id="cid",
        client_secret="csec",
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(progressive_handler)),
    )
    acct = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Prog Gmail",
        provider="gmail",
        external_account_id="prog@example.com",
        email="prog@example.com",
    )
    gmail.save_account_tokens(
        user_id=user.user_id,
        account_id=acct.account_id,
        external_account_id="prog@example.com",
        access_token="ya29.prog",
        refresh_token="1//prog",
        scope=GMAIL_READONLY_SCOPE,
        expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    sync_svc = EmailSyncService(db=container.db, connector=gmail, connectors={"gmail": gmail})

    # Stage 1: latest_100 -> immediately queryable before 30d/historical finish
    c1 = await sync_svc.sync_account(user_id=user.user_id, account_id=acct.account_id)
    assert c1.stage == "recent_30d"
    assert c1.progress_percent == 35
    assert len(sync_svc.list_messages(user_id=user.user_id, account_id=acct.account_id)) == 1

    # Stage 2: recent_30d
    c2 = await sync_svc.sync_account(user_id=user.user_id, account_id=acct.account_id)
    assert c2.stage == "historical"
    assert c2.progress_percent == 70
    assert len(sync_svc.list_messages(user_id=user.user_id, account_id=acct.account_id)) == 2

    # Stage 3: historical -> completed
    c3 = await sync_svc.sync_account(user_id=user.user_id, account_id=acct.account_id)
    assert c3.stage == "completed"
    assert c3.progress_percent == 100
    assert c3.pending_emails == 0
    assert len(sync_svc.list_messages(user_id=user.user_id, account_id=acct.account_id)) == 3

    # Stage 4: incremental historyId (no duplicates)
    c4 = await sync_svc.sync_account(user_id=user.user_id, account_id=acct.account_id)
    assert c4.cursor == "501"
    assert len(sync_svc.list_messages(user_id=user.user_id, account_id=acct.account_id)) == 3

    # Stale job write guard: cancelled job refuses to write
    stale_job = container.jobs.create_job(
        user_id=user.user_id, account_id=acct.account_id, job_type="email_incremental_sync"
    )
    container.jobs.cancel_all_for_account(user_id=user.user_id, account_id=acct.account_id)
    with pytest.raises(ConflictError, match="cancelled"):
        await sync_svc.sync_account(
            user_id=user.user_id, account_id=acct.account_id, job_id=stale_job.job_id
        )
