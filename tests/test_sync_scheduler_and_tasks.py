"""Tests for automatic background sync scheduler, MIME parsing, and email task extraction."""

from __future__ import annotations

import asyncio
import base64
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.api.deps import build_container
from app.api.main import create_app
from app.config import Settings
from app.email.base import ConnectorEmailPayload, ConnectorThreadPayload
from app.email.gmail import _parse_gmail_message
from app.email.scheduler import SyncScheduler, _compute_backoff_seconds
from app.models.task import TaskCreateRequest, TaskPriority, TaskStatus, TaskUpdateRequest


def _b64(text: str) -> str:
    return base64.urlsafe_b64encode(text.encode("utf-8")).decode("ascii").rstrip("=")


def test_mime_html_and_readable_plaintext_fallback() -> None:
    raw_msg = {
        "id": "gm_mime_1",
        "threadId": "thr_mime_1",
        "internalDate": str(int(datetime(2026, 12, 23, 10, 0, tzinfo=timezone.utc).timestamp() * 1000)),
        "snippet": "Newsletter snippet",
        "labelIds": ["INBOX"],
        "payload": {
            "mimeType": "multipart/alternative",
            "headers": [
                {"name": "From", "value": "News <news@example.com>"},
                {"name": "To", "value": "user@example.com"},
                {"name": "Subject", "value": "Weekly Digest"},
            ],
            "parts": [
                {
                    "mimeType": "text/html",
                    "body": {
                        "data": _b64(
                            "<html><style>.x{color:red}</style><body>"
                            "<h1>Digest</h1><p>Read more at "
                            "https://tracker.example.com/click?token=" + ("a" * 160) + "</p>"
                            "</body></html>"
                        )
                    },
                }
            ],
        },
    }
    parsed = _parse_gmail_message(raw_msg)
    assert parsed.body_html is not None
    assert "<h1>Digest</h1>" in parsed.body_html
    assert "Digest" in parsed.body_text
    assert "[tracker.example.com link]" in parsed.body_text
    assert ("a" * 160) not in parsed.body_text


@pytest.mark.asyncio
async def test_sync_scheduler_progression_pause_resume_backoff_and_restart_recovery(
    tmp_path: Path,
) -> None:
    settings = Settings(
        database_url=f"sqlite:///{(tmp_path / 'app.sqlite3').as_posix()}",
        agent_provider_mode="mock",
        memory_provider_mode="mock",
        object_storage_mode="mock",
    )
    container = build_container(settings)
    user = container.accounts.create_user(display_name="Sched User")
    acct = container.accounts.connect_account(
        user_id=user.user_id, display_label="Acct 1", memory_provider="mock_cognee"
    )

    connector = container.email_sync._connectors["mock_gmail"]
    threads = connector._get_threads(acct.account_id)  # type: ignore[attr-defined]
    now = datetime(2026, 12, 23, 9, 0, tzinfo=timezone.utc)
    for idx in range(1, 10):
        m = ConnectorEmailPayload(
            external_message_id=f"sched_m_{idx}",
            external_thread_id=f"sched_t_{idx}",
            sender=f"sender{idx}@example.com",
            recipients=["u@example.com"],
            subject=f"Auto Sync Item {idx}",
            body_text="Please review attached report tomorrow." if idx == 1 else f"Body {idx}",
            snippet=f"Body {idx}",
            sent_at=now + timedelta(minutes=idx),
        )
        threads.append(
            ConnectorThreadPayload(
                external_thread_id=m.external_thread_id,
                subject=m.subject,
                snippet=m.snippet,
                participants=[m.sender],
                last_message_at=m.sent_at,
                messages=[m],
            )
        )

    scheduler = SyncScheduler(
        db=container.db,
        email_sync=container.email_sync,
        ingestor=container.ingestor,
        memory_registry=container.memory_registry,
        task_service=container.tasks,
        workspace=container.workspace,
        poll_interval_seconds=0.3,
        batch_size=3,
        memory_batch_size=2,
    )
    scheduler.start()
    try:
        assert scheduler.ensure_started(user_id=user.user_id, account_id=acct.account_id) is True
        # Duplicate prevention: second start returns False
        assert scheduler.ensure_started(user_id=user.user_id, account_id=acct.account_id) is False

        t0 = time.perf_counter()
        # Wait for automatic progression to complete multiple batches
        for _ in range(40):
            chk = container.email_sync.get_sync_checkpoint(
                user_id=user.user_id, account_id=acct.account_id
            )
            if chk is not None and chk.stage == "completed" and chk.emails_synced >= 9:
                break
            await asyncio.sleep(0.1)
        elapsed = time.perf_counter() - t0
        chk = container.email_sync.get_sync_checkpoint(user_id=user.user_id, account_id=acct.account_id)
        assert chk is not None
        assert chk.stage == "completed"
        assert chk.emails_synced >= 9
        assert elapsed < 5.0

        # Pause & Resume
        paused = await scheduler.pause(user_id=user.user_id, account_id=acct.account_id)
        assert paused is not None and paused.paused is True
        assert scheduler.is_running(user_id=user.user_id, account_id=acct.account_id) is False

        resumed = await scheduler.resume(user_id=user.user_id, account_id=acct.account_id)
        assert resumed is not None and resumed.paused is False
        assert scheduler.is_running(user_id=user.user_id, account_id=acct.account_id) is True
    finally:
        await scheduler.stop()

    # Restart recovery: a fresh scheduler resumes non-paused active accounts without duplicating messages
    scheduler2 = SyncScheduler(
        db=container.db,
        email_sync=container.email_sync,
        poll_interval_seconds=0.5,
        batch_size=5,
    )
    resumed_accounts = scheduler2.resume_eligible_on_startup()
    assert (user.user_id, acct.account_id) in resumed_accounts
    await scheduler2.stop()

    # Rate-limit backoff helper check
    rl_exc = RuntimeError("HTTP 429 rate limit exceeded")
    assert _compute_backoff_seconds(1, rl_exc) >= 30.0
    assert _compute_backoff_seconds(3) > _compute_backoff_seconds(1)


@pytest.mark.asyncio
async def test_task_extraction_dedup_reschedule_cancel_marketing_filter_and_snapshots(
    tmp_path: Path,
) -> None:
    settings = Settings(
        database_url=f"sqlite:///{(tmp_path / 'app.sqlite3').as_posix()}",
        agent_provider_mode="mock",
        memory_provider_mode="mock",
        object_storage_mode="mock",
        app_secret_key="x" * 40,
    )
    app = create_app(settings)
    with TestClient(app) as client:
        container = app.state.container
        user = container.accounts.create_user(display_name="Task User")
        tok = container.auth_sessions.issue_token(user.user_id)
        acct = container.accounts.connect_account(
            user_id=user.user_id, display_label="Acct Tasks", memory_provider="mock_cognee"
        )
        headers = {"Authorization": f"Bearer {tok}", "X-Account-Id": acct.account_id}

        connector = container.email_sync._connectors["mock_gmail"]
        threads = connector._get_threads(acct.account_id)  # type: ignore[attr-defined]
        base_dt = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)  # Monday

        # 1. Marketing CTA (must NOT become a task)
        # 2. Actionable deadline ("tomorrow" -> 2026-12-22)
        # 3. Same thread rescheduled ("2026-12-24") -> updates existing task, no duplicate
        # 4. Separate interview task -> later cancelled in thread -> dismissed
        payloads = [
            ConnectorEmailPayload(
                external_message_id="tm_promo",
                external_thread_id="tthr_promo",
                sender="deals@shop.local",
                recipients=["u@example.com"],
                subject="50% off holiday sale - Shop now",
                body_text="Limited time promo code! Click to unsubscribe.",
                snippet="Limited time promo code!",
                sent_at=base_dt,
            ),
            ConnectorEmailPayload(
                external_message_id="tm_req1",
                external_thread_id="tthr_req",
                sender="manager@company.local",
                recipients=["u@example.com"],
                subject="Q4 Budget Approval",
                body_text="Please review and approve the Q4 budget tomorrow.",
                snippet="Please review and approve tomorrow.",
                sent_at=base_dt + timedelta(hours=1),
            ),
            ConnectorEmailPayload(
                external_message_id="tm_req2",
                external_thread_id="tthr_req",
                sender="manager@company.local",
                recipients=["u@example.com"],
                subject="Re: Q4 Budget Approval",
                body_text="Rescheduled: please submit by 2026-12-24.",
                snippet="Rescheduled to 2026-12-24.",
                sent_at=base_dt + timedelta(hours=2),
            ),
            ConnectorEmailPayload(
                external_message_id="tm_int1",
                external_thread_id="tthr_int",
                sender="recruiting@company.local",
                recipients=["u@example.com"],
                subject="Technical Interview Panel",
                body_text="Technical screen scheduled for 2026-12-25.",
                snippet="Technical screen",
                sent_at=base_dt + timedelta(hours=3),
            ),
            ConnectorEmailPayload(
                external_message_id="tm_int2",
                external_thread_id="tthr_int",
                sender="recruiting@company.local",
                recipients=["u@example.com"],
                subject="Re: Technical Interview Panel",
                body_text="This interview has been cancelled.",
                snippet="Cancelled",
                sent_at=base_dt + timedelta(hours=4),
            ),
        ]
        for p in payloads:
            threads.append(
                ConnectorThreadPayload(
                    external_thread_id=p.external_thread_id,
                    subject=p.subject,
                    snippet=p.snippet,
                    participants=[p.sender],
                    last_message_at=p.sent_at,
                    messages=[p],
                )
            )

        await container.email_sync.sync_account(
            user_id=user.user_id, account_id=acct.account_id, batch_size=20, ingest_memories=False
        )
        ckpt = await container.tasks.extract_incremental(user_id=user.user_id, account_id=acct.account_id)
        assert ckpt.status == "completed"

        tasks_resp = client.get("/api/v1/tasks", headers=headers)
        assert tasks_resp.status_code == 200
        tasks = tasks_resp.json()
        titles = [t["title"] for t in tasks]
        assert not any("sale" in t.lower() for t in titles)

        budget_tasks = [t for t in tasks if "Q4 Budget Approval" in t["title"]]
        assert len(budget_tasks) == 1
        assert budget_tasks[0]["due_at"].startswith("2026-12-24")
        assert budget_tasks[0]["status"] == "open"

        int_tasks = [t for t in tasks if "Technical Interview Panel" in t["title"]]
        assert len(int_tasks) == 1
        assert int_tasks[0]["status"] == "dismissed"

        # Calendar date-range query
        cal_resp = client.get(
            "/api/v1/tasks?due_from=2026-12-24T00:00:00Z&due_to=2026-12-24T23:59:59Z",
            headers=headers,
        )
        assert cal_resp.status_code == 200
        assert len(cal_resp.json()) == 1

        # Manual create & complete
        created = client.post(
            "/api/v1/tasks",
            headers=headers,
            json={"title": "Manual Follow-up", "priority": "high"},
        )
        assert created.status_code == 201
        manual_id = created.json()["task_id"]
        patched = client.patch(
            f"/api/v1/tasks/{manual_id}",
            headers=headers,
            json={"status": "completed"},
        )
        assert patched.status_code == 200
        assert patched.json()["status"] == "completed"

        # Snapshot archive & restore preserves tasks and checkpoints
        arch = client.post(f"/api/v1/accounts/{acct.account_id}/archive", headers=headers)
        assert arch.status_code == 200
        snap_id = arch.json()["snapshot_id"]
        rest = client.post(
            f"/api/v1/accounts/snapshots/{snap_id}/restore",
            headers={"Authorization": f"Bearer {tok}"},
        )
        assert rest.status_code == 200
        restored_tasks = client.get("/api/v1/tasks", headers=headers).json()
        assert any(t["task_id"] == manual_id and t["status"] == "completed" for t in restored_tasks)
        assert any("Q4 Budget Approval" in t["title"] for t in restored_tasks)
