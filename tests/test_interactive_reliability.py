"""Interactive request regressions under provider load and workspace changes."""

import asyncio
import threading

import pytest
from fastapi.testclient import TestClient

from app.api.deps import AppContainer, read_account_scope
from app.api.main import create_app
from app.api.routes.providers import ProviderObservations
from app.db.base import finish_db_operation
from app.db.repositories import EmailRepository
from app.errors import ScopeIsolationError
from app.models.email import EmailSyncCheckpoint


def test_live_startup_serves_health_before_provider_initialization(test_settings, monkeypatch) -> None:
    started = threading.Event()
    release = threading.Event()

    async def initialize(_container):
        started.set()
        await asyncio.to_thread(release.wait, 5)

    monkeypatch.setattr(AppContainer, "initialize_live_providers", initialize)
    settings = test_settings.model_copy(update={"memory_provider_mode": "live"})
    with TestClient(create_app(settings)) as client:
        try:
            assert started.wait(3)
            assert client.get("/health").status_code == 200
            user = client.post("/api/v1/users", json={"display_name": "Warmup"}).json()
            headers = {"Authorization": f"Bearer {user['access_token']}"}
            account = client.post(
                "/api/v1/accounts", headers=headers,
                json={"display_label": "Warmup synthetic Gmail", "provider": "gmail",
                      "external_account_id": "warmup@example.invalid", "email": "warmup@example.invalid"},
            )
            assert account.status_code == 201, account.text
            headers["X-Account-Id"] = account.json()["account_id"]
            session = client.post("/api/v1/sessions", headers=headers, json={"title": "Warmup"})
            assert session.status_code == 201, session.text
            # Provider dependent inference stays blocked until its live worker
            # initializes; metadata remains usable during the cold start.
            turn = client.post(
                f"/api/v1/sessions/{session.json()['session_id']}/turns",
                headers=headers, json={"user_input": "Synthetic warmup"},
            )
            assert turn.status_code == 503
        finally:
            release.set()


def test_provider_status_returns_while_workspace_gate_is_held(client) -> None:
    container = client.app.state.container
    acquired = threading.Event()
    release = threading.Event()

    async def maintain_workspace() -> None:
        async with container.workspace.lifecycle_barrier():
            acquired.set()
            await asyncio.to_thread(release.wait, 3)

    task = client.portal.start_task_soon(maintain_workspace)
    try:
        assert acquired.wait(3)
        response = client.get("/api/v1/providers/status")
        assert response.status_code == 200
        assert response.json()["memory"]["mock_cognee"]["status"] == "busy"
        assert response.json()["memory"]["mock_cognee"]["ready"] is False
        assert client.get("/health").status_code == 200
    finally:
        release.set()
        task.result(timeout=3)


def test_scoped_read_rejects_result_if_generation_changes(container) -> None:
    user = container.accounts.create_user(display_name="Synthetic generation test")
    account = container.accounts.connect_account(
        user_id=user.user_id, display_label="Synthetic", provider="gmail",
        external_account_id="synthetic@example.invalid",
    )

    def transition_during_read():
        container.workspace.mark_active_account(user_id=user.user_id, account_id=account.account_id)
        return ["Old data"]

    with pytest.raises(ScopeIsolationError, match="changed during the request"):
        read_account_scope(container, (user.user_id, account.account_id), transition_during_read)


@pytest.mark.asyncio
async def test_cancelled_database_writer_finishes_before_cancellation_is_visible() -> None:
    started = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    def write() -> None:
        started.set()
        if release.wait(3):
            finished.set()

    task = asyncio.create_task(finish_db_operation(write))
    try:
        assert await asyncio.to_thread(started.wait, 3)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
    finally:
        release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert finished.is_set()


@pytest.mark.asyncio
async def test_observer_shutdown_waits_for_its_database_connection(container, monkeypatch) -> None:
    started = threading.Event()
    release = threading.Event()
    stopped = threading.Event()
    original = container.workspace.provider_recovery_required

    def held_read():
        started.set()
        assert release.wait(3)
        try:
            return original()
        finally:
            stopped.set()

    monkeypatch.setattr(container.workspace, "provider_recovery_required", held_read)
    observations = ProviderObservations(container)
    observations.task = asyncio.create_task(observations.observe_memory(0))
    try:
        assert await asyncio.to_thread(started.wait, 3)
        shutdown = asyncio.create_task(observations.stop())
        finished, _ = await asyncio.wait({shutdown}, timeout=0.1)
        assert not finished
    finally:
        release.set()
    await shutdown
    assert stopped.is_set()


def test_session_renewal_requires_authentication_and_keeps_identity(client) -> None:
    user = client.post("/api/v1/users", json={"display_name": "Renewal"}).json()
    assert client.post("/api/v1/auth/resume-demo").status_code == 401
    renewed = client.post("/api/v1/auth/resume-demo", headers={"Authorization": f"Bearer {user['access_token']}"})
    assert renewed.status_code == 200
    assert renewed.json()["user_id"] == user["user_id"]
    assert renewed.json()["access_token"] != user["access_token"]


def test_sync_pause_acknowledges_while_current_indexing_drains(client) -> None:
    user = client.post("/api/v1/users", json={"display_name": "Pause exercise"}).json()
    auth = {"Authorization": f"Bearer {user['access_token']}"}
    account = client.post("/api/v1/accounts", headers=auth, json={
        "display_label": "Synthetic inbox", "provider": "mock_gmail", "memory_provider": "mock_cognee",
    }).json()
    scheduler = client.app.state.container.sync_scheduler
    key = (user["user_id"], account["account_id"])
    started = threading.Event()
    release = threading.Event()

    async def index() -> None:
        scheduler._index_tasks[key] = asyncio.current_task()
        started.set()
        try:
            await asyncio.to_thread(release.wait, 3)
        finally:
            scheduler._index_tasks.pop(key, None)

    task = client.portal.start_task_soon(index)
    try:
        assert started.wait(3)
        response = client.post("/api/v1/email/sync/pause", headers={**auth, "X-Account-Id": key[1]})
        assert response.status_code == 200
        assert response.json()["checkpoint"]["paused"] is True
        assert not task.done()
        c = client.app.state.container
        with c.db.session() as db:
            checkpoint = EmailRepository().upsert_checkpoint(db, EmailSyncCheckpoint(
                user_id=key[0], account_id=key[1], provider="mock_gmail",
                emails_synced=10, status="in_progress", paused=False,
            ), preserve_pause=True)
        assert checkpoint.paused is True
        assert checkpoint.status == "paused"
    finally:
        release.set()
        task.result(timeout=3)
