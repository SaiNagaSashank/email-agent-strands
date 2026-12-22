"""Regression tests for Priority 2 true upstream streaming and cancellation."""

from __future__ import annotations

import asyncio
import threading

import pytest

from app.email.mock import MockEmailConnector
from app.email.sync import EmailSyncService
from app.integrations.live.agent import StrandsAgentService
from app.memory.mock import MockMemoryProvider
from app.memory.lifecycle import MemoryLifecycleService
from app.memory.registry import MemoryProviderRegistry
from app.models.session import MessageRole
from app.sessions.service import SessionService
from app.db.base import DatabaseManager


def _setup_services(tmp_path):
    db = DatabaseManager(f"sqlite:///{(tmp_path / 'stream.sqlite3').as_posix()}")
    db.create_schema()
    from app.auth.service import AccountService
    from app.memory.lifecycle import MemoryLifecycleService
    from app.storage.mock import InMemoryObjectStorage

    registry = MemoryProviderRegistry()
    registry.register(MockMemoryProvider("mock_cognee"))
    sessions = SessionService(db)
    lifecycle = MemoryLifecycleService(db=db, registry=registry)
    storage = InMemoryObjectStorage(bucket="test")
    accounts = AccountService(db=db, memory_lifecycle=lifecycle, storage=storage, default_memory_provider="mock_cognee")
    user = accounts.create_user(display_name="Stream User")
    acct = accounts.connect_account(
        user_id=user.user_id,
        display_label="Stream Acct",
        provider="mock_gmail",
        memory_provider="mock_cognee",
    )
    email_sync = EmailSyncService(db=db, connector=MockEmailConnector(), memory_registry=registry)
    sess = sessions.create_session(user_id=user.user_id, account_id=acct.account_id, title="Stream")
    return db, sessions, lifecycle, email_sync, user, acct, sess


@pytest.mark.asyncio
async def test_stream_turn_forwards_incremental_deltas_tools_and_sources(tmp_path) -> None:
    _, sessions, lifecycle, email_sync, user, acct, sess = _setup_services(tmp_path)
    await email_sync.sync_account(user_id=user.user_id, account_id=acct.account_id)

    first_delta_arrived_before_finish = False
    finish_gate = asyncio.Event()

    class _FakeStreamingAgent:
        async def stream_async(self, prompt: str, *, cancel_signal=None):
            yield {"current_tool_use": {"name": "search_emails", "toolUseId": "tu_1"}}
            yield {"data": "Hello "}
            await finish_gate.wait()
            yield {"data": "world!"}
            yield {"result": object()}

    svc = StrandsAgentService(
        sessions=sessions,
        memory_lifecycle=lifecycle,
        email_sync=email_sync,
        agent_factory=lambda **_kw: _FakeStreamingAgent(),
    )

    events: list[tuple[str, dict]] = []
    async for evt in svc.stream_turn(
        user_id=user.user_id,
        account_id=acct.account_id,
        session_id=sess.session_id,
        user_input="Q4 Architecture Review",
        remember_input=False,
    ):
        events.append((evt.event, evt.data))
        if evt.event == "delta" and evt.data["text"] == "Hello ":
            first_delta_arrived_before_finish = True
            finish_gate.set()

    assert first_delta_arrived_before_finish is True
    names = [e[0] for e in events]
    assert "accepted" in names
    assert "tool_execution" in names
    assert names.count("delta") == 2
    assert "sources" in names
    assert names[-1] == "done"
    done_payload = events[-1][1]
    assert done_payload["delta_count"] == 2
    assert done_payload["assistant_message"]["content"] == "Hello world!"
    assert len(done_payload["sources"]) >= 1


@pytest.mark.asyncio
async def test_stream_turn_cancellation_does_not_persist_incomplete_assistant_message(tmp_path) -> None:
    _, sessions, lifecycle, email_sync, user, acct, sess = _setup_services(tmp_path)
    cancel_signal = threading.Event()

    class _CancellableAgent:
        async def stream_async(self, prompt: str, *, cancel_signal=None):
            yield {"data": "Partial "}
            cancel_signal.set()
            yield {"data": "never_emitted"}

    svc = StrandsAgentService(
        sessions=sessions,
        memory_lifecycle=lifecycle,
        email_sync=email_sync,
        agent_factory=lambda **_kw: _CancellableAgent(),
    )

    events: list[tuple[str, dict]] = []
    async for evt in svc.stream_turn(
        user_id=user.user_id,
        account_id=acct.account_id,
        session_id=sess.session_id,
        user_input="Cancel me",
        remember_input=False,
        cancel_signal=cancel_signal,
    ):
        events.append((evt.event, evt.data))

    assert events[-1][0] == "error"
    assert events[-1][1]["completed"] is False
    msgs = sessions.list_messages(user_id=user.user_id, account_id=acct.account_id, session_id=sess.session_id)
    assert [m.role for m in msgs] == [MessageRole.USER]
