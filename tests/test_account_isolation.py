"""Account isolation, switching, reconnect retention, and clear tests."""

from __future__ import annotations

from app.api.deps import AppContainer
from app.models.account import RetentionAction
from app.models.memory import MemoryCreateRequest
from app.models.session import MessageRole


async def test_account_switching_isolates_and_restores_data(container: AppContainer) -> None:
    user = container.accounts.create_user(display_name="Alice", email="alice@example.com")
    # Same email metadata on two distinct accounts must still stay strictly isolated
    # because identity relies on stable internal account_id.
    acct_a = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Account A",
        email="shared@example.com",
    )
    acct_b = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Account B",
        email="shared@example.com",
    )
    assert acct_a.account_id != acct_b.account_id

    # Populate Account A
    container.accounts.switch_account(user_id=user.user_id, account_id=acct_a.account_id)
    sess_a = container.sessions.create_session(
        user_id=user.user_id, account_id=acct_a.account_id, title="A Session"
    )
    container.sessions.add_message(
        user_id=user.user_id,
        account_id=acct_a.account_id,
        session_id=sess_a.session_id,
        role=MessageRole.USER,
        content="Secret fact belonging only to A",
    )
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id,
        account_id=acct_a.account_id,
        request=MemoryCreateRequest(content="Account A preference: dark mode"),
    )

    # Switch to Account B — must expose ZERO Account A data
    ctx_b = container.accounts.switch_account(user_id=user.user_id, account_id=acct_b.account_id)
    assert ctx_b.account_id == acct_b.account_id
    assert container.sessions.list_sessions(user_id=user.user_id, account_id=acct_b.account_id) == []
    assert (
        await container.memory_lifecycle.list_memories(
            user_id=user.user_id, account_id=acct_b.account_id
        )
        == []
    )

    # Populate Account B independently
    sess_b = container.sessions.create_session(
        user_id=user.user_id, account_id=acct_b.account_id, title="B Session"
    )
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id,
        account_id=acct_b.account_id,
        request=MemoryCreateRequest(content="Account B preference: light mode"),
    )

    # Switch back to Account A — restores A's retained data without B's data
    ctx_a = container.accounts.switch_account(user_id=user.user_id, account_id=acct_a.account_id)
    assert ctx_a.account_id == acct_a.account_id
    sessions_a = container.sessions.list_sessions(
        user_id=user.user_id, account_id=acct_a.account_id
    )
    assert [s.session_id for s in sessions_a] == [sess_a.session_id]
    mems_a = await container.memory_lifecycle.list_memories(
        user_id=user.user_id, account_id=acct_a.account_id
    )
    assert [m.content for m in mems_a] == ["Account A preference: dark mode"]

    # Account B still intact
    assert [
        s.session_id
        for s in container.sessions.list_sessions(user_id=user.user_id, account_id=acct_b.account_id)
    ] == [sess_b.session_id]


async def test_reconnect_retain_vs_clear_and_no_cross_account_deletion(
    container: AppContainer,
) -> None:
    user = container.accounts.create_user(display_name="Bob")
    acct_a = container.accounts.connect_account(user_id=user.user_id, display_label="Work")
    acct_b = container.accounts.connect_account(user_id=user.user_id, display_label="Personal")

    sess_a = container.sessions.create_session(
        user_id=user.user_id, account_id=acct_a.account_id, title="Work session"
    )
    container.sessions.add_message(
        user_id=user.user_id,
        account_id=acct_a.account_id,
        session_id=sess_a.session_id,
        role=MessageRole.USER,
        content="Work message",
    )
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id,
        account_id=acct_a.account_id,
        request=MemoryCreateRequest(content="Work memory"),
    )
    await container.storage.put_object(
        user_id=user.user_id,
        account_id=acct_a.account_id,
        relative_path="notes/work.txt",
        data=b"work-artifact",
    )

    sess_b = container.sessions.create_session(
        user_id=user.user_id, account_id=acct_b.account_id, title="Personal session"
    )
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id,
        account_id=acct_b.account_id,
        request=MemoryCreateRequest(content="Personal memory"),
    )
    art_b = await container.storage.put_object(
        user_id=user.user_id,
        account_id=acct_b.account_id,
        relative_path="notes/personal.txt",
        data=b"personal-artifact",
    )

    # Disconnect & reconnect A with RETAIN
    container.accounts.disconnect_account(user_id=user.user_id, account_id=acct_a.account_id)
    reconnected_a, summary_retain = await container.accounts.reconnect_account(
        user_id=user.user_id,
        account_id=acct_a.account_id,
        retention_action=RetentionAction.RETAIN,
    )
    assert summary_retain is None
    assert reconnected_a.status.value == "active"
    assert len(container.sessions.list_sessions(user_id=user.user_id, account_id=acct_a.account_id)) == 1
    assert (
        len(
            await container.memory_lifecycle.list_memories(
                user_id=user.user_id, account_id=acct_a.account_id
            )
        )
        == 1
    )

    # Disconnect & reconnect A with CLEAR — requires explicit confirmation
    container.accounts.disconnect_account(user_id=user.user_id, account_id=acct_a.account_id)
    _, summary_clear = await container.accounts.reconnect_account(
        user_id=user.user_id,
        account_id=acct_a.account_id,
        retention_action=RetentionAction.CLEAR,
        confirm_clear=True,
    )
    assert summary_clear is not None
    assert summary_clear.sessions_deleted == 1
    assert summary_clear.messages_deleted == 1
    assert summary_clear.artifact_objects_deleted == 1
    assert summary_clear.memories_deleted_by_provider["mock_cognee"] == 1

    assert container.sessions.list_sessions(user_id=user.user_id, account_id=acct_a.account_id) == []
    assert (
        await container.memory_lifecycle.list_memories(
            user_id=user.user_id, account_id=acct_a.account_id
        )
        == []
    )

    # Account B is completely unaffected
    sessions_b = container.sessions.list_sessions(user_id=user.user_id, account_id=acct_b.account_id)
    assert [s.session_id for s in sessions_b] == [sess_b.session_id]
    mems_b = await container.memory_lifecycle.list_memories(
        user_id=user.user_id, account_id=acct_b.account_id
    )
    assert [m.content for m in mems_b] == ["Personal memory"]
    assert (
        await container.storage.get_object(
            user_id=user.user_id,
            account_id=acct_b.account_id,
            object_key=art_b.object_key,
        )
        == b"personal-artifact"
    )
