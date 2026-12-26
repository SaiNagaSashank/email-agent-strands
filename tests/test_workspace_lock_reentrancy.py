"""Deterministic regression tests for WorkspaceCoordinator lock re-entrancy and fencing."""

from __future__ import annotations

import asyncio

import pytest

from app.auth.workspace import WorkspaceCoordinator
from app.db.base import DatabaseManager
from app.db.orm import UserORM
from app.errors import ConflictError, ScopeIsolationError


def _make_workspace(tmp_path) -> tuple[DatabaseManager, WorkspaceCoordinator, str]:
    db = DatabaseManager(f"sqlite:///{(tmp_path / 'ws.sqlite3').as_posix()}")
    db.create_schema()
    with db.session() as session:
        session.add(UserORM(user_id="usr_1", display_name="Test User"))
    return db, WorkspaceCoordinator(db), "usr_1"


@pytest.mark.asyncio
async def test_child_task_cannot_inherit_active_fence_or_deadlock_parent(tmp_path) -> None:
    """Inherited child calls fail closed instead of bypassing or waiting on their parent."""
    _, ws, user_id = _make_workspace(tmp_path)
    lease_a = ws.mark_active_account(user_id=user_id, account_id="acct_a")

    child_attempting = asyncio.Event()
    child_write_entered = asyncio.Event()
    events: list[str] = []

    async def _child_attempt() -> None:
        child_attempting.set()

        async def _persist() -> None:
            child_write_entered.set()
            events.append("child_write_finished")

        await ws.run_fenced_write(lease_a, _persist)

    async def _parent_fenced_write() -> None:
        task = asyncio.create_task(_child_attempt())
        await child_attempting.wait()
        # The child inherits this context while the parent still owns the gate.
        # It must fail promptly; waiting on the parent's gate would deadlock.
        with pytest.raises(ScopeIsolationError, match="child task"):
            await asyncio.wait_for(task, timeout=1)
        assert not child_write_entered.is_set()
        events.append("child-rejected")

    await ws.run_fenced_write(lease_a, _parent_fenced_write)

    async def _cleanup() -> None:
        events.append("reset")

    lease_b = await ws.execute_reset_and_activate(
        user_id=user_id,
        previous_account_id="acct_a",
        new_account_id="acct_b",
        cleanup_fn=_cleanup,
    )
    assert lease_b is not None and lease_b.account_id == "acct_b"
    assert events == ["child-rejected", "reset"]


@pytest.mark.asyncio
async def test_detached_child_from_old_generation_is_rejected_after_reset(tmp_path) -> None:
    """A child resumed after reset cannot use the inherited context to write stale data."""
    _, ws, user_id = _make_workspace(tmp_path)
    lease_a = ws.mark_active_account(user_id=user_id, account_id="acct_a")
    child_ready = asyncio.Event()
    child_resume = asyncio.Event()
    writes: list[str] = []
    children: list[asyncio.Task[None]] = []

    async def _parent() -> None:
        async def _child() -> None:
            child_ready.set()
            await child_resume.wait()

            async def _persist() -> None:
                writes.append("stale")

            await ws.run_fenced_write(lease_a, _persist)

        children.append(asyncio.create_task(_child()))
        await child_ready.wait()

    await ws.run_fenced_write(lease_a, _parent)

    async def _cleanup() -> None:
        return None

    await ws.execute_reset_and_activate(
        user_id=user_id,
        previous_account_id="acct_a",
        new_account_id="acct_b",
        cleanup_fn=_cleanup,
    )
    child_resume.set()
    with pytest.raises(ScopeIsolationError, match="stale or blocked"):
        await children[0]
    assert writes == []


@pytest.mark.asyncio
async def test_in_flight_child_write_blocks_reset_until_write_completes(tmp_path) -> None:
    """Account replacement must wait on the barrier while an authorized write is in flight."""
    _, ws, user_id = _make_workspace(tmp_path)
    lease_a = ws.mark_active_account(user_id=user_id, account_id="acct_a")

    write_entered = asyncio.Event()
    release_write = asyncio.Event()
    cleanup_started = asyncio.Event()
    events: list[str] = []

    async def _in_flight_write() -> None:
        write_entered.set()
        await release_write.wait()
        events.append("write_finished")

    write_task = asyncio.create_task(ws.run_fenced_write(lease_a, _in_flight_write))
    await write_entered.wait()

    async def _cleanup() -> None:
        cleanup_started.set()
        events.append("cleanup_ran")

    reset_task = asyncio.create_task(
        ws.execute_reset_and_activate(
            user_id=user_id,
            previous_account_id="acct_a",
            new_account_id="acct_b",
            cleanup_fn=_cleanup,
        )
    )
    # Yield control to let reset_task reach the lock and block on it.
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert not cleanup_started.is_set()
    assert not reset_task.done()

    release_write.set()
    await write_task
    lease_b = await reset_task
    assert lease_b is not None and lease_b.account_id == "acct_b"
    assert events == ["write_finished", "cleanup_ran"]


@pytest.mark.asyncio
async def test_same_task_reentrancy_and_different_lease_rejection(tmp_path) -> None:
    """Legitimate same-task re-entrancy works for matching lease and rejects mismatched leases."""
    _, ws, user_id = _make_workspace(tmp_path)
    lease_a = ws.mark_active_account(user_id=user_id, account_id="acct_a")
    stale_lease = type(lease_a)(
        user_id=user_id, account_id="acct_a", generation=lease_a.generation + 1
    )

    async def _outer() -> str:
        inner_val = await ws.run_fenced_write(lease_a, _inner_same_lease)
        with pytest.raises(ScopeIsolationError, match="different lease"):
            await ws.run_fenced_write(stale_lease, _inner_same_lease)
        return inner_val

    async def _inner_same_lease() -> str:
        return "ok"

    assert await ws.run_fenced_write(lease_a, _outer) == "ok"
    assert not ws._gate.locked()
    assert ws._owner_task is None
    assert ws._owner_lease is None


@pytest.mark.asyncio
async def test_exceptions_cancellation_generation_and_reset_recovery(tmp_path) -> None:
    """Exceptions, cancellation, generation bumps, and reset failure recovery leave lock healthy."""
    _, ws, user_id = _make_workspace(tmp_path)
    lease_1 = ws.mark_active_account(user_id=user_id, account_id="acct_a")

    # 1. Exception inside nested fenced write releases lock cleanly.
    async def _fail_inner() -> None:
        raise ValueError("boom")

    async def _fail_outer() -> None:
        await ws.run_fenced_write(lease_1, _fail_inner)

    with pytest.raises(ValueError, match="boom"):
        await ws.run_fenced_write(lease_1, _fail_outer)
    assert not ws._gate.locked()
    assert ws._owner_task is None

    # 2. Cancellation inside fenced write releases lock cleanly.
    entered = asyncio.Event()

    async def _wait_forever() -> None:
        entered.set()
        await asyncio.Event().wait()

    cancel_task = asyncio.create_task(ws.run_fenced_write(lease_1, _wait_forever))
    await entered.wait()
    cancel_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await cancel_task
    assert not ws._gate.locked()
    assert ws._owner_task is None

    # 3. Generation change invalidates old lease.
    lease_2 = ws.mark_active_account(user_id=user_id, account_id="acct_a")
    assert lease_2.generation > lease_1.generation
    with pytest.raises(ScopeIsolationError, match="stale or blocked"):
        await ws.run_fenced_write(lease_1, lambda: asyncio.sleep(0))

    # 4. Reset failure blocks new activation and writes until recovery completes.
    async def _failing_cleanup() -> None:
        raise RuntimeError("storage unavailable")

    with pytest.raises(RuntimeError, match="storage unavailable"):
        await ws.execute_reset_and_activate(
            user_id=user_id,
            previous_account_id="acct_a",
            new_account_id="acct_b",
            cleanup_fn=_failing_cleanup,
        )

    with pytest.raises(ConflictError, match="incomplete"):
        ws.mark_active_account(user_id=user_id, account_id="acct_b")

    with pytest.raises(ScopeIsolationError, match="stale or blocked"):
        await ws.run_fenced_write(lease_2, lambda: asyncio.sleep(0))

    recovered_for: list[str] = []

    async def _recover(pending_account_id: str) -> None:
        recovered_for.append(pending_account_id)

    assert await ws.recover_pending_reset(user_id=user_id, cleanup_fn=_recover) == "acct_a"
    assert recovered_for == ["acct_a"]
    lease_b = ws.mark_active_account(user_id=user_id, account_id="acct_b")
    assert lease_b.account_id == "acct_b"


@pytest.mark.asyncio
async def test_stream_fence_blocks_archive_barrier_until_stream_finishes(tmp_path) -> None:
    _, ws, user_id = _make_workspace(tmp_path)
    lease = ws.mark_active_account(user_id=user_id, account_id="acct_a")
    started = asyncio.Event()
    release = asyncio.Event()
    order: list[str] = []

    async def source():
        async def record_stream_write() -> None:
            order.append("stream-write")

        await ws.run_fenced_write(lease, record_stream_write)
        started.set()
        yield "first"
        await release.wait()
        yield "last"

    async def consume():
        return [item async for item in ws.stream_fenced_write(lease, source)]

    stream_task = asyncio.create_task(consume())
    await asyncio.wait_for(started.wait(), timeout=2)
    archive_entered = asyncio.Event()

    async def archive_barrier() -> None:
        async with ws._gate:
            archive_entered.set()
            order.append("archive")

    archive_task = asyncio.create_task(archive_barrier())
    await asyncio.sleep(0.02)
    assert not archive_entered.is_set()
    release.set()
    assert await stream_task == ["first", "last"]
    await asyncio.wait_for(archive_task, timeout=2)
    assert order == ["stream-write", "archive"]


@pytest.mark.asyncio
async def test_interactive_stream_does_not_block_on_background_write_and_drains_for_lifecycle(tmp_path) -> None:
    _, ws, user_id = _make_workspace(tmp_path)
    lease = ws.mark_active_account(user_id=user_id, account_id="acct_a")
    bg_started = asyncio.Event()
    bg_release = asyncio.Event()

    async def bg_ingest() -> str:
        bg_started.set()
        await bg_release.wait()
        return "indexed"

    bg_task = asyncio.create_task(ws.run_fenced_write(lease, bg_ingest))
    await asyncio.wait_for(bg_started.wait(), timeout=2)

    stream_started = asyncio.Event()
    stream_release = asyncio.Event()

    async def interactive_source():
        stream_started.set()
        yield "accepted"
        await stream_release.wait()
        yield "done"

    async def consume_interactive():
        return [item async for item in ws.stream_fenced_interactive(lease, interactive_source)]

    stream_task = asyncio.create_task(consume_interactive())
    await asyncio.wait_for(stream_started.wait(), timeout=1)

    barrier_entered = asyncio.Event()

    async def lifecycle_op():
        async with ws.lifecycle_barrier():
            barrier_entered.set()

    barrier_task = asyncio.create_task(lifecycle_op())
    await asyncio.sleep(0.02)
    assert not barrier_entered.is_set()

    stream_release.set()
    with pytest.raises(ScopeIsolationError):
        await asyncio.wait_for(stream_task, timeout=1)
    bg_release.set()
    assert await asyncio.wait_for(bg_task, timeout=1) == "indexed"
    await asyncio.wait_for(barrier_task, timeout=1)
    assert barrier_entered.is_set()
