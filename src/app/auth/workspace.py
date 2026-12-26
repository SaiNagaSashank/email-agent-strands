"""Durable single-active-workspace coordinator with serialized reset/write barrier.

Coordinates with Codex's `SingleActiveWorkspace` contract:
- Persists `(active_account_id, pending_reset_account_id, generation, bedrock_gmail_authorized)`
  in SQLite (`workspace_leases`) so reset state survives process restarts.
- Serializes resets and writes with a process-local `asyncio.Lock` (single-worker
  enforcement required when live providers are enabled until distributed locking
  is introduced).
"""

from __future__ import annotations

import asyncio
import contextvars
from contextlib import asynccontextmanager
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from app.db.base import DatabaseManager
from app.db.orm import WorkspaceLeaseORM
from app.errors import ConflictError, ScopeIsolationError
from app.logging import get_logger
from app.models.account import utc_now

logger = get_logger(__name__)
T = TypeVar("T")


@dataclass(frozen=True)
class WorkspaceLease:
    user_id: str
    account_id: str
    generation: int


class WorkspaceCoordinator:
    """Fences stale background writes and blocks activation if cleanup fails."""

    def __init__(self, db: DatabaseManager) -> None:
        self._db = db
        self._gate = asyncio.Lock()
        self.lifecycle_epoch = 0
        self.lifecycle_active = False
        self._lifecycle_waiters = 0
        self._active_streams = 0
        self._streams_drained: asyncio.Event | None = None
        self._owner_task: asyncio.Task[Any] | None = None
        self._owner_lease: tuple[str, str, int] | None = None
        self._held_owner: contextvars.ContextVar[
            tuple[asyncio.Task[Any], tuple[str, str, int]] | None
        ] = contextvars.ContextVar("workspace_held_owner", default=None)

    def provider_recovery_required(self) -> bool:
        from sqlalchemy import select

        with self._db.session() as db:
            return db.execute(select(WorkspaceLeaseORM.user_id).where(
                (WorkspaceLeaseORM.workspace_state.in_(("archiving", "restoring", "failed")))
                | (WorkspaceLeaseORM.pending_reset_account_id.is_not(None))
            ).limit(1)).first() is not None

    def _drained_event(self) -> asyncio.Event:
        if self._streams_drained is None:
            self._streams_drained = asyncio.Event()
            if self._active_streams == 0:
                self._streams_drained.set()
        return self._streams_drained

    @asynccontextmanager
    async def lifecycle_barrier(self):
        self._lifecycle_waiters += 1
        self.lifecycle_active = True
        try:
            async with self._gate:
                self.lifecycle_epoch += 1
                if self._active_streams > 0:
                    await self._drained_event().wait()
                yield
        finally:
            self._lifecycle_waiters = max(0, self._lifecycle_waiters - 1)
            self.lifecycle_active = self._lifecycle_waiters > 0
            self.lifecycle_epoch += 1

    def _get_or_create_row(self, db: object, user_id: str) -> WorkspaceLeaseORM:
        row = db.get(WorkspaceLeaseORM, user_id)  # type: ignore[attr-defined]
        if row is None:
            row = WorkspaceLeaseORM(
                user_id=user_id,
                active_account_id=None,
                pending_reset_account_id=None,
                generation=0,
                bedrock_gmail_authorized=False,
                updated_at=utc_now(),
            )
            db.add(row)  # type: ignore[attr-defined]
            db.flush()  # type: ignore[attr-defined]
        return row

    def get_workspace_status(self, *, user_id: str) -> dict[str, object]:
        with self._db.session() as db:
            row = db.get(WorkspaceLeaseORM, user_id)
            if row is None:
                return {
                    "user_id": user_id,
                    "active_account_id": None,
                    "pending_reset_account_id": None,
                    "generation": 0,
                    "bedrock_gmail_authorized": False,
                    "workspace_state": "active",
                    "operation_stage": None,
                    "operation_error": None,
                    "recovery_status": None,
                    "recovery_cause": None,
                }
            return {
                "user_id": user_id,
                "active_account_id": row.active_account_id,
                "pending_reset_account_id": row.pending_reset_account_id,
                "generation": row.generation,
                "bedrock_gmail_authorized": row.bedrock_gmail_authorized,
                "workspace_state": row.workspace_state,
                "operation_stage": row.operation_stage,
                "operation_error": row.operation_error,
                "recovery_status": (
                    row.operation_stage
                    if row.operation_stage in {
                        "provider_shutdown_failed", "file_lock_detected", "installation_failed",
                        "rollback_pending", "recovery_completed", "provider_readiness_failed",
                        "restore_recovery_required",
                    }
                    else None
                ),
                "recovery_cause": (
                    row.operation_error
                    if row.operation_stage in {
                        "provider_shutdown_failed", "file_lock_detected", "installation_failed",
                        "rollback_pending", "provider_readiness_failed", "restore_recovery_required",
                    }
                    else None
                ),
            }

    def set_workspace_operation(
        self,
        *,
        user_id: str,
        workspace_state: str,
        operation_stage: str | None = None,
        operation_error: str | None = None,
    ) -> None:
        with self._db.session() as db:
            row = self._get_or_create_row(db, user_id)
            row.workspace_state = workspace_state
            row.operation_stage = operation_stage
            row.operation_error = operation_error
            row.updated_at = utc_now()

    def get_lease(self, *, user_id: str) -> WorkspaceLease | None:
        with self._db.session() as db:
            row = db.get(WorkspaceLeaseORM, user_id)
            if row is None or not row.active_account_id:
                return None
            return WorkspaceLease(
                user_id=user_id,
                account_id=row.active_account_id,
                generation=row.generation,
            )

    def is_bedrock_gmail_authorized(self, *, user_id: str) -> bool:
        with self._db.session() as db:
            row = db.get(WorkspaceLeaseORM, user_id)
            return bool(row and row.bedrock_gmail_authorized)

    def assert_ai_processing_allowed(
        self,
        *,
        user_id: str,
        account_id: str,
        operation: str,
        allow_live_llm_for_gmail: bool = False,
    ) -> None:
        """Enforce the privacy gate across Strands, Cognee, Mem0, and Titan embeddings."""
        from app.db.orm import ConnectedAccountORM

        with self._db.session() as db:
            acct = db.get(ConnectedAccountORM, account_id)
            if acct is None or acct.user_id != user_id:
                raise ScopeIsolationError("Account not found in user scope")
            if acct.provider != "gmail":
                return
            row = db.get(WorkspaceLeaseORM, user_id)
            consented = bool(
                row and row.active_account_id == account_id
                and row.workspace_state == "active" and row.pending_reset_account_id is None
                and row.bedrock_gmail_authorized and acct.status == "active"
            )
            if not consented:
                raise ScopeIsolationError(
                    f"External AI processing ({operation}) for real Gmail accounts is disabled "
                    "until explicit user authorization is granted."
                )

    def set_bedrock_gmail_authorized(
        self, *, user_id: str, authorized: bool, account_id: str | None = None,
    ) -> bool:
        from sqlalchemy import exists, update
        from app.db.orm import ConnectedAccountORM

        with self._db.session() as db:
            row = db.get(WorkspaceLeaseORM, user_id)
            target = account_id or (row.active_account_id if row else None)
            if target is None:
                raise ConflictError("Select an active Gmail account before changing consent.")
            account_active = exists().where(
                ConnectedAccountORM.account_id == target,
                ConnectedAccountORM.user_id == user_id,
                ConnectedAccountORM.provider == "gmail",
                ConnectedAccountORM.status == "active",
            )
            result = db.execute(update(WorkspaceLeaseORM).where(
                WorkspaceLeaseORM.user_id == user_id,
                WorkspaceLeaseORM.active_account_id == target,
                WorkspaceLeaseORM.workspace_state == "active",
                WorkspaceLeaseORM.pending_reset_account_id.is_(None),
                account_active,
            ).values(bedrock_gmail_authorized=authorized, updated_at=utc_now()))
            if result.rowcount != 1:
                raise ConflictError("The active Gmail account changed. Reload before changing consent.")
        logger.info("bedrock_gmail_consent_updated", user_id=user_id, authorized=authorized)
        return authorized

    def has_pending_reset(self, *, user_id: str) -> str | None:
        with self._db.session() as db:
            row = db.get(WorkspaceLeaseORM, user_id)
            return row.pending_reset_account_id if row else None

    async def recover_pending_reset(
        self,
        *,
        user_id: str,
        cleanup_fn: Callable[[str], Awaitable[None]],
    ) -> str | None:
        """Recover an incomplete reset left in ``pending_reset_account_id`` (fail closed)."""
        async with self.lifecycle_barrier():
            with self._db.session() as db:
                row = db.get(WorkspaceLeaseORM, user_id)
                pending = row.pending_reset_account_id if row else None
            if not pending:
                return None
            await cleanup_fn(pending)
            with self._db.session() as db:
                row = self._get_or_create_row(db, user_id)
                row.pending_reset_account_id = None
                row.active_account_id = None
                row.generation += 1
                row.updated_at = utc_now()
            return pending

    def mark_active_account(self, *, user_id: str, account_id: str) -> WorkspaceLease:
        with self._db.session() as db:
            row = self._get_or_create_row(db, user_id)
            if row.pending_reset_account_id and row.pending_reset_account_id != account_id:
                raise ConflictError(
                    "Previous workspace cleanup is incomplete; resolve cleanup before activating."
                )
            if row.workspace_state in ("archiving", "restoring", "failed"):
                raise ConflictError("Workspace recovery must complete before activation.")
            if row.active_account_id != account_id:
                row.bedrock_gmail_authorized = False
            row.workspace_state = "active"
            row.active_account_id = account_id
            row.pending_reset_account_id = None
            row.generation += 1
            row.updated_at = utc_now()
            return WorkspaceLease(user_id=user_id, account_id=account_id, generation=row.generation)

    async def execute_reset_and_activate(
        self,
        *,
        user_id: str,
        previous_account_id: str,
        new_account_id: str | None,
        cleanup_fn: Callable[[], Awaitable[None]],
    ) -> WorkspaceLease | None:
        """Hold serialized barrier, mark pending reset, run cleanup, and activate new account."""
        async with self.lifecycle_barrier():
            with self._db.session() as db:
                row = self._get_or_create_row(db, user_id)
                row.generation += 1
                row.active_account_id = None
                row.bedrock_gmail_authorized = False
                row.pending_reset_account_id = previous_account_id
                row.updated_at = utc_now()

            await cleanup_fn()

            with self._db.session() as db:
                row = self._get_or_create_row(db, user_id)
                row.pending_reset_account_id = None
                row.generation += 1
                row.active_account_id = new_account_id
                row.updated_at = utc_now()
                if new_account_id is None:
                    return None
                return WorkspaceLease(
                    user_id=user_id, account_id=new_account_id, generation=row.generation
                )

    def _assert_lease_active(self, lease: WorkspaceLease) -> None:
        with self._db.session() as db:
            row = db.get(WorkspaceLeaseORM, lease.user_id)
            if (
                row is None
                or row.pending_reset_account_id is not None
                or row.active_account_id != lease.account_id
                or row.generation != lease.generation
            ):
                raise ScopeIsolationError(
                    "Workspace lease is stale or blocked by pending reset."
                )

    async def run_fenced_write(
        self,
        lease: WorkspaceLease,
        write_fn: Callable[[], Awaitable[T]],
    ) -> T:
        """Execute a write only while holding the barrier and matching the durable generation.

        Re-entrant permission is bound strictly to the owning ``asyncio.Task``,
        active workspace generation, and lifetime of ``self._gate``. Child tasks
        spawned via ``asyncio.create_task`` have a distinct ``Task`` object and
        must acquire ``self._gate`` and re-validate the durable lease.
        """
        lease_key = (lease.user_id, lease.account_id, lease.generation)
        current_task = asyncio.current_task()
        inherited_owner = self._held_owner.get()

        if inherited_owner is not None:
            inherited_task, inherited_lease = inherited_owner
            if current_task is inherited_task:
                if (
                    not self._gate.locked()
                    or self._owner_task is not current_task
                    or self._owner_lease != inherited_lease
                ):
                    raise ScopeIsolationError("Workspace re-entrant owner is no longer active.")
                if inherited_lease != lease_key:
                    raise ScopeIsolationError(
                        "Cannot re-enter workspace lock with a different lease or during reset."
                    )
                self._assert_lease_active(lease)
                return await write_fn()

            # ContextVars are copied into child asyncio tasks. Reject an
            # inherited call while its parent owns the barrier: waiting here
            # can deadlock if the parent awaits the child task.
            if (
                self._gate.locked()
                and self._owner_task is inherited_task
                and self._owner_lease == inherited_lease
            ):
                raise ScopeIsolationError(
                    "A child task cannot inherit an active workspace write fence."
                )

        async with self._gate:
            self._assert_lease_active(lease)
            self._owner_task = current_task
            self._owner_lease = lease_key
            token = self._held_owner.set((current_task, lease_key)) if current_task is not None else None
            try:
                return await write_fn()
            finally:
                if token is not None:
                    self._held_owner.reset(token)
                self._owner_task = None
                self._owner_lease = None

    async def stream_fenced_write(
        self,
        lease: WorkspaceLease,
        stream_fn: Callable[[], Any],
    ):
        """Keep the workspace barrier held for the full lifetime of a stream."""
        lease_key = (lease.user_id, lease.account_id, lease.generation)
        current_task = asyncio.current_task()
        inherited_owner = self._held_owner.get()
        if inherited_owner is not None:
            inherited_task, inherited_lease = inherited_owner
            if current_task is inherited_task:
                if (not self._gate.locked() or self._owner_task is not current_task
                        or self._owner_lease != inherited_lease or inherited_lease != lease_key):
                    raise ScopeIsolationError("Workspace stream re-entrant owner is no longer active")
                self._assert_lease_active(lease)
                async for item in stream_fn():
                    yield item
                return
            if (self._gate.locked() and self._owner_task is inherited_task
                    and self._owner_lease == inherited_lease):
                raise ScopeIsolationError("A child task cannot inherit an active workspace stream fence")

        await self._gate.acquire()
        token = None
        try:
            self._assert_lease_active(lease)
            self._owner_task = current_task
            self._owner_lease = lease_key
            if current_task is not None:
                token = self._held_owner.set((current_task, lease_key))
            async for item in stream_fn():
                yield item
        finally:
            if token is not None:
                self._held_owner.reset(token)
            self._owner_task = None
            self._owner_lease = None
            self._gate.release()

    async def stream_fenced_interactive(
        self,
        lease: WorkspaceLease,
        stream_fn: Callable[[], Any],
    ):
        """Fence an interactive read/stream against lifecycle resets without blocking on background ingestion."""
        if self.lifecycle_active:
            raise ScopeIsolationError("Workspace lifecycle operation in progress.")
        self._assert_lease_active(lease)
        self._active_streams += 1
        self._drained_event().clear()
        try:
            async for item in stream_fn():
                if self.lifecycle_active:
                    raise ScopeIsolationError("Workspace lifecycle operation started during stream.")
                yield item
        finally:
            self._active_streams = max(0, self._active_streams - 1)
            if self._active_streams == 0:
                self._drained_event().set()
