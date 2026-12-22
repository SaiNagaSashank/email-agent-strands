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
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TypeVar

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
        self._held_lease: contextvars.ContextVar[tuple[str, str, int] | None] = (
            contextvars.ContextVar("workspace_held_lease", default=None)
        )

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
            consented = bool(row and row.bedrock_gmail_authorized)
            if not (allow_live_llm_for_gmail or consented):
                raise ScopeIsolationError(
                    f"External AI processing ({operation}) for real Gmail accounts is disabled "
                    "until explicit user authorization is granted."
                )

    def set_bedrock_gmail_authorized(self, *, user_id: str, authorized: bool) -> bool:
        with self._db.session() as db:
            row = self._get_or_create_row(db, user_id)
            row.bedrock_gmail_authorized = authorized
            row.updated_at = utc_now()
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
        async with self._gate:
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
        async with self._gate:
            with self._db.session() as db:
                row = self._get_or_create_row(db, user_id)
                row.generation += 1
                row.active_account_id = None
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

    async def run_fenced_write(
        self,
        lease: WorkspaceLease,
        write_fn: Callable[[], Awaitable[T]],
    ) -> T:
        """Execute a write only while holding the barrier and matching the durable generation."""
        lease_key = (lease.user_id, lease.account_id, lease.generation)

        async def _check_and_run() -> T:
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
            return await write_fn()

        # Allow re-entrant fenced writes in the same task for the same lease
        # (e.g. LiveStrandsAgentAdapter.run_turn calling MemoryLifecycleService.add_memory).
        if self._held_lease.get() == lease_key:
            return await _check_and_run()

        async with self._gate:
            token = self._held_lease.set(lease_key)
            try:
                return await _check_and_run()
            finally:
                self._held_lease.reset(token)
