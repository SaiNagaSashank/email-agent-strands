"""Single-active-account workspace reset and incremental ingestion contracts.

This coordinator is intentionally process-local. A production multi-worker
deployment must replace its asyncio gate and JSON state store with a shared
database lease/fencing token before enabling live providers.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol


class WorkspaceMemory(Protocol):
    provider_name: str

    async def clear_account(self, user_id: str, account_id: str) -> int: ...


class WorkspaceStorage(Protocol):
    async def delete_account_prefix(self, *, user_id: str, account_id: str) -> int: ...


@dataclass(frozen=True)
class WorkspaceLease:
    user_id: str
    account_id: str
    generation: int


@dataclass(frozen=True)
class IncrementalEmail:
    email_id: str
    payload: Any

    @property
    def source_id(self) -> str:
        if not self.email_id.strip():
            raise ValueError("Gmail message ID is required for duplicate prevention")
        return self.email_id

    @property
    def content_hash(self) -> str:
        body = self.payload if isinstance(self.payload, bytes) else str(self.payload).encode("utf-8")
        return hashlib.sha256(body).hexdigest()


@dataclass(frozen=True)
class IncrementalEmailBatch:
    account_id: str
    emails: tuple[IncrementalEmail, ...]
    next_page_token: str | None = None
    history_id: str | None = None

    @classmethod
    def from_items(cls, account_id: str, items: Iterable[IncrementalEmail], **kwargs: Any):
        if not account_id.strip():
            raise ValueError("Account ID is required for an incremental batch")
        unique: dict[str, IncrementalEmail] = {}
        for item in items:
            unique.setdefault(item.source_id, item)
        return cls(account_id=account_id, emails=tuple(unique.values()), **kwargs)


class BatchLedger(Protocol):
    async def contains(self, account_id: str, source_id: str, content_hash: str) -> bool: ...
    async def commit(self, account_id: str, source_id: str, content_hash: str) -> None: ...
    async def clear_account(self, account_id: str) -> int: ...


class SqliteBatchLedger:
    """Durable Gmail source-ID checkpoint with account-scoped reset."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.path) as connection:
            connection.execute("""CREATE TABLE IF NOT EXISTS processed_email (
                account_id TEXT NOT NULL, source_id TEXT NOT NULL, content_hash TEXT NOT NULL,
                PRIMARY KEY (account_id, source_id))""")

    async def contains(self, account_id: str, source_id: str, content_hash: str) -> bool:
        def check() -> bool:
            with sqlite3.connect(self.path) as connection:
                row = connection.execute(
                    "SELECT content_hash FROM processed_email WHERE account_id=? AND source_id=?",
                    (account_id, source_id),
                ).fetchone()
            return row is not None and row[0] == content_hash
        return await asyncio.to_thread(check)

    async def commit(self, account_id: str, source_id: str, content_hash: str) -> None:
        def write() -> None:
            with sqlite3.connect(self.path) as connection:
                connection.execute(
                    "INSERT INTO processed_email(account_id, source_id, content_hash) VALUES(?,?,?) "
                    "ON CONFLICT(account_id, source_id) DO UPDATE SET content_hash=excluded.content_hash",
                    (account_id, source_id, content_hash),
                )
        await asyncio.to_thread(write)

    async def clear_account(self, account_id: str) -> int:
        def clear() -> int:
            with sqlite3.connect(self.path) as connection:
                cursor = connection.execute("DELETE FROM processed_email WHERE account_id=?", (account_id,))
                return max(cursor.rowcount, 0)
        return await asyncio.to_thread(clear)


class FileWorkspaceState:
    """Atomic state marker used by a single native Windows service process."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def read(self) -> dict[str, Any]:
        if not self.path.exists():
            return {"generation": 0, "active_account_id": None, "pending_reset_account_id": None}
        return json.loads(self.path.read_text(encoding="utf-8"))

    def write(self, value: dict[str, Any]) -> None:
        temporary = self.path.with_suffix(self.path.suffix + ".tmp")
        temporary.write_text(json.dumps(value, sort_keys=True), encoding="utf-8")
        os.replace(temporary, self.path)


class SingleActiveWorkspace:
    """Serializes writes with reset and fences every queued stale ingestion lease."""

    def __init__(self, *, cognee: WorkspaceMemory, mem0: WorkspaceMemory,
                 storage: WorkspaceStorage, state: FileWorkspaceState,
                 ledger: BatchLedger) -> None:
        self._memories = (cognee, mem0)
        self._storage = storage
        self._state = state
        self._ledger = ledger
        self._gate = asyncio.Lock()

    async def activate(self, *, user_id: str, account_id: str) -> WorkspaceLease:
        if not user_id.strip() or not account_id.strip():
            raise ValueError("User and account IDs are required")
        async with self._gate:
            state = self._state.read()
            old_account = state.get("pending_reset_account_id") or state.get("active_account_id")
            if old_account and old_account != account_id:
                state = {"generation": int(state.get("generation", 0)) + 1,
                         "active_account_id": None, "pending_reset_account_id": old_account,
                         "user_id": user_id}
                self._state.write(state)
                # Clear every provider state and object before activating another account.
                for memory in self._memories:
                    await memory.clear_account(user_id, old_account)
                await self._storage.delete_account_prefix(user_id=user_id, account_id=old_account)
                await self._ledger.clear_account(old_account)
                state["pending_reset_account_id"] = None
            elif old_account == account_id and state.get("pending_reset_account_id"):
                # Retry a prior partial reset; no new active lease exists until all clears pass.
                for memory in self._memories:
                    await memory.clear_account(user_id, old_account)
                await self._storage.delete_account_prefix(user_id=user_id, account_id=old_account)
                await self._ledger.clear_account(old_account)
                state["pending_reset_account_id"] = None
            state["generation"] = int(state.get("generation", 0)) + 1
            state["active_account_id"] = account_id
            state["user_id"] = user_id
            self._state.write(state)
            return WorkspaceLease(user_id, account_id, int(state["generation"]))

    async def ingest(self, lease: WorkspaceLease,
                     write_batch: Callable[[WorkspaceLease], Awaitable[Any]]) -> Any:
        async with self._gate:
            state = self._state.read()
            if (state.get("active_account_id") != lease.account_id
                    or state.get("user_id") != lease.user_id
                    or int(state.get("generation", -1)) != lease.generation):
                raise PermissionError("Ingestion lease is stale after workspace reset")
            # Keep the gate held until provider writes finish, even if the caller cancels.
            operation = asyncio.create_task(write_batch(lease))
            try:
                return await asyncio.shield(operation)
            except asyncio.CancelledError:
                await operation
                raise

    async def ingest_incremental(self, lease: WorkspaceLease, batch: IncrementalEmailBatch,
                                 write_email: Callable[[WorkspaceLease, IncrementalEmail], Awaitable[Any]]) -> dict[str, int]:
        if batch.account_id != lease.account_id:
            raise PermissionError("Email batch account does not match workspace lease")
        async def write_all(current: WorkspaceLease) -> dict[str, int]:
            written = 0
            skipped = 0
            for email in batch.emails:
                digest = email.content_hash
                if await self._ledger.contains(current.account_id, email.source_id, digest):
                    skipped += 1
                    continue
                await write_email(current, email)
                await self._ledger.commit(current.account_id, email.source_id, digest)
                written += 1
            return {"written": written, "duplicates_skipped": skipped}
        return await self.ingest(lease, write_all)
