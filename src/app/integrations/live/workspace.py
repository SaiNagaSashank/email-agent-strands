"""Single-process workspace fencing and fail-closed account reset."""
from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any, Awaitable, Callable

from app.memory.base import MemoryProvider
from app.models.memory import MemoryScope
from app.storage.base import ObjectStorageProvider
from app.integrations.live.ingestion import EmailMemoryIngestor


class WorkspaceCoordinator:
    """Serializes integration writes with reset for one native service process.

    The state file is durable across restarts. The asyncio lock is intentionally
    process-local; multi-worker deployments need a shared DB lease/fencing token.
    """
    def __init__(self, *, state_path: str | Path, user_id: str,
                 providers: dict[str, MemoryProvider], storage: ObjectStorageProvider,
                 ingestor: EmailMemoryIngestor) -> None:
        self._path = Path(state_path); self._path.parent.mkdir(parents=True, exist_ok=True)
        self._user = user_id; self._providers = dict(providers); self._storage = storage; self._ingestor = ingestor
        self._gate = asyncio.Lock()
        if not self._path.exists(): self._write({"generation": 0, "user_id": user_id,
            "active_account_id": None, "pending_reset_account_id": None})

    def _read(self) -> dict[str, Any]: return json.loads(self._path.read_text(encoding="utf-8"))
    def _write(self, state: dict[str, Any]) -> None:
        temp = self._path.with_suffix(self._path.suffix + ".tmp")
        temp.write_text(json.dumps(state, sort_keys=True), encoding="utf-8")
        os.replace(temp, self._path)

    async def _reset_locked(self, account_id: str) -> dict[str, int]:
        state = self._read(); state.update(active_account_id=None, pending_reset_account_id=account_id,
            generation=int(state.get("generation", 0)) + 1); self._write(state)
        counts: dict[str, int] = {}
        # Any failure leaves pending_reset_account_id set; activation remains unavailable.
        for name, provider in self._providers.items():
            scope = MemoryScope.create(user_id=self._user, account_id=account_id, provider_name=name)
            counts[f"{name}_memories"] = await provider.clear_namespace(scope)
            if await provider.list_memories(scope, limit=1): raise RuntimeError(f"{name} reset verification failed")
        counts["objects"] = await self._storage.delete_account_prefix(user_id=self._user, account_id=account_id)
        counts["ledger_rows"] = await self._ingestor.clear_account(self._user, account_id)
        state = self._read(); state.update(pending_reset_account_id=None, active_account_id=None,
            generation=int(state.get("generation", 0)) + 1); self._write(state)
        return counts

    async def activate(self, account_id: str) -> int:
        if not account_id.strip(): raise ValueError("Account ID is required")
        async with self._gate:
            state = self._read(); pending = state.get("pending_reset_account_id")
            old = pending or state.get("active_account_id")
            if pending:
                await self._reset_locked(str(pending))
                state = self._read(); old = None
            if old and old != account_id: await self._reset_locked(str(old))
            state = self._read()
            if state.get("pending_reset_account_id"): raise RuntimeError("Workspace reset is incomplete; activation denied")
            generation = int(state.get("generation", 0)) + 1
            state.update(user_id=self._user, active_account_id=account_id, generation=generation)
            self._write(state); return generation

    async def run_write(self, account_id: str, generation: int,
                        operation: Callable[[], Awaitable[Any]]) -> Any:
        async with self._gate:
            state = self._read()
            if (state.get("pending_reset_account_id") or state.get("user_id") != self._user
                    or state.get("active_account_id") != account_id or int(state["generation"]) != generation):
                raise PermissionError("Stale workspace job rejected")
            task = asyncio.create_task(operation())
            try: return await asyncio.shield(task)
            except asyncio.CancelledError:
                await task
                raise

    async def reset(self, account_id: str) -> dict[str, int]:
        async with self._gate: return await self._reset_locked(account_id)

    async def status(self) -> dict[str, Any]:
        async with self._gate: return self._read()
