"""Synthetic end-to-end check for the opt-in native live integrations.

Run the `exercise` phase, restart the Python process and SeaweedFS, then run
`verify` with the same `--run-id`. Credentials come only from environment.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
from pathlib import Path

from app.integrations.live import (CogneeMemoryProvider, EmailMemoryIngestor,
    Mem0MemoryProvider, SeaweedFSObjectStorage, WorkspaceCoordinator)
from app.integrations.live.ingestion import EmailBatch, EmailInput
from app.models.memory import MemoryScope


def _paths(run_id: str) -> tuple[Path, Path]:
    root = Path(".tools/native/live-package") / run_id
    return root, Path(".tools/native/live-package-state") / f"{run_id}.json"


async def _providers(root: Path):
    root.mkdir(parents=True, exist_ok=True)
    cognee = await CogneeMemoryProvider.initialize(data_root=str((root / "cognee").resolve()), timeout=300)
    os.environ["MEM0_QDRANT_PATH"] = str((root / "mem0/qdrant").resolve())
    os.environ["MEM0_HISTORY_DB"] = str((root / "mem0/history.db").resolve())
    os.environ["MEM0_DIR"] = str((root / "mem0/.mem0").resolve())
    os.environ["MEM0_COLLECTION"] = f"live_{root.name}"
    mem0 = Mem0MemoryProvider.from_env(timeout=180)
    storage = SeaweedFSObjectStorage.from_env(timeout=30)
    return cognee, mem0, storage


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("exercise", "verify"))
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9]{1,20}", args.run_id):
        parser.error("--run-id must be 1-20 alphanumeric characters")
    root, state_path = _paths(args.run_id)

    if args.phase == "exercise":
        if state_path.exists(): raise RuntimeError("run state exists; use a new run ID")
        user, account = f"synthetic-user-{args.run_id}", f"synthetic-account-{args.run_id}"
        unrelated = f"synthetic-preserve-{args.run_id}"
        cog, mem, store = await _providers(root)
        ingestor = EmailMemoryIngestor(ledger_path=root / "ledger.db", storage=store,
            providers={"cognee": cog, "mem0": mem}, timeout=300)
        workspace = WorkspaceCoordinator(state_path=root / "workspace.json", user_id=user,
            providers={"cognee": cog, "mem0": mem}, storage=store, ingestor=ingestor)
        generation = await workspace.activate(account)
        preserved = await store.put_object(user_id=user, account_id=unrelated,
            relative_path="preserve.txt", data=b"synthetic-preserved", content_type="text/plain")
        mail = EmailInput(message_id=f"synthetic-message-{args.run_id}",
            thread_id=f"synthetic-thread-{args.run_id}", subject="Synthetic Cedar milestone",
            sender="cedar@example.invalid", sent_at="2026-12-21T10:00:00Z",
            body=f"Project Cedar milestone is Tuesday at 14:00 UTC. Marker {args.run_id}-cedar.")
        batch = EmailBatch(account_id=account, messages=(mail,), next_cursor="page-1", complete=True)
        scopes = {name: MemoryScope.create(user_id=user, account_id=account, provider_name=name)
                  for name in ("cognee", "mem0")}
        async def ingest(name: str):
            return await workspace.run_write(account, generation, lambda: ingestor.ingest(
                user_id=user, scope=scopes[name], batch=batch))
        cog_result = await ingest("cognee")
        cog_before = await cog.search_memories(scopes["cognee"], f"Cedar milestone {args.run_id}-cedar")
        mem_result = await ingest("mem0")
        mem_hits = await mem.search_memories(scopes["mem0"], f"Cedar milestone {args.run_id}-cedar")
        cog_after = await cog.search_memories(scopes["cognee"], f"Cedar milestone {args.run_id}-cedar")
        if not (cog_before and mem_hits and cog_after): raise AssertionError("provider switch retrieval failed")
        reset = await workspace.reset(account)
        try: await workspace.run_write(account, generation, lambda: asyncio.sleep(0))
        except PermissionError: stale_rejected = True
        else: stale_rejected = False
        if not stale_rejected: raise AssertionError("stale lease was accepted after reset")
        if await store.get_object(user_id=user, account_id=unrelated, object_key=preserved.object_key) != b"synthetic-preserved":
            raise AssertionError("unrelated account object was changed")
        await mem.close(); await cog.close()
        state_path.parent.mkdir(parents=True, exist_ok=True)
        state_path.write_text(json.dumps({"user": user, "account": account, "unrelated": unrelated,
            "preserved_key": preserved.object_key, "message_id": mail.message_id}, sort_keys=True), encoding="utf-8")
        print(json.dumps({"phase": "exercise", "status": "LIVE VERIFIED", "cognee_ingested": cog_result,
            "mem0_ingested": mem_result, "provider_switch_back": True, "reset": reset,
            "stale_job_rejected": stale_rejected, "unrelated_object_preserved": True}))
        return 0

    state = json.loads(state_path.read_text(encoding="utf-8"))
    cog, mem, store = await _providers(root)
    scopes = {name: MemoryScope.create(user_id=state["user"], account_id=state["account"], provider_name=name)
              for name in ("cognee", "mem0")}
    old_marker = f"{args.run_id}-cedar"
    absent = not await cog.search_memories(scopes["cognee"], old_marker) and not await mem.search_memories(scopes["mem0"], old_marker)
    try:
        await store.get_object(user_id=state["user"], account_id=state["account"],
            object_key=f"users/{state['user']}/accounts/{state['account']}/email/{state['message_id']}/message.json")
        object_absent = False
    except Exception:
        object_absent = True
    preserved = await store.get_object(user_id=state["user"], account_id=state["unrelated"], object_key=state["preserved_key"])
    await mem.close(); await cog.close()
    if not absent or not object_absent or preserved != b"synthetic-preserved":
        raise AssertionError("restart reset verification failed")
    print(json.dumps({"phase": "verify", "status": "LIVE VERIFIED", "memory_absent": True,
        "target_object_absent": True, "unrelated_object_persisted": True}))
    return 0


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
