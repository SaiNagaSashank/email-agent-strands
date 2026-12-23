"""Deterministic tests for CogneeSubprocessProvider lifecycle, fencing, and error handling."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

from app.errors import ConflictError, ScopeIsolationError
from app.integrations.live.providers import RetryableMemoryProviderError
from app.integrations.live.worker import (
    CogneeSubprocessProvider,
    CogneeWorkerConfig,
    ManagedProviderState,
)
from app.models.memory import MemoryCreateRequest, MemoryScope


def _fake_worker_script(tmp_path: Path) -> Path:
    script = tmp_path / "fake_worker.py"
    script.write_text(
        """
import json, os, sys, time
init = json.loads(sys.stdin.readline())
lock_file = os.path.join(init["data_root"], "held.db")
os.makedirs(init["data_root"], exist_ok=True)
fh = open(lock_file, "a+b")
sys.stdout.write(json.dumps({"type": "ready", "pid": os.getpid()}) + "\\n")
sys.stdout.flush()
while True:
    line = sys.stdin.readline()
    if not line:
        break
    req = json.loads(line)
    op = req.get("op")
    if op == "shutdown":
        fh.close()
        sys.stdout.write(json.dumps({"id": req["id"], "ok": True, "result": {"closed": True}}) + "\\n")
        sys.stdout.flush()
        break
    if op == "health_check":
        sys.stdout.write(json.dumps({"id": req["id"], "ok": True, "result": {"provider_name": "cognee", "healthy": True, "status": "ready", "is_mock": False, "details": {}}}) + "\\n")
        sys.stdout.flush()
    elif op == "add_memory":
        if "HANG" in req["request"]["content"]:
            time.sleep(10.0)
        scope = req["scope"]
        sys.stdout.write(json.dumps({
            "id": req["id"],
            "ok": True,
            "timings_ms": {"cognee_graph_ms": 12.5},
            "result": {
                "memory_id": "mem_1",
                "provider_name": "cognee",
                "namespace_key": scope["namespace_key"],
                "user_id": scope["user_id"],
                "account_id": scope["account_id"],
                "content": req["request"]["content"],
                "tags": [],
                "metadata": req["request"].get("metadata", {}),
                "created_at": "2026-12-23T00:00:00Z",
                "updated_at": "2026-12-23T00:00:00Z",
            },
        }) + "\\n")
        sys.stdout.flush()
    elif op == "list_memories":
        sys.stdout.write(json.dumps({"id": req["id"], "ok": True, "result": []}) + "\\n")
        sys.stdout.flush()
""",
        encoding="utf-8",
    )
    return script


@pytest.mark.asyncio
async def test_worker_quiesce_close_file_replace_reopen_and_generation_fence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_script = _fake_worker_script(tmp_path)
    data_root = tmp_path / "cognee_root"
    gen = {"value": 1}

    orig_exec = asyncio.create_subprocess_exec

    async def patched_exec(program, *args, **kwargs):
        if "-m" in args and "app.integrations.live.worker_process" in args:
            return await orig_exec(sys.executable, "-u", str(fake_script), **kwargs)
        return await orig_exec(program, *args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", patched_exec)

    provider = CogneeSubprocessProvider(
        CogneeWorkerConfig(
            data_root=str(data_root),
            llm_api_key="k",
            embedding_api_key="k",
            llm_model="m",
            llm_region="us-east-1",
            embedding_model="e",
            embedding_region="ap-south-1",
            timeout=5.0,
            shutdown_timeout=5.0,
        ),
        generation_fn=lambda _u, _a: gen["value"],
    )

    await provider.start()
    assert provider.lifecycle_state == ManagedProviderState.READY
    assert provider.worker_pid is not None
    health = await provider.readiness_verification()
    assert health.healthy is True

    # Repeated close -> file rename/replace -> reopen
    for idx in range(2):
        await provider.quiesce()
        h_quiesced = await provider.health_check()
        assert h_quiesced.healthy is False
        assert h_quiesced.status == "draining"
        with pytest.raises(RetryableMemoryProviderError):
            await provider.list_memories(
                MemoryScope.create(user_id="u1", account_id="a1", provider_name="cognee")
            )
        await provider.close()
        assert provider.lifecycle_state == ManagedProviderState.CLOSED
        assert provider.confirm_handles_released() is True

        # File replacement on held.db must succeed immediately after close()
        db_file = data_root / "held.db"
        tmp_file = data_root / f"held.db.{idx}.tmp"
        tmp_file.write_bytes(b"replaced")
        tmp_file.replace(db_file)
        assert db_file.read_bytes() == b"replaced"

        await provider.reopen()
        assert provider.lifecycle_state == ManagedProviderState.READY

    # Generation change during RPC is fenced
    scope = MemoryScope.create(user_id="u1", account_id="a1", provider_name="cognee")
    orig_gen_fn = provider._generation_fn
    calls = {"n": 0}

    def flipping_gen(u: str, a: str) -> int:
        calls["n"] += 1
        return 1 if calls["n"] == 1 else 2

    provider._generation_fn = flipping_gen
    with pytest.raises(ScopeIsolationError):
        await provider.add_memory(scope, MemoryCreateRequest(content="Fenced write"))
    provider._generation_fn = orig_gen_fn

    # Timeout kills hung worker cleanly without leaving orphan
    with pytest.raises(RetryableMemoryProviderError):
        await provider._call_worker(
            "add_memory",
            {
                "scope": scope.model_dump(mode="json"),
                "request": MemoryCreateRequest(content="HANG forever").model_dump(mode="json"),
            },
            scope=scope,
            timeout=0.5,
        )
    assert provider.confirm_handles_released() is True

    # Reopen recovers cleanly after timeout
    await provider.reopen()
    rec = await provider.add_memory(scope, MemoryCreateRequest(content="Recovered write"))
    assert rec.content == "Recovered write"
    await provider.close()
    assert provider.confirm_handles_released() is True
