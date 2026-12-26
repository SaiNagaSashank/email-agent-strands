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


def _fake_worker_script(tmp_path: Path, *, ready_delay_s: float = 0.0) -> Path:
    script = tmp_path / "fake_worker.py"
    script_body = """
import json, os, sys, time
init = json.loads(sys.stdin.readline())
time.sleep(READY_DELAY_S)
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
    elif op == "search_memories":
        q = req.get("query", "")
        if "SLOW" in q:
            time.sleep(0.25)
        scope = req["scope"]
        sys.stdout.write(json.dumps({
            "id": req["id"],
            "ok": True,
            "result": [{
                "score": 1.0,
                "rank": 1,
                "record": {
                    "memory_id": f"mem_{q}",
                    "provider_name": "cognee",
                    "namespace_key": scope["namespace_key"],
                    "user_id": scope["user_id"],
                    "account_id": scope["account_id"],
                    "content": f"result:{q}",
                    "tags": [],
                    "metadata": {},
                    "created_at": "2026-12-23T00:00:00Z",
                    "updated_at": "2026-12-23T00:00:00Z",
                },
            }],
        }) + "\\n")
        sys.stdout.flush()
""".replace("READY_DELAY_S", repr(ready_delay_s))
    script.write_text(script_body, encoding="utf-8")
    return script


@pytest.mark.asyncio
async def test_worker_startup_deadline_is_independent_of_runtime_rpc_timeout(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_script = _fake_worker_script(tmp_path, ready_delay_s=0.2)
    orig_exec = asyncio.create_subprocess_exec

    async def patched_exec(program, *args, **kwargs):
        if "-m" in args and "app.integrations.live.worker_process" in args:
            return await orig_exec(sys.executable, "-u", str(fake_script), **kwargs)
        return await orig_exec(program, *args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", patched_exec)
    provider = CogneeSubprocessProvider(CogneeWorkerConfig(
        data_root=str(tmp_path / "startup-deadline"),
        llm_api_key=None, embedding_api_key=None, llm_model="m", llm_region="us-east-1",
        embedding_model="e", embedding_region="ap-south-1", timeout=0.05,
        startup_timeout=5.0, shutdown_timeout=1.0,
    ))

    await provider.start()
    assert provider.lifecycle_state == ManagedProviderState.READY
    health = await provider.health_check()
    assert health.healthy is True
    await provider.close()
    assert provider.confirm_handles_released() is True


@pytest.mark.asyncio
async def test_read_timeout_keeps_worker_alive_and_correlates_subsequent_rpc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_script = _fake_worker_script(tmp_path)
    orig_exec = asyncio.create_subprocess_exec

    async def patched_exec(program, *args, **kwargs):
        if "-m" in args and "app.integrations.live.worker_process" in args:
            return await orig_exec(sys.executable, "-u", str(fake_script), **kwargs)
        return await orig_exec(program, *args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", patched_exec)
    provider = CogneeSubprocessProvider(CogneeWorkerConfig(
        data_root=str(tmp_path / "read-timeout-corr"),
        llm_api_key=None, embedding_api_key=None, llm_model="m", llm_region="us-east-1",
        embedding_model="e", embedding_region="ap-south-1", timeout=0.08,
        startup_timeout=5.0, shutdown_timeout=1.0,
    ))
    await provider.start()
    pid_before = provider.worker_pid
    epoch_before = provider._epoch
    scope = MemoryScope.create(user_id="u1", account_id="a1", provider_name="cognee")

    # 1. Slow read-only search times out at 0.08s while worker replies at 0.25s.
    with pytest.raises(RetryableMemoryProviderError, match="timed out"):
        await provider.search_memories(scope, "SLOW_QUERY")

    # Worker must remain alive without restarting.
    assert provider.lifecycle_state == ManagedProviderState.READY
    assert provider.worker_pid == pid_before
    assert provider._epoch == epoch_before

    # Wait past the 0.25s late reply so it is sitting in stdout before the next call.
    await asyncio.sleep(0.3)

    # 2. Subsequent search must discard the late SLOW_QUERY reply and return FAST_QUERY.
    hits = await provider.search_memories(scope, "FAST_QUERY")
    assert len(hits) == 1
    assert hits[0].record.content == "result:FAST_QUERY"
    assert provider.worker_pid == pid_before
    assert provider._epoch == epoch_before
    await provider.close()
    assert provider.confirm_handles_released() is True


class _TerminationRefusedProcess:
    """Deterministically model an OS process that ignores every stop request."""

    pid = 73123
    returncode = None
    stdin = None

    def terminate(self) -> None:
        raise OSError("injected terminate failure")

    def kill(self) -> None:
        raise OSError("injected kill failure")

    async def wait(self) -> int:
        raise OSError("injected process exit could not be observed")


@pytest.mark.asyncio
async def test_force_stop_does_not_forget_process_without_exit_confirmation(tmp_path: Path) -> None:
    provider = CogneeSubprocessProvider(
        CogneeWorkerConfig(
            data_root=str(tmp_path / "unconfirmed"),
            llm_api_key=None,
            embedding_api_key=None,
            llm_model="m",
            llm_region="us-east-1",
            embedding_model="e",
            embedding_region="ap-south-1",
        )
    )
    proc = _TerminationRefusedProcess()
    provider._process = proc  # type: ignore[assignment]

    with pytest.raises(RuntimeError, match="Could not confirm"):
        await provider._force_stop_locked()

    assert provider._process is proc
    assert provider.confirm_handles_released() is False


@pytest.mark.asyncio
async def test_close_failure_keeps_unconfirmed_worker_and_blocks_reopen(tmp_path: Path) -> None:
    provider = CogneeSubprocessProvider(
        CogneeWorkerConfig(
            data_root=str(tmp_path / "unconfirmed-close"),
            llm_api_key=None,
            embedding_api_key=None,
            llm_model="m",
            llm_region="us-east-1",
            embedding_model="e",
            embedding_region="ap-south-1",
        )
    )
    proc = _TerminationRefusedProcess()
    provider._process = proc  # type: ignore[assignment]

    with pytest.raises(RuntimeError):
        await provider.close()

    assert provider._process is proc
    assert provider.confirm_handles_released() is False
    assert provider.lifecycle_state == ManagedProviderState.FAILED
    provider._quiesced = False
    with pytest.raises(RuntimeError, match="may still be running"):
        await provider._start_locked()
    assert provider._process is proc
    with pytest.raises(RuntimeError, match="process reference retained"):
        await provider.reopen()


@pytest.mark.asyncio
async def test_force_stop_clears_process_only_after_kill_exit_is_confirmed(tmp_path: Path) -> None:
    class KilledProcess:
        pid = 73124
        returncode = None
        stdin = None

        def terminate(self) -> None:
            raise OSError("injected terminate failure")

        def kill(self) -> None:
            self.returncode = 137

        async def wait(self) -> int:
            if self.returncode is None:
                raise OSError("process is still running")
            return self.returncode

    provider = CogneeSubprocessProvider(
        CogneeWorkerConfig(
            data_root=str(tmp_path / "confirmed"),
            llm_api_key=None,
            embedding_api_key=None,
            llm_model="m",
            llm_region="us-east-1",
            embedding_model="e",
            embedding_region="ap-south-1",
        )
    )
    provider._process = KilledProcess()  # type: ignore[assignment]

    await provider._force_stop_locked()

    assert provider._process is None
    assert provider.confirm_handles_released() is True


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


@pytest.mark.asyncio
async def test_read_timeout_keeps_worker_alive_and_correlates_subsequent_rpc(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_script = _fake_worker_script(tmp_path)
    orig_exec = asyncio.create_subprocess_exec

    async def patched_exec(program, *args, **kwargs):
        if "-m" in args and "app.integrations.live.worker_process" in args:
            return await orig_exec(sys.executable, "-u", str(fake_script), **kwargs)
        return await orig_exec(program, *args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", patched_exec)
    provider = CogneeSubprocessProvider(CogneeWorkerConfig(
        data_root=str(tmp_path / "read-timeout-corr"),
        llm_api_key=None, embedding_api_key=None, llm_model="m", llm_region="us-east-1",
        embedding_model="e", embedding_region="ap-south-1", timeout=0.08,
        startup_timeout=5.0, shutdown_timeout=1.0,
    ))
    await provider.start()
    pid_before = provider.worker_pid
    epoch_before = provider._epoch
    scope = MemoryScope.create(user_id="u1", account_id="a1", provider_name="cognee")

    # 1. Slow read-only search times out at 0.08s while worker replies at 0.25s.
    with pytest.raises(RetryableMemoryProviderError, match="timed out"):
        await provider.search_memories(scope, "SLOW_QUERY")

    # Worker must remain alive without restarting.
    assert provider.lifecycle_state == ManagedProviderState.READY
    assert provider.worker_pid == pid_before
    assert provider._epoch == epoch_before

    # Wait past the 0.25s late reply so it is sitting in stdout before the next call.
    await asyncio.sleep(0.3)

    # 2. Subsequent search must discard the late SLOW_QUERY reply and return FAST_QUERY.
    hits = await provider.search_memories(scope, "FAST_QUERY")
    assert len(hits) == 1
    assert hits[0].record.content == "result:FAST_QUERY"
    assert provider.worker_pid == pid_before
    assert provider._epoch == epoch_before
    await provider.close()
    assert provider.confirm_handles_released() is True
