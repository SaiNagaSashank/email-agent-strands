from __future__ import annotations

import asyncio
import sqlite3
import sys
import types

import pytest

from app.integrations.live.bedrock_control import (
    BedrockDeferredError,
    BedrockEndpoint,
    BedrockRequestController,
    ControlledBotoClientProxy,
)


class Throttled(Exception):
    response = {
        "Error": {"Code": "ThrottlingException"},
        "ResponseMetadata": {"HTTPStatusCode": 429, "HTTPHeaders": {"retry-after": "0.01"}},
    }


class LiteLLMThrottle(Exception):
    status_code = 429
    code = "429"
    type = "throttling_error"
    headers = {"retry-after": "0.01"}


@pytest.mark.asyncio
async def test_routes_around_throttled_endpoint_and_never_persists_keys(tmp_path):
    db_path = tmp_path / "controller.sqlite3"
    ctl = BedrockRequestController(db_path, max_wait_seconds=1)
    a = BedrockEndpoint("titan", "ap-south-1", "SECRET-A", 1)
    b = BedrockEndpoint("titan", "us-east-1", "SECRET-B", 1)
    used = []

    def request(endpoint):
        used.append(endpoint.region)
        if endpoint.region == "ap-south-1":
            raise Throttled()
        return "ok"

    assert await ctl.invoke([a, b], request) == "ok"
    assert used == ["ap-south-1", "us-east-1"]
    with sqlite3.connect(db_path) as db:
        raw = " ".join(str(row) for table in ("bedrock_endpoint_state", "bedrock_request_leases")
                       for row in db.execute(f"SELECT * FROM {table}"))
    assert "SECRET-A" not in raw and "SECRET-B" not in raw


@pytest.mark.asyncio
async def test_litellm_rate_limit_error_uses_secondary_region(tmp_path):
    ctl = BedrockRequestController(tmp_path / "controller.sqlite3", max_wait_seconds=1)
    endpoints = [BedrockEndpoint("titan", "ap-south-1", "key-a", 1),
                 BedrockEndpoint("titan", "us-east-1", "key-b", 1)]
    called = []

    def request(endpoint):
        called.append(endpoint.region)
        if endpoint.region == "ap-south-1":
            raise LiteLLMThrottle()
        return "ok"

    assert await ctl.invoke(endpoints, request) == "ok"
    assert called == ["ap-south-1", "us-east-1"]
    stats = {item["endpoint"]: item for item in ctl.stats()}
    assert stats["titan@ap-south-1"]["throttles"] == 1
    assert stats["titan@ap-south-1"]["capacity"] == 1
    assert stats["titan@us-east-1"]["successes"] == 1


@pytest.mark.asyncio
async def test_all_throttled_is_deferred_without_retry_storm(tmp_path):
    ctl = BedrockRequestController(tmp_path / "controller.sqlite3", max_wait_seconds=0.05)
    endpoints = [BedrockEndpoint("titan", region, "key", 1) for region in ("a", "b")]
    calls = 0

    def fail(_endpoint):
        nonlocal calls
        calls += 1
        raise Throttled()

    with pytest.raises((Throttled, BedrockDeferredError)):
        await ctl.invoke(endpoints, fail, max_attempts=4)
    assert calls <= 4


@pytest.mark.asyncio
async def test_cancelled_call_releases_cross_process_lease(tmp_path):
    path = tmp_path / "controller.sqlite3"
    ctl = BedrockRequestController(path, max_wait_seconds=0.2)
    endpoint = BedrockEndpoint("titan", "a", "key", 1)
    entered = asyncio.Event()

    async def never(_endpoint):
        entered.set()
        await asyncio.Future()

    task = asyncio.create_task(ctl.invoke([endpoint], never))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT COUNT(*) FROM bedrock_request_leases").fetchone()[0] == 0
        assert db.execute("SELECT inflight FROM bedrock_endpoint_state").fetchone()[0] == 0


@pytest.mark.asyncio
async def test_per_endpoint_capacity_is_enforced_across_concurrent_calls(tmp_path):
    ctl = BedrockRequestController(tmp_path / "controller.sqlite3", max_wait_seconds=1.0)
    endpoint = BedrockEndpoint("titan", "a", "key", 1)
    active = peak = 0
    lock = asyncio.Lock()

    async def call(_endpoint):
        nonlocal active, peak
        async with lock:
            active += 1
            peak = max(peak, active)
        await asyncio.sleep(0.04)
        async with lock:
            active -= 1
        return True

    results = await asyncio.gather(*(ctl.invoke([endpoint], call) for _ in range(3)))
    assert results == [True, True, True]
    assert peak == 1


@pytest.mark.asyncio
async def test_interactive_waiter_precedes_queued_background_work(tmp_path):
    ctl = BedrockRequestController(tmp_path / "controller.sqlite3", max_wait_seconds=1)
    endpoint = BedrockEndpoint("titan", "a", "key", 1)
    order = []
    holder_started = asyncio.Event()
    release_holder = asyncio.Event()

    async def hold(_endpoint):
        holder_started.set()
        await release_holder.wait()
        order.append("holder")
        return True

    async def background(_endpoint):
        order.append("background")
        return True

    async def interactive(_endpoint):
        order.append("interactive")
        return True

    first = asyncio.create_task(ctl.invoke([endpoint], hold, priority=1))
    await holder_started.wait()
    low = asyncio.create_task(ctl.invoke([endpoint], background, priority=1))
    await asyncio.sleep(0.04)
    high = asyncio.create_task(ctl.invoke([endpoint], interactive, priority=0))
    await asyncio.sleep(0.04)
    release_holder.set()
    await asyncio.gather(first, low, high)
    assert order.index("interactive") < order.index("background")


def test_strands_stream_holds_endpoint_lease_until_stream_closes(tmp_path):
    ctl = BedrockRequestController(tmp_path / "controller.sqlite3")
    endpoint = BedrockEndpoint("super", "us-east-1", "", 1)

    class Client:
        def converse_stream(self, **_kwargs):
            return {"stream": iter([{"chunk": 1}, {"chunk": 2}])}

    client = ControlledBotoClientProxy(Client(), ctl, endpoint)
    response = client.converse_stream()
    assert ctl.stats()[0]["inflight"] == 1
    assert list(response["stream"]) == [{"chunk": 1}, {"chunk": 2}]
    assert ctl.stats()[0]["inflight"] == 0


def test_mem0_malformed_nano_output_falls_back_to_validated_super(tmp_path, monkeypatch):
    class Config:
        model = "nvidia.nemotron-nano-3-30b"
        def get_model_config(self):
            return {"model": self.model}

    class LLM:
        def __init__(self):
            self.config = Config()
            self.model_config = self.config.get_model_config()
            self.provider = "anthropic"
            self.nano_calls = 0
            self.super_calls = 0

        def generate_response(self, messages, response_format=None, **kwargs):
            if "nano" in self.config.model:
                self.nano_calls += 1
                return "not-json"
            self.super_calls += 1
            return '{"memory":[{"text":"Supported synthetic fact"}]}'

    class Embedder:
        client = None
        def embed(self, text, memory_action=None):
            return [1.0] * 1024

    class FakeMemory:
        def __init__(self):
            self.llm = LLM()
            self.embedding_model = Embedder()
            self.vector_store = None
            self.db = None

    fake_memory = FakeMemory()
    fake_mem0 = types.ModuleType("mem0")
    fake_mem0.Memory = type("Memory", (), {"from_config": staticmethod(lambda _config: fake_memory)})
    monkeypatch.setitem(sys.modules, "mem0", fake_mem0)
    monkeypatch.setenv("MEM0_QDRANT_PATH", str(tmp_path / "qdrant"))
    monkeypatch.setenv("MEM0_DIR", str(tmp_path / ".mem0"))
    monkeypatch.setenv("BEDROCK_MODEL_ID", "nvidia.nemotron-super-3-120b")
    monkeypatch.setenv("BEDROCK_REGION", "us-east-1")

    from app.integrations.live.providers import Mem0MemoryProvider
    provider = Mem0MemoryProvider.from_env(bedrock_routing={
        "enabled": True,
        "extraction_api_key": "test-extraction-key",
        "extraction_model": "nvidia.nemotron-nano-3-30b",
        "extraction_region": "ap-south-1",
        "embedding_api_key": "test-embedding-key",
        "embedding_model": "amazon.titan-embed-text-v2:0",
        "embedding_region": "ap-south-1",
        "secondary_embedding_api_key": "test-secondary-key",
        "secondary_embedding_model": "amazon.titan-embed-text-v2:0",
        "secondary_embedding_region": "us-east-1",
        "fallback_api_key": "test-fallback-key",
        "fallback_model": "nvidia.nemotron-super-3-120b",
        "fallback_region": "us-east-1",
        "controller_database": str(tmp_path / "controller.sqlite3"),
    })
    output = fake_memory.llm.generate_response(
        messages=[{"role": "user", "content": "Synthetic extraction"}],
        response_format={"type": "json_object"},
    )
    assert '"Supported synthetic fact"' in output
    assert fake_memory.llm.nano_calls == 3
    assert fake_memory.llm.super_calls == 1
    assert fake_memory.llm.config.model == "nvidia.nemotron-nano-3-30b"
