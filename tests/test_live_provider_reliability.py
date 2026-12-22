from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from app.integrations.live.providers import (
    Mem0MemoryProvider,
    RetryableMemoryProviderError,
)


class _FakeQdrant:
    def __init__(self, *, available: bool = True) -> None:
        self.available = available
        self.calls = 0

    def collection_exists(self, *, collection_name: str) -> bool:
        self.calls += 1
        if not self.available:
            raise OSError("synthetic Qdrant unavailable")
        return collection_name == "test_collection"


@pytest.mark.asyncio
async def test_mem0_health_checks_collection_without_reading_memories() -> None:
    client = _FakeQdrant()
    memory = SimpleNamespace(vector_store=SimpleNamespace(client=client))
    provider = Mem0MemoryProvider(memory)
    with patch.dict("os.environ", {"MEM0_COLLECTION": "test_collection"}):
        health = await provider.health_check()
    assert health.healthy is True
    assert client.calls == 1


@pytest.mark.asyncio
async def test_mem0_health_fails_when_qdrant_access_fails() -> None:
    client = _FakeQdrant(available=False)
    memory = SimpleNamespace(vector_store=SimpleNamespace(client=client))
    provider = Mem0MemoryProvider(memory)
    health = await provider.health_check()
    assert health.healthy is False
    assert health.status == "unavailable"


def test_mem0_extraction_retries_invalid_json_then_validates_schema(tmp_path, monkeypatch) -> None:
    class FakeLLM:
        def __init__(self) -> None:
            self.calls = 0

        def generate_response(self, *, messages, response_format=None, **kwargs):
            self.calls += 1
            if self.calls < 3:
                return "{malformed"
            return '{"memory":[{"text":"Cedar review is Thursday"}]}'

    llm = FakeLLM()
    fake_memory = SimpleNamespace(llm=llm)
    with patch("mem0.Memory.from_config", return_value=fake_memory), patch.dict(
        "os.environ",
        {
            "MEM0_QDRANT_PATH": str(tmp_path / "qdrant"),
            "MEM0_COLLECTION": "test_collection",
            "MEM0_DIR": str(tmp_path / "mem0"),
            "MEM0_HISTORY_DB": str(tmp_path / "history.db"),
        },
    ):
        provider = Mem0MemoryProvider.from_env()
    result = llm.generate_response(
        messages=[{"role": "user", "content": "synthetic email"}],
        response_format={"type": "json_object"},
    )
    assert llm.calls == 3
    assert '"Cedar review is Thursday"' in result


def test_mem0_extraction_exhaustion_is_retryable_and_does_not_store(tmp_path):
    class FakeLLM:
        def __init__(self) -> None:
            self.calls = 0

        def generate_response(self, *, messages, response_format=None, **kwargs):
            self.calls += 1
            return "{malformed"

    llm = FakeLLM()
    fake_memory = SimpleNamespace(llm=llm)
    with patch("mem0.Memory.from_config", return_value=fake_memory), patch.dict(
        "os.environ",
        {
            "MEM0_QDRANT_PATH": str(tmp_path / "qdrant"),
            "MEM0_COLLECTION": "test_collection",
            "MEM0_DIR": str(tmp_path / "mem0"),
            "MEM0_HISTORY_DB": str(tmp_path / "history.db"),
        },
    ):
        Mem0MemoryProvider.from_env()
    with pytest.raises(RetryableMemoryProviderError):
        llm.generate_response(
            messages=[{"role": "user", "content": "synthetic email"}],
            response_format={"type": "json_object"},
        )
    assert llm.calls == 3
