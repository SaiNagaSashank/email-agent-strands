"""Synthetic live Strands/Mem0 exercise while Cognee indexes a small batch."""
from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))


def load_env(path: Path) -> None:
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if line and not line.startswith("#") and "=" in line:
            name, value = line.split("=", 1)
            os.environ.setdefault(name.strip(), value.strip().strip('"\''))


def event_text(event: object) -> str:
    if not isinstance(event, dict):
        return ""
    if isinstance(event.get("data"), str):
        return str(event["data"])
    delta = event.get("contentBlockDelta") or event.get("data") or {}
    if not isinstance(delta, dict):
        return ""
    nested = delta.get("delta") if isinstance(delta.get("delta"), dict) else delta
    return str(nested.get("text") or "") if isinstance(nested, dict) else ""


async def main() -> int:
    if len(sys.argv) < 2:
        print("Usage: verify_interactive_during_indexing.py path-to-env")
        return 2
    load_env(Path(sys.argv[1]).resolve())
    required = ("AWS_BEARER_TOKEN_BEDROCK", "AWS_DEFAULT_REGION", "BEDROCK_LLM_MODEL_ID",
        "BEDROCK_EMBEDDING_API_KEY", "BEDROCK_EMBEDDING_MODEL_ID", "BEDROCK_EMBEDDING_REGION",
        "BEDROCK_EXTRACTION_API_KEY", "BEDROCK_EXTRACTION_MODEL", "BEDROCK_EXTRACTION_REGION",
        "BEDROCK_SECONDARY_EMBEDDING_API_KEY", "BEDROCK_SECONDARY_EMBEDDING_REGION")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        print("Missing Bedrock configuration: " + ", ".join(missing))
        return 2

    from strands import Agent
    from strands.models import BedrockModel
    from app.integrations.live.bedrock_control import BedrockEndpoint, BedrockRequestController, ControlledBotoClientProxy
    from app.integrations.live.worker import CogneeSubprocessProvider, CogneeWorkerConfig
    from app.integrations.live.providers import Mem0MemoryProvider
    from app.models.memory import MemoryCreateRequest, MemoryScope

    root = Path(tempfile.gettempdir()) / ("strands-interactive-index-" + uuid.uuid4().hex)
    root.mkdir(parents=True)
    controller_db = root / "bedrock-controller.sqlite3"
    max_inflight = int(os.getenv("BEDROCK_ENDPOINT_MAX_INFLIGHT", "2"))
    additional = json.loads(os.getenv("BEDROCK_ADDITIONAL_EMBEDDING_ENDPOINTS", "[]"))
    cognee = CogneeSubprocessProvider(CogneeWorkerConfig(
        data_root=str(root / "cognee"),
        llm_api_key=os.environ["AWS_BEARER_TOKEN_BEDROCK"],
        embedding_api_key=os.environ["BEDROCK_EMBEDDING_API_KEY"],
        llm_model=os.environ["BEDROCK_LLM_MODEL_ID"], llm_region=os.environ["AWS_DEFAULT_REGION"],
        embedding_model=os.environ["BEDROCK_EMBEDDING_MODEL_ID"],
        embedding_region=os.environ["BEDROCK_EMBEDDING_REGION"],
        extraction_api_key=os.environ["BEDROCK_EXTRACTION_API_KEY"],
        extraction_model=os.environ["BEDROCK_EXTRACTION_MODEL"],
        extraction_region=os.environ["BEDROCK_EXTRACTION_REGION"],
        secondary_embedding_api_key=os.environ["BEDROCK_SECONDARY_EMBEDDING_API_KEY"],
        secondary_embedding_model=os.getenv("BEDROCK_SECONDARY_EMBEDDING_MODEL", "amazon.titan-embed-text-v2:0"),
        secondary_embedding_region=os.environ["BEDROCK_SECONDARY_EMBEDDING_REGION"],
        additional_embedding_endpoints=tuple((str(item["model"]), str(item["region"]), str(item["api_key"])) for item in additional),
        load_balancing_enabled=True, controller_database=str(controller_db),
        endpoint_max_inflight=max_inflight, timeout=240, startup_timeout=240, shutdown_timeout=30))
    os.environ["MEM0_QDRANT_PATH"] = str(root / "mem0-qdrant")
    os.environ["MEM0_DIR"] = str(root / "mem0-meta")
    os.environ["MEM0_COLLECTION"] = "interactive_synthetic"
    os.environ["BEDROCK_MODEL_ID"] = os.environ["BEDROCK_LLM_MODEL_ID"]
    os.environ["BEDROCK_REGION"] = os.environ["AWS_DEFAULT_REGION"]
    os.environ["TITAN_REGION"] = os.environ["BEDROCK_EMBEDDING_REGION"]
    routing = {"enabled": True, "extraction_api_key": os.environ["BEDROCK_EXTRACTION_API_KEY"],
        "extraction_model": os.environ["BEDROCK_EXTRACTION_MODEL"],
        "extraction_region": os.environ["BEDROCK_EXTRACTION_REGION"],
        "embedding_api_key": os.environ["BEDROCK_EMBEDDING_API_KEY"],
        "embedding_model": os.environ["BEDROCK_EMBEDDING_MODEL_ID"],
        "embedding_region": os.environ["BEDROCK_EMBEDDING_REGION"],
        "secondary_embedding_api_key": os.environ["BEDROCK_SECONDARY_EMBEDDING_API_KEY"],
        "secondary_embedding_model": os.getenv("BEDROCK_SECONDARY_EMBEDDING_MODEL", "amazon.titan-embed-text-v2:0"),
        "secondary_embedding_region": os.environ["BEDROCK_SECONDARY_EMBEDDING_REGION"],
        "additional_embedding_endpoints": additional,
        "fallback_api_key": os.environ["AWS_BEARER_TOKEN_BEDROCK"],
        "fallback_model": os.environ["BEDROCK_LLM_MODEL_ID"],
        "fallback_region": os.environ["AWS_DEFAULT_REGION"],
        "controller_database": str(controller_db), "endpoint_max_inflight": max_inflight}
    mem0 = None
    try:
        await cognee.start()
        mem0 = Mem0MemoryProvider.from_env(timeout=90, bedrock_routing=routing)
        account_id = "synthetic-interactive-account"
        user_id = "synthetic-interactive-user"
        mem0_scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name="mem0")
        await mem0.add_memory(mem0_scope, MemoryCreateRequest(
            content="Synthetic project Lumen is owned by Casey and due on 2030-05-14.",
            metadata={"source_id": "interactive-existing-memory"}))

        model = BedrockModel(model_id=os.environ["BEDROCK_LLM_MODEL_ID"],
            region_name=os.environ["AWS_DEFAULT_REGION"], temperature=0, max_tokens=96)
        controller = BedrockRequestController(controller_db, enabled=True)
        model.client = ControlledBotoClientProxy(model.client, controller,
            BedrockEndpoint(os.environ["BEDROCK_LLM_MODEL_ID"], os.environ["AWS_DEFAULT_REGION"], "", 1))
        agent = Agent(model=model, tools=[])
        cognee_scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name="cognee")
        records = [MemoryCreateRequest(
            content=(f"Synthetic indexing item {i}: Project Meridian owner Taylor; dependency Service {i}; "
                     f"technical review due 2030-06-{10+i:02d}."),
            metadata={"source_id": f"interactive-index-{i}"}) for i in range(2)]

        indexing = asyncio.create_task(cognee.add_memories_batch(cognee_scope, records))
        await asyncio.sleep(0.15)
        async def stream_chat() -> dict[str, object]:
            first_delta_at: float | None = None
            stream_started = time.perf_counter()
            stream_chunks = 0
            async for event in agent.stream_async("Reply with one sentence: the synthetic review is queued."):
                if event_text(event):
                    stream_chunks += 1
                    if first_delta_at is None:
                        first_delta_at = (time.perf_counter() - stream_started) * 1000
            return {"chunks": stream_chunks,
                    "first_delta_ms": round(first_delta_at, 1) if first_delta_at is not None else None}

        async def retrieve_memory() -> tuple[list[object], float]:
            started = time.perf_counter()
            results = await mem0.search_memories(mem0_scope, "Who owns project Lumen and when is it due?")
            return results, (time.perf_counter() - started) * 1000

        chat_task = asyncio.create_task(stream_chat())
        memory_task = asyncio.create_task(retrieve_memory())
        await asyncio.gather(indexing, chat_task, memory_task)
        chat_result = chat_task.result()
        memories, retrieval_ms = memory_task.result()
        stats = controller.stats()
        print(json.dumps({"synthetic_only": True, "indexed_records": len(indexing.result()),
            "assistant_stream_chunks": chat_result["chunks"],
            "assistant_first_delta_ms": chat_result["first_delta_ms"],
            "mem0_retrieval_results": len(memories), "mem0_retrieval_ms": round(retrieval_ms, 1),
            "controller_endpoints": [{"endpoint": row["endpoint"], "requests": row["requests"],
                "successes": row["successes"], "throttles": row["throttles"]} for row in stats]},
            separators=(",", ":")))
        return 0
    except Exception as exc:
        print(json.dumps({"synthetic_only": True, "status": "failed", "error_type": type(exc).__name__}))
        return 1
    finally:
        if mem0 is not None:
            await mem0.close()
        await cognee.close()
        if cognee.confirm_handles_released():
            import shutil
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
