"""Live, isolated synthetic Cognee batch benchmark (3/5/10 emails).

Run from the repository root with the existing `.env` available, or provide
the path as the first argument. Output contains only elapsed times and
non-secret regional counters.
"""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import sys
import tempfile
import time
import uuid
from pathlib import Path


def _load_env(path: Path) -> None:
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = line.split("=", 1)
        os.environ.setdefault(name.strip(), value.strip().strip('"\''))


async def _benchmark(size: int, env: dict[str, str], base: Path) -> None:
    from app.integrations.live.worker import CogneeSubprocessProvider, CogneeWorkerConfig
    from app.models.memory import MemoryCreateRequest, MemoryScope
    root = base / f"batch-{size}"
    config = CogneeWorkerConfig(
        data_root=str(root / "cognee"),
        llm_api_key=env["AWS_BEARER_TOKEN_BEDROCK"],
        embedding_api_key=env["BEDROCK_EMBEDDING_API_KEY"],
        llm_model=env["BEDROCK_LLM_MODEL_ID"],
        llm_region=env["AWS_DEFAULT_REGION"],
        embedding_model=env["BEDROCK_EMBEDDING_MODEL_ID"],
        embedding_region=env["BEDROCK_EMBEDDING_REGION"],
        extraction_api_key=env["BEDROCK_EXTRACTION_API_KEY"],
        extraction_model=env["BEDROCK_EXTRACTION_MODEL"],
        extraction_region=env["BEDROCK_EXTRACTION_REGION"],
        secondary_embedding_api_key=env["BEDROCK_SECONDARY_EMBEDDING_API_KEY"],
        secondary_embedding_model=env["BEDROCK_SECONDARY_EMBEDDING_MODEL"],
        secondary_embedding_region=env["BEDROCK_SECONDARY_EMBEDDING_REGION"],
        load_balancing_enabled=True,
        controller_database=str(base / "controller.sqlite3"),
        endpoint_max_inflight=2,
        timeout=240,
        startup_timeout=240,
        shutdown_timeout=30,
    )
    provider = CogneeSubprocessProvider(config)
    scope = MemoryScope.create(user_id="synthetic-load-user", account_id=f"batch-{size}",
                               provider_name="cognee")
    try:
        startup = time.perf_counter()
        await provider.start()
        startup_seconds = time.perf_counter() - startup
        requests = [MemoryCreateRequest(
            content=(f"Synthetic project Atlas-{i} is owned by Riley Chen. It depends on "
                     f"service Comet-{i} and is due on 2030-04-{10+i:02d}. "
                     f"The design review recorded these details for batch {size}."),
            metadata={"source_id": f"synthetic-batch-{size}-{i}"},
        ) for i in range(size)]
        started = time.perf_counter()
        records = await provider.add_memories_batch(scope, requests)
        batch_seconds = time.perf_counter() - started
        hits = await provider.search_memories(scope,
            f"Who owns Synthetic project Atlas-0 and what service does it depend on?", top_k=3)
        from app.integrations.live.bedrock_control import BedrockRequestController
        endpoint_stats = BedrockRequestController(config.controller_database).stats()
        print(json.dumps({"batch_size": size, "startup_seconds": round(startup_seconds, 2),
                          "batch_seconds": round(batch_seconds, 2), "emails_per_minute": round(size * 60 / max(batch_seconds, .001), 2),
                          "records": len(records), "retrieval_confirmed": bool(hits),
                          "endpoint_stats": endpoint_stats}))
    finally:
        await provider.close()
        if provider.confirm_handles_released():
            shutil.rmtree(root, ignore_errors=True)


async def main() -> int:
    env_file = Path(sys.argv[1]).resolve() if len(sys.argv) > 1 else Path(".env").resolve()
    _load_env(env_file)
    required = ("AWS_BEARER_TOKEN_BEDROCK", "AWS_DEFAULT_REGION", "BEDROCK_LLM_MODEL_ID",
                "BEDROCK_EMBEDDING_API_KEY", "BEDROCK_EMBEDDING_MODEL_ID", "BEDROCK_EMBEDDING_REGION",
                "BEDROCK_EXTRACTION_API_KEY", "BEDROCK_EXTRACTION_MODEL", "BEDROCK_EXTRACTION_REGION",
                "BEDROCK_SECONDARY_EMBEDDING_API_KEY", "BEDROCK_SECONDARY_EMBEDDING_MODEL",
                "BEDROCK_SECONDARY_EMBEDDING_REGION")
    missing = [name for name in required if not os.environ.get(name)]
    if missing:
        print("Missing required Bedrock configuration: " + ", ".join(missing))
        return 2
    base = Path(tempfile.gettempdir()) / ("strands-adaptive-batches-" + uuid.uuid4().hex)
    base.mkdir(parents=True)
    try:
        for size in (3, 5, 10):
            await _benchmark(size, dict(os.environ), base)
        return 0
    finally:
        # Never recursively clean a provider tree whose process may still own
        # a database handle. Successful per-size runs remove only their own tree.
        try:
            base.rmdir()
        except OSError:
            pass


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
