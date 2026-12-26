"""Matched, bounded legacy-versus-adaptive live Cognee benchmark.

Runs two matched repetitions of five synthetic email records per mode. Each
mode uses an isolated disposable Cognee tree and controller database. Startup
is excluded from the ingestion measurement. No account data is read.

Usage: python experiments/adaptive_bedrock/benchmark_synthetic_batches.py [path-to-env]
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

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))


def _load_env(path: Path) -> None:
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        name, value = line.split("=", 1)
        os.environ.setdefault(name.strip(), value.strip().strip('"\''))


def _totals(stats: list[dict[str, object]]) -> dict[str, int]:
    return {
        "requests": sum(int(row["requests"]) for row in stats),
        "successes": sum(int(row["successes"]) for row in stats),
        "throttles_last_60s": sum(int(row["throttles_last_60s"]) for row in stats),
    }


async def _run_pair(env: dict[str, str], base: Path) -> list[dict[str, object]]:
    from app.integrations.live.worker import CogneeSubprocessProvider, CogneeWorkerConfig
    from app.integrations.live.bedrock_control import BedrockRequestController
    from app.models.memory import MemoryCreateRequest, MemoryScope

    providers = {}
    controllers = {}
    for mode, enabled in (("legacy", False), ("adaptive", True)):
        root = base / mode
        controller_path = root / "controller.sqlite3"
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
            load_balancing_enabled=enabled,
            controller_database=str(controller_path),
            endpoint_max_inflight=2,
            timeout=240,
            startup_timeout=240,
            shutdown_timeout=30,
        )
        providers[mode] = (CogneeSubprocessProvider(config), root)
        controllers[mode] = BedrockRequestController(controller_path, enabled=enabled)
    outputs: list[dict[str, object]] = []
    try:
        for provider, _root in providers.values():
            await provider.start()
        for repetition in range(1, 3):
            order = ("legacy", "adaptive") if repetition == 1 else ("adaptive", "legacy")
            for mode in order:
                provider, _root = providers[mode]
                scope = MemoryScope.create(user_id="synthetic-load-user",
                    account_id=f"synthetic-{mode}-rep-{repetition}", provider_name="cognee")
                requests = [MemoryCreateRequest(
                    content=(f"Synthetic project Atlas-{i} is owned by Riley Chen. It depends on "
                             f"service Comet-{i} and is due on 2030-04-{10+i:02d}. The team's "
                             f"technical review recorded this detail in repetition {repetition}."),
                    metadata={"source_id": f"synthetic-email-{repetition}-{i}"},
                ) for i in range(5)]
                controller = controllers[mode]
                before = _totals(controller.stats())
                started = time.perf_counter()
                records = await provider.add_memories_batch(scope, requests)
                elapsed = time.perf_counter() - started
                after_stats = controller.stats()
                after = _totals(after_stats)
                delta = {key: after[key] - before[key] for key in before}
                hits = await provider.search_memories(scope,
                    "Who owns synthetic project Atlas-0 and which service does it depend on?", top_k=3)
                outputs.append({
                    "mode": mode, "batch_size": 5, "repetition": repetition,
                    "ingestion_seconds": round(elapsed, 3),
                    "emails_per_minute": round(300 / max(elapsed, 0.001), 2),
                    "record_count": len(records), "retrieval_confirmed": bool(hits),
                    "request_delta": delta,
                    "endpoint_distribution": [
                        {"endpoint": row["endpoint"], "requests": row["requests"],
                         "successes": row["successes"], "throttles_last_60s": row["throttles_last_60s"]}
                        for row in after_stats
                    ],
                })
    finally:
        for provider, root in providers.values():
            await provider.close()
            if provider.confirm_handles_released():
                shutil.rmtree(root, ignore_errors=True)
    return outputs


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
    base = Path(tempfile.gettempdir()) / ("strands-adaptive-matched-" + uuid.uuid4().hex)
    base.mkdir(parents=True)
    try:
        results = await _run_pair(dict(os.environ), base)
        result = {"synthetic_emails_per_mode": 10, "results": results}
        output_path = Path(sys.argv[2]).resolve() if len(sys.argv) > 2 else None
        if output_path:
            output_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(result, separators=(",", ":")))
        return 0
    finally:
        try:
            base.rmdir()
        except OSError:
            pass


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
