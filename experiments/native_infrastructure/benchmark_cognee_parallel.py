"""Isolated synthetic benchmark comparing 1 worker, 2 workers, and 2 workers + dedicated retrieval.

Uses a temporary isolated directory and synthetic emails only. Does NOT touch
any live database or canonical application files.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
import statistics
import tempfile
import time
from pathlib import Path

from app.config import get_settings
from app.integrations.live.cognee_parallel import CogneeParallelCoordinator, HostResourceGuard
from app.integrations.live.worker import CogneeSubprocessProvider, CogneeWorkerConfig
from app.models.memory import MemoryCreateRequest, MemoryScope


def _synthetic_emails() -> list[MemoryCreateRequest]:
    return [
        MemoryCreateRequest(
            content=(
                "From: alice@acme.test\nSubject: Project Helios Architecture\n"
                "Alice assigned Bob to lead the Helios migration to SeaweedFS."
            ),
            metadata={"source_id": "syn_1"},
        ),
        MemoryCreateRequest(
            content=(
                "From: bob@acme.test\nSubject: Helios Deadline Update\n"
                "Bob confirmed the Helios migration cutover is scheduled for Friday with Carol."
            ),
            metadata={"source_id": "syn_2"},
        ),
        MemoryCreateRequest(
            content=(
                "From: carol@acme.test\nSubject: SeaweedFS Bucket Verification\n"
                "Carol verified the Helios SeaweedFS bucket replication and encryption keys."
            ),
            metadata={"source_id": "syn_3"},
        ),
        MemoryCreateRequest(
            content=(
                "From: dave@acme.test\nSubject: Weekly Sync Notes\n"
                "Dave summarized Q4 budget approval for Project Helios."
            ),
            metadata={"source_id": "syn_4"},
        ),
    ]


async def _run_case(mode: str, work_dir: Path) -> dict[str, object]:
    settings = get_settings()
    llm_key = settings.aws_bearer_token_bedrock.get_secret_value() if settings.aws_bearer_token_bedrock else None
    emb_key = settings.bedrock_embedding_api_key.get_secret_value() if settings.bedrock_embedding_api_key else None
    if not llm_key or not emb_key:
        raise RuntimeError("Bedrock credentials required in environment/.env for live benchmark")

    data_root = str(work_dir / mode / "cognee")
    cfg = CogneeWorkerConfig(
        data_root=data_root,
        llm_api_key=llm_key,
        embedding_api_key=emb_key,
        llm_model=settings.bedrock_llm_model_id,
        llm_region=settings.aws_default_region,
        embedding_model=settings.bedrock_embedding_model_id,
        embedding_region=settings.bedrock_embedding_region,
        timeout=180.0,
    )
    writer = CogneeSubprocessProvider(cfg)
    coord = CogneeParallelCoordinator(
        writer,
        reader_factory=lambda r: CogneeSubprocessProvider(
            CogneeWorkerConfig(
                data_root=r,
                llm_api_key=llm_key,
                embedding_api_key=emb_key,
                llm_model=cfg.llm_model,
                llm_region=cfg.llm_region,
                embedding_model=cfg.embedding_model,
                embedding_region=cfg.embedding_region,
                timeout=cfg.timeout,
            )
        ),
        parallel_enabled=(mode != "single_worker"),
        extraction_workers=(1 if mode == "single_worker" else 2),
        dedicated_retrieval_worker=(mode == "parallel_with_reader"),
        min_available_ram_mb=256,
    )
    scope = MemoryScope.create(user_id="bench_u", account_id=f"bench_{mode}", provider_name="cognee")
    emails = _synthetic_emails()

    ram_before = HostResourceGuard.sample()
    t0 = time.perf_counter()
    await coord.start()
    try:
        # Seed initial item + publish read store for concurrent retrieval test
        await coord.add_memories_batch(scope, emails[:1])
        if mode == "parallel_with_reader":
            await coord.publish_read_store()

        retrieval_latencies_ms: list[float] = []

        async def _probe_reads() -> None:
            for q in ("Helios", "Alice"):
                rt0 = time.perf_counter()
                await coord.search_memories(scope, q, top_k=3)
                retrieval_latencies_ms.append((time.perf_counter() - rt0) * 1000.0)
                await asyncio.sleep(0.2)

        t_ing = time.perf_counter()
        if mode == "parallel_with_reader":
            await asyncio.gather(
                coord.add_memories_batch(scope, emails[1:]),
                _probe_reads(),
            )
            await coord.publish_read_store()
        else:
            await coord.add_memories_batch(scope, emails[1:])
        ing_s = time.perf_counter() - t_ing

        # Cross-worker relationship query (Alice -> Bob -> Carol)
        qt0 = time.perf_counter()
        cross_hits = await coord.search_memories(scope, "Who is leading Helios migration with Carol?", top_k=5)
        cross_ms = (time.perf_counter() - qt0) * 1000.0
        listed = await coord.list_memories(scope, limit=100)
        ram_after = HostResourceGuard.sample()

        disk_bytes = sum(p.stat().st_size for p in Path(data_root).rglob("*") if p.is_file())
        return {
            "mode": mode,
            "emails": len(emails),
            "ingestion_s": round(ing_s, 2),
            "emails_per_min": round((len(emails[1:]) / max(0.01, ing_s)) * 60.0, 2),
            "concurrent_retrieval_p50_ms": round(statistics.median(retrieval_latencies_ms), 1) if retrieval_latencies_ms else None,
            "cross_worker_query_ms": round(cross_ms, 1),
            "cross_worker_hits": len(cross_hits),
            "stored_records": len(listed),
            "disk_mb": round(disk_bytes / (1024 * 1024), 2),
            "host_avail_ram_before_mb": ram_before.available_ram_mb,
            "host_avail_ram_after_mb": ram_after.available_ram_mb,
            "total_s": round(time.perf_counter() - t0, 2),
        }
    finally:
        await coord.close()


async def main() -> None:
    tmp = Path(tempfile.mkdtemp(prefix="cognee_par_bench_"))
    try:
        report = []
        for mode in ("single_worker", "parallel_2_workers", "parallel_with_reader"):
            report.append(await _run_case(mode, tmp))
        print(json.dumps({"host": HostResourceGuard.sample().__dict__, "results": report}, indent=2))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    asyncio.run(main())
