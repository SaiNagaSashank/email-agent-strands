"""Controlled 4-mode live benchmark in a quiet Bedrock window (isolated temp data).

Compares:
A. baseline (no adaptive Bedrock balancing, 1 Cognee worker)
B. adaptive_single (adaptive Bedrock balancing, 1 Cognee worker)
C. adaptive_parallel_2 (adaptive Bedrock balancing, 2 extraction workers)
D. adaptive_parallel_2_reader (adaptive Bedrock balancing, 2 extraction workers + dedicated retrieval)
"""

from __future__ import annotations

import asyncio
import json
import shutil
import statistics
import tempfile
import time
from dataclasses import replace
from pathlib import Path

from app.config import get_settings
from app.integrations.live.cognee_parallel import CogneeParallelCoordinator, HostResourceGuard
from app.integrations.live.worker import CogneeSubprocessProvider, CogneeWorkerConfig
from app.models.memory import MemoryCreateRequest, MemoryScope


def _dataset() -> list[MemoryCreateRequest]:
    return [
        MemoryCreateRequest(
            content="From: alice@acme.test\nSubject: Helios Phase 1\nAlice assigned Bob to lead Helios SeaweedFS migration.",
            metadata={"source_id": "m1"},
        ),
        MemoryCreateRequest(
            content="From: bob@acme.test\nSubject: Helios Cutover\nBob scheduled Helios cutover for Friday with Carol.",
            metadata={"source_id": "m2"},
        ),
        MemoryCreateRequest(
            content="From: carol@acme.test\nSubject: Helios Keys\nCarol verified SeaweedFS bucket encryption keys for Helios.",
            metadata={"source_id": "m3"},
        ),
        MemoryCreateRequest(
            content="From: dave@acme.test\nSubject: Helios Budget\nDave approved the Q4 Helios infrastructure budget.",
            metadata={"source_id": "m4"},
        ),
    ]


async def _run_mode(mode: str, root: Path) -> dict[str, object]:
    settings = get_settings()
    llm_key = settings.aws_bearer_token_bedrock.get_secret_value() if settings.aws_bearer_token_bedrock else None
    emb_key = settings.bedrock_embedding_api_key.get_secret_value() if settings.bedrock_embedding_api_key else None
    if not llm_key or not emb_key:
        raise RuntimeError("Bedrock credentials required for live benchmark")

    data_root = str(root / mode / "cognee")
    ctrl_db = str(root / mode / "bedrock_ctrl.sqlite3")
    cfg = CogneeWorkerConfig(
        data_root=data_root,
        llm_api_key=llm_key,
        embedding_api_key=emb_key,
        llm_model=settings.bedrock_llm_model_id,
        llm_region=settings.aws_default_region,
        embedding_model=settings.bedrock_embedding_model_id,
        embedding_region=settings.bedrock_embedding_region,
        extraction_api_key=(
            settings.bedrock_extraction_api_key.get_secret_value()
            if settings.bedrock_extraction_api_key
            else None
        ),
        extraction_model=settings.bedrock_extraction_model,
        extraction_region=settings.bedrock_extraction_region,
        secondary_embedding_api_key=(
            settings.bedrock_secondary_embedding_api_key.get_secret_value()
            if settings.bedrock_secondary_embedding_api_key
            else None
        ),
        secondary_embedding_model=settings.bedrock_secondary_embedding_model,
        secondary_embedding_region=settings.bedrock_secondary_embedding_region,
        load_balancing_enabled=(mode != "A_baseline"),
        controller_database=ctrl_db,
        endpoint_max_inflight=settings.bedrock_endpoint_max_inflight,
        timeout=240.0,
    )
    writer = CogneeSubprocessProvider(cfg)
    coord = CogneeParallelCoordinator(
        writer,
        reader_factory=lambda r: CogneeSubprocessProvider(replace(cfg, data_root=r)),
        parallel_enabled=(mode in ("C_adaptive_2ext", "D_adaptive_2ext_reader")),
        extraction_workers=2 if mode in ("C_adaptive_2ext", "D_adaptive_2ext_reader") else 1,
        dedicated_retrieval_worker=(mode == "D_adaptive_2ext_reader"),
        min_available_ram_mb=128,
    )
    scope = MemoryScope.create(user_id="bench", account_id=mode, provider_name="cognee")
    emails = _dataset()
    ram0 = HostResourceGuard.sample()
    t0 = time.perf_counter()
    await coord.start()
    try:
        await coord.add_memories_batch(scope, emails[:1])
        pub_ms = None
        if mode == "D_adaptive_2ext_reader":
            tp = time.perf_counter()
            await coord.publish_read_store()
            pub_ms = round((time.perf_counter() - tp) * 1000.0, 1)

        ret_ms: list[float] = []

        async def _reads() -> None:
            for q in ("Helios", "Alice"):
                rt = time.perf_counter()
                await coord.search_memories(scope, q, top_k=3)
                ret_ms.append((time.perf_counter() - rt) * 1000.0)
                await asyncio.sleep(0.2)

        ti = time.perf_counter()
        if mode == "D_adaptive_2ext_reader":
            await asyncio.gather(coord.add_memories_batch(scope, emails[1:]), _reads())
            tp2 = time.perf_counter()
            await coord.publish_read_store()
            pub_ms = round((time.perf_counter() - tp2) * 1000.0, 1)
        else:
            await coord.add_memories_batch(scope, emails[1:])
        ing_s = time.perf_counter() - ti

        qt = time.perf_counter()
        hits = await coord.search_memories(scope, "Who is leading Helios with Carol?", top_k=5)
        cross_ms = round((time.perf_counter() - qt) * 1000.0, 1)
        listed = await coord.list_memories(scope, limit=50)
        ram1 = HostResourceGuard.sample()
        disk_mb = round(sum(p.stat().st_size for p in Path(data_root).rglob("*") if p.is_file()) / (1024 * 1024), 2)
        return {
            "mode": mode,
            "ingestion_s": round(ing_s, 2),
            "emails_per_min": round((len(emails[1:]) / max(0.01, ing_s)) * 60.0, 2),
            "concurrent_retrieval_p95_ms": round(max(ret_ms), 1) if ret_ms else None,
            "publish_ms": pub_ms,
            "cross_query_ms": cross_ms,
            "cross_hits": len(hits),
            "stored_records": len(listed),
            "disk_mb": disk_mb,
            "avail_ram_before_mb": ram0.available_ram_mb,
            "avail_ram_after_mb": ram1.available_ram_mb,
            "total_s": round(time.perf_counter() - t0, 2),
        }
    finally:
        await coord.close()


async def main() -> None:
    tmp = Path(tempfile.mkdtemp(prefix="final_bench_"))
    try:
        out = []
        for mode in ("A_baseline", "B_adaptive_1w", "C_adaptive_2ext", "D_adaptive_2ext_reader"):
            out.append(await _run_mode(mode, tmp))
        print(json.dumps(out, indent=2))
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    asyncio.run(main())
