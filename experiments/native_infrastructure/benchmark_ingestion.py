"""Live ingestion benchmark for Cognee, Mem0, and SeaweedFS (synthetic batches).

Measures p50, p95, throughput, failure count, retry count, and per-stage timings
across configurable batch sizes (e.g. 10, 50, 100 emails). Never touches real Gmail.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path

from app.config import AppEnvironment, Settings, load_settings
from app.integrations.live.ingestion import (
    EmailAttachmentInput,
    EmailBatch,
    EmailInput,
    EmailMemoryIngestor,
)
from app.integrations.live.providers import CogneeMemoryProvider, Mem0MemoryProvider
from app.integrations.live.storage import SeaweedFSObjectStorage
from app.models.memory import MemoryScope

REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_emails(count: int, run_id: str) -> list[EmailInput]:
    now = datetime.now(timezone.utc).isoformat()
    out: list[EmailInput] = []
    for i in range(count):
        out.append(
            EmailInput(
                message_id=f"{run_id}_msg_{i:04d}",
                thread_id=f"{run_id}_thr_{i // 2:04d}",
                subject=f"[{run_id}] Quarterly Infra Update #{i}",
                sender=f"team-{i % 5}@enterprise.example",
                sent_at=now,
                body=(
                    f"Update #{i} for {run_id}: Service tier-{i % 3} in us-east-1 uses "
                    f"Bedrock Nemotron 120B and ap-south-1 Titan V2 embeddings with "
                    f"retention window {30 + (i % 60)} days and SeaweedFS bucket quota {10 + i} GB."
                ),
                attachments=(
                    EmailAttachmentInput(
                        attachment_id=f"{run_id}_att_{i:04d}",
                        filename=f"report-{i}.txt",
                        data=f"attachment-payload-{run_id}-{i}".encode("utf-8"),
                        content_type="text/plain",
                    ),
                ),
            )
        )
    return out


async def run_benchmark(args: argparse.Namespace) -> None:
    base = load_settings()
    s3_cfg = json.loads(Path(args.s3_config).read_text(encoding="utf-8"))
    cred = s3_cfg["identities"][0]["credentials"][0]
    root = REPO_ROOT / "data" / "native" / "benchmarks" / args.run_id
    if root.exists():
        shutil.rmtree(root, ignore_errors=True)
    root.mkdir(parents=True, exist_ok=True)

    import boto3
    s3 = boto3.client(
        "s3",
        endpoint_url=args.endpoint,
        aws_access_key_id=cred["accessKey"],
        aws_secret_access_key=cred["secretKey"],
        region_name="us-east-1",
    )
    if args.bucket not in [b["Name"] for b in s3.list_buckets().get("Buckets", [])]:
        s3.create_bucket(Bucket=args.bucket)
    storage = SeaweedFSObjectStorage(s3, args.bucket)

    os.environ.update({
        "BEDROCK_MODEL_ID": base.bedrock_llm_model_id,
        "BEDROCK_REGION": base.aws_default_region,
        "TITAN_EMBEDDING_MODEL": base.bedrock_embedding_model_id,
        "TITAN_REGION": base.bedrock_embedding_region,
        "MEM0_QDRANT_PATH": str(root / "mem0-qdrant"),
        "MEM0_COLLECTION": f"bench_{args.run_id.lower()}",
        "MEM0_DIR": str(root / "mem0-qdrant" / ".mem0"),
        "MEM0_HISTORY_DB": str(root / "mem0-qdrant" / "history.db"),
    })
    if base.aws_bearer_token_bedrock:
        os.environ["AWS_BEARER_TOKEN_BEDROCK"] = base.aws_bearer_token_bedrock.get_secret_value()

    providers = {}
    if "cognee" in args.providers:
        providers["cognee"] = await CogneeMemoryProvider.initialize(
            data_root=str(root / "cognee"),
            llm_api_key=base.aws_bearer_token_bedrock.get_secret_value() if base.aws_bearer_token_bedrock else None,
            embedding_api_key=base.bedrock_embedding_api_key.get_secret_value() if base.bedrock_embedding_api_key else None,
            llm_model=base.bedrock_llm_model_id,
            llm_region=base.aws_default_region,
            embedding_model=base.bedrock_embedding_model_id,
            embedding_region=base.bedrock_embedding_region,
            timeout=180.0,
        )
    if "mem0" in args.providers:
        providers["mem0"] = Mem0MemoryProvider.from_env(timeout=120.0)

    results: dict[str, object] = {"run_id": args.run_id, "benchmarks": []}
    for prov_name, prov in providers.items():
        for size in args.sizes:
            ingestor = EmailMemoryIngestor(
                ledger_path=root / f"ledger_{prov_name}_{size}.sqlite3",
                storage=storage,
                providers={prov_name: prov},
                timeout=180.0,
            )
            emails = _make_emails(size, f"{args.run_id}_{prov_name}_{size}")
            scope = MemoryScope.create(
                user_id="bench_user", account_id=f"bench_{prov_name}_{size}", provider_name=prov_name
            )
            chunk_size = max(1, min(args.chunk_size, size))
            t0 = time.perf_counter()
            failures = 0
            for start in range(0, len(emails), chunk_size):
                chunk = tuple(emails[start : start + chunk_size])
                batch = EmailBatch(
                    account_id=scope.account_id,
                    messages=chunk,
                    next_cursor=str(start + len(chunk)),
                    complete=(start + len(chunk) >= len(emails)),
                )
                try:
                    await ingestor.ingest(user_id="bench_user", scope=scope, batch=batch)
                except Exception as exc:
                    failures += 1
                    print(f"BATCH_ERROR provider={prov_name} size={size} start={start}: {type(exc).__name__}: {exc}")
            wall_ms = (time.perf_counter() - t0) * 1000.0
            summary = ingestor.metrics.summarize(prov_name).to_dict()
            summary["requested_emails"] = size
            summary["wall_ms"] = round(wall_ms, 2)
            summary["batch_exceptions"] = failures
            results["benchmarks"].append(summary)  # type: ignore[union-attr]
            print(f"BENCHMARK_DONE provider={prov_name} size={size} wall_ms={round(wall_ms, 1)} summary={json.dumps(summary)}")

    for prov in providers.values():
        close = getattr(prov, "close", None)
        if close:
            await close()
    await storage.close()
    (root / "benchmark_results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    print("BENCHMARK_OUTPUT_FILE:", root / "benchmark_results.json")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--run-id", default="Bench1")
    parser.add_argument("--sizes", nargs="+", type=int, default=[10, 50, 100])
    parser.add_argument("--chunk-size", type=int, default=5)
    parser.add_argument("--providers", nargs="+", default=["cognee", "mem0"])
    parser.add_argument("--endpoint", default="http://127.0.0.1:18333")
    parser.add_argument("--bucket", default="strands-bench-bucket")
    parser.add_argument("--s3-config", default="data/native/seaweedfs-s3.json")
    asyncio.run(run_benchmark(parser.parse_args()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
