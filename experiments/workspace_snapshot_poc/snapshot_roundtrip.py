"""Isolated, offline workspace snapshot prototype backed by SeaweedFS S3.

The source workspace must be quiesced before this script starts. It never
captures a provider directory while a memory provider process is open.
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import shutil
import sqlite3
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config


ROOT = Path(__file__).resolve().parents[2]


def sha(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def s3_client():
    return boto3.client("s3", endpoint_url=os.environ["SNAPSHOT_S3_ENDPOINT"],
        region_name=os.getenv("SNAPSHOT_S3_REGION", "us-east-1"),
        aws_access_key_id=os.environ["SNAPSHOT_S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["SNAPSHOT_S3_SECRET_KEY"],
        config=Config(s3={"addressing_style": "path"}, connect_timeout=4,
            read_timeout=30, retries={"max_attempts": 1}))


def ensure_bucket(client, bucket: str) -> None:
    if not any(item["Name"] == bucket for item in client.list_buckets().get("Buckets", [])):
        client.create_bucket(Bucket=bucket)


def stable_sqlite_backup(source: Path, destination: Path) -> None:
    src = sqlite3.connect(f"file:{source.resolve().as_posix()}?mode=ro", uri=True)
    dst = sqlite3.connect(destination)
    try:
        src.backup(dst)
        dst.execute("PRAGMA integrity_check")
        if dst.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise RuntimeError("SQLite backup failed integrity_check")
    finally:
        dst.close()
        src.close()


def copy_closed_tree(source: Path, stage: Path) -> None:
    def ignore(directory: str, names: list[str]) -> set[str]:
        return {name for name in names if name in {
            ".env", "write.log", "verify.log", "inspect.log", "postdelete.log",
        } or name.startswith(".env.")}
    shutil.copytree(source, stage, ignore=ignore)
    # Replace the copied app DB with SQLite's consistent backup API output.
    app_db = source / "application.sqlite3"
    if app_db.exists():
        stable_sqlite_backup(app_db, stage / "application.sqlite3")


def add_synthetic_checkpoint(workspace: Path, user_id: str, account_id: str) -> None:
    db = sqlite3.connect(workspace / "application.sqlite3")
    try:
        db.execute("CREATE TABLE IF NOT EXISTS snapshot_poc_checkpoints ("
            "user_id TEXT NOT NULL, account_id TEXT NOT NULL, provider TEXT NOT NULL, "
            "source_id TEXT NOT NULL, batch_cursor TEXT NOT NULL, PRIMARY KEY(user_id, account_id, provider, source_id))")
        db.execute("INSERT OR REPLACE INTO snapshot_poc_checkpoints VALUES(?,?,?,?,?)",
            (user_id, account_id, "cognee", "phase4a-alpha-source", "synthetic-batch-0007"))
        db.commit()
    finally:
        db.close()


def add_tracking_markers(workspace: Path, user_id: str, account_id: str) -> None:
    import sys
    sys.path.insert(0, str(ROOT / "src"))
    from app.integrations.live.operations import MemoryOperationJournal, content_digest, operation_id
    from app.integrations.live.tombstones import MemoryTombstones
    from app.models.memory import MemoryScope

    for provider, source, memory in (
        ("cognee", "phase4a-alpha-source", "snapshot-cognee-memory"),
        ("mem0", "phase4a-mem0-source", "snapshot-mem0-memory"),
    ):
        scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name=provider)
        provider_root = workspace / provider
        journal = MemoryOperationJournal(provider_root / "memory-operations.sqlite3")
        digest = content_digest(f"synthetic snapshot marker {provider}")
        op_id = operation_id(scope.namespace_key, "create", source, 1, digest)
        journal.begin(scope.namespace_key, op_id, kind="create", source_id=source,
                      memory_id=memory, version=1, digest=digest)
        journal.set_status(scope.namespace_key, op_id, "succeeded", memory_id=memory)
        tombstones = MemoryTombstones(provider_root / "memory-tombstones.sqlite3")
        tombstones.begin(scope.namespace_key, f"{provider}-synthetic-deleted-source")
        tombstones.finish(scope.namespace_key, f"{provider}-synthetic-deleted-source")


def make_manifest(workspace: Path, run_id: str) -> dict:
    files = []
    for path in sorted(workspace.rglob("*")):
        if path.is_file():
            rel = path.relative_to(workspace).as_posix()
            files.append({"path": rel, "size": path.stat().st_size, "sha256": sha(path)})
    return {"format": "strands-workspace-snapshot-poc-v1", "run_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(), "providers_quiesced": True,
        "python": "3.11", "components": {"cognee": "1.6.14", "mem0": "2.2.1",
            "qdrant_client": "1.21.0", "lancedb": "0.39.0", "ladybug": "0.15.3"},
        "files": files}


def verify_bundle(workspace: Path, manifest: dict) -> None:
    for entry in manifest["files"]:
        path = workspace / Path(entry["path"])
        if not path.is_file() or path.stat().st_size != entry["size"] or sha(path) != entry["sha256"]:
            raise RuntimeError(f"Snapshot content verification failed: {entry['path']}")


def verify_sqlite_markers(workspace: Path, user_id: str, account_id: str) -> None:
    with sqlite3.connect(workspace / "application.sqlite3") as db:
        row = db.execute("SELECT batch_cursor FROM snapshot_poc_checkpoints WHERE user_id=? AND account_id=? AND source_id=?",
            (user_id, account_id, "phase4a-alpha-source")).fetchone()
        if row != ("synthetic-batch-0007",):
            raise RuntimeError("Synthetic provider checkpoint did not survive restore")
    from app.integrations.live.operations import MemoryOperationJournal
    from app.integrations.live.tombstones import MemoryTombstones
    from app.models.memory import MemoryScope
    for provider in ("cognee", "mem0"):
        scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name=provider)
        store = workspace / provider
        tomb = MemoryTombstones(store / "memory-tombstones.sqlite3")
        if not tomb.contains(scope.namespace_key, f"{provider}-synthetic-deleted-source"):
            raise RuntimeError(f"{provider} deletion marker did not survive restore")
        op = MemoryOperationJournal(store / "memory-operations.sqlite3")
        expected_id = f"snapshot-{provider}-memory"
        if not any((op.get(scope.namespace_key, entry["operation_id"]) or {}).get("memory_id") == expected_id
                   for entry in _operation_rows(store / "memory-operations.sqlite3", scope.namespace_key)):
            raise RuntimeError(f"{provider} operation journal did not survive restore")


def _operation_rows(path: Path, namespace: str) -> list[dict]:
    with sqlite3.connect(path) as db:
        db.row_factory = sqlite3.Row
        return [dict(row) for row in db.execute(
            "SELECT operation_id FROM memory_operations WHERE namespace_key=?", (namespace,))]


def verify_native_files(workspace: Path) -> dict:
    import lancedb
    from qdrant_client import QdrantClient

    cognee = workspace / "cognee"
    lance = lancedb.connect(str(cognee / "vectors.lance.db"))
    lance_tables = lance.table_names()
    if not lance_tables:
        raise RuntimeError("Restored LanceDB has no tables")
    vector_rows = sum(lance.open_table(name).count_rows() for name in lance_tables
                      if "DocumentChunk" in name)
    if vector_rows <= 0:
        raise RuntimeError("Restored LanceDB has no email chunk vectors")
    graph = cognee / "system" / "databases" / "cognee_graph_ladybug"
    if not graph.is_file() or graph.stat().st_size == 0:
        raise RuntimeError("Restored Ladybug graph file is missing/empty")
    qdrant = QdrantClient(path=str(workspace / "mem0"))
    collections = qdrant.get_collections().collections
    if not collections:
        raise RuntimeError("Restored embedded Qdrant has no collections")
    qdrant_points = sum(qdrant.count(item.name, exact=True).count for item in collections)
    qdrant.close()
    return {"lancedb_tables": len(lance_tables), "lancedb_email_chunk_rows": vector_rows,
            "ladybug_graph_file_bytes": graph.stat().st_size,
            "qdrant_collections": len(collections), "qdrant_points": qdrant_points}


async def verify_live_provider_sources(workspace: Path, user_id: str,
                                       account_id: str) -> dict:
    from app.config import Settings
    from app.integrations.live.providers import CogneeMemoryProvider, Mem0MemoryProvider
    from app.models.memory import MemoryScope
    from qdrant_client import QdrantClient

    config_file = Path(os.getenv("PHASE4A_CONFIG_FILE", ROOT / ".env")).resolve()
    settings = Settings(_env_file=config_file, cognee_data_root=str(workspace / "cognee"),
                        mem0_qdrant_path=str(workspace / "mem0"))
    qdrant = QdrantClient(path=str(workspace / "mem0"))
    collections = qdrant.get_collections().collections
    qdrant.close()
    if not collections:
        raise RuntimeError("Restored Qdrant collection not found for Mem0")
    os.environ.update({"MEM0_QDRANT_PATH": str(workspace / "mem0"),
        "MEM0_COLLECTION": collections[0].name, "MEM0_DIR": str(workspace / "mem0" / ".mem0"),
        "MEM0_HISTORY_DB": str(workspace / "mem0" / "history.db"),
        "BEDROCK_MODEL_ID": settings.bedrock_llm_model_id,
        "BEDROCK_REGION": settings.aws_default_region,
        "TITAN_EMBEDDING_MODEL": settings.bedrock_embedding_model_id,
        "TITAN_REGION": settings.bedrock_embedding_region})
    cognee = await CogneeMemoryProvider.initialize(data_root=str(workspace / "cognee"), timeout=45,
        llm_api_key=settings.aws_bearer_token_bedrock.get_secret_value() if settings.aws_bearer_token_bedrock else None,
        embedding_api_key=settings.bedrock_embedding_api_key.get_secret_value() if settings.bedrock_embedding_api_key else None,
        llm_model=settings.bedrock_llm_model_id, llm_region=settings.aws_default_region,
        embedding_model=settings.bedrock_embedding_model_id, embedding_region=settings.bedrock_embedding_region)
    mem0 = Mem0MemoryProvider.from_env(timeout=45)
    try:
        cognee_scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name="cognee")
        mem0_scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name="mem0")
        cognee_rows = await cognee.list_memories(cognee_scope, limit=100)
        mem0_rows = await mem0.list_memories(mem0_scope, limit=100)
        cognee_hits = await cognee.search_memories(cognee_scope, "Synthetic reference ALPHA-742", top_k=10)
        mem0_hits = await mem0.search_memories(mem0_scope, "Synthetic reference", top_k=10)
        try:
            from cognee import SearchType
        except ImportError:
            from cognee.modules.search.types import SearchType
        graph_hits = await cognee._sdk.search(query_text="Project Juniper synthetic delivery status",
            query_type=SearchType.GRAPH_COMPLETION, datasets=[cognee._dataset(cognee_scope)],
            top_k=5, only_context=False, include_references=True)
        cognee_sources = sorted(str(item.metadata.get("source_id", "")) for item in cognee_rows)
        mem0_sources = sorted(str(item.metadata.get("source_id", "")) for item in mem0_rows)
        if "phase4a-alpha-source" not in cognee_sources:
            raise RuntimeError("Cognee source reference was not retained after restore")
        if "phase4a-mem0-source" not in mem0_sources:
            raise RuntimeError("Mem0 source reference was not retained after restore")
        if not any(hit.record.metadata.get("source_id") == "phase4a-alpha-source" for hit in cognee_hits):
            raise RuntimeError("Restored Cognee source is not searchable")
        if not any(hit.record.metadata.get("source_id") == "phase4a-mem0-source" for hit in mem0_hits):
            raise RuntimeError("Restored Mem0 source is not searchable")
        if not graph_hits:
            raise RuntimeError("Restored Cognee graph search returned no results")
        return {"cognee_sources": cognee_sources, "mem0_sources": mem0_sources,
                "cognee_search_hits": len(cognee_hits), "mem0_search_hits": len(mem0_hits),
                "cognee_graph_search_hits": len(graph_hits)}
    finally:
        await cognee.close()
        await mem0.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--source-quiesced", action="store_true",
        help="Required assertion: all provider/app writers have stopped and their handles are closed.")
    args = parser.parse_args()
    if not args.source_quiesced:
        raise SystemExit("Refusing to snapshot without --source-quiesced")
    source = args.source.resolve()
    state = json.loads((source / "state.json").read_text(encoding="utf-8"))
    run_id = hashlib.sha256(os.urandom(32)).hexdigest()[:16]
    experiment = ROOT / "data" / "native" / "workspace-snapshot-poc" / run_id
    stage = experiment / "stage" / "workspace"
    restored = experiment / "restore" / "workspace"
    experiment.mkdir(parents=True, exist_ok=False)
    copy_closed_tree(source, stage)
    add_synthetic_checkpoint(stage, state["user_id"], state["account_id"])
    add_tracking_markers(stage, state["user_id"], state["account_id"])
    manifest = make_manifest(stage, run_id)
    (stage / "snapshot-manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    artifact_key = f"snapshot-poc/{run_id}/artifacts/attachment.txt"
    unrelated_key = f"snapshot-poc/unrelated/{run_id}.txt"
    artifact_content = b"Synthetic attachment: batch 7, account-scoped archive fixture."
    client = s3_client()
    bucket = os.getenv("SNAPSHOT_S3_BUCKET", "strands-workspace-snapshots-poc")
    ensure_bucket(client, bucket)
    client.put_object(Bucket=bucket, Key=artifact_key, Body=artifact_content,
                      ContentType="text/plain", Metadata={"synthetic": "true", "source-id": "snapshot-artifact-7"})
    client.put_object(Bucket=bucket, Key=unrelated_key, Body=b"keep unrelated synthetic object")
    artifacts = stage / "seaweedfs-objects" / artifact_key
    artifacts.parent.mkdir(parents=True)
    artifacts.write_bytes(artifact_content)
    artifact_meta = {"bucket": bucket, "key": artifact_key, "sha256": hashlib.sha256(artifact_content).hexdigest(),
                     "content_type": "text/plain", "metadata": {"synthetic": "true", "source-id": "snapshot-artifact-7"}}
    manifest["seaweedfs_objects"] = [artifact_meta]
    (stage / "snapshot-manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    bundle = experiment / "workspace.zip"
    with zipfile.ZipFile(bundle, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
        for file in sorted(stage.rglob("*")):
            if file.is_file():
                archive.write(file, file.relative_to(stage).as_posix())
    object_key = f"snapshots/synthetic/{run_id}/workspace.zip"
    client.upload_file(str(bundle), bucket, object_key, ExtraArgs={"ContentType": "application/zip"})
    client.delete_object(Bucket=bucket, Key=artifact_key)
    restored.parent.mkdir(parents=True, exist_ok=True)
    downloaded = experiment / "downloaded.zip"
    client.download_file(bucket, object_key, str(downloaded))
    if sha(bundle) != sha(downloaded):
        raise RuntimeError("SeaweedFS archive checksum mismatch")
    with zipfile.ZipFile(downloaded) as archive:
        archive.extractall(restored)
    restored_manifest = json.loads((restored / "snapshot-manifest.json").read_text(encoding="utf-8"))
    verify_bundle(restored, restored_manifest)
    verify_sqlite_markers(restored, state["user_id"], state["account_id"])
    native = verify_native_files(restored)
    provider_sources = asyncio.run(verify_live_provider_sources(
        restored, state["user_id"], state["account_id"]))
    for entry in restored_manifest["seaweedfs_objects"]:
        body = (restored / "seaweedfs-objects" / entry["key"]).read_bytes()
        if hashlib.sha256(body).hexdigest() != entry["sha256"]:
            raise RuntimeError("SeaweedFS artifact checksum mismatch in restored archive")
        client.put_object(Bucket=entry["bucket"], Key=entry["key"], Body=body,
                          ContentType=entry["content_type"], Metadata=entry["metadata"])
        check = client.get_object(Bucket=entry["bucket"], Key=entry["key"])['Body'].read()
        if check != body:
            raise RuntimeError("Restored SeaweedFS attachment content mismatch")
    unrelated = client.get_object(Bucket=bucket, Key=unrelated_key)["Body"].read()
    if unrelated != b"keep unrelated synthetic object":
        raise RuntimeError("Snapshot restore modified an unrelated object")
    print(json.dumps({"result": "LIVE VERIFIED", "run_id": run_id, "seaweedfs_archive_key": object_key,
        "archive_bytes": bundle.stat().st_size, "tracked_files": len(restored_manifest["files"]),
        "components": native, "restored_provider_sources": provider_sources,
        "checkpoint": "synthetic-batch-0007", "tombstones": "both providers",
        "operation_journals": "both providers", "artifact_roundtrip": True,
        "unrelated_artifact_preserved": True, "workspace": str(restored)}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
