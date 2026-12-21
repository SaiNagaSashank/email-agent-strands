"""Live two-account Cognee isolation test with per-dataset Ladybug and Qdrant stores.

Run each phase in a fresh process with the same --run-id:
  create       ingest and graph two synthetic account datasets
  verify       after process restart, test retrieval, update A, delete B
  verify-state after another process restart, check update/delete persistence
  cleanup      remove only this run's datasets and per-dataset stores
"""
from __future__ import annotations

import argparse
import asyncio
import json
import os
import uuid
from pathlib import Path
from typing import Any

from dotenv import dotenv_values


def result_text(value: Any) -> str:
    if hasattr(value, "model_dump"):
        value = value.model_dump(mode="json")
    return json.dumps(value, ensure_ascii=False, default=str).lower()


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("create", "verify", "verify-state", "cleanup"))
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()
    run_id = args.run_id or uuid.uuid4().hex[:8]
    run_id = run_id.lower()
    if not run_id.isalnum() or len(run_id) > 24:
        raise SystemExit("run-id must contain 1-24 letters or digits")

    worktree = Path(__file__).resolve().parents[2]
    repo = worktree.parents[1]
    native = worktree / ".tools/native"
    state_dir = native / "cognee-isolation-runs" / run_id
    state_dir.mkdir(parents=True, exist_ok=True)
    state_path = state_dir / "state.json"
    env = dotenv_values(repo / ".env")
    secrets = [str(env.get("AWS_BEARER_TOKEN_BEDROCK") or ""), str(env.get("BEDROCK_EMBEDDING_API_KEY") or "")]
    dataset_names = [f"isolation_{run_id}_acct_a", f"isolation_{run_id}_acct_b"]
    original = [
        "Synthetic private account A. Dr Mira Shah coordinates Project Cedar. "
        "The Cedar architecture review is Tuesday at 14:00 UTC. After the review, "
        f"account A must send private phrase Falcon-A-{run_id} to the Cedar launch team.",
        "Synthetic private account B. Dr Mira Shah coordinates Project Maple. "
        "The Maple billing audit is Thursday at 16:00 UTC. After the audit, "
        f"account B must send private phrase Harbor-B-{run_id} to the Maple finance team.",
    ]
    updated_a = (
        "Synthetic private account A. Dr Mira Shah coordinates Project Cedar. "
        "The Cedar architecture review moved to Wednesday at 10:30 UTC. After the review, "
        f"account A must send private phrase Falcon-A-UPDATED-{run_id} to the Cedar launch team."
    )
    os.environ.update({
        "COGNEE_ENV_FILE": str(state_dir / ".env"),
        "COGNEE_LOG_FILE": "false",
        "ENABLE_BACKEND_ACCESS_CONTROL": "true",
        "DB_PROVIDER": "sqlite",
        "DB_PATH": str(state_dir / "db"),
        "DB_NAME": f"isolation_{run_id}",
        "SYSTEM_ROOT_DIRECTORY": str(state_dir / "system"),
        "DATA_ROOT_DIRECTORY": str(state_dir / "data"),
        "GRAPH_DATABASE_PROVIDER": "ladybug",
        "GRAPH_DATASET_DATABASE_HANDLER": "ladybug",
        "GRAPH_DATABASE_SUBPROCESS_ENABLED": "false",
        "VECTOR_DB_PROVIDER": "qdrant",
        "VECTOR_DB_URL": "http://127.0.0.1:16333",
        "VECTOR_DB_KEY": "",
        "VECTOR_DB_NAME": f"isolation_{run_id}",
        "VECTOR_DB_SUBPROCESS_ENABLED": "false",
        "VECTOR_DATASET_DATABASE_HANDLER": "qdrant",
        "LLM_PROVIDER": "bedrock",
        "LLM_MODEL": "bedrock/nvidia.nemotron-super-3-120b",
        "LLM_API_KEY": secrets[0],
        "LLM_ARGS": '{"aws_region_name":"us-east-1","num_retries":0}',
        "LLM_MAX_COMPLETION_TOKENS": "512",
        "EMBEDDING_PROVIDER": "bedrock",
        "EMBEDDING_MODEL": "bedrock/amazon.titan-embed-text-v2:0",
        "EMBEDDING_API_KEY": secrets[1],
        "EMBEDDING_AWS_REGION": "ap-south-1",
        "EMBEDDING_DIMENSIONS": "1024",
        "EMBEDDING_BATCH_SIZE": "1",
        "AWS_REGION": "us-east-1",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_BEARER_TOKEN_BEDROCK": secrets[0],
        "TELEMETRY_DISABLED": "1",
        "LITELLM_LOCAL_MODEL_COST_MAP": "True",
    })

    report: dict[str, Any] = {
        "run_id": run_id,
        "phase": args.phase,
        "configuration": "Cognee 1.4.2, backend ACL on, Ladybug dataset graph, Qdrant dataset vector",
    }
    try:
        import litellm

        original_aembedding = litellm.aembedding

        async def routed_embedding(*call_args, **kwargs):
            if kwargs.get("model") == "bedrock/amazon.titan-embed-text-v2:0":
                kwargs["aws_region_name"] = "ap-south-1"
                kwargs["num_retries"] = 0
            return await original_aembedding(*call_args, **kwargs)

        litellm.aembedding = routed_embedding
        import cognee
        import cognee_community_vector_adapter_qdrant.register  # noqa: F401
        from qdrant_client import AsyncQdrantClient, models
        from cognee.modules.data.methods.get_dataset_data import get_dataset_data
        from cognee.modules.data.methods.get_dataset_databases import get_dataset_databases

        if args.phase == "create":
            if state_path.exists():
                raise RuntimeError(f"run state already exists: {state_path}")
            added = []
            for name, text in zip(dataset_names, original):
                add_result = await cognee.add(text, dataset_name=name, data_cache=False)
                await cognee.cognify(datasets=[name], data_cache=False)
                added.append({"name": name, "dataset_id": str(add_result.dataset_id)})
            rows = await cognee.datasets.list_datasets()
            found = {row.name: row for row in rows if row.name in dataset_names}
            if set(found) != set(dataset_names):
                raise RuntimeError("Cognee did not create both account datasets")
            databases = []
            for name in dataset_names:
                dataset = found[name]
                database = next((d for d in await get_dataset_databases() if d.dataset_id == dataset.id), None)
                if database is None:
                    raise RuntimeError(f"Cognee did not create per-dataset stores for {name}")
                databases.append({
                    "dataset_id": str(dataset.id),
                    "graph_database_name": database.graph_database_name,
                    "vector_database_name": database.vector_database_name,
                })
            if (databases[0]["graph_database_name"] == databases[1]["graph_database_name"]
                    or databases[0]["vector_database_name"] == databases[1]["vector_database_name"]):
                raise RuntimeError("Dataset handler assigned a shared graph or vector namespace")
            state_path.write_text(json.dumps({
                "run_id": run_id,
                "datasets": added,
                "stores": databases,
                "phase": "created",
            }, indent=2), encoding="utf-8")
            report.update({"status": "CREATED", "isolated_store_names": databases})

        elif args.phase == "verify":
            state = json.loads(state_path.read_text(encoding="utf-8"))
            if state.get("phase") != "created":
                raise RuntimeError(f"expected created state, found {state.get('phase')}")
            names = [item["name"] for item in state["datasets"]]
            from cognee.modules.search.types import SearchType

            # Distinct semantic query, shared-entity graph traversal, and ordinary account switching.
            query_pairs = [
                (names[0], SearchType.CHUNKS, f"Falcon-A-{run_id}", "falcon-a", "harbor-b"),
                (names[1], SearchType.CHUNKS, f"Harbor-B-{run_id}", "harbor-b", "falcon-a"),
                (names[0], SearchType.GRAPH_COMPLETION, "What follow-up did Dr Mira Shah request after the Cedar review?", "falcon-a", "harbor-b"),
                (names[1], SearchType.GRAPH_COMPLETION, "What follow-up did Dr Mira Shah request after the Maple audit?", "harbor-b", "falcon-a"),
                (names[0], SearchType.GRAPH_COMPLETION, "What is Dr Mira Shah's next meeting and project?", "cedar", "maple"),
                (names[1], SearchType.GRAPH_COMPLETION, "What is Dr Mira Shah's next meeting and project?", "maple", "cedar"),
            ]
            results = []
            for name, kind, query, wanted, forbidden in query_pairs:
                result = await cognee.search(
                    query, query_type=kind, datasets=[name], top_k=5, only_context=True,
                )
                rendered = result_text(result)
                if wanted not in rendered or forbidden in rendered:
                    raise RuntimeError(f"scoped {kind.value} retrieval failed for {name}: expected {wanted}, forbidden {forbidden}")
                results.append({"dataset": name, "type": kind.value, "own_marker": True, "other_marker_absent": True})

            # Run independent account retrieval concurrently; each context must remain isolated.
            async def scoped_search(name: str, query: str, own: str, other: str) -> dict:
                value = await cognee.search(query, query_type=SearchType.GRAPH_COMPLETION,
                                            datasets=[name], top_k=5, only_context=True)
                rendered = result_text(value)
                if own not in rendered or other in rendered:
                    raise RuntimeError(f"concurrent scoped retrieval leaked across account dataset {name}")
                return {"dataset": name, "own_marker": True, "other_marker_absent": True}

            concurrent = await asyncio.gather(
                scoped_search(names[0], "What Cedar follow-up was requested?", "falcon-a", "harbor-b"),
                scoped_search(names[1], "What Maple follow-up was requested?", "harbor-b", "falcon-a"),
            )

            # Verify Qdrant namespace filtering directly, before changing the two datasets.
            qclient = AsyncQdrantClient(url="http://127.0.0.1:16333")
            try:
                for index, store in enumerate(state["stores"]):
                    points, _ = await qclient.scroll(
                        collection_name="DocumentChunk_text",
                        scroll_filter=models.Filter(must=[models.FieldCondition(
                            key="database_name", match=models.MatchValue(value=store["vector_database_name"]),
                        )]),
                        limit=100, with_payload=True,
                    )
                    payload = " ".join(json.dumps(point.payload or {}) for point in points).lower()
                    own, other = ("falcon-a", "harbor-b") if index == 0 else ("harbor-b", "falcon-a")
                    if own not in payload or other in payload:
                        raise RuntimeError(f"direct Qdrant database_name filter leaked or missed {dataset_names[index]}")
            finally:
                await qclient.close()

            # Update only account A, then delete only account B's data.
            rows = {row.name: row for row in await cognee.datasets.list_datasets() if row.name in names}
            data_a = await get_dataset_data(rows[names[0]].id)
            data_b = await get_dataset_data(rows[names[1]].id)
            if len(data_a) != 1 or len(data_b) != 1:
                raise RuntimeError("Unexpected synthetic source item count before update/delete")
            await cognee.update(data_id=data_a[0].id, data=updated_a, dataset_id=rows[names[0]].id, data_cache=False)
            await cognee.datasets.delete_data(dataset_id=rows[names[1]].id, data_id=data_b[0].id)
            state["phase"] = "mutated"
            state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")
            report.update({
                "status": "LIVE VERIFIED",
                "retrieval_modes": results,
                "concurrent_scoped_searches": concurrent,
                "qdrant_dataset_namespaces_isolated": True,
                "account_a_update_applied": True,
                "account_b_data_deleted": True,
                "restart_before_retrieval": True,
            })

        elif args.phase == "verify-state":
            state = json.loads(state_path.read_text(encoding="utf-8"))
            if state.get("phase") != "mutated":
                raise RuntimeError(f"expected mutated state, found {state.get('phase')}")
            names = [item["name"] for item in state["datasets"]]
            from cognee.modules.search.types import SearchType

            a = await cognee.search(
                "When is the Cedar review and what is the updated follow-up phrase?",
                query_type=SearchType.CHUNKS, datasets=[names[0]], top_k=5,
            )
            a_text = result_text(a)
            if "wednesday" not in a_text or "falcon-a-updated" not in a_text or "tuesday" in a_text or "harbor-b" in a_text:
                raise RuntimeError("account A update did not persist across the Cognee process restart")
            b = await cognee.search(
                f"Harbor-B-{run_id}", query_type=SearchType.CHUNKS, datasets=[names[1]], top_k=5,
            )
            rows = {row.name: row for row in await cognee.datasets.list_datasets() if row.name in names}
            b_data = await get_dataset_data(rows[names[1]].id)
            qclient = AsyncQdrantClient(url="http://127.0.0.1:16333")
            try:
                remaining_b_points, _ = await qclient.scroll(
                    collection_name="DocumentChunk_text",
                    scroll_filter=models.Filter(must=[models.FieldCondition(
                        key="database_name", match=models.MatchValue(value=state["stores"][1]["vector_database_name"]),
                    )]),
                    limit=100, with_payload=True,
                )
            finally:
                await qclient.close()
            if b_data or "harbor-b" in result_text(b) or any(
                "harbor-b" in json.dumps(point.payload or {}).lower() for point in remaining_b_points
            ):
                raise RuntimeError("account B deletion did not persist across the Cognee process restart")
            report.update({
                "status": "LIVE VERIFIED",
                "account_a_updated_memory_survived_restart": True,
                "account_b_deletion_survived_restart": True,
                "account_b_remaining_dataset_rows": len(b_data),
                "account_b_remaining_qdrant_points": len(remaining_b_points),
            })
            for dataset in await cognee.datasets.list_datasets():
                if dataset.name in names:
                    await cognee.datasets.empty_dataset(dataset.id)
            state["phase"] = "verified-and-cleaned"
            state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")

        else:
            names = dataset_names
            if state_path.exists():
                state = json.loads(state_path.read_text(encoding="utf-8"))
                names = [item["name"] for item in state["datasets"]]
            for dataset in await cognee.datasets.list_datasets():
                if dataset.name in names:
                    await cognee.datasets.empty_dataset(dataset.id)
            report.update({"status": "CLEANED", "datasets_removed": len(names), "state_directory": str(state_dir)})

    except Exception as exc:
        detail = str(exc)
        for secret in secrets:
            if secret:
                detail = detail.replace(secret, "<redacted>")
        report.update({"status": "BLOCKED", "error_type": type(exc).__name__, "detail": detail[:800]})
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report.get("status") in {"CREATED", "LIVE VERIFIED", "CLEANED"} else 2


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
