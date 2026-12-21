"""Live Cognee 1.4.2 + community Qdrant adapter + Bedrock compatibility probe."""
from __future__ import annotations

import asyncio
import json
import os
import uuid
from pathlib import Path

from dotenv import dotenv_values


async def main() -> int:
    worktree = Path(__file__).resolve().parents[2]
    repo = worktree.parents[1]
    env = dotenv_values(repo / ".env")
    native = worktree / ".tools/native"
    run_id = uuid.uuid4().hex[:8]
    state = native / "cognee-compat-runs" / run_id
    state.mkdir(parents=True, exist_ok=False)
    local_env = state / ".env"
    local_env.touch(exist_ok=False)
    neo_password = (native / "neo4j-test-password.txt").read_text(encoding="utf-8").strip()
    secrets = [str(env.get("AWS_BEARER_TOKEN_BEDROCK") or ""), str(env.get("BEDROCK_EMBEDDING_API_KEY") or ""), neo_password]
    values = {
        "COGNEE_ENV_FILE": str(local_env),
        "COGNEE_LOG_FILE": "false",
        "ENABLE_BACKEND_ACCESS_CONTROL": "false",
        "DB_PROVIDER": "sqlite",
        "DB_PATH": str(state / "db"),
        "DB_NAME": f"compat_{run_id}",
        "SYSTEM_ROOT_DIRECTORY": str(state / "system"),
        "DATA_ROOT_DIRECTORY": str(state / "data"),
        "GRAPH_DATABASE_PROVIDER": "neo4j",
        "GRAPH_DATABASE_URL": "bolt://127.0.0.1:17687",
        "GRAPH_DATABASE_NAME": "neo4j",
        "GRAPH_DATABASE_USERNAME": "neo4j",
        "GRAPH_DATABASE_PASSWORD": neo_password,
        "GRAPH_DATASET_DATABASE_HANDLER": "neo4j",
        "VECTOR_DB_PROVIDER": "qdrant",
        "VECTOR_DB_URL": "http://127.0.0.1:16333",
        "VECTOR_DB_KEY": "",
        "VECTOR_DB_NAME": f"compat_{run_id}",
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
    }
    os.environ.update(values)
    token_redactions = [s for s in secrets if s]
    report: dict = {"run_id": run_id, "compatibility": "Cognee 1.4.2 + Qdrant adapter 0.4.0"}
    dataset_names = [f"synthetic_{run_id}_acct_a", f"synthetic_{run_id}_acct_b"]

    try:
        import litellm

        original_aembedding = litellm.aembedding

        async def routed_embedding(*args, **kwargs):
            if kwargs.get("model") == "bedrock/amazon.titan-embed-text-v2:0":
                kwargs["aws_region_name"] = "ap-south-1"
                kwargs["num_retries"] = 0
            return await original_aembedding(*args, **kwargs)

        litellm.aembedding = routed_embedding
        import cognee
        # Release 0.4.0 ships a register.py module with import-time registration,
        # while its documented package-level callable is absent.
        import cognee_community_vector_adapter_qdrant.register  # noqa: F401

        from neo4j import GraphDatabase
        driver = GraphDatabase.driver("bolt://127.0.0.1:17687", auth=("neo4j", neo_password))
        try:
            with driver.session() as session:
                baseline_graph_nodes = session.run("MATCH (n) RETURN count(n) AS n").single()["n"]
        finally:
            driver.close()

        records = [
            (dataset_names[0], f"Synthetic account A email: Project Cedar review is Tuesday at 14:00 UTC. Canary {run_id}."),
            (dataset_names[1], f"Synthetic account B email: Project Maple review is Thursday at 16:00 UTC. Canary {run_id}."),
        ]
        for dataset_name, content in records:
            await cognee.add(content, dataset_name=dataset_name, data_cache=False)
            await cognee.cognify(datasets=dataset_name, data_cache=False)

        from cognee.modules.search.types import SearchType
        result_a = await cognee.search(
            "When is Project Cedar review?", query_type=SearchType.GRAPH_COMPLETION,
            datasets=dataset_names[0], top_k=5,
        )
        result_b = await cognee.search(
            "When is Project Maple review?", query_type=SearchType.GRAPH_COMPLETION,
            datasets=dataset_names[1], top_k=5,
        )
        if not result_a or not result_b:
            raise RuntimeError("Cognee graph search did not return results for both dataset-scoped queries")
        graph_a = json.dumps(result_a, ensure_ascii=False).lower()
        graph_b = json.dumps(result_b, ensure_ascii=False).lower()
        if "cedar" not in graph_a or "maple" in graph_a or "maple" not in graph_b or "cedar" in graph_b:
            raise RuntimeError("Cognee graph search returned content from the other synthetic account dataset")
        chunks_a = await cognee.search(
            "Project Cedar Tuesday 14:00", query_type=SearchType.CHUNKS,
            datasets=dataset_names[0], top_k=5,
        )
        chunks_b = await cognee.search(
            "Project Maple Thursday 16:00", query_type=SearchType.CHUNKS,
            datasets=dataset_names[1], top_k=5,
        )
        if not chunks_a or not chunks_b:
            raise RuntimeError("Cognee chunk search returned no account-scoped results")
        chunk_a = json.dumps(chunks_a, ensure_ascii=False).lower()
        chunk_b = json.dumps(chunks_b, ensure_ascii=False).lower()
        if "cedar" not in chunk_a or "maple" in chunk_a or "maple" not in chunk_b or "cedar" in chunk_b:
            raise RuntimeError("Cognee chunk search returned content from the other synthetic account dataset")
        from qdrant_client import AsyncQdrantClient, models
        qclient = AsyncQdrantClient(url="http://127.0.0.1:16333")
        try:
            points, _ = await qclient.scroll(
                collection_name="DocumentChunk_text",
                scroll_filter=models.Filter(must=[models.FieldCondition(
                    key="database_name", match=models.MatchValue(value=f"compat_{run_id}"),
                )]),
                limit=100, with_payload=True,
            )
        finally:
            await qclient.close()
        qdrant_payloads = " ".join(json.dumps(point.payload or {}) for point in points).lower()
        if "cedar" not in qdrant_payloads or "maple" not in qdrant_payloads:
            raise RuntimeError("Native Qdrant did not retain both synthetic account canaries in the configured namespace")

        driver = GraphDatabase.driver("bolt://127.0.0.1:17687", auth=("neo4j", neo_password))
        try:
            with driver.session() as session:
                graph_count = session.run("MATCH (n) RETURN count(n) AS n").single()["n"]
        finally:
            driver.close()
        if graph_count <= baseline_graph_nodes:
            raise RuntimeError("Cognee cognify did not write the synthetic canary to Neo4j")
        report.update({
            "status": "LIVE VERIFIED",
            "qdrant_adapter_registered": True,
            "bedrock_llm": "Nemotron in us-east-1",
            "bedrock_embedder": "Titan V2 1024 in ap-south-1",
            "neo4j_graph_nodes_with_canary": graph_count,
            "account_a_graph_search_scoped": True,
            "account_b_graph_search_scoped": True,
            "native_qdrant_shared_namespace_contains_both_synthetic_accounts": True,
            "datasets": 2,
        })
    except Exception as exc:
        detail = str(exc)
        for secret in token_redactions:
            detail = detail.replace(secret, "<redacted>")
        report.update({"status": "BLOCKED", "error_type": type(exc).__name__, "detail": detail[:600]})
    finally:
        # Remove only datasets created with this unique synthetic run prefix.
        try:
            if "cognee" in locals():
                existing = await cognee.datasets.list_datasets()
                for dataset in existing:
                    name = str(getattr(dataset, "name", ""))
                    if any(name == wanted for wanted in dataset_names):
                        await cognee.datasets.empty_dataset(dataset.id)
        except Exception as cleanup_error:
            text = str(cleanup_error)
            for secret in token_redactions:
                text = text.replace(secret, "<redacted>")
            report["cleanup"] = {"status": "BLOCKED", "error_type": type(cleanup_error).__name__, "detail": text[:300]}
        print(json.dumps(report, ensure_ascii=False))
    return 0 if report.get("status") == "LIVE VERIFIED" else 2


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
