"""Live Cognee 1.6.14 one-active-account reset test using native stores.

The run uses a dedicated Cognee system root and database.  It deliberately
uses one stable dataset name and deletes the complete disposable workspace
before the next synthetic account is activated.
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


def rendered(value: Any) -> str:
    if hasattr(value, "model_dump"):
        value = value.model_dump(mode="json")
    return json.dumps(value, ensure_ascii=False, default=str).casefold()


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=("exercise", "verify", "cleanup"))
    parser.add_argument("--run-id", default=uuid.uuid4().hex[:10])
    parser.add_argument("--graph", choices=("ladybug", "neo4j"), default="ladybug")
    parser.add_argument("--neo4j-url", default="bolt://127.0.0.1:17687")
    parser.add_argument("--neo4j-password-file", default=None)
    args = parser.parse_args()
    if not args.run_id.isalnum() or len(args.run_id) > 24:
        raise SystemExit("run-id must contain 1-24 letters or digits")

    worktree = Path(__file__).resolve().parents[2]
    repo = worktree.parents[1]
    run_root = worktree / ".tools/native/cognee-single-workspace" / args.run_id
    state_file = run_root / "state.json"
    env = dotenv_values(repo / ".env")
    llm_key = str(env.get("AWS_BEARER_TOKEN_BEDROCK") or "")
    embedding_key = str(env.get("BEDROCK_EMBEDDING_API_KEY") or "")
    graph_url = args.neo4j_url if args.graph == "neo4j" else str(run_root / "graph")
    run_root.mkdir(parents=True, exist_ok=True)
    cognee_env_file = run_root / ".env"
    cognee_env_file.touch(exist_ok=True)
    graph_password = ""
    if args.graph == "neo4j":
        if not args.neo4j_password_file:
            raise SystemExit("--neo4j-password-file is required for a disposable Neo4j instance")
        graph_password = Path(args.neo4j_password_file).read_text(encoding="utf-8").strip()

    os.environ.update({
        "COGNEE_ENV_FILE": str(cognee_env_file),
        "COGNEE_LOG_FILE": "false",
        "COGNEE_SKIP_CONNECTION_TEST": "true",
        "ENABLE_BACKEND_ACCESS_CONTROL": "false",
        "DB_PROVIDER": "sqlite",
        "DB_PATH": str(run_root / "db"),
        "DB_NAME": f"single_{args.run_id}",
        "SYSTEM_ROOT_DIRECTORY": str(run_root / "system"),
        "DATA_ROOT_DIRECTORY": str(run_root / "data"),
        "GRAPH_DATABASE_PROVIDER": args.graph,
        "GRAPH_DATABASE_URL": graph_url,
        "GRAPH_DATABASE_NAME": "neo4j" if args.graph == "neo4j" else "",
        "GRAPH_DATABASE_USERNAME": "neo4j" if args.graph == "neo4j" else "",
        "GRAPH_DATABASE_PASSWORD": graph_password,
        "GRAPH_DATASET_DATABASE_HANDLER": "",
        "GRAPH_DATABASE_SUBPROCESS_ENABLED": "false",
        "VECTOR_DB_PROVIDER": "lancedb",
        "VECTOR_DB_URL": str(run_root / "vectors.lance.db"),
        "VECTOR_DB_SUBPROCESS_ENABLED": "false",
        "VECTOR_DATASET_DATABASE_HANDLER": "",
        "LLM_PROVIDER": "bedrock",
        "LLM_MODEL": "bedrock/nvidia.nemotron-super-3-120b",
        "LLM_API_KEY": llm_key,
        "LLM_ARGS": '{"aws_region_name":"us-east-1","num_retries":0}',
        "LLM_MAX_COMPLETION_TOKENS": "512",
        "EMBEDDING_PROVIDER": "bedrock",
        "EMBEDDING_MODEL": "bedrock/amazon.titan-embed-text-v2:0",
        "EMBEDDING_API_KEY": embedding_key,
        "EMBEDDING_AWS_REGION": "ap-south-1",
        "EMBEDDING_DIMENSIONS": "1024",
        "EMBEDDING_BATCH_SIZE": "1",
        "AWS_REGION": "us-east-1",
        "AWS_DEFAULT_REGION": "us-east-1",
        "AWS_BEARER_TOKEN_BEDROCK": llm_key,
        "TELEMETRY_DISABLED": "1",
        "LITELLM_LOCAL_MODEL_COST_MAP": "True",
    })
    report: dict[str, Any] = {"run_id": args.run_id, "phase": args.phase,
                              "cognee": "1.6.14", "vector": "LanceDB",
                              "graph": args.graph, "single_dataset_workspace": True}
    try:
        import litellm

        real_embedding = litellm.aembedding

        async def region_embedding(*call_args, **kwargs):
            if kwargs.get("model") == "bedrock/amazon.titan-embed-text-v2:0":
                kwargs["aws_region_name"] = "ap-south-1"
                kwargs["num_retries"] = 0
            return await real_embedding(*call_args, **kwargs)

        litellm.aembedding = region_embedding
        import cognee
        from cognee.modules.search.types import SearchType

        async def query(dataset: str, text: str, marker: str, must_absent: str) -> None:
            chunks = await cognee.search(text, query_type=SearchType.CHUNKS,
                                         datasets=[dataset], top_k=5, only_context=True)
            output = rendered(chunks)
            if marker.casefold() not in output or must_absent.casefold() in output:
                raise RuntimeError("account-scoped semantic retrieval assertion failed")

        async def assert_workspace_empty() -> None:
            datasets = await cognee.datasets.list_datasets()
            if datasets:
                raise RuntimeError(f"workspace reset left {len(datasets)} Cognee datasets")

        if args.phase == "exercise":
            if state_file.exists():
                raise RuntimeError(f"run state already exists: {state_file}")
            dataset = f"active_email_workspace_{args.run_id}"
            marker_a = f"cedar-active-{args.run_id}"
            marker_b = f"maple-active-{args.run_id}"
            await cognee.add(
                "Synthetic account A. Dr Mira Shah manages Project Cedar, meeting Tuesday "
                f"at 14:00 UTC. Private memory marker {marker_a}.",
                dataset_name=dataset, data_cache=False,
            )
            await cognee.cognify(datasets=[dataset], data_cache=False)
            await query(dataset, f"What is Dr Mira Shah's Cedar meeting? {marker_a}", marker_a, marker_b)
            await cognee.forget(everything=True, clean_history=True)
            await assert_workspace_empty()
            # The old marker must no longer be searchable before account B is written.
            try:
                stale = await cognee.search(marker_a, query_type=SearchType.CHUNKS,
                                            datasets=[dataset], top_k=5, only_context=True)
            except Exception:
                stale = []
            if marker_a.casefold() in rendered(stale):
                raise RuntimeError("account A memory remained retrievable immediately after reset")

            await cognee.add(
                "Synthetic account B. Dr Mira Shah manages Project Maple, audit Thursday "
                f"at 16:00 UTC. Private memory marker {marker_b}.",
                dataset_name=dataset, data_cache=False,
            )
            await cognee.cognify(datasets=[dataset], data_cache=False)
            await query(dataset, f"What is Dr Mira Shah's Maple audit? {marker_b}", marker_b, marker_a)
            # Shared-entity search checks the active workspace after the reset.
            mixed = await cognee.search("Dr Mira Shah next meeting private memory marker",
                                       query_type=SearchType.CHUNKS, datasets=[dataset],
                                       top_k=10, only_context=True)
            if marker_a.casefold() in rendered(mixed):
                raise RuntimeError("account A memory remained retrievable after account B activation")
            state_file.write_text(json.dumps({"dataset": dataset, "marker_a": marker_a,
                                              "marker_b": marker_b, "graph": args.graph}, indent=2),
                                  encoding="utf-8")
            report.update({"status": "LIVE VERIFIED", "reset_removed_account_a_before_b_write": True,
                           "account_a_absent_after_account_b_activation": True,
                           "account_b_retrievable": True})

        elif args.phase == "verify":
            state = json.loads(state_file.read_text(encoding="utf-8"))
            await query(state["dataset"], f"Maple audit {state['marker_b']}",
                        state["marker_b"], state["marker_a"])
            result = await cognee.search(state["marker_a"], query_type=SearchType.CHUNKS,
                                         datasets=[state["dataset"]], top_k=10,
                                         only_context=True)
            if state["marker_a"].casefold() in rendered(result):
                raise RuntimeError("pre-reset account marker reappeared after Cognee process restart")
            report.update({"status": "LIVE VERIFIED", "account_b_survived_process_restart": True,
                           "account_a_absent_after_restart": True})

        else:
            await cognee.forget(everything=True, clean_history=True)
            await assert_workspace_empty()
            state_file.unlink(missing_ok=True)
            report.update({"status": "CLEANED", "workspace_empty": True})
    except Exception as exc:
        detail = str(exc)
        for secret in (llm_key, embedding_key, graph_password):
            if secret:
                detail = detail.replace(secret, "<redacted>")
        report.update({"status": "BLOCKED", "error_type": type(exc).__name__, "detail": detail[:700]})
    print(json.dumps(report, ensure_ascii=False))
    return 0 if report.get("status") in {"LIVE VERIFIED", "CLEANED"} else 2


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
