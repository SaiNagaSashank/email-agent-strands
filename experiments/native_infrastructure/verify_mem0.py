"""Live Mem0 + Bedrock + native Qdrant CRUD, account isolation and restart probe."""
from __future__ import annotations

import argparse
import json
import os
import uuid
from pathlib import Path

from dotenv import dotenv_values
from mem0 import Memory
from qdrant_client import QdrantClient


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=("exercise", "verify", "cleanup"), required=True)
    parser.add_argument("--config", required=True)
    parser.add_argument("--root", required=True)
    parser.add_argument("--env-file", default=None, help="Optional secrets file separate from the artifact root")
    parser.add_argument("--qdrant-mode", choices=("server", "embedded"), default="server")
    args = parser.parse_args()
    root = Path(args.root).resolve()
    env = dotenv_values(args.env_file or (root / ".env"))
    for key in ("AWS_BEARER_TOKEN_BEDROCK", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"):
        if env.get(key):
            os.environ[key] = str(env[key])
    os.environ["AWS_DEFAULT_REGION"] = str(env.get("AWS_DEFAULT_REGION") or "us-east-1")
    cfg = json.loads(Path(args.config).read_text(encoding="utf-8"))
    state_path = root / ".tools/native/run/mem0-live-canary.json"
    qhost, qport = "127.0.0.1", int(cfg["qdrant"]["http"])
    if args.phase == "exercise":
        suffix = uuid.uuid4().hex[:10]
        state = {
            "collection": f"{cfg['test_namespace'].replace('-', '_')}_mem0_{suffix}",
            "user_id": f"synthetic-user-{suffix}",
            "account_a": f"acct-a-{suffix}",
            "account_b": f"acct-b-{suffix}",
            "marker_a": f"cedar-{suffix}",
            "marker_b": f"maple-{suffix}",
            "history": str(root / "data/native/mem0-live" / f"{suffix}.db"),
        }
    else:
        state = json.loads(state_path.read_text(encoding="utf-8"))
    Path(state["history"]).parent.mkdir(parents=True, exist_ok=True)

    if args.phase == "cleanup":
        cleanup_client = (
            QdrantClient(path=str(root / "data/native/qdrant-embedded" / state["collection"]))
            if args.qdrant_mode == "embedded"
            else QdrantClient(host=qhost, port=qport)
        )
        try:
            if cleanup_client.collection_exists(state["collection"]):
                cleanup_client.delete_collection(state["collection"])
        finally:
            cleanup_client.close()
        Path(state["history"]).unlink(missing_ok=True)
        state_path.unlink(missing_ok=True)
        print(json.dumps({"phase": "cleanup", "status": "LIVE VERIFIED",
                          "synthetic_memories_and_collection_removed": True}))
        return 0

    vector_config = {"collection_name": state["collection"], "embedding_model_dims": 1024}
    if args.qdrant_mode == "embedded":
        vector_config["path"] = str(root / "data/native/qdrant-embedded" / state["collection"])
    else:
        vector_config.update({"host": qhost, "port": qport})

    memory = Memory.from_config({
        "llm": {"provider": "aws_bedrock", "config": {
            "model": str(env.get("BEDROCK_LLM_MODEL_ID") or "nvidia.nemotron-super-3-120b"),
            "aws_region": str(env.get("BEDROCK_LLM_REGION") or env.get("AWS_DEFAULT_REGION") or "us-east-1"),
            "temperature": 0, "max_tokens": 256,
            # Mem0 2.2.1's provider detector does not recognize NVIDIA model IDs.
            # Nemotron supports Converse. The wrapper's "amazon" override selects
            # InvokeModel's legacy Amazon body, so select its Converse message path.
            "provider_override": "anthropic",
        }},
        "embedder": {"provider": "aws_bedrock", "config": {
            "model": str(env.get("BEDROCK_EMBEDDING_MODEL_ID") or "amazon.titan-embed-text-v2:0"),
            "aws_region": str(env.get("BEDROCK_EMBEDDING_REGION") or "ap-south-1"),
            "embedding_dims": 1024,
        }},
        "vector_store": {"provider": "qdrant", "config": vector_config},
        "history_db_path": state["history"],
    })
    client = memory.vector_store.client if args.qdrant_mode == "embedded" else QdrantClient(host=qhost, port=qport)
    try:
        if args.phase == "exercise":
            added_a = memory.add(
                f"Synthetic email account {state['account_a']} says Project Cedar is at 14:00 UTC. Marker {state['marker_a']}.",
                user_id=state["user_id"], metadata={"account_id": state["account_a"]}, infer=True,
            )
            added_b = memory.add(
                f"Synthetic email account {state['account_b']} says Project Maple is at 16:00 UTC. Marker {state['marker_b']}.",
                user_id=state["user_id"], metadata={"account_id": state["account_b"]}, infer=True,
            )
            rows_a = memory.search(state["marker_a"], filters={"user_id": state["user_id"], "account_id": state["account_a"]}, top_k=10, threshold=0)
            rows_b = memory.search(state["marker_b"], filters={"user_id": state["user_id"], "account_id": state["account_b"]}, top_k=10, threshold=0)
            if not rows_a.get("results") or not rows_b.get("results"):
                raise RuntimeError("Mem0 did not retrieve one or both account-scoped synthetic facts")
            if any(row.get("metadata", {}).get("account_id") != state["account_a"] for row in rows_a["results"]):
                raise RuntimeError("Account A search returned a different account's memory")
            if any(row.get("metadata", {}).get("account_id") != state["account_b"] for row in rows_b["results"]):
                raise RuntimeError("Account B search returned a different account's memory")
            id_a = rows_a["results"][0]["id"]
            id_b = rows_b["results"][0]["id"]
            memory.update(id_a, text=f"Synthetic account A updated appointment is 15:30 UTC. Marker {state['marker_a']}.")
            updated = memory.get(id_a)
            if not updated or "15:30" not in updated.get("memory", ""):
                raise RuntimeError("Mem0 update did not persist the updated synthetic memory")
            memory.delete(id_b)
            if memory.get(id_b):
                raise RuntimeError("Mem0 delete left the account B canary retrievable by id")
            state.update({"id_a": id_a, "id_b": id_b})
            state_path.parent.mkdir(parents=True, exist_ok=True)
            state_path.write_text(json.dumps(state), encoding="utf-8")
            print(json.dumps({"phase": "exercise", "status": "LIVE VERIFIED", "llm": "Bedrock Nemotron", "embedder": "Bedrock Titan V2 1024", "vector_store": f"Qdrant {args.qdrant_mode}", "same_user_two_account_metadata_scopes": True, "account_a_search_hits": len(rows_a["results"]), "account_b_search_hits": len(rows_b["results"]), "update_verified": True, "delete_verified": True, "restart_marker": "account A updated fact"}))
        elif args.phase == "verify":
            updated = memory.get(state["id_a"])
            if not updated or "15:30" not in updated.get("memory", ""):
                raise RuntimeError("Updated Mem0 record did not survive the Qdrant process restart")
            scoped = memory.search(state["marker_a"], filters={"user_id": state["user_id"], "account_id": state["account_a"]}, top_k=10, threshold=0)
            if not scoped.get("results") or any(r.get("metadata", {}).get("account_id") != state["account_a"] for r in scoped["results"]):
                raise RuntimeError("Mem0 account A retrieval/isolation failed after restart")
            if memory.get(state["id_b"]):
                raise RuntimeError("Deleted account B memory reappeared after restart")
            print(json.dumps({"phase": "verify", "status": "LIVE VERIFIED", "vector_store": f"Qdrant {args.qdrant_mode}", "updated_account_a_memory_persisted": True, "account_scope_preserved": True, "deleted_account_b_memory_absent": True}))
    finally:
        client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
