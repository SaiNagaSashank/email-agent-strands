"""Run isolated live Cognee/Mem0 CRUD and restart checks using synthetic facts only.

Configuration is read from the repository .env via Pydantic Settings. Output
contains operation names, statuses, IDs, and timings only; no credentials or
provider request/response text are printed.
"""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from app.api.deps import build_container
from app.config import Settings
from app.models.memory import MemoryCreateRequest, MemoryUpdateRequest


CONFIG_FILE = Path(os.environ.get("PHASE4A_CONFIG_FILE", REPO_ROOT / ".env")).resolve()


def _settings(root: Path) -> Settings:
    settings = Settings(
        _env_file=CONFIG_FILE,
        database_url=f"sqlite:///{(root / 'application.sqlite3').as_posix()}",
        cognee_data_root=str(root / "cognee"),
        mem0_qdrant_path=str(root / "mem0"),
        default_memory_provider="cognee",
        memory_provider_mode="mock",
        object_storage_mode="mock",
        object_storage_provider="mock",
        agent_provider_mode="mock",
        allow_live_llm_for_gmail=False,
    )
    os.environ.update({
        "MEM0_QDRANT_PATH": settings.mem0_qdrant_path,
        "MEM0_COLLECTION": f"phase4a_{root.name[:20]}",
        "MEM0_DIR": str(root / "mem0" / ".mem0"),
        "MEM0_HISTORY_DB": str(root / "mem0" / "history.db"),
        "BEDROCK_MODEL_ID": settings.bedrock_llm_model_id,
        "BEDROCK_REGION": settings.aws_default_region,
        "TITAN_EMBEDDING_MODEL": settings.bedrock_embedding_model_id,
        "TITAN_REGION": settings.bedrock_embedding_region,
    })
    if settings.aws_bearer_token_bedrock:
        os.environ["AWS_BEARER_TOKEN_BEDROCK"] = settings.aws_bearer_token_bedrock.get_secret_value()
    return settings


async def _providers(settings: Settings):
    from app.integrations.live.providers import CogneeMemoryProvider, Mem0MemoryProvider

    cognee = await CogneeMemoryProvider.initialize(
        data_root=settings.cognee_data_root,
        llm_api_key=(settings.aws_bearer_token_bedrock.get_secret_value()
                     if settings.aws_bearer_token_bedrock else None),
        embedding_api_key=(settings.bedrock_embedding_api_key.get_secret_value()
                           if settings.bedrock_embedding_api_key else None),
        llm_model=settings.bedrock_llm_model_id,
        llm_region=settings.aws_default_region,
        embedding_model=settings.bedrock_embedding_model_id,
        embedding_region=settings.bedrock_embedding_region,
        timeout=240,
    )
    mem0 = Mem0MemoryProvider.from_env(timeout=240)
    return cognee, mem0


async def _phase_write(root: Path) -> None:
    settings = _settings(root)
    container = build_container(settings)
    cognee, mem0 = await _providers(settings)
    container.memory_registry.replace(cognee)
    container.memory_registry.replace(mem0)
    user = container.accounts.create_user(display_name="Phase 4A Synthetic Lifecycle")
    account = container.accounts.connect_account(
        user_id=user.user_id, display_label="Synthetic Only", provider="mock_gmail",
        memory_provider="cognee",
    )
    state = {"user_id": user.user_id, "account_id": account.account_id}

    started = time.perf_counter()
    source_a = await container.memory_lifecycle.add_memory(
        user_id=user.user_id, account_id=account.account_id, provider_name="cognee",
        request=MemoryCreateRequest(
            content="Synthetic reference ALPHA-742 has pending shipment status and a Monday delivery. It mentions Project Juniper.",
            metadata={"source_id": "phase4a-alpha-source"}, tags=["synthetic"],
        ),
    )
    state["cognee_add_seconds"] = round(time.perf_counter() - started, 3)
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id, account_id=account.account_id, provider_name="cognee",
        request=MemoryCreateRequest(
            content="Synthetic reference BRAVO-318 says Project Juniper uses a blue label and remains active.",
            metadata={"source_id": "phase4a-bravo-source"}, tags=["synthetic"],
        ),
    )
    # Replay must not add another Data item.
    await container.memory_lifecycle.add_memory(
        user_id=user.user_id, account_id=account.account_id, provider_name="cognee",
        request=MemoryCreateRequest(
            content="Synthetic reference ALPHA-742 has pending shipment status and a Monday delivery. It mentions Project Juniper.",
            metadata={"source_id": "phase4a-alpha-source"}, tags=["synthetic"],
        ),
    )
    state["cognee_memory_id"] = source_a.memory_id

    started = time.perf_counter()
    updated = await container.memory_lifecycle.update_memory(
        user_id=user.user_id, account_id=account.account_id, provider_name="cognee",
        memory_id=source_a.memory_id,
        request=MemoryUpdateRequest(
            content="Synthetic reference ALPHA-742 is now approved and has a Thursday delivery. It mentions Project Juniper.",
            tags=["synthetic", "superseded"],
        ),
    )
    state["cognee_update_seconds"] = round(time.perf_counter() - started, 3)
    state["cognee_updated_id"] = updated.memory_id

    container.memory_lifecycle.switch_account_provider(
        user_id=user.user_id, account_id=account.account_id, target_provider="mem0"
    )
    started = time.perf_counter()
    mem0_record = await container.memory_lifecycle.add_memory(
        user_id=user.user_id, account_id=account.account_id, provider_name="mem0",
        request=MemoryCreateRequest(
            content="Synthetic reference MEM0-991 prefers concise bullet summaries and stores project Quartz.",
            metadata={"source_id": "phase4a-mem0-source"}, tags=["synthetic"],
        ),
    )
    state["mem0_add_seconds"] = round(time.perf_counter() - started, 3)
    state["mem0_memory_id"] = mem0_record.memory_id
    container.memory_lifecycle.switch_account_provider(
        user_id=user.user_id, account_id=account.account_id, target_provider="cognee"
    )
    state["root"] = str(root)
    (root / "state.json").write_text(json.dumps(state), encoding="utf-8")
    print(json.dumps({"phase": "write", "cognee_created_updated": True,
                      "mem0_created": True, "provider_switch": "cognee->mem0->cognee",
                      "timings_seconds": {key: value for key, value in state.items() if key.endswith("seconds")}}))
    await container.aclose()


async def _phase_verify(root: Path) -> None:
    state = json.loads((root / "state.json").read_text(encoding="utf-8"))
    settings = _settings(root)
    container = build_container(settings)
    cognee, mem0 = await _providers(settings)
    container.memory_registry.replace(cognee)
    container.memory_registry.replace(mem0)
    user_id, account_id = state["user_id"], state["account_id"]

    cognee_hits = await container.memory_lifecycle.search_memories(
        user_id=user_id, account_id=account_id, provider_name="cognee",
        query="ALPHA-742 current shipment status delivery day", top_k=5,
    )
    joined = "\n".join(hit.record.content.casefold() for hit in cognee_hits)
    if "thursday" not in joined or "monday" in joined or "pending" in joined:
        raise AssertionError("Cognee restart retrieval did not reflect the updated synthetic fact")

    cognee_rows = await container.memory_lifecycle.list_memories(
        user_id=user_id, account_id=account_id, provider_name="cognee", limit=50,
    )
    if len(cognee_rows) != 2 or state["cognee_memory_id"] != state["cognee_updated_id"]:
        raise AssertionError("Cognee restart or duplicate replay changed stable item identity/count")

    mem0_hits = await container.memory_lifecycle.search_memories(
        user_id=user_id, account_id=account_id, provider_name="mem0",
        query="MEM0-991 summary preferences", top_k=5,
    )
    if not mem0_hits:
        raise AssertionError("Mem0 restart retrieval returned no synthetic memory")

    started = time.perf_counter()
    deleted = await container.memory_lifecycle.delete_memory(
        user_id=user_id, account_id=account_id, provider_name="cognee",
        memory_id=state["cognee_memory_id"],
    )
    delete_seconds = round(time.perf_counter() - started, 3)
    if not deleted:
        raise AssertionError("Cognee returned an unverified deletion")
    remaining = await container.memory_lifecycle.list_memories(
        user_id=user_id, account_id=account_id, provider_name="cognee", limit=50,
    )
    if len(remaining) != 1 or remaining[0].metadata.get("source_id") != "phase4a-bravo-source":
        raise AssertionError("Cognee item deletion removed unrelated knowledge or left the target source")
    deleted_hits = await container.memory_lifecycle.search_memories(
        user_id=user_id, account_id=account_id, provider_name="cognee",
        query="ALPHA-742 pending Monday delivery", top_k=5,
    )
    if any(hit.record.metadata.get("source_id") == "phase4a-alpha-source"
           or "ALPHA-742" in hit.record.content for hit in deleted_hits):
        raise AssertionError("Cognee returned the deleted synthetic memory after item deletion")
    shared_hits = await container.memory_lifecycle.search_memories(
        user_id=user_id, account_id=account_id, provider_name="cognee",
        query="BRAVO-318 Project Juniper blue label", top_k=5,
    )
    if not any(hit.record.metadata.get("source_id") == "phase4a-bravo-source" for hit in shared_hits):
        raise AssertionError("Cognee deletion failed to preserve the unrelated shared-entity source")
    try:
        await container.memory_lifecycle.add_memory(
            user_id=user_id, account_id=account_id, provider_name="cognee",
            request=MemoryCreateRequest(
                content="Replay of intentionally deleted synthetic ALPHA-742.",
                metadata={"source_id": "phase4a-alpha-source"},
            ),
        )
    except PermanentMemoryProviderError:
        tombstone_replay_blocked = True
    else:
        tombstone_replay_blocked = False
    if not tombstone_replay_blocked:
        raise AssertionError("Cognee deletion tombstone did not block sync replay")

    started = time.perf_counter()
    mem0_deleted = await container.memory_lifecycle.delete_memory(
        user_id=user_id, account_id=account_id, provider_name="mem0",
        memory_id=state["mem0_memory_id"],
    )
    mem0_delete_seconds = round(time.perf_counter() - started, 3)
    if not mem0_deleted:
        raise AssertionError("Mem0 returned an unverified deletion")
    await container.aclose()
    print(json.dumps({"phase": "verify", "restart_persistence": True,
                      "cognee_update_retrieval": True, "duplicate_replay_prevented": True,
                      "cognee_delete_verified": True, "mem0_delete_verified": True,
                      "unrelated_cognee_memory_preserved": True,
                      "deleted_cognee_memory_not_retrievable": True,
                      "deleted_source_replay_blocked": tombstone_replay_blocked,
                      "timings_seconds": {"cognee_delete": delete_seconds,
                                          "mem0_delete": mem0_delete_seconds}}))


async def _phase_inspect(root: Path) -> None:
    state = json.loads((root / "state.json").read_text(encoding="utf-8"))
    settings = _settings(root)
    from app.integrations.live.providers import CogneeMemoryProvider

    provider = await CogneeMemoryProvider.initialize(
        data_root=settings.cognee_data_root,
        llm_api_key=(settings.aws_bearer_token_bedrock.get_secret_value()
                     if settings.aws_bearer_token_bedrock else None),
        embedding_api_key=(settings.bedrock_embedding_api_key.get_secret_value()
                           if settings.bedrock_embedding_api_key else None),
        llm_model=settings.bedrock_llm_model_id, llm_region=settings.aws_default_region,
        embedding_model=settings.bedrock_embedding_model_id,
        embedding_region=settings.bedrock_embedding_region,
        timeout=240,
    )
    from app.models.memory import MemoryScope

    scope = MemoryScope.create(user_id=state["user_id"], account_id=state["account_id"],
                               provider_name="cognee")
    hits = await provider.search_memories(scope, "BRAVO-318 Project Juniper blue label", top_k=5)
    dataset_name = provider._dataset(scope)
    datasets = await provider._call(provider._sdk.datasets.list_datasets)
    dataset = next(item for item in datasets if item.name == dataset_name)
    from cognee import SearchType

    raw_results = await provider._call(
        provider._sdk.search, query_text="BRAVO-318 Project Juniper blue label",
        query_type=SearchType.CHUNKS, datasets=[dataset_name], top_k=1,
        only_context=False, include_references=True,
    )
    raw = raw_results[0] if raw_results else None

    def shape(value: object) -> dict[str, object]:
        if isinstance(value, dict):
            return {"type": "dict", "keys": sorted(str(key) for key in value)}
        if isinstance(value, list):
            return {"type": "list", "first": shape(value[0]) if value else None}
        return {"type": type(value).__name__,
                "attrs": [name for name in ("payload", "data_id", "document_id", "id")
                          if hasattr(value, name)],
                "payload": shape(getattr(value, "payload")) if isinstance(getattr(value, "payload", None), dict) else None}

    print(json.dumps({"phase": "inspect", "retrieved": len(hits),
                      "source_ids": [hit.record.metadata.get("source_id") for hit in hits],
                      "provenance_resolved": all(hit.record.metadata.get("source_id") for hit in hits),
                      "payload_shape": {"result_object": shape(getattr(raw, "result_object", None)),
                                        "completion": shape(getattr(raw, "completion", None))}}))
    await provider.close()


async def _phase_postdelete(root: Path) -> None:
    state = json.loads((root / "state.json").read_text(encoding="utf-8"))
    settings = _settings(root)
    cognee, mem0 = await _providers(settings)
    user_id, account_id = state["user_id"], state["account_id"]
    from app.models.memory import MemoryScope

    cognee_scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name="cognee")
    mem0_scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name="mem0")
    remaining = await cognee.list_memories(cognee_scope, limit=50)
    if len(remaining) != 1 or remaining[0].metadata.get("source_id") != "phase4a-bravo-source":
        raise AssertionError("Cognee item deletion did not preserve the unrelated source")
    deleted_hits = await cognee.search_memories(cognee_scope, "ALPHA-742 pending Monday delivery", top_k=5)
    if any(hit.record.metadata.get("source_id") == "phase4a-alpha-source"
           or "ALPHA-742" in hit.record.content for hit in deleted_hits):
        raise AssertionError("Deleted Cognee memory is still retrievable")
    shared_hits = await cognee.search_memories(
        cognee_scope, "BRAVO-318 Project Juniper blue label", top_k=5
    )
    if not any(hit.record.metadata.get("source_id") == "phase4a-bravo-source" for hit in shared_hits):
        raise AssertionError("Unrelated Cognee source is not retrievable after shared-entity delete")
    mem0_rows = await mem0.list_memories(mem0_scope, limit=50)
    if len(mem0_rows) != 1 or mem0_rows[0].memory_id != state["mem0_memory_id"]:
        raise AssertionError("Mem0 restart persistence failed before delete")
    if not await mem0.delete_memory(mem0_scope, state["mem0_memory_id"]):
        raise AssertionError("Mem0 item delete was not verified")
    try:
        await mem0.add_memory(
            mem0_scope,
            MemoryCreateRequest(content="synthetic replay", metadata={"source_id": "phase4a-mem0-source"}),
        )
    except PermanentMemoryProviderError:
        mem0_tombstone = True
    else:
        mem0_tombstone = False
    if not mem0_tombstone:
        raise AssertionError("Mem0 deletion tombstone did not block replay")
    await cognee.close()
    await mem0.close()
    print(json.dumps({"phase": "postdelete", "cognee_deleted_not_retrievable": True,
                      "unrelated_cognee_source_retrievable": True,
                      "mem0_restart_persistence": True, "mem0_delete_verified": True,
                      "mem0_replay_blocked": mem0_tombstone}))


async def _child(phase: str, root: Path) -> None:
    if phase == "write":
        await _phase_write(root)
    elif phase == "inspect":
        await _phase_inspect(root)
    elif phase == "postdelete":
        await _phase_postdelete(root)
    else:
        await _phase_verify(root)


def main() -> int:
    if len(sys.argv) == 3 and sys.argv[1] in {"write", "verify", "inspect", "postdelete"}:
        asyncio.run(_child(sys.argv[1], Path(sys.argv[2]).resolve()))
        return 0

    run_root = REPO_ROOT / "data" / "native" / f"phase4a-crud-{uuid4().hex[:10]}"
    run_root.mkdir(parents=True, exist_ok=False)
    for phase in ("write", "verify"):
        child_env = os.environ.copy()
        child_env["PYTHONPATH"] = str(REPO_ROOT / "src")
        log_path = run_root / f"{phase}.log"
        with log_path.open("w", encoding="utf-8") as log:
            completed = subprocess.run(
                [sys.executable, str(Path(__file__).resolve()), phase, str(run_root)],
                cwd=REPO_ROOT,
                env=child_env,
                stdout=log,
                stderr=subprocess.STDOUT,
                check=False,
            )
        if completed.returncode:
            print(json.dumps({"phase": phase, "result": "failed", "exit_code": completed.returncode,
                              "log": str(log_path)}))
            return completed.returncode
        with log_path.open("r", encoding="utf-8", errors="replace") as log:
            summaries = []
            for line in log:
                try:
                    item = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if item.get("phase") == phase:
                    summaries.append(item)
        if not summaries:
            print(json.dumps({"phase": phase, "result": "failed", "reason": "summary_missing",
                              "log": str(log_path)}))
            return 1
        print(json.dumps({**summaries[-1], "log": str(log_path)}))
    return 0


if __name__ == "__main__":
    from app.integrations.live.providers import PermanentMemoryProviderError

    raise SystemExit(main())
