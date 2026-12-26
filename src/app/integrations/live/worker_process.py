"""Isolated worker subprocess hosting CogneeMemoryProvider.

All Cognee SDK imports, Ladybug graph handles, and LanceDB vector handles live
exclusively inside this child process. Terminating this process releases all OS
file locks deterministically on Windows before snapshot archive/restore.
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
from typing import Any


def _setup_protocol_io() -> tuple[Any, Any]:
    """Redirect sys.stdout to sys.stderr so SDK logs never corrupt JSON-line IPC."""
    proto_fd = os.dup(sys.stdout.fileno())
    proto_out = os.fdopen(proto_fd, "w", encoding="utf-8", buffering=1)
    sys.stdout.flush()
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    return sys.stdin, proto_out


def _serialize_error(exc: Exception) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "error_type": type(exc).__name__,
        "message": str(exc),
    }
    op_id = getattr(exc, "operation_id", None)
    if op_id is not None:
        payload["operation_id"] = op_id
    return payload


async def _serve(proto_in: Any, proto_out: Any) -> int:
    init_line = await asyncio.to_thread(proto_in.readline)
    if not init_line:
        return 0
    init_cfg = json.loads(init_line)

    from app.integrations.live.providers import CogneeMemoryProvider
    from app.models.memory import (
        MemoryCreateRequest,
        MemoryScope,
        MemoryUpdateRequest,
    )
    from app.telemetry.ingestion import StageTimings, bind_timings, reset_timings

    provider = await CogneeMemoryProvider.initialize(
        data_root=init_cfg["data_root"],
        timeout=float(init_cfg.get("timeout", 180.0)),
        llm_api_key=init_cfg.get("llm_api_key"),
        embedding_api_key=init_cfg.get("embedding_api_key"),
        llm_model=init_cfg["llm_model"],
        llm_region=init_cfg["llm_region"],
        embedding_model=init_cfg["embedding_model"],
        embedding_region=init_cfg["embedding_region"],
        extraction_api_key=init_cfg.get("extraction_api_key"),
        extraction_model=init_cfg.get("extraction_model", "nvidia.nemotron-nano-3-30b"),
        extraction_region=init_cfg.get("extraction_region", "ap-south-1"),
        secondary_embedding_api_key=init_cfg.get("secondary_embedding_api_key"),
        secondary_embedding_model=init_cfg.get("secondary_embedding_model", "amazon.titan-embed-text-v2:0"),
        secondary_embedding_region=init_cfg.get("secondary_embedding_region", "us-east-1"),
        load_balancing_enabled=bool(init_cfg.get("load_balancing_enabled", False)),
        controller_database=init_cfg.get("controller_database", "./data/native/bedrock-controller.sqlite3"),
        endpoint_max_inflight=int(init_cfg.get("endpoint_max_inflight", 4)),
        additional_embedding_endpoints=tuple(
            (str(item.get("model") or ""), str(item.get("region") or ""), str(item.get("api_key") or ""))
            for item in init_cfg.get("additional_embedding_endpoints", [])
            if isinstance(item, dict)
        ),
    )

    proto_out.write(
        json.dumps(
            {
                "type": "ready",
                "pid": os.getpid(),
                "capabilities": provider.capabilities.model_dump(mode="json"),
            }
        )
        + "\n"
    )
    proto_out.flush()

    try:
        while True:
            line = await asyncio.to_thread(proto_in.readline)
            if not line:
                break
            req = json.loads(line)
            req_id = req.get("id")
            op = req.get("op")
            timings = StageTimings()
            token = bind_timings(timings)
            from app.integrations.live.bedrock_control import BEDROCK_REQUEST_PRIORITY
            priority_token = BEDROCK_REQUEST_PRIORITY.set(0 if op in {"search_memories", "health_check"} else 1)
            try:
                if op == "shutdown":
                    await provider.close()
                    proto_out.write(
                        json.dumps({"id": req_id, "ok": True, "result": {"closed": True}}) + "\n"
                    )
                    proto_out.flush()
                    return 0

                if op == "health_check":
                    res = (await provider.health_check()).model_dump(mode="json")
                elif op == "add_memory":
                    scope = MemoryScope.model_validate(req["scope"])
                    create_req = MemoryCreateRequest.model_validate(req["request"])
                    res = (await provider.add_memory(scope, create_req)).model_dump(mode="json")
                elif op == "add_memories_batch":
                    scope = MemoryScope.model_validate(req["scope"])
                    create_reqs = [MemoryCreateRequest.model_validate(r) for r in req["requests"]]
                    records = await provider.add_memories_batch(scope, create_reqs)
                    res = [r.model_dump(mode="json") for r in records]
                elif op == "search_memories":
                    scope = MemoryScope.model_validate(req["scope"])
                    hits = await provider.search_memories(
                        scope, req["query"], top_k=int(req.get("top_k", 5))
                    )
                    res = [h.model_dump(mode="json") for h in hits]
                elif op == "update_memory":
                    scope = MemoryScope.model_validate(req["scope"])
                    upd_req = MemoryUpdateRequest.model_validate(req["request"])
                    res = (
                        await provider.update_memory(scope, req["memory_id"], upd_req)
                    ).model_dump(mode="json")
                elif op == "delete_memory":
                    scope = MemoryScope.model_validate(req["scope"])
                    res = await provider.delete_memory(scope, req["memory_id"])
                elif op == "list_memories":
                    scope = MemoryScope.model_validate(req["scope"])
                    records = await provider.list_memories(
                        scope, limit=int(req.get("limit", 100))
                    )
                    res = [r.model_dump(mode="json") for r in records]
                elif op == "dataset_names":
                    rows = await provider._call(provider._sdk.datasets.list_datasets)
                    res = [str(getattr(d, "name", "")) for d in rows]
                elif op == "clear_namespace":
                    scope = MemoryScope.model_validate(req["scope"])
                    res = await provider.clear_namespace(scope)
                else:
                    raise ValueError(f"Unsupported worker operation: {op}")

                proto_out.write(
                    json.dumps(
                        {
                            "id": req_id,
                            "ok": True,
                            "result": res,
                            "timings_ms": {
                                "llm_extraction_ms": timings.llm_extraction_ms,
                                "titan_embedding_ms": timings.titan_embedding_ms,
                                "cognee_graph_ms": timings.cognee_graph_ms,
                                "vector_db_write_ms": timings.vector_db_write_ms,
                            },
                        }
                    )
                    + "\n"
                )
                proto_out.flush()
            except Exception as exc:
                proto_out.write(
                    json.dumps(
                        {
                            "id": req_id,
                            "ok": False,
                            "error": _serialize_error(exc),
                        }
                    )
                    + "\n"
                )
                proto_out.flush()
            finally:
                BEDROCK_REQUEST_PRIORITY.reset(priority_token)
                reset_timings(token)
    finally:
        try:
            await provider.close()
        except Exception:
            pass
    return 0


def main() -> int:
    proto_in, proto_out = _setup_protocol_io()
    try:
        return asyncio.run(_serve(proto_in, proto_out))
    finally:
        try:
            proto_out.close()
        except Exception:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
