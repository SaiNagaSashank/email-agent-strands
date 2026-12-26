"""Async adapters for Cognee 1.6.14 and Mem0 2.2.1.

Every call validates the application namespace before reaching an SDK. SDK
calls that block are moved off the event loop and bounded by a deadline.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from app.memory.base import MemoryProvider
from app.models.memory import (MemoryCreateRequest,
    MemoryHealthStatus, MemoryRecord, MemoryScope, MemorySearchResult,
    MemoryUpdateRequest, OperationSupportMode, ProviderCapabilities, build_namespace_key)
from app.integrations.live.tombstones import MemoryTombstones
from app.telemetry.ingestion import add_stage_ms, current_timings
from app.integrations.live.operations import (
    MemoryOperationJournal, UncertainMemoryOperationError, content_digest, operation_id,
)


class RetryableMemoryProviderError(RuntimeError):
    """Provider operation failed without a confirmed durable result."""

    retryable = True


class PermanentMemoryProviderError(RuntimeError):
    """Provider operation cannot succeed again without changing configuration/input."""

    retryable = False


def _error_is_permanent(exc: Exception) -> bool:
    label = f"{type(exc).__name__} {exc}".casefold()
    return any(marker in label for marker in (
        "authentication", "accessdenied", "access denied", "unauthorized",
        "invalid api key", "invalid model", "validationerror", "badrequest",
        "unsupported model",
    ))


def _validate(scope: MemoryScope, provider: str) -> None:
    if (scope.provider_name != provider or not scope.user_id or not scope.account_id
            or scope.namespace_key != build_namespace_key(scope.user_id, scope.account_id, provider)):
        raise PermissionError("Memory scope does not match the provider and account identity")


def _run_sync(call: Any, *args: Any, timeout: float = 60, **kwargs: Any) -> Any:
    return call(*args, **kwargs)


class _ProviderBase(MemoryProvider):
    def __init__(self, name: str, timeout: float = 60) -> None:
        self._name, self._timeout = name, timeout

    @property
    def provider_name(self) -> str:
        return self._name

    def _scope(self, scope: MemoryScope) -> None:
        _validate(scope, self.provider_name)

    async def _call(self, function: Any, *args: Any, deadline: float | None = None,
                    **kwargs: Any) -> Any:
        timeout = self._timeout if deadline is None else deadline
        if asyncio.iscoroutinefunction(function):
            task = asyncio.create_task(function(*args, **kwargs))
        else:
            task = asyncio.create_task(asyncio.to_thread(function, *args, **kwargs))
        try:
            result = await asyncio.wait_for(asyncio.shield(task), timeout)
        except asyncio.TimeoutError:
            # `to_thread` cannot stop a running SDK write. Drain it before the
            # timeout reaches the workspace gate so reset cannot race it.
            await task
            raise
        except asyncio.CancelledError:
            await task
            raise
        if asyncio.iscoroutine(result):
            async_task = asyncio.create_task(result)
            try: return await asyncio.wait_for(asyncio.shield(async_task), timeout)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                await async_task
                raise
        return result

    @property
    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(provider_name=self.provider_name, supports_vector_store=True,
            supports_graph_store=self.provider_name == "cognee", supports_qdrant=self.provider_name == "mem0",
            supports_scoped_clear=True, notes="Native live provider; account scope validated on every operation.")

    def _record(self, scope: MemoryScope, memory_id: str, content: str,
                metadata: dict[str, Any], tags: list[str], created: datetime | None = None) -> MemoryRecord:
        return MemoryRecord(memory_id=memory_id, provider_name=self.provider_name,
            namespace_key=scope.namespace_key, user_id=scope.user_id, account_id=scope.account_id,
            session_id=scope.session_id, content=content, tags=tags, metadata=metadata,
            created_at=created or datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc))


class Mem0MemoryProvider(_ProviderBase):
    """Mem0 OSS over embedded Qdrant; never opens a remote Qdrant endpoint."""
    def __init__(self, memory: Any, *, timeout: float = 60,
                 tombstone_path: str | Path = ":memory:",
                 operation_path: str | Path = ":memory:") -> None:
        super().__init__("mem0", timeout)
        self._memory = memory
        self._lock = asyncio.Lock()
        self._last_valid_empty_extraction = False
        self._tombstones = MemoryTombstones(tombstone_path)
        self._operations = MemoryOperationJournal(operation_path)

    async def close(self) -> None:
        """Release both Mem0's primary and telemetry Qdrant local handles."""
        seen: set[int] = set()
        for store in (getattr(self._memory, "vector_store", None),
                      getattr(self._memory, "_telemetry_vector_store", None)):
            client = getattr(store, "client", None)
            if client is not None and id(client) not in seen:
                seen.add(id(client))
                close = getattr(client, "close", None)
                if close:
                    await asyncio.to_thread(close)
        db_mgr = getattr(self._memory, "db", None)
        conn = getattr(db_mgr, "connection", None)
        if conn is not None:
            close_conn = getattr(conn, "close", None)
            if close_conn:
                await asyncio.to_thread(close_conn)
        for client in getattr(self, "_routed_clients", []):
            await asyncio.to_thread(client.close)
        import gc
        gc.collect()
        qdrant_path = os.environ.get("MEM0_QDRANT_PATH")
        if qdrant_path:
            try:
                (Path(qdrant_path) / ".lock").unlink(missing_ok=True)
            except OSError:
                pass

    @classmethod
    def from_env(cls, *, timeout: float = 60,
                 bedrock_routing: dict[str, Any] | None = None) -> "Mem0MemoryProvider":
        path = os.environ.get("MEM0_QDRANT_PATH")
        if not path:
            raise RuntimeError("MEM0_QDRANT_PATH must point to a dedicated persistent local directory")
        # Mem0 2.2.1 stores its schema migration lock beneath ~/.mem0 by
        # default. Keep that lock in the configured POC root, avoiding shared
        # user-profile state and permission/contention issues on Windows.
        mem0_dir = Path(os.getenv("MEM0_DIR", str(Path(path) / ".mem0")))
        mem0_dir.mkdir(parents=True, exist_ok=True)
        os.environ["MEM0_DIR"] = str(mem0_dir)
        # Do not initialize a second persistent Qdrant client for SDK telemetry
        # or contact a third-party service during local provider startup.
        os.environ["MEM0_TELEMETRY"] = "false"
        from mem0 import Memory
        routing = bedrock_routing or {}
        routing_enabled = bool(routing.get("enabled"))
        extraction_model = str(routing.get("extraction_model") or "nvidia.nemotron-nano-3-30b")
        embedding_model = str(routing.get("embedding_model") or os.getenv("TITAN_EMBEDDING_MODEL", "amazon.titan-embed-text-v2:0"))
        config = {
            "version": "v1.1", "vector_store": {"provider": "qdrant",
                "config": {"collection_name": os.getenv("MEM0_COLLECTION", "email_memories"),
                           "path": path, "embedding_model_dims": 1024}},
            "embedder": {"provider": "aws_bedrock", "config": {
                "model": embedding_model,
                "aws_region": os.getenv("TITAN_REGION", "ap-south-1"), "embedding_dims": 1024}},
            "llm": {"provider": "aws_bedrock", "config": {
                "model": extraction_model if routing_enabled else os.getenv("BEDROCK_MODEL_ID", "nvidia.nemotron-super-3-120b"),
                "aws_region": os.getenv("BEDROCK_REGION", "us-east-1"), "temperature": 0,
                "max_tokens": 256, "provider_override": "anthropic"}},
            "history_db_path": os.getenv("MEM0_HISTORY_DB", str(Path(path) / "history.db")),
        }
        memory = Memory.from_config(config)
        routed_clients: list[Any] = []
        if routing_enabled:
            from app.integrations.live.bedrock_control import (
                BedrockEndpoint, BedrockRequestController, RoutedBotoBedrockClient,
            )
            controller = BedrockRequestController(
                str(routing.get("controller_database") or Path(path) / "bedrock-controller.sqlite3"),
                enabled=True,
            )
            max_inflight = int(routing.get("endpoint_max_inflight") or 4)
            fallback_model = str(routing.get("fallback_model") or os.getenv("BEDROCK_MODEL_ID", "nvidia.nemotron-super-3-120b"))
            fallback_region = str(routing.get("fallback_region") or os.getenv("BEDROCK_REGION", "us-east-1"))
            llm_router = RoutedBotoBedrockClient(controller, [
                BedrockEndpoint(extraction_model, str(routing.get("extraction_region") or "ap-south-1"),
                                str(routing.get("extraction_api_key") or ""), max_inflight),
                BedrockEndpoint(fallback_model, fallback_region,
                                str(routing.get("fallback_api_key") or ""), max(1, max_inflight // 2)),
            ], priority=1)
            embedding_endpoints = [
                BedrockEndpoint(embedding_model, str(routing.get("embedding_region") or "ap-south-1"),
                                str(routing.get("embedding_api_key") or ""), max_inflight),
                BedrockEndpoint(str(routing.get("secondary_embedding_model") or embedding_model),
                                str(routing.get("secondary_embedding_region") or "us-east-1"),
                                str(routing.get("secondary_embedding_api_key") or ""), max_inflight),
            ]
            embedding_endpoints.extend(
                BedrockEndpoint(str(item["model"]), str(item["region"]), str(item["api_key"]), max_inflight)
                for item in routing.get("additional_embedding_endpoints", [])
            )
            embed_router = RoutedBotoBedrockClient(controller, embedding_endpoints, priority=1)
            memory.llm.client = llm_router
            memory.embedding_model.client = embed_router
            routed_clients.extend((llm_router, embed_router))
        # Mem0 2.2.1 requests JSON mode but silently converts malformed model
        # output into an empty extraction. Validate the contract at the LLM
        # boundary and retry only the extraction call, before any vector write.
        original_generate = memory.llm.generate_response
        empty_state = {"value": False}

        def validated_generate(messages: Any, response_format: Any = None, **kwargs: Any) -> Any:
            if not isinstance(response_format, dict) or response_format.get("type") != "json_object":
                return original_generate(messages=messages, response_format=response_format, **kwargs)
            retry_messages = list(messages)
            last_error: Exception | None = None
            for attempt in range(3):
                t0 = time.perf_counter()
                response = original_generate(messages=retry_messages, response_format=response_format, **kwargs)
                add_stage_ms("llm_extraction_ms", (time.perf_counter() - t0) * 1000.0)
                try:
                    text = response if isinstance(response, str) else json.dumps(response)
                    cleaned = text.strip()
                    if cleaned.startswith("```"):
                        cleaned = cleaned.strip("`")
                        if cleaned.lower().startswith("json"):
                            cleaned = cleaned[4:].strip()
                    parsed = json.loads(cleaned, strict=False)
                    if not isinstance(parsed, dict) or not isinstance(parsed.get("memory"), list):
                        raise ValueError("expected an object containing a memory array")
                    if any(not isinstance(item, dict) or not isinstance(item.get("text"), str)
                           or not item["text"].strip() for item in parsed["memory"]):
                        raise ValueError("memory entries must contain non-empty text")
                    empty_state["value"] = len(parsed["memory"]) == 0
                    return cleaned
                except (TypeError, ValueError, json.JSONDecodeError) as exc:
                    last_error = exc
                    if attempt < 2:
                        retry_messages = [*messages, {"role": "user", "content":
                            "Your previous extraction response did not match the required JSON schema. "
                            "Return only a JSON object with a memory array; each item must have non-empty text."}]
            if routing_enabled and routing.get("fallback_api_key"):
                llm = memory.llm
                previous = (llm.config.model, llm.model_config, llm.provider)
                try:
                    llm.config.model = str(routing.get("fallback_model"))
                    llm.model_config = llm.config.get_model_config()
                    llm.provider = "anthropic"
                    response = original_generate(messages=messages, response_format=response_format, **kwargs)
                    text = response if isinstance(response, str) else json.dumps(response)
                    parsed = json.loads(text.strip(), strict=False)
                    if not isinstance(parsed, dict) or not isinstance(parsed.get("memory"), list) or any(
                        not isinstance(item, dict) or not isinstance(item.get("text"), str)
                        or not item["text"].strip() for item in parsed["memory"]
                    ):
                        raise ValueError("fallback response did not match the memory schema")
                    empty_state["value"] = len(parsed["memory"]) == 0
                    return json.dumps(parsed)
                except Exception as fallback_error:
                    raise RetryableMemoryProviderError(
                        "Mem0 extraction failed schema validation after bounded Nano retries and Super fallback ("
                        + type(fallback_error).__name__ + ")."
                    ) from fallback_error
                finally:
                    llm.config.model, llm.model_config, llm.provider = previous
            raise RetryableMemoryProviderError(
                f"Mem0 Bedrock extraction returned invalid structured output after 3 attempts ({type(last_error).__name__})."
            ) from last_error

        memory.llm.generate_response = validated_generate
        embedder = getattr(memory, "embedding_model", None)
        if embedder is not None and hasattr(embedder, "embed"):
            orig_embed = embedder.embed
            def timed_embed(*args: Any, **kwargs: Any) -> Any:
                t0 = time.perf_counter()
                from app.integrations.live.bedrock_control import BEDROCK_REQUEST_PRIORITY
                action = kwargs.get("memory_action")
                if action is None and len(args) > 1:
                    action = args[1]
                token = BEDROCK_REQUEST_PRIORITY.set(0 if action in {"search", "update"} else 1)
                try: return orig_embed(*args, **kwargs)
                finally:
                    BEDROCK_REQUEST_PRIORITY.reset(token)
                    add_stage_ms("titan_embedding_ms", (time.perf_counter() - t0) * 1000.0)
            embedder.embed = timed_embed
        vstore = getattr(memory, "vector_store", None)
        if vstore is not None and hasattr(vstore, "insert"):
            orig_insert = vstore.insert
            def timed_insert(*args: Any, **kwargs: Any) -> Any:
                t0 = time.perf_counter()
                try: return orig_insert(*args, **kwargs)
                finally: add_stage_ms("vector_db_write_ms", (time.perf_counter() - t0) * 1000.0)
            vstore.insert = timed_insert
        provider = cls(
            memory,
            timeout=timeout,
            tombstone_path=Path(path) / "memory-tombstones.sqlite3",
            operation_path=Path(path) / "memory-operations.sqlite3",
        )
        provider._routed_clients = routed_clients  # type: ignore[attr-defined]
        provider._empty_state = empty_state  # type: ignore[attr-defined]
        return provider

    async def add_memory(self, scope: MemoryScope, request: MemoryCreateRequest) -> MemoryRecord:
        self._scope(scope)
        metadata = {**request.metadata, "tags": request.tags,
            "account_id": scope.account_id, "provider_name": self.provider_name,
            "namespace_key": scope.namespace_key, "session_id": scope.session_id or ""}
        source_id = str(metadata.get("source_id") or hashlib.sha256(request.content.encode()).hexdigest())
        metadata["source_id"] = source_id
        digest = content_digest(request.content)
        op_id = operation_id(scope.namespace_key, "create", source_id, 1, digest)
        metadata.update({"memory_version": 1, "memory_content_digest": digest,
                         "operation_id": op_id})
        if self._tombstones.contains(scope.namespace_key, source_id):
            raise PermanentMemoryProviderError(
                "This memory source was intentionally deleted and cannot be restored by sync replay."
            )
        async with self._lock:
            empty_state = getattr(self, "_empty_state", None)
            if isinstance(empty_state, dict):
                empty_state["value"] = False
            self._last_valid_empty_extraction = False
            operation = self._operations.begin(scope.namespace_key, op_id, kind="create",
                source_id=source_id, version=1, digest=digest)
            existing = await self.list_memories(scope, limit=10000)
            found = next((r for r in existing if r.metadata.get("source_id") == source_id), None)
            if found:
                actual = found.metadata.get("memory_content_digest") or content_digest(found.content)
                if actual != digest and int(found.metadata.get("memory_version", 1)) <= 1:
                    self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=found.memory_id,
                                                error_type="source_content_conflict")
                    raise UncertainMemoryOperationError(op_id, "Mem0 has different content for the same source")
                self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=found.memory_id)
                return found
            if operation["status"] == "uncertain":
                raise UncertainMemoryOperationError(op_id, "Previous Mem0 create is unresolved; duplicate write blocked")
            try:
                receipt = await self._call(self._memory.add, [{"role": "user", "content": request.content}],
                    user_id=scope.user_id, agent_id="email-assistant", run_id=scope.session_id,
                    metadata=metadata)
            except Exception as exc:
                # A provider error may happen after a durable vector write.
                # Check the stable source id before exposing a retryable error.
                existing = await self.list_memories(scope, limit=10000)
                found = next((r for r in existing if r.metadata.get("source_id") == source_id), None)
                if found:
                    actual = found.metadata.get("memory_content_digest") or content_digest(found.content)
                    if actual == digest or int(found.metadata.get("memory_version", 1)) > 1:
                        self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=found.memory_id)
                        return found
                    self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=found.memory_id,
                                                error_type=type(exc).__name__)
                    raise UncertainMemoryOperationError(op_id, "Mem0 create outcome conflicts with stored source") from exc
                self._operations.set_status(scope.namespace_key, op_id, "failed", error_type=type(exc).__name__)
                if isinstance(exc, RetryableMemoryProviderError):
                    raise
                if _error_is_permanent(exc):
                    raise PermanentMemoryProviderError(
                        f"Mem0 provider rejected the request permanently ({type(exc).__name__})."
                    ) from exc
                raise RetryableMemoryProviderError(
                    f"Mem0 extraction/write did not confirm a durable result ({type(exc).__name__})."
                ) from exc
            self._last_valid_empty_extraction = bool(empty_state.get("value")) if isinstance(empty_state, dict) else False
        rows = receipt.get("results", []) if isinstance(receipt, dict) else []
        if not rows or not rows[0].get("id"):
            existing = await self.list_memories(scope, limit=10000)
            found = next((r for r in existing if r.metadata.get("source_id") == source_id), None)
            if found:
                self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=found.memory_id)
                return found
            if self._last_valid_empty_extraction:
                empty_id = f"empty_{source_id[:24]}"
                self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=empty_id)
                return self._record(
                    scope,
                    empty_id,
                    "[No extractable facts]",
                    {**metadata, "no_facts_extracted": True},
                    request.tags,
                )
            self._operations.set_status(scope.namespace_key, op_id, "failed", error_type="missing_receipt")
            raise RetryableMemoryProviderError("Mem0 returned no confirmed memory for this source id.")
        memory_id = str(rows[0]["id"])
        self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=memory_id)
        return self._record(scope, memory_id, request.content, metadata, request.tags)

    async def search_memories(self, scope: MemoryScope, query: str, *, top_k: int = 5) -> list[MemorySearchResult]:
        self._scope(scope)
        from app.integrations.live.bedrock_control import BEDROCK_REQUEST_PRIORITY
        priority_token = BEDROCK_REQUEST_PRIORITY.set(0)
        try:
            data = await self._call(self._memory.search, query, top_k=top_k,
                filters={"user_id": scope.user_id, "agent_id": "email-assistant",
                    "account_id": scope.account_id, "provider_name": self.provider_name,
                    "namespace_key": scope.namespace_key})
        finally:
            BEDROCK_REQUEST_PRIORITY.reset(priority_token)
        rows = data.get("results", []) if isinstance(data, dict) else data
        out = []
        for row in rows:
            meta = row.get("metadata") or {}
            if row.get("user_id") != scope.user_id or meta.get("account_id") != scope.account_id or meta.get("namespace_key") != scope.namespace_key:
                continue
            record = self._record(scope, str(row.get("id", "")), str(row.get("memory", row.get("text", ""))), {**meta, "user_id": scope.user_id}, list(meta.get("tags", [])))
            out.append(MemorySearchResult(record=record, score=max(0.0, float(row.get("score", 0.0))), rank=len(out)+1))
        return out

    async def list_memories(self, scope: MemoryScope, *, limit: int = 100) -> list[MemoryRecord]:
        self._scope(scope)
        data = await self._call(self._memory.get_all, filters={"user_id": scope.user_id,
            "agent_id": "email-assistant", "account_id": scope.account_id,
            "provider_name": self.provider_name, "namespace_key": scope.namespace_key}, top_k=limit)
        rows = data.get("results", []) if isinstance(data, dict) else data
        return [self._record(scope, str(r["id"]), str(r.get("memory", r.get("text", ""))),
            {**(r.get("metadata") or {}), "user_id": scope.user_id}, list((r.get("metadata") or {}).get("tags", [])))
            for r in rows if r.get("id") and r.get("user_id") == scope.user_id and (r.get("metadata") or {}).get("account_id") == scope.account_id and (r.get("metadata") or {}).get("namespace_key") == scope.namespace_key][:limit]

    async def _get(self, scope: MemoryScope, memory_id: str) -> dict[str, Any] | None:
        self._scope(scope)
        row = await self._call(self._memory.get, memory_id)
        return row if isinstance(row, dict) and row.get("user_id") == scope.user_id and (row.get("metadata") or {}).get("account_id") == scope.account_id and (row.get("metadata") or {}).get("namespace_key") == scope.namespace_key else None

    async def update_memory(self, scope: MemoryScope, memory_id: str, request: MemoryUpdateRequest) -> MemoryRecord:
        row = await self._get(scope, memory_id)
        if row is None: raise LookupError("Memory not found in this account namespace")
        old = row.get("metadata") or {}; content = request.content or str(row.get("memory", ""))
        source_id = str(old.get("source_id") or memory_id)
        digest = content_digest(content)
        old_version = int(old.get("memory_version", 1))
        current_op_id = operation_id(scope.namespace_key, "update", source_id, old_version,
                                     old.get("memory_content_digest") or content_digest(str(row.get("memory", ""))))
        if old.get("operation_id") == current_op_id and old.get("memory_content_digest") == digest:
            self._operations.set_status(scope.namespace_key, current_op_id, "succeeded", memory_id=memory_id)
            return self._record(scope, memory_id, content, old, list(old.get("tags", [])))
        version = old_version + 1
        op_id = operation_id(scope.namespace_key, "update", source_id, version, digest)
        meta = {**old, **(request.metadata or {}), "source_id": source_id,
                "memory_version": version, "memory_content_digest": digest, "operation_id": op_id,
                "tags": request.tags if request.tags is not None else old.get("tags", [])}
        operation = self._operations.begin(scope.namespace_key, op_id, kind="update",
            source_id=source_id, memory_id=memory_id, version=version, digest=digest)
        if operation["status"] == "succeeded":
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=memory_id,
                                        error_type="successful_operation_not_in_current_source")
            raise UncertainMemoryOperationError(op_id, "Mem0 journal reports success but the source version differs")
        old_digest = old.get("memory_content_digest") or content_digest(str(row.get("memory", "")))
        if (operation["status"] in {"pending", "uncertain"}
                and (int(old.get("memory_version", 1)) != int(operation["version"]) - 1
                     or (old.get("memory_content_digest") and old_digest != old.get("memory_content_digest")))):
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=memory_id)
            raise UncertainMemoryOperationError(op_id, "Mem0 update source version changed during reconciliation")
        try:
            await self._call(self._memory.update, memory_id, text=content, metadata=meta)
        except Exception as exc:
            current = await self._get(scope, memory_id)
            current_meta = (current or {}).get("metadata") or {}
            if current and current_meta.get("operation_id") == op_id and current_meta.get("memory_content_digest") == digest:
                self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=memory_id)
                return self._record(scope, memory_id, content, current_meta, list(current_meta.get("tags", [])))
            current_digest = current_meta.get("memory_content_digest") or content_digest(str((current or {}).get("memory", "")))
            if current and int(current_meta.get("memory_version", 1)) == int(old.get("memory_version", 1)) and current_digest == old_digest:
                self._operations.set_status(scope.namespace_key, op_id, "failed", memory_id=memory_id,
                                            error_type=type(exc).__name__)
                raise RetryableMemoryProviderError(f"Mem0 update was not stored ({type(exc).__name__}); retry is safe") from exc
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=memory_id,
                                        error_type=type(exc).__name__)
            raise UncertainMemoryOperationError(op_id, "Mem0 update may have committed partially") from exc
        current = await self._get(scope, memory_id)
        current_meta = (current or {}).get("metadata") or {}
        if current is None or current_meta.get("operation_id") != op_id or current_meta.get("memory_content_digest") != digest:
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=memory_id,
                                        error_type="storage_mismatch")
            raise UncertainMemoryOperationError(op_id, "Mem0 update response did not match stored memory")
        self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=memory_id)
        return self._record(scope, memory_id, content, meta, list(meta.get("tags", [])))

    async def delete_memory(self, scope: MemoryScope, memory_id: str) -> bool:
        row = await self._get(scope, memory_id)
        if row is None:
            previous = self._operations.find_memory_operation(scope.namespace_key, "delete", memory_id)
            if previous and previous["status"] in {"pending", "uncertain", "succeeded"}:
                self._operations.set_status(scope.namespace_key, previous["operation_id"], "succeeded")
                self._tombstones.finish(scope.namespace_key, previous["source_id"])
                return True
            return False
        metadata = row.get("metadata") or {}
        source_id = str(metadata.get("source_id") or memory_id)
        version = int(metadata.get("memory_version", 1))
        op_id = operation_id(scope.namespace_key, "delete", source_id, version, None)
        operation = self._operations.begin(scope.namespace_key, op_id, kind="delete",
            source_id=source_id, memory_id=memory_id, version=version)
        self._tombstones.begin(scope.namespace_key, source_id)
        try:
            await self._call(self._memory.delete, memory_id)
        except Exception as exc:
            if await self._get(scope, memory_id) is None:
                self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=memory_id)
                self._tombstones.finish(scope.namespace_key, source_id)
                return True
            status = "failed" if operation["status"] == "failed" else "uncertain"
            self._operations.set_status(scope.namespace_key, op_id, status, memory_id=memory_id,
                                        error_type=type(exc).__name__)
            if status == "uncertain":
                raise UncertainMemoryOperationError(op_id, "Mem0 delete outcome could not be confirmed") from exc
            raise RetryableMemoryProviderError(f"Mem0 delete failed ({type(exc).__name__})") from exc
        if await self._get(scope, memory_id) is not None:
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=memory_id,
                                        error_type="record_still_present")
            raise UncertainMemoryOperationError(op_id, "Mem0 deletion could not be verified")
        self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=memory_id)
        self._tombstones.finish(scope.namespace_key, source_id)
        return True

    async def clear_namespace(self, scope: MemoryScope) -> int:
        self._scope(scope); rows = await self.list_memories(scope, limit=10000)
        if len(rows) >= 10000: raise RuntimeError("Refusing capped Mem0 reset; enumeration incomplete")
        for row in rows: await self.delete_memory(scope, row.memory_id)
        if await self.list_memories(scope, limit=1): raise RuntimeError("Mem0 reset verification failed")
        return len(rows)

    async def health_check(self) -> MemoryHealthStatus:
        try:
            # Probe one configured collection only. Mem0's get_all requires
            # identity filters and would read user memories.
            store = getattr(self._memory, "vector_store", None)
            client = getattr(store, "client", None)
            if client is None or not callable(getattr(client, "collection_exists", None)):
                raise RuntimeError("Mem0 embedded Qdrant client is unavailable")
            exists = await self._call(client.collection_exists,
                collection_name=os.getenv("MEM0_COLLECTION", "email_memories"), deadline=5)
            if not exists:
                raise RuntimeError("Mem0 Qdrant collection is unavailable")
            return MemoryHealthStatus(provider_name=self.provider_name, healthy=True, status="ready")
        except Exception as exc:
            return MemoryHealthStatus(provider_name=self.provider_name, healthy=False, status="unavailable", details={"error_type": type(exc).__name__})


class CogneeMemoryProvider(_ProviderBase):
    """Cognee 1.6.14 with native LanceDB and Ladybug storage."""
    def __init__(self, sdk: Any, *, timeout: float = 180,
                 tombstone_path: str | Path = ":memory:",
                 operation_path: str | Path = ":memory:") -> None:
        super().__init__("cognee", timeout)
        self._sdk = sdk
        self._tombstones = MemoryTombstones(tombstone_path)
        self._operations = MemoryOperationJournal(operation_path)

    async def close(self) -> None:
        """Dispose SDK-owned database resources when Cognee exposes them.

        Cognee 1.6.14 has no public top-level shutdown method. Closing global
        engines is therefore best-effort, and the dedicated process should be
        allowed to exit before its workspace is deleted.
        """
        for name in ("engine", "async_engine"):
            resource = getattr(self._sdk, name, None)
            dispose = getattr(resource, "dispose", None)
            if dispose:
                result = dispose()
                if asyncio.iscoroutine(result): await asyncio.wait_for(result, self._timeout)
        try:
            from cognee.infrastructure.databases.relational import get_relational_engine
            rel = get_relational_engine()
            rel_engine = getattr(rel, "engine", None)
            if rel_engine is not None and hasattr(rel_engine, "dispose"):
                res = rel_engine.dispose()
                if asyncio.iscoroutine(res):
                    await asyncio.wait_for(res, self._timeout)
            cache_clear = getattr(get_relational_engine, "cache_clear", None)
            if cache_clear:
                cache_clear()
        except Exception:
            pass
        import gc
        gc.collect()
        try:
            from cognee.infrastructure.databases.graph.get_graph_engine import create_graph_engine

            cache_clear = getattr(create_graph_engine, "cache_clear", None)
            if cache_clear:
                cache_clear()
            gc.collect()
            await_closed = getattr(create_graph_engine, "cache_await_closed", None)
            if await_closed:
                await asyncio.wait_for(await_closed(), self._timeout)
        except Exception:
            pass
        try:
            from cognee.infrastructure.databases.vector.get_vector_engine import create_vector_engine
            cache_clear = getattr(create_vector_engine, "cache_clear", None)
            if cache_clear:
                cache_clear()
            await_closed = getattr(create_vector_engine, "cache_await_closed", None)
            if await_closed:
                await asyncio.wait_for(await_closed(), self._timeout)
        except Exception:
            pass
        gc.collect()
        await asyncio.sleep(0.2)

    @classmethod
    async def initialize(cls, *, data_root: str, timeout: float = 180,
                         llm_api_key: str | None = None,
                         embedding_api_key: str | None = None,
                         llm_model: str = "nvidia.nemotron-super-3-120b",
                         llm_region: str = "us-east-1",
                         embedding_model: str = "amazon.titan-embed-text-v2:0",
                         embedding_region: str = "ap-south-1",
                         extraction_api_key: str | None = None,
                         extraction_model: str = "nvidia.nemotron-nano-3-30b",
                         extraction_region: str = "ap-south-1",
                         secondary_embedding_api_key: str | None = None,
                         secondary_embedding_model: str = "amazon.titan-embed-text-v2:0",
                         secondary_embedding_region: str = "us-east-1",
                         load_balancing_enabled: bool = False,
                         controller_database: str = "./data/native/bedrock-controller.sqlite3",
                         endpoint_max_inflight: int = 4,
                         additional_embedding_endpoints: tuple[tuple[str, str, str], ...] = ()) -> "CogneeMemoryProvider":
        root = Path(data_root).expanduser().resolve()
        root.mkdir(parents=True, exist_ok=True)
        # Cognee otherwise reads the repository .env, which can override
        # process configuration. Match the proven standalone setup: isolate
        # Cognee's env-file lookup and pass Bedrock bearer auth to LiteLLM.
        cognee_env = root / ".env"
        cognee_env.touch(exist_ok=True)
        os.environ["COGNEE_ENV_FILE"] = str(cognee_env)
        os.environ["COGNEE_LOG_FILE"] = "false"
        os.environ["COGNEE_SKIP_CONNECTION_TEST"] = "true"
        os.environ["TELEMETRY_DISABLED"] = "1"
        os.environ["LITELLM_LOCAL_MODEL_COST_MAP"] = "True"
        # Titan handles one text per request. Cognee's hosted default fans out
        # a graph batch aggressively, which can create a storm of 429 retries.
        os.environ.setdefault("EMBEDDING_MAX_CONCURRENT_REQUESTS", "4")
        os.environ.update({
            "VECTOR_DB_PROVIDER": "lancedb",
            "GRAPH_DATABASE_PROVIDER": "ladybug",
            "ENABLE_BACKEND_ACCESS_CONTROL": "false",
            "DB_PROVIDER": "sqlite",
            "DB_PATH": str(root / "db"),
            "DB_NAME": "email_memory",
            "SYSTEM_ROOT_DIRECTORY": str(root / "system"),
            "DATA_ROOT_DIRECTORY": str(root / "data"),
            "GRAPH_DATABASE_URL": str(root / "graph"),
            "GRAPH_DATASET_DATABASE_HANDLER": "",
            "GRAPH_DATABASE_SUBPROCESS_ENABLED": "false",
            "VECTOR_DB_URL": str(root / "vectors.lance.db"),
            "VECTOR_DB_SUBPROCESS_ENABLED": "false",
            "VECTOR_DATASET_DATABASE_HANDLER": "",
        })
        # The SDK-level ACL relies on a Cognee request/user context that the
        # current app contract does not carry. POC access is guarded by the
        # app's explicit account scope, opaque dataset names and single-process
        # workspace fence. Do not expose the Cognee SDK directly to clients.
        os.environ.update({
            "LLM_PROVIDER": "bedrock",
            "LLM_MODEL": f"bedrock/{llm_model}",
            "LLM_API_KEY": llm_api_key or "",
            "LLM_ARGS": json.dumps({"aws_region_name": llm_region, "num_retries": 0}),
            "LLM_MAX_COMPLETION_TOKENS": "512",
            "EMBEDDING_PROVIDER": "bedrock",
            "EMBEDDING_MODEL": f"bedrock/{embedding_model}",
            "EMBEDDING_API_KEY": embedding_api_key or "",
            "EMBEDDING_AWS_REGION": embedding_region,
            "EMBEDDING_DIMENSIONS": "1024",
            "EMBEDDING_BATCH_SIZE": "1",
            "AWS_REGION": llm_region,
            "AWS_DEFAULT_REGION": llm_region,
        })
        if llm_api_key:
            os.environ["AWS_BEARER_TOKEN_BEDROCK"] = llm_api_key
        # LiteLLM's Bedrock embedding path otherwise inherits AWS_DEFAULT_REGION
        # (the LLM region), ignoring Cognee's embedding-specific region setting.
        # Mirror the verified standalone POC while leaving other models alone.
        import litellm
        from app.integrations.live.bedrock_control import BedrockEndpoint, BedrockRequestController
        litellm._cognee_embedding_region = embedding_region
        litellm._cognee_bedrock_config = {
            "enabled": load_balancing_enabled,
            "controller": BedrockRequestController(
                controller_database, enabled=load_balancing_enabled,
            ),
            "llm_key": llm_api_key,
            "llm_model": llm_model,
            "llm_region": llm_region,
            "embedding_model": embedding_model,
            "embedding_region": embedding_region,
            "embedding_key": embedding_api_key,
            "extraction_model": extraction_model,
            "extraction_region": extraction_region,
            "extraction_key": extraction_api_key,
            "secondary_embedding_model": secondary_embedding_model,
            "secondary_embedding_region": secondary_embedding_region,
            "secondary_embedding_key": secondary_embedding_api_key,
            "additional_embedding_endpoints": additional_embedding_endpoints,
            "max_inflight": endpoint_max_inflight,
        }
        if not getattr(litellm, "_cognee_region_wrapper_installed", False):
            original_aembedding = litellm.aembedding
            original_acompletion = litellm.acompletion

            async def region_aware_aembedding(*args: Any, **kwargs: Any) -> Any:
                t0 = time.perf_counter()
                try:
                    cfg = litellm._cognee_bedrock_config
                    model = str(kwargs.get("model", ""))
                    if not model.startswith("bedrock/amazon.titan-embed-text-v2"):
                        return await original_aembedding(*args, **kwargs)
                    if not cfg["enabled"]:
                        endpoint = BedrockEndpoint(cfg["embedding_model"], cfg["embedding_region"],
                                                   cfg["embedding_key"] or "", cfg["max_inflight"])
                        legacy_kwargs = dict(kwargs)
                        legacy_kwargs["aws_region_name"] = cfg["embedding_region"]
                        if cfg["embedding_key"]:
                            legacy_kwargs["api_key"] = cfg["embedding_key"]
                        async def legacy_request(_endpoint: Any) -> Any:
                            return await original_aembedding(*args, **legacy_kwargs)
                        from app.integrations.live.bedrock_control import BEDROCK_REQUEST_PRIORITY
                        return await cfg["controller"].invoke(
                            [endpoint], legacy_request,
                            priority=BEDROCK_REQUEST_PRIORITY.get(), max_attempts=1,
                        )
                    candidates = [BedrockEndpoint(cfg["embedding_model"], cfg["embedding_region"],
                                                  cfg["embedding_key"] or "", cfg["max_inflight"])]
                    if cfg["secondary_embedding_key"]:
                        candidates.append(BedrockEndpoint(cfg["secondary_embedding_model"],
                                                          cfg["secondary_embedding_region"],
                                                          cfg["secondary_embedding_key"], cfg["max_inflight"]))
                    candidates.extend(
                        BedrockEndpoint(model, region, api_key, cfg["max_inflight"])
                        for model, region, api_key in cfg["additional_embedding_endpoints"]
                    )
                    async def request(endpoint: Any) -> Any:
                        req = dict(kwargs)
                        req["model"] = "bedrock/" + endpoint.model
                        req["aws_region_name"] = endpoint.region
                        req["api_key"] = endpoint.api_key
                        req["num_retries"] = 0
                        return await original_aembedding(*args, **req)
                    from app.integrations.live.bedrock_control import BEDROCK_REQUEST_PRIORITY
                    return await cfg["controller"].invoke(
                        candidates, request, priority=BEDROCK_REQUEST_PRIORITY.get(),
                        max_attempts=len(candidates) * 2,
                    )
                finally:
                    add_stage_ms("titan_embedding_ms", (time.perf_counter() - t0) * 1000.0)

            async def timed_acompletion(*args: Any, **kwargs: Any) -> Any:
                t0 = time.perf_counter()
                try:
                    cfg = litellm._cognee_bedrock_config
                    if not str(kwargs.get("model", "")).startswith("bedrock/"):
                        return await original_acompletion(*args, **kwargs)
                    if not cfg["enabled"]:
                        endpoint = BedrockEndpoint(cfg["llm_model"], cfg["llm_region"],
                                                   cfg["llm_key"] or "", cfg["max_inflight"])
                        async def legacy_request(_endpoint: Any) -> Any:
                            return await original_acompletion(*args, **kwargs)
                        from app.integrations.live.bedrock_control import BEDROCK_REQUEST_PRIORITY
                        return await cfg["controller"].invoke(
                            [endpoint], legacy_request,
                            priority=BEDROCK_REQUEST_PRIORITY.get(), max_attempts=1,
                        )
                    extraction = BedrockEndpoint(cfg["extraction_model"], cfg["extraction_region"],
                                                 cfg["extraction_key"] or "", cfg["max_inflight"])
                    async def nano_request(endpoint: Any) -> Any:
                        req = dict(kwargs)
                        req["model"] = "bedrock/" + endpoint.model
                        req["aws_region_name"] = endpoint.region
                        req["api_key"] = endpoint.api_key
                        req["num_retries"] = 0
                        response = await original_acompletion(*args, **req)
                        choices = getattr(response, "choices", None) or []
                        content = getattr(getattr(choices[0], "message", None), "content", None) if choices else None
                        if not content:
                            raise ValueError("extraction model returned an empty response")
                        return response
                    try:
                        from app.integrations.live.bedrock_control import BEDROCK_REQUEST_PRIORITY
                        return await cfg["controller"].invoke(
                            [extraction], nano_request,
                            priority=BEDROCK_REQUEST_PRIORITY.get(), max_attempts=1,
                        )
                    except Exception as exc:
                        # A quota response is deferred by the controller; model
                        # fallback is reserved for non-throttling extraction failure.
                        from app.integrations.live.bedrock_control import BedrockDeferredError
                        if (isinstance(exc, BedrockDeferredError)
                                or cfg["controller"]._throttle_details(exc)[0]
                                or not cfg["llm_key"]):
                            raise
                        fallback = BedrockEndpoint(cfg["llm_model"], cfg["llm_region"], cfg["llm_key"], 2)
                        async def super_request(endpoint: Any) -> Any:
                            req = dict(kwargs)
                            req["model"] = "bedrock/" + endpoint.model
                            req["aws_region_name"] = endpoint.region
                            req["api_key"] = endpoint.api_key
                            req["num_retries"] = 0
                            return await original_acompletion(*args, **req)
                        from app.integrations.live.bedrock_control import BEDROCK_REQUEST_PRIORITY
                        return await cfg["controller"].invoke(
                            [fallback], super_request,
                            priority=BEDROCK_REQUEST_PRIORITY.get(), max_attempts=1,
                        )
                finally:
                    add_stage_ms("llm_extraction_ms", (time.perf_counter() - t0) * 1000.0)

            litellm.aembedding = region_aware_aembedding
            litellm.acompletion = timed_acompletion
            litellm._cognee_region_wrapper_installed = True
        import cognee
        # Cognee 1.6.14's embedding tokenizer resolver has no branch for 'bedrock'
        # and tries to load 'bedrock/amazon.titan-embed-text-v2:0' from HuggingFace,
        # logging a noisy HFValidationError / ImportError traceback before falling
        # back to TikToken anyway. Short-circuit bedrock to TikToken directly so
        # chunk sizing uses the exact same fallback without bogus HF lookups.
        from cognee.infrastructure.llm.tokenizer import resolver as _tok_resolver
        if not getattr(_tok_resolver, "_bedrock_tiktoken_patch_installed", False):
            _orig_resolve_embedding_tokenizer = _tok_resolver.resolve_embedding_tokenizer

            def _bedrock_safe_resolve_embedding_tokenizer(
                *,
                provider: str | None,
                model: str | None,
                max_completion_tokens: int = 512,
                huggingface_tokenizer: str | None = None,
            ) -> Any:
                if (provider or "").lower() == "bedrock" and not huggingface_tokenizer:
                    return _tok_resolver.TikTokenTokenizer(
                        model=None, max_completion_tokens=max_completion_tokens
                    )
                return _orig_resolve_embedding_tokenizer(
                    provider=provider,
                    model=model,
                    max_completion_tokens=max_completion_tokens,
                    huggingface_tokenizer=huggingface_tokenizer,
                )

            _tok_resolver.resolve_embedding_tokenizer = _bedrock_safe_resolve_embedding_tokenizer
            _tok_resolver._bedrock_tiktoken_patch_installed = True
        from cognee.modules.engine.operations.setup import setup
        await setup()
        provider = cls(cognee, timeout=timeout,
                       tombstone_path=root / "memory-tombstones.sqlite3",
                       operation_path=root / "memory-operations.sqlite3")
        return provider

    @property
    def capabilities(self) -> ProviderCapabilities:
        return ProviderCapabilities(provider_name=self.provider_name, supports_graph_store=True,
            supports_vector_store=True, supports_scoped_clear=True, supports_update=True,
            supports_delete=True, update_mode=OperationSupportMode.NATIVE,
            delete_mode=OperationSupportMode.NATIVE,
            notes="Cognee 1.6.14 native item update/delete; durable source tombstones prevent replay resurrection")

    def _dataset(self, scope: MemoryScope) -> str:
        self._scope(scope)
        return "email_" + hashlib.sha256(scope.namespace_key.encode()).hexdigest()[:32]

    @staticmethod
    def _stable_memory_id(dataset: str, source_id: str) -> str:
        return hashlib.sha256((dataset + "\0" + source_id).encode()).hexdigest()[:32]

    async def _dataset_and_rows(self, scope: MemoryScope) -> tuple[Any | None, list[Any]]:
        dataset_name = self._dataset(scope)
        datasets = await self._call(self._sdk.datasets.list_datasets)
        dataset = next((item for item in datasets if item.name == dataset_name), None)
        if dataset is None:
            return None, []
        rows = await self._call(self._sdk.datasets.list_data, dataset.id)
        return dataset, [row for row in rows
                         if (getattr(row, "external_metadata", None) or {}).get("namespace_key")
                         == scope.namespace_key]

    async def _resolve_item(self, scope: MemoryScope, memory_id: str) -> tuple[Any | None, Any | None]:
        dataset, rows = await self._dataset_and_rows(scope)
        for row in rows:
            meta = getattr(row, "external_metadata", None) or {}
            source_id = str(meta.get("source_id") or row.id)
            if (str(row.id) == memory_id
                    or self._stable_memory_id(self._dataset(scope), source_id) == memory_id):
                return dataset, row
        return dataset, None

    async def add_memory(self, scope: MemoryScope, request: MemoryCreateRequest) -> MemoryRecord:
        dataset = self._dataset(scope); source = str(request.metadata.get("source_id") or hashlib.sha256(request.content.encode()).hexdigest())
        digest = content_digest(request.content)
        op_id = operation_id(scope.namespace_key, "create", source, 1, digest)
        operation = self._operations.begin(scope.namespace_key, op_id, kind="create",
            source_id=source, version=1, digest=digest)
        if self._tombstones.contains(scope.namespace_key, source):
            raise PermanentMemoryProviderError(
                "This memory source was intentionally deleted and cannot be restored by sync replay."
            )
        memory_id = self._stable_memory_id(dataset, source)
        _, existing_rows = await self._dataset_and_rows(scope)
        existing_row = next((row for row in existing_rows
                             if str((getattr(row, "external_metadata", None) or {}).get("source_id", "")) == source), None)
        if existing_row is not None:
            existing_meta = getattr(existing_row, "external_metadata", None) or {}
            existing_digest = existing_meta.get("memory_content_digest") or content_digest(str(getattr(existing_row, "content", "")))
            if existing_digest == digest or int(existing_meta.get("memory_version", 1)) > 1:
                self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=str(existing_row.id))
            else:
                self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=str(existing_row.id),
                                            error_type="source_content_conflict")
                raise UncertainMemoryOperationError(op_id, "Cognee has different content for the same source")
            if int(existing_meta.get("memory_version", 1)) > 1:
                # Progressive sync replay is an add, not an edit. Keep an
                # explicitly superseding manual update intact.
                return self._record(scope, memory_id, "[Cognee updated source]", existing_meta,
                                    list(existing_meta.get("tags", [])))
            if operation["status"] == "succeeded" and existing_meta.get("operation_id") == op_id:
                return self._record(scope, memory_id, request.content, existing_meta, request.tags)
            try:
                await self._call(self._sdk.cognify, datasets=[dataset], data_cache=False)
                if not await self._cognee_retrieval_confirms(scope, source, request.content):
                    raise UncertainMemoryOperationError(op_id, "Existing Cognee source is not confirmed retrievable")
            except Exception as exc:
                self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=memory_id,
                                            error_type=type(exc).__name__)
                raise UncertainMemoryOperationError(op_id,
                    "Existing Cognee source needs retrieval reconciliation") from exc
            self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=memory_id)
            return self._record(scope, memory_id, request.content, existing_meta, request.tags)
        from cognee.tasks.ingestion.data_item import DataItem
        # Keep the email body as plain text for graph extraction. Store source
        # provenance in Cognee's supported external_metadata field rather than
        # embedding a JSON envelope into the text given to the graph builder.
        item = DataItem(
            data=request.content,
            data_id=uuid5(NAMESPACE_URL, f"{dataset}:{source}"),
            external_metadata={
                **request.metadata,
                "source_id": source,
                "tags": request.tags,
                "user_id": scope.user_id,
                "account_id": scope.account_id,
                "provider_name": self.provider_name,
                "namespace_key": scope.namespace_key,
                "memory_version": 1,
                "memory_content_digest": digest,
                "operation_id": op_id,
            },
        )
        try:
            t_add = time.perf_counter()
            await self._call(self._sdk.add, item, dataset_name=dataset, data_cache=False, deadline=min(self._timeout, 60.0))
            add_stage_ms("vector_db_write_ms", (time.perf_counter() - t_add) * 1000.0)
            timings = current_timings()
            before_llm = timings.llm_extraction_ms if timings else 0.0
            before_emb = timings.titan_embedding_ms if timings else 0.0
            t_cog = time.perf_counter()
            await self._call(self._sdk.cognify, datasets=[dataset], data_cache=False, deadline=self._timeout)
            cognify_ms = (time.perf_counter() - t_cog) * 1000.0
            if timings is not None:
                llm_delta = timings.llm_extraction_ms - before_llm
                emb_delta = timings.titan_embedding_ms - before_emb
                add_stage_ms("cognee_graph_ms", max(0.0, cognify_ms - llm_delta - emb_delta))
        except Exception as exc:
            _, rows = await self._dataset_and_rows(scope)
            durable = next((candidate for candidate in rows if str((getattr(candidate, "external_metadata", None) or {}).get("source_id")) == source), None)
            if durable is not None:
                durable_meta = getattr(durable, "external_metadata", None) or {}
                stored_digest = durable_meta.get("memory_content_digest") or content_digest(str(getattr(durable, "content", "")))
                if stored_digest == digest and await self._cognee_retrieval_confirms(scope, source, request.content):
                    self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=str(durable.id))
                    return self._record(scope, memory_id, request.content, durable_meta, request.tags)
                self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=str(durable.id),
                                            error_type=type(exc).__name__)
                raise UncertainMemoryOperationError(op_id, "Cognee create stored different content") from exc
            self._operations.set_status(scope.namespace_key, op_id, "failed", error_type=type(exc).__name__)
            raise RetryableMemoryProviderError(
                f"Cognee create did not leave a source record ({type(exc).__name__}); retry is safe"
            ) from exc
        self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=memory_id)
        if not await self._cognee_retrieval_confirms(scope, source, request.content):
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=memory_id,
                                        error_type="retrieval_mismatch")
            raise UncertainMemoryOperationError(op_id, "Cognee create storage changed but retrieval did not confirm it")
        return self._record(scope, memory_id, request.content,
                            {**request.metadata, "source_id": source, "memory_version": 1,
                             "memory_content_digest": digest, "operation_id": op_id}, request.tags)

    async def add_memories_batch(
        self, scope: MemoryScope, requests: list[MemoryCreateRequest]
    ) -> list[MemoryRecord]:
        """Ingest a batch of items with a single Cognee ``add`` + ``cognify`` cycle."""
        if not requests:
            return []
        dataset = self._dataset(scope)
        _, existing_rows = await self._dataset_and_rows(scope)
        updated_sources = {
            str((getattr(row, "external_metadata", None) or {}).get("source_id", ""))
            for row in existing_rows
            if int(((getattr(row, "external_metadata", None) or {}).get("memory_version", 1))) > 1
        }
        from cognee.tasks.ingestion.data_item import DataItem

        items: list[Any] = []
        records: list[MemoryRecord] = []
        for req in requests:
            source = str(req.metadata.get("source_id") or hashlib.sha256(req.content.encode()).hexdigest())
            if self._tombstones.contains(scope.namespace_key, source) or source in updated_sources:
                continue
            memory_id = self._stable_memory_id(dataset, source)
            items.append(
                DataItem(
                    data=req.content,
                    data_id=uuid5(NAMESPACE_URL, f"{dataset}:{source}"),
                    external_metadata={
                        **req.metadata,
                        "source_id": source,
                        "tags": req.tags,
                        "user_id": scope.user_id,
                        "account_id": scope.account_id,
                        "provider_name": self.provider_name,
                        "namespace_key": scope.namespace_key,
                        "memory_version": 1,
                        "memory_content_digest": content_digest(req.content),
                    },
                )
            )
            records.append(self._record(scope, memory_id, req.content, {**req.metadata, "source_id": source}, req.tags))

        if not items:
            return []

        t_add = time.perf_counter()
        await self._call(
            self._sdk.add,
            items,
            dataset_name=dataset,
            data_cache=False,
            deadline=max(60.0, min(self._timeout, 30.0 * len(items))),
        )
        add_stage_ms("vector_db_write_ms", (time.perf_counter() - t_add) * 1000.0)
        timings = current_timings()
        before_llm = timings.llm_extraction_ms if timings else 0.0
        before_emb = timings.titan_embedding_ms if timings else 0.0
        t_cog = time.perf_counter()
        await self._call(
            self._sdk.cognify,
            datasets=[dataset],
            data_cache=False,
            deadline=max(self._timeout, 60.0 * len(items)),
        )
        cognify_ms = (time.perf_counter() - t_cog) * 1000.0
        if timings is not None:
            llm_delta = timings.llm_extraction_ms - before_llm
            emb_delta = timings.titan_embedding_ms - before_emb
            add_stage_ms("cognee_graph_ms", max(0.0, cognify_ms - llm_delta - emb_delta))
        return records

    async def search_memories(self, scope: MemoryScope, query: str, *, top_k: int = 5) -> list[MemorySearchResult]:
        dataset = self._dataset(scope)
        existing = await self._call(self._sdk.datasets.list_datasets)
        if not any(item.name == dataset for item in existing): return []
        try: from cognee import SearchType
        except ImportError: from cognee.modules.search.types import SearchType
        data = await self._call(self._sdk.search, query_text=query, query_type=SearchType.CHUNKS,
            datasets=[dataset], top_k=top_k, only_context=False, include_references=True)
        _, rows = await self._dataset_and_rows(scope)
        by_data_id = {str(row.id): row for row in rows}
        results = []
        seen: set[str] = set()
        for payload in data:
            if isinstance(payload, dict):
                context = payload.get("context", payload.get("text"))
                refs = payload.get("evidence") or []
            else:
                context = getattr(payload, "context", None)
                refs = getattr(payload, "evidence", None) or []
            chunks = context if isinstance(context, list) else [context]
            content = "\n".join(str(chunk) for chunk in chunks if chunk)
            data_ids = []
            for ref in refs:
                ref_id = (ref.get("data_id", ref.get("dataId")) if isinstance(ref, dict)
                          else getattr(ref, "data_id", None))
                if ref_id is not None:
                    data_ids.append(str(ref_id))
            # Cognee's CHUNKS retriever returns public chunk payloads carrying
            # data_id but does not implement BaseRetriever.get_context_evidence.
            # Read the native payload before falling back to an unresolved hit.
            if isinstance(payload, dict):
                raw_hits = payload.get("result_object", payload.get("completion"))
                if raw_hits is None and any(key in payload for key in
                                            ("data_id", "dataId", "document_id", "documentId")):
                    raw_hits = [payload]
            else:
                raw_hits = getattr(payload, "result_object", None)
                if raw_hits is None:
                    raw_hits = getattr(payload, "completion", None)
            raw_hits = raw_hits if isinstance(raw_hits, list) else [raw_hits]
            for raw_hit in raw_hits:
                if isinstance(raw_hit, dict):
                    data_id = raw_hit.get("data_id", raw_hit.get("dataId"))
                    if data_id is None:
                        data_id = raw_hit.get("document_id", raw_hit.get("documentId"))
                    nested = raw_hit.get("payload")
                    if data_id is None and isinstance(nested, dict):
                        data_id = nested.get("data_id", nested.get("dataId"))
                        if data_id is None:
                            data_id = nested.get("document_id", nested.get("documentId"))
                    if data_id is not None:
                        data_ids.append(str(data_id))
                else:
                    raw_payload = getattr(raw_hit, "payload", None)
                    if isinstance(raw_payload, dict):
                        data_id = raw_payload.get("data_id", raw_payload.get("dataId"))
                        if data_id is None:
                            data_id = raw_payload.get("document_id", raw_payload.get("documentId"))
                        if data_id is not None:
                            data_ids.append(str(data_id))
            matched = [by_data_id.get(data_id) for data_id in data_ids]
            matched = [row for row in matched if row is not None]
            if not matched and content:
                needle = content.strip()[:80]
                if len(needle) >= 16:
                    matched = [
                        row for row in rows
                        if needle in str(getattr(row, "content", "") or "")
                    ][:1]
            if not matched:
                content = content or str(payload)
                unresolved_id = "unresolved:" + hashlib.sha256(content.encode()).hexdigest()[:24]
                if unresolved_id in seen:
                    continue
                seen.add(unresolved_id)
                rec = self._record(
                    scope, unresolved_id,
                    content, {"source": "cognee", "provenance_available": False}, [],
                )
                results.append(MemorySearchResult(record=rec, score=1.0 / (len(results) + 1), rank=len(results) + 1))
                continue
            for row in matched:
                meta = getattr(row, "external_metadata", None) or {}
                source_id = str(meta.get("source_id") or row.id)
                memory_id = self._stable_memory_id(dataset, source_id)
                if memory_id in seen:
                    continue
                seen.add(memory_id)
                rec = self._record(scope, memory_id, content or "[Cognee retrieved source]", meta,
                                   list(meta.get("tags", [])))
                results.append(MemorySearchResult(record=rec, score=1.0 / (len(results) + 1), rank=len(results) + 1))
        return results

    async def list_memories(self, scope: MemoryScope, *, limit: int = 100) -> list[MemoryRecord]:
        dataset = self._dataset(scope)
        target, rows = await self._dataset_and_rows(scope)
        if target is None: return []
        out = []
        for row in rows[:limit]:
            meta = getattr(row, "external_metadata", {}) or {}
            content = str(getattr(row, "content", "[Cognee source record]"))
            source_id = str(meta.get("source_id") or row.id)
            out.append(self._record(scope, self._stable_memory_id(dataset, source_id),
                                    content or "[Cognee source record]", meta,
                                    list(meta.get("tags", []))))
        return out

    async def update_memory(self, scope: MemoryScope, memory_id: str, request: MemoryUpdateRequest) -> MemoryRecord:
        self._scope(scope)
        if not request.content:
            raise ValueError("Cognee update requires replacement content")
        dataset, row = await self._resolve_item(scope, memory_id)
        if dataset is None or row is None:
            raise LookupError("Memory not found in this account namespace")
        old_meta = getattr(row, "external_metadata", None) or {}
        source_id = str(old_meta.get("source_id") or row.id)
        if self._tombstones.contains(scope.namespace_key, source_id):
            raise LookupError("Memory source was intentionally deleted")
        old_version = int(old_meta.get("memory_version", 1))
        digest = content_digest(request.content)
        current_digest = old_meta.get("memory_content_digest") or content_digest(str(getattr(row, "content", "")))
        current_op_id = operation_id(scope.namespace_key, "update", source_id, old_version, current_digest)
        if old_meta.get("operation_id") == current_op_id and current_digest == digest:
            if await self._cognee_retrieval_confirms(scope, source_id, request.content):
                self._operations.set_status(scope.namespace_key, current_op_id, "succeeded", memory_id=str(row.id))
                return self._record(scope, self._stable_memory_id(self._dataset(scope), source_id),
                                    request.content, old_meta, list(old_meta.get("tags", [])))
            raise UncertainMemoryOperationError(current_op_id, "Cognee current version is not confirmed by retrieval")
        version = old_version + 1
        op_id = operation_id(scope.namespace_key, "update", source_id, version, digest)
        operation = self._operations.begin(scope.namespace_key, op_id, kind="update",
            source_id=source_id, memory_id=str(row.id), version=version, digest=digest)
        if operation["status"] == "succeeded":
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=str(row.id),
                                        error_type="successful_operation_not_in_current_source")
            raise UncertainMemoryOperationError(op_id, "Cognee journal reports success but the source version differs")
        if operation["status"] in {"uncertain", "pending"}:
            stored_digest = old_meta.get("memory_content_digest") or content_digest(str(getattr(row, "content", "")))
            if int(old_meta.get("memory_version", 1)) != int(operation["version"]) - 1:
                self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=str(row.id))
                raise UncertainMemoryOperationError(op_id, "Cognee update version changed unexpectedly")
            if stored_digest != old_meta.get("memory_content_digest") and old_meta.get("memory_content_digest"):
                self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=str(row.id))
                raise UncertainMemoryOperationError(op_id, "Cognee source content cannot be reconciled")
        meta = {**old_meta, **(request.metadata or {})}
        meta.update({"source_id": source_id, "user_id": scope.user_id,
                     "account_id": scope.account_id, "provider_name": self.provider_name,
                     "namespace_key": scope.namespace_key,
                     "tags": request.tags if request.tags is not None else old_meta.get("tags", []),
                     "memory_version": version,
                     "memory_content_digest": digest, "operation_id": op_id})
        from cognee.tasks.ingestion.data_item import DataItem
        item = DataItem(data=request.content, data_id=row.id, external_metadata=meta)
        try:
            result = await self._call(self._sdk.update, data_id=row.id, data=item,
                                      dataset_id=dataset.id, data_cache=False)
        except Exception as exc:
            _, rows = await self._dataset_and_rows(scope)
            current = next((candidate for candidate in rows if str(candidate.id) == str(row.id)), None)
            current_meta = getattr(current, "external_metadata", None) or {}
            if (current is not None and current_meta.get("operation_id") == op_id
                    and current_meta.get("memory_content_digest") == digest
                    and await self._cognee_retrieval_confirms(scope, source_id, request.content)):
                self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=str(row.id))
                return self._record(scope, self._stable_memory_id(self._dataset(scope), source_id),
                                    request.content, current_meta, list(current_meta.get("tags", [])))
            if current is not None and int(current_meta.get("memory_version", 1)) == old_version:
                self._operations.set_status(scope.namespace_key, op_id, "failed", memory_id=str(row.id),
                                            error_type=type(exc).__name__)
                raise RetryableMemoryProviderError(
                    f"Cognee update left the old version intact ({type(exc).__name__}); retry is safe"
                ) from exc
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=str(row.id),
                                        error_type=type(exc).__name__)
            raise UncertainMemoryOperationError(op_id,
                "Cognee update may have changed storage but retrieval did not confirm it") from exc
        if isinstance(result, dict) and result.get("status") == "failed":
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=str(row.id),
                                        error_type="rebuild_failed")
            raise UncertainMemoryOperationError(op_id, "Cognee stored the replacement but did not finish rebuilding memory")
        _, remaining = await self._dataset_and_rows(scope)
        updated = next((candidate for candidate in remaining if str(candidate.id) == str(row.id)), None)
        if updated is None:
            raise RetryableMemoryProviderError("Cognee update did not retain the source record")
        updated_meta = getattr(updated, "external_metadata", None) or {}
        if int(updated_meta.get("memory_version", 0)) != meta["memory_version"]:
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=str(row.id),
                                        error_type="version_mismatch")
            raise UncertainMemoryOperationError(op_id, "Cognee update metadata/version verification failed")
        if not await self._cognee_retrieval_confirms(scope, source_id, request.content):
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=str(row.id),
                                        error_type="retrieval_mismatch")
            raise UncertainMemoryOperationError(op_id, "Cognee storage changed but retrieval did not confirm replacement")
        self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=str(row.id))
        return self._record(scope, self._stable_memory_id(self._dataset(scope), source_id),
                            request.content, updated_meta, list(updated_meta.get("tags", [])))

    async def _cognee_retrieval_confirms(self, scope: MemoryScope, source_id: str,
                                         content: str) -> bool:
        query = content[:512]
        if not query.strip():
            return False
        try:
            hits = await self.search_memories(scope, query, top_k=20)
        except Exception:
            return False
        normalized = " ".join(content.casefold().split())
        return any(hit.record.metadata.get("source_id") == source_id
                   and normalized in " ".join(hit.record.content.casefold().split())
                   for hit in hits)

    async def delete_memory(self, scope: MemoryScope, memory_id: str) -> bool:
        self._scope(scope)
        dataset, row = await self._resolve_item(scope, memory_id)
        previous = self._operations.find_memory_operation(scope.namespace_key, "delete", memory_id)
        if dataset is None or row is None:
            if previous and previous["status"] in {"pending", "uncertain", "succeeded"}:
                _, rows = await self._dataset_and_rows(scope)
                if not any(self._stable_memory_id(self._dataset(scope),
                        str((getattr(candidate, "external_metadata", None) or {}).get("source_id") or candidate.id))
                        == str(previous.get("memory_id")) for candidate in rows):
                    self._operations.set_status(scope.namespace_key, previous["operation_id"], "succeeded")
                    self._tombstones.finish(scope.namespace_key, previous["source_id"])
                    return True
                self._operations.set_status(scope.namespace_key, previous["operation_id"], "uncertain",
                                            error_type="record_still_present")
                raise UncertainMemoryOperationError(previous["operation_id"],
                    "Cognee delete remains uncertain; its source record is still present")
            return False
        meta = getattr(row, "external_metadata", None) or {}
        source_id = str(meta.get("source_id") or row.id)
        version = int(meta.get("memory_version", 1))
        op_id = operation_id(scope.namespace_key, "delete", source_id, version, None)
        self._operations.begin(scope.namespace_key, op_id, kind="delete", source_id=source_id,
                               memory_id=memory_id, version=version)
        self._tombstones.begin(scope.namespace_key, source_id)
        try:
            receipt = await self._call(self._sdk.datasets.delete_data,
                                       dataset_id=dataset.id, data_id=row.id)
        except Exception as exc:
            _, remaining = await self._dataset_and_rows(scope)
            if not any(str(candidate.id) == str(row.id) for candidate in remaining):
                self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=memory_id)
                self._tombstones.finish(scope.namespace_key, source_id)
                return True
            self._operations.set_status(scope.namespace_key, op_id, "failed", memory_id=memory_id,
                                        error_type=type(exc).__name__)
            raise RetryableMemoryProviderError(
                f"Cognee delete left the source row present ({type(exc).__name__}); retry is safe"
            ) from exc
        if not isinstance(receipt, dict) or receipt.get("status") != "success":
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=memory_id,
                                        error_type="missing_delete_receipt")
            return False
        if receipt.get("data_record_found") and receipt.get("data_remaining") is not False:
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=memory_id,
                                        error_type="delete_receipt_incomplete")
            raise UncertainMemoryOperationError(op_id, "Cognee deletion receipt did not confirm source removal")
        _, remaining = await self._dataset_and_rows(scope)
        if any(str(candidate.id) == str(row.id) for candidate in remaining):
            self._operations.set_status(scope.namespace_key, op_id, "uncertain", memory_id=memory_id,
                                        error_type="record_still_present")
            raise UncertainMemoryOperationError(op_id, "Cognee source record remains after delete")
        self._operations.set_status(scope.namespace_key, op_id, "succeeded", memory_id=memory_id)
        self._tombstones.finish(scope.namespace_key, source_id)
        return True

    async def clear_namespace(self, scope: MemoryScope) -> int:
        dataset = self._dataset(scope); rows = await self._call(self._sdk.datasets.list_datasets)
        if not any(d.name == dataset for d in rows): return 0
        ds = next(d for d in rows if d.name == dataset)
        items = await self._call(self._sdk.datasets.list_data, ds.id)
        forget = getattr(self._sdk, "forget", None)
        if forget is None: raise RuntimeError("Cognee forget(dataset) is unavailable; refusing incomplete reset")
        await self._call(forget, dataset=dataset, clean_history=True)
        remaining = await self._call(self._sdk.datasets.list_datasets)
        if any(d.name == dataset for d in remaining): raise RuntimeError("Cognee reset did not remove account dataset")
        return len(items)

    async def health_check(self) -> MemoryHealthStatus:
        try:
            await self._call(self._sdk.datasets.list_datasets, deadline=10)
            return MemoryHealthStatus(provider_name=self.provider_name, healthy=True, status="ready")
        except Exception as exc:
            if type(exc).__name__ == "DatabaseNotCreatedError":
                try:
                    from cognee.modules.engine.operations.setup import setup
                    await self._call(setup, deadline=60)
                    try:
                        await self._call(self._sdk.datasets.list_datasets, deadline=10)
                    except Exception as list_exc:
                        if type(list_exc).__name__ != "DatabaseNotCreatedError":
                            raise
                    return MemoryHealthStatus(
                        provider_name=self.provider_name,
                        healthy=True,
                        status="ready",
                        details={"empty_store": True},
                    )
                except Exception as retry_exc:
                    exc = retry_exc
            return MemoryHealthStatus(provider_name=self.provider_name, healthy=False, status="unavailable", details={"error_type": type(exc).__name__})
