"""Cross-process, endpoint-aware Bedrock admission and retry control.

Only endpoint identifiers and counters are persisted. Credentials remain in
the calling process and are passed to the SDK call selected for that request.
"""
from __future__ import annotations

import asyncio
import contextvars
import inspect
import json
import math
import os
import random
import sqlite3
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable, TypeVar
from uuid import uuid4

T = TypeVar("T")
BEDROCK_REQUEST_PRIORITY: contextvars.ContextVar[int] = contextvars.ContextVar(
    "bedrock_request_priority", default=1,
)


class BedrockDeferredError(RuntimeError):
    """All eligible endpoints are unavailable or in quota cooldown."""


class BedrockCompatibilityError(RuntimeError):
    """Regional embedding endpoints failed the pre-write compatibility check."""


@dataclass(frozen=True)
class BedrockEndpoint:
    model: str
    region: str
    api_key: str
    max_inflight: int = 2

    @property
    def key(self) -> str:
        # This is an opaque, non-secret endpoint identity.
        return f"{self.model}@{self.region}"


class BedrockRequestController:
    """SQLite-coordinated adaptive endpoint gate shared by app and workers."""

    def __init__(self, database: str | Path, *, enabled: bool = True,
                 max_wait_seconds: float = 12.0, lease_seconds: float = 900.0) -> None:
        self.path = str(database)
        self.enabled = enabled
        self.max_wait_seconds = max_wait_seconds
        self.lease_seconds = lease_seconds
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS bedrock_endpoint_state (
                endpoint TEXT PRIMARY KEY, capacity INTEGER NOT NULL,
                max_capacity INTEGER NOT NULL DEFAULT 4,
                inflight INTEGER NOT NULL DEFAULT 0, ewma_ms REAL NOT NULL DEFAULT 0,
                throttle_count INTEGER NOT NULL DEFAULT 0, cooldown_until REAL NOT NULL DEFAULT 0,
                success_streak INTEGER NOT NULL DEFAULT 0, updated_at REAL NOT NULL,
                request_count INTEGER NOT NULL DEFAULT 0,
                success_count INTEGER NOT NULL DEFAULT 0)""")
            columns = {row[1] for row in db.execute("PRAGMA table_info(bedrock_endpoint_state)")}
            if "request_count" not in columns:
                db.execute("ALTER TABLE bedrock_endpoint_state ADD COLUMN request_count INTEGER NOT NULL DEFAULT 0")
            if "success_count" not in columns:
                db.execute("ALTER TABLE bedrock_endpoint_state ADD COLUMN success_count INTEGER NOT NULL DEFAULT 0")
            if "max_capacity" not in columns:
                db.execute("ALTER TABLE bedrock_endpoint_state ADD COLUMN max_capacity INTEGER NOT NULL DEFAULT 4")
            db.execute("""CREATE TABLE IF NOT EXISTS bedrock_request_leases (
                request_id TEXT PRIMARY KEY, endpoint TEXT NOT NULL, priority INTEGER NOT NULL,
                created_at REAL NOT NULL, owner_pid INTEGER NOT NULL DEFAULT 0)""")
            lease_columns = {row[1] for row in db.execute("PRAGMA table_info(bedrock_request_leases)")}
            if "owner_pid" not in lease_columns:
                db.execute("ALTER TABLE bedrock_request_leases ADD COLUMN owner_pid INTEGER NOT NULL DEFAULT 0")
            db.execute("""CREATE TABLE IF NOT EXISTS bedrock_request_waiters (
                request_id TEXT PRIMARY KEY, priority INTEGER NOT NULL, created_at REAL NOT NULL,
                owner_pid INTEGER NOT NULL DEFAULT 0)""")
            waiter_columns = {row[1] for row in db.execute("PRAGMA table_info(bedrock_request_waiters)")}
            if "owner_pid" not in waiter_columns:
                db.execute("ALTER TABLE bedrock_request_waiters ADD COLUMN owner_pid INTEGER NOT NULL DEFAULT 0")
            db.execute("""CREATE TABLE IF NOT EXISTS bedrock_throttle_events (
                endpoint TEXT NOT NULL, occurred_at REAL NOT NULL)""")
            db.execute("CREATE INDEX IF NOT EXISTS ix_bedrock_throttle_time ON bedrock_throttle_events(endpoint,occurred_at)")
        self.reap_stale_leases()

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=10.0, isolation_level=None)
        db.execute("PRAGMA busy_timeout=10000")
        return db

    def _reserve(self, endpoints: list[BedrockEndpoint], priority: int,
                 request_id: str | None = None) -> tuple[str, str] | None:
        now = time.time()
        request_id = request_id or uuid4().hex
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            # Expire only very old leases. A normal request has a much shorter
            # SDK timeout; this prevents a dead process from reserving forever.
            leases = db.execute("SELECT request_id, endpoint, owner_pid, created_at FROM bedrock_request_leases").fetchall()
            for req_id, endpoint, owner_pid, created_at in leases:
                if now - created_at <= self.lease_seconds and self._process_alive(owner_pid):
                    continue
                db.execute("DELETE FROM bedrock_request_leases WHERE request_id=?", (req_id,))
                db.execute("UPDATE bedrock_endpoint_state SET inflight=MAX(0,inflight-1) WHERE endpoint=?", (endpoint,))
            waiters = db.execute("SELECT request_id, owner_pid, created_at FROM bedrock_request_waiters").fetchall()
            for waiting_id, owner_pid, created_at in waiters:
                if now - created_at > self.lease_seconds or not self._process_alive(owner_pid):
                    db.execute("DELETE FROM bedrock_request_waiters WHERE request_id=?", (waiting_id,))
            db.execute("INSERT OR IGNORE INTO bedrock_request_waiters VALUES(?,?,?,?)",
                       (request_id, priority, now, os.getpid()))
            higher_priority_waiting = db.execute(
                "SELECT 1 FROM bedrock_request_waiters WHERE priority < ? AND request_id <> ? LIMIT 1",
                (priority, request_id),
            ).fetchone()
            if higher_priority_waiting:
                db.execute("COMMIT")
                return None
            for endpoint in endpoints:
                db.execute("INSERT OR IGNORE INTO bedrock_endpoint_state(endpoint,capacity,max_capacity,updated_at) VALUES(?,?,?,?)",
                           (endpoint.key, max(1, endpoint.max_inflight), max(1, endpoint.max_inflight), now))
                db.execute("UPDATE bedrock_endpoint_state SET max_capacity=?,capacity=MIN(capacity,?) WHERE endpoint=?",
                           (max(1, endpoint.max_inflight), max(1, endpoint.max_inflight), endpoint.key))
            candidates = []
            for endpoint in endpoints:
                row = db.execute("SELECT capacity,inflight,ewma_ms,throttle_count,cooldown_until FROM bedrock_endpoint_state WHERE endpoint=?",
                                 (endpoint.key,)).fetchone()
                cap, inflight, latency, throttles, cooldown = row
                if cooldown <= now and inflight < cap:
                    recent_throttles = db.execute(
                        "SELECT COUNT(*) FROM bedrock_throttle_events WHERE endpoint=? AND occurred_at>=?",
                        (endpoint.key, now - 60.0),
                    ).fetchone()[0]
                    score = ((inflight + 1) / max(1, cap) + (latency / 10000.0)
                             + min(1.0, recent_throttles * 0.05) + throttles * 0.01)
                    candidates.append((score, endpoint.key))
            if not candidates:
                db.execute("COMMIT")
                return None
            _, chosen = min(candidates)
            db.execute("DELETE FROM bedrock_request_waiters WHERE request_id=?", (request_id,))
            db.execute("INSERT INTO bedrock_request_leases VALUES(?,?,?,?,?)",
                       (request_id, chosen, priority, now, os.getpid()))
            db.execute("UPDATE bedrock_endpoint_state SET inflight=inflight+1 WHERE endpoint=?", (chosen,))
            db.execute("COMMIT")
            return request_id, chosen
        except BaseException:
            db.execute("ROLLBACK")
            raise
        finally:
            db.close()

    @staticmethod
    def _process_alive(pid: int) -> bool:
        if pid <= 0:
            return False
        if os.name == "nt":
            import ctypes
            from ctypes import wintypes
            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
            kernel32.OpenProcess.restype = wintypes.HANDLE
            handle = kernel32.OpenProcess(0x00100000, False, pid)  # SYNCHRONIZE
            if not handle:
                return ctypes.get_last_error() == 5  # access denied means the process exists
            try:
                return kernel32.WaitForSingleObject(handle, 0) == 0x00000102  # WAIT_TIMEOUT
            finally:
                kernel32.CloseHandle(handle)
        try:
            os.kill(pid, 0)
            return True
        except PermissionError:
            return True
        except (ProcessLookupError, OSError):
            return False

    def reap_stale_leases(self) -> int:
        """Remove leases/waiters owned by dead processes or beyond their TTL."""
        now = time.time()
        db = self._connect()
        removed = 0
        try:
            db.execute("BEGIN IMMEDIATE")
            leases = db.execute("SELECT request_id,endpoint,owner_pid,created_at FROM bedrock_request_leases").fetchall()
            for request_id, endpoint, owner_pid, created_at in leases:
                if now - created_at <= self.lease_seconds and self._process_alive(owner_pid):
                    continue
                db.execute("DELETE FROM bedrock_request_leases WHERE request_id=?", (request_id,))
                db.execute("UPDATE bedrock_endpoint_state SET inflight=MAX(0,inflight-1) WHERE endpoint=?", (endpoint,))
                removed += 1
            waiters = db.execute("SELECT request_id,owner_pid,created_at FROM bedrock_request_waiters").fetchall()
            for request_id, owner_pid, created_at in waiters:
                if now - created_at <= self.lease_seconds and self._process_alive(owner_pid):
                    continue
                db.execute("DELETE FROM bedrock_request_waiters WHERE request_id=?", (request_id,))
            db.execute("COMMIT")
            return removed
        except BaseException:
            db.execute("ROLLBACK")
            raise
        finally:
            db.close()

    def _finish(self, request_id: str, endpoint: str, elapsed_ms: float,
                *, throttled: bool, retry_after: float | None) -> None:
        now = time.time()
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("DELETE FROM bedrock_request_leases WHERE request_id=?", (request_id,))
            if throttled:
                row = db.execute("SELECT throttle_count FROM bedrock_endpoint_state WHERE endpoint=?", (endpoint,)).fetchone()
                n = (row[0] if row else 0) + 1
                delay = max(float(retry_after or 0), min(60.0, 2.0 ** min(n, 6)) * random.uniform(0.75, 1.25))
                db.execute("UPDATE bedrock_endpoint_state SET inflight=MAX(0,inflight-1),capacity=MAX(1,capacity-1),throttle_count=?,cooldown_until=?,success_streak=0,updated_at=?,request_count=request_count+1 WHERE endpoint=?",
                           (n, now + delay, now, endpoint))
                db.execute("INSERT INTO bedrock_throttle_events(endpoint,occurred_at) VALUES(?,?)",
                           (endpoint, now))
                db.execute("DELETE FROM bedrock_throttle_events WHERE occurred_at<?", (now - 3600.0,))
            else:
                db.execute("UPDATE bedrock_endpoint_state SET inflight=MAX(0,inflight-1),ewma_ms=CASE WHEN ewma_ms=0 THEN ? ELSE ewma_ms*0.8+?*0.2 END,success_streak=success_streak+1,capacity=CASE WHEN success_streak>=8 THEN MIN(capacity+1,max_capacity) ELSE capacity END,throttle_count=MAX(0,throttle_count-1),updated_at=?,request_count=request_count+1,success_count=success_count+1 WHERE endpoint=?",
                           (elapsed_ms, elapsed_ms, now, endpoint))
            db.execute("COMMIT")

    def _record_uncontrolled(self, endpoint: BedrockEndpoint, elapsed_ms: float,
                             *, throttled: bool, retry_after: float | None) -> None:
        """Measure legacy calls without applying any admission or retry policy."""
        now = time.time()
        db = self._connect()
        try:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT OR IGNORE INTO bedrock_endpoint_state(endpoint,capacity,max_capacity,updated_at) VALUES(?,?,?,?)",
                       (endpoint.key, max(1, endpoint.max_inflight), max(1, endpoint.max_inflight), now))
            if throttled:
                row = db.execute("SELECT throttle_count FROM bedrock_endpoint_state WHERE endpoint=?",
                                 (endpoint.key,)).fetchone()
                count = (row[0] if row else 0) + 1
                db.execute("UPDATE bedrock_endpoint_state SET request_count=request_count+1,throttle_count=?,updated_at=? WHERE endpoint=?",
                           (count, now, endpoint.key))
                db.execute("INSERT INTO bedrock_throttle_events(endpoint,occurred_at) VALUES(?,?)",
                           (endpoint.key, now))
            else:
                db.execute("UPDATE bedrock_endpoint_state SET request_count=request_count+1,success_count=success_count+1,ewma_ms=CASE WHEN ewma_ms=0 THEN ? ELSE ewma_ms*0.8+?*0.2 END,updated_at=? WHERE endpoint=?",
                           (elapsed_ms, elapsed_ms, now, endpoint.key))
            db.execute("COMMIT")
        except BaseException:
            db.execute("ROLLBACK")
            raise
        finally:
            db.close()

    def stats(self) -> list[dict[str, Any]]:
        """Sanitized per-endpoint counters suitable for local diagnostics."""
        now = time.time()
        with self._connect() as db:
            rows = db.execute("SELECT endpoint,capacity,inflight,ewma_ms,throttle_count,cooldown_until,request_count,success_count FROM bedrock_endpoint_state ORDER BY endpoint").fetchall()
            recent = {row[0]: row[1] for row in db.execute(
                "SELECT endpoint,COUNT(*) FROM bedrock_throttle_events WHERE occurred_at>=? GROUP BY endpoint",
                (now - 60.0,),
            ).fetchall()}
        return [dict(endpoint=row[0], capacity=row[1], inflight=row[2],
                     ewma_ms=round(float(row[3]), 2), throttles=row[4],
                     throttles_last_60s=recent.get(row[0], 0),
                     cooldown_until=round(float(row[5]), 3), requests=row[6],
                     successes=row[7]) for row in rows]

    @staticmethod
    def _throttle_details(exc: BaseException) -> tuple[bool, float | None]:
        response = getattr(exc, "response", None) or {}
        error = response.get("Error", {}) if isinstance(response, dict) else {}
        code = str(error.get("Code", ""))
        status = (response.get("ResponseMetadata", {}).get("HTTPStatusCode")
                  if isinstance(response, dict) else None)
        status = status or getattr(exc, "status_code", None)
        code = code or str(getattr(exc, "code", ""))
        throttled = (status == 429 or code in {"429", "ThrottlingException", "TooManyRequestsException", "RequestLimitExceeded"}
                     or getattr(exc, "type", "") == "throttling_error"
                     or "ratelimiterror" in type(exc).__name__.casefold())
        retry = response.get("ResponseMetadata", {}).get("HTTPHeaders", {}).get("retry-after") if isinstance(response, dict) else None
        if retry is None:
            headers = getattr(exc, "headers", None) or getattr(getattr(exc, "response", None), "headers", None)
            if headers is not None:
                retry = headers.get("retry-after")
        try:
            retry_value = float(retry) if retry is not None else None
        except (ValueError, TypeError):
            retry_value = None
        return throttled, retry_value

    async def invoke(self, candidates: list[BedrockEndpoint], call: Callable[[BedrockEndpoint], Awaitable[T] | T],
                     *, priority: int = 1, max_attempts: int = 2) -> T:
        if not candidates:
            raise ValueError("At least one Bedrock endpoint is required")
        if not self.enabled:
            started = time.perf_counter()
            throttled = False
            retry_after = None
            try:
                if inspect.iscoroutinefunction(call):
                    return await call(candidates[0])
                return await asyncio.to_thread(call, candidates[0])
            except BaseException as exc:
                throttled, retry_after = self._throttle_details(exc)
                raise
            finally:
                await asyncio.to_thread(
                    self._record_uncontrolled, candidates[0],
                    (time.perf_counter() - started) * 1000,
                    throttled=throttled, retry_after=retry_after,
                )
        deadline = time.monotonic() + self.max_wait_seconds
        last_exc: BaseException | None = None
        attempts = min(max(1, max_attempts), max(1, len(candidates) * 2))
        for _ in range(attempts):
            lease = None
            request_id = uuid4().hex
            try:
                while lease is None and time.monotonic() < deadline:
                    lease = await asyncio.to_thread(self._reserve, candidates, priority, request_id)
                    if lease is None:
                        await asyncio.sleep(min(0.025, max(0.005, deadline - time.monotonic())))
            except BaseException:
                await asyncio.to_thread(self._cancel_waiter, request_id)
                raise
            if lease is None:
                await asyncio.to_thread(self._cancel_waiter, request_id)
                raise BedrockDeferredError("Bedrock endpoints are at capacity or in quota cooldown") from last_exc
            request_id, endpoint_key = lease
            endpoint = next(item for item in candidates if item.key == endpoint_key)
            started = time.perf_counter()
            throttled = False
            retry_after = None
            try:
                if inspect.iscoroutinefunction(call):
                    return await call(endpoint)
                call_task = asyncio.create_task(asyncio.to_thread(call, endpoint))
                try:
                    return await asyncio.shield(call_task)
                except asyncio.CancelledError:
                    # Cancelling the async wrapper cannot stop an SDK call in
                    # its worker thread. Keep the lease until that call exits.
                    await call_task
                    raise
            except BaseException as exc:
                last_exc = exc
                throttled, retry_after = self._throttle_details(exc)
                if not throttled:
                    raise
            finally:
                elapsed = (time.perf_counter() - started) * 1000
                await asyncio.to_thread(self._finish, request_id, endpoint_key, elapsed,
                                        throttled=throttled, retry_after=retry_after)
            if time.monotonic() >= deadline:
                break
        if last_exc is not None:
            raise last_exc
        raise BedrockDeferredError("Bedrock request was deferred")

    def invoke_sync(self, endpoint: BedrockEndpoint, call: Callable[[], T], *,
                    priority: int = 0, max_wait_seconds: float = 12.0) -> T:
        """Synchronous SDK boundary for Strands' managed request threads."""
        if not self.enabled:
            started = time.perf_counter()
            throttled = False
            retry_after = None
            stream_tracked = False
            try:
                response = call()
                if isinstance(response, dict) and "stream" in response:
                    response = dict(response)
                    response["stream"] = _TrackedStream(
                        response["stream"],
                        lambda: self._record_uncontrolled(
                            endpoint, (time.perf_counter() - started) * 1000,
                            throttled=False, retry_after=None,
                        ),
                    )
                    stream_tracked = True
                return response
            except BaseException as exc:
                throttled, retry_after = self._throttle_details(exc)
                raise
            finally:
                if not stream_tracked:
                    self._record_uncontrolled(
                        endpoint, (time.perf_counter() - started) * 1000,
                        throttled=throttled, retry_after=retry_after,
                    )
        deadline = time.monotonic() + max_wait_seconds
        lease = None
        request_id = uuid4().hex
        while lease is None and time.monotonic() < deadline:
            lease = self._reserve([endpoint], priority, request_id)
            if lease is None:
                time.sleep(min(0.025, max(0.005, deadline - time.monotonic())))
        if lease is None:
            self._cancel_waiter(request_id)
            raise BedrockDeferredError("Bedrock endpoint is at capacity or in quota cooldown")
        request_id, endpoint_key = lease
        started = time.perf_counter()
        try:
            response = call()
            if isinstance(response, dict) and "stream" in response:
                response = dict(response)
                response["stream"] = _TrackedStream(
                    response["stream"],
                    lambda: self._finish(request_id, endpoint_key,
                                         (time.perf_counter() - started) * 1000, throttled=False,
                                         retry_after=None),
                )
                return response  # lease released when stream is drained/closed
            self._finish(request_id, endpoint_key, (time.perf_counter() - started) * 1000,
                         throttled=False, retry_after=None)
            return response
        except BaseException as exc:
            throttled, retry_after = self._throttle_details(exc)
            self._finish(request_id, endpoint_key, (time.perf_counter() - started) * 1000,
                         throttled=throttled, retry_after=retry_after)
            raise

    def _cancel_waiter(self, request_id: str) -> None:
        with self._connect() as db:
            db.execute("DELETE FROM bedrock_request_waiters WHERE request_id=?", (request_id,))


class RoutedBotoBedrockClient:
    """Sync boto-compatible proxy used by Mem0's Bedrock adapters.

    Regional clients are authenticated independently with their own API key.
    No boto credential environment variables are changed.
    """

    def __init__(self, controller: BedrockRequestController, endpoints: list[BedrockEndpoint], *,
                 service: str = "bedrock-runtime", priority: int = 1) -> None:
        import boto3
        from botocore import UNSIGNED
        from botocore.config import Config

        self.controller = controller
        self.endpoints = endpoints
        self.priority = priority
        self.clients: dict[str, Any] = {}
        for endpoint in endpoints:
            client = boto3.client(service, region_name=endpoint.region,
                                  config=Config(signature_version=UNSIGNED,
                                                retries={"total_max_attempts": 1}))
            key = endpoint.api_key
            def attach_bearer(request: Any, *, bearer_key: str = key, **_: Any) -> None:
                request.headers["Authorization"] = "Bearer " + bearer_key
            client.meta.events.register(f"before-send.{service}.*", attach_bearer)
            self.clients[endpoint.key] = client

    def _invoke(self, method: str, kwargs: dict[str, Any]) -> Any:
        model_id = str(kwargs.get("modelId", ""))
        if model_id:
            candidates = [e for e in self.endpoints if e.model == model_id]
            if not candidates:
                raise ValueError("No authorized Bedrock endpoint is configured for this model")
        else:
            candidates = self.endpoints

        def request(endpoint: BedrockEndpoint) -> Any:
            return getattr(self.clients[endpoint.key], method)(**kwargs)

        priority = BEDROCK_REQUEST_PRIORITY.get(self.priority)
        return asyncio.run(self.controller.invoke(candidates, request,
                                                  priority=priority,
                                                  max_attempts=max(1, len(candidates) * 2)))

    def invoke_model(self, **kwargs: Any) -> Any:
        return self._invoke("invoke_model", kwargs)

    def converse(self, **kwargs: Any) -> Any:
        return self._invoke("converse", kwargs)

    def close(self) -> None:
        for client in self.clients.values():
            client.close()


class _TrackedStream:
    """Release a shared capacity lease only after a streaming response closes."""

    def __init__(self, stream: Any, finish: Callable[[], None]) -> None:
        self._stream = stream
        self._finish = finish
        self._finished = False

    def __iter__(self):
        try:
            yield from self._stream
        finally:
            self.close()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._stream, name)

    def close(self) -> None:
        if self._finished:
            return
        self._finished = True
        try:
            close = getattr(self._stream, "close", None)
            if close:
                close()
        finally:
            self._finish()


class ControlledBotoClientProxy:
    """Wrap an existing authenticated boto client without changing its auth."""

    _OPERATIONS = {"converse", "converse_stream", "invoke_model",
                   "invoke_model_with_response_stream", "count_tokens"}

    def __init__(self, client: Any, controller: BedrockRequestController,
                 endpoint: BedrockEndpoint) -> None:
        self._client, self._controller, self._endpoint = client, controller, endpoint

    def __getattr__(self, name: str) -> Any:
        value = getattr(self._client, name)
        if name not in self._OPERATIONS or not callable(value):
            return value
        def controlled(*args: Any, **kwargs: Any) -> Any:
            return self._controller.invoke_sync(
                self._endpoint, lambda: value(*args, **kwargs), priority=0,
            )
        return controlled


def verify_titan_region_compatibility(endpoints: list[BedrockEndpoint], *,
                                      dimensions: int = 1024) -> dict[str, Any]:
    """Verify equal output and synthetic nearest-neighbor ranking before writes.

    Uses only fixed synthetic text. It does not access or persist account data.
    """
    if len(endpoints) < 2 or any(endpoint.model != endpoints[0].model for endpoint in endpoints[1:]):
        raise BedrockCompatibilityError("At least two matching Titan endpoints are required")
    scratch = tempfile.TemporaryDirectory(prefix="strands-titan-compat-")
    controller = BedrockRequestController(Path(scratch.name) / "controller.sqlite3", enabled=False)
    routers = [RoutedBotoBedrockClient(controller, [endpoint]) for endpoint in endpoints]
    corpus = [
        "Synthetic project Alpha has an April delivery date and a named owner.",
        "Synthetic mailbox access is reviewed during the security meeting.",
        "Synthetic invoice payment is due after the finance approval.",
        "Synthetic attachment contains a product design specification.",
        "Synthetic calendar reminder describes a quarterly planning session.",
    ]
    queries = ["Who owns the synthetic project and when is delivery?",
               "What does the synthetic security meeting review?"]

    def embed(client: RoutedBotoBedrockClient, text: str) -> list[float]:
        response = client.invoke_model(
            modelId=endpoints[0].model,
            body=json.dumps({"inputText": text, "dimensions": dimensions, "normalize": True}),
            contentType="application/json", accept="application/json",
        )
        vector = json.loads(response["body"].read()).get("embedding")
        if not isinstance(vector, list) or len(vector) != dimensions:
            raise BedrockCompatibilityError("Titan returned an unexpected vector dimension")
        if not all(isinstance(value, (int, float)) and math.isfinite(float(value)) for value in vector):
            raise BedrockCompatibilityError("Titan returned a non-finite vector")
        return [float(value) for value in vector]

    def cosine(left: list[float], right: list[float]) -> float:
        dot = sum(a * b for a, b in zip(left, right))
        left_norm = math.sqrt(sum(a * a for a in left))
        right_norm = math.sqrt(sum(b * b for b in right))
        return dot / (left_norm * right_norm) if left_norm and right_norm else 0.0

    try:
        vectors = [[embed(router, text) for text in corpus + queries] for router in routers]
        min_cosine = min(cosine(vectors[0][i], matrix[i])
                         for matrix in vectors[1:] for i in range(len(corpus + queries)))
        regional_rankings = []
        for matrix in vectors:
            regional_rankings.append([
                sorted(range(len(corpus)), key=lambda idx: -cosine(matrix[query_index], matrix[idx]))
                for query_index in range(len(corpus), len(corpus) + len(queries))
            ])
        rankings_match = all(rankings == regional_rankings[0] for rankings in regional_rankings[1:])
        if min_cosine < 0.9999 or not rankings_match:
            raise BedrockCompatibilityError("Regional Titan vectors or synthetic retrieval ranking differ")
        return {"model": endpoints[0].model, "regions": [endpoint.region for endpoint in endpoints],
                "dimensions": dimensions,
                "samples": len(corpus) + len(queries), "minimum_cross_region_cosine": round(min_cosine, 8),
                "synthetic_rankings_match": rankings_match}
    except BedrockCompatibilityError:
        raise
    except Exception as exc:
        # Keep exception text out of startup logs because some SDK errors can
        # include request details. Type alone is sufficient for diagnostics.
        raise BedrockCompatibilityError("Regional Titan compatibility probe failed (" + type(exc).__name__ + ")") from None
    finally:
        for router in routers:
            router.close()
        scratch.cleanup()
