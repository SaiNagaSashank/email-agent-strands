"""Resumable, provider-specific ingestion of progressive email batches."""
from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
import time
from dataclasses import dataclass, field
from pathlib import Path

from app.db.base import finish_db_operation
from typing import Any

from app.memory.base import MemoryProvider
from app.models.memory import MemoryCreateRequest, MemoryScope
from app.storage.base import ObjectStorageProvider
from app.telemetry.ingestion import (
    IngestionMetricsRecorder,
    StageTimings,
    add_stage_ms,
    bind_timings,
    current_timings,
    reset_timings,
)


@dataclass(frozen=True)
class EmailAttachmentInput:
    attachment_id: str
    filename: str
    data: bytes
    content_type: str = "application/octet-stream"


@dataclass(frozen=True)
class EmailInput:
    message_id: str
    thread_id: str
    subject: str
    sender: str
    sent_at: str
    body: str
    attachments: tuple[EmailAttachmentInput, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class EmailBatch:
    account_id: str
    messages: tuple[EmailInput, ...]
    next_cursor: str | None = None
    complete: bool = False


@dataclass(frozen=True)
class IngestionCoverage:
    provider_name: str
    processed: int
    available: int
    complete: bool
    next_cursor: str | None
    artifacts_stored: int = 0
    failed_count: int = 0
    retried_count: int = 0


def _is_permanent_error(exc: Exception) -> bool:
    if getattr(exc, "retryable", None) is False:
        return True
    if isinstance(exc, (PermissionError, ValueError, LookupError)):
        return True
    label = f"{type(exc).__name__} {exc}".casefold()
    return any(
        marker in label
        for marker in (
            "permanent",
            "authentication",
            "accessdenied",
            "access denied",
            "unauthorized",
            "invalid api key",
            "invalid model",
            "validationerror",
        )
    )


class EmailMemoryIngestor:
    """Stores source artifacts first and then provider memory with stable IDs.

    The ledger is per provider, so switching back to a provider resumes its own
    checkpoint. A failed provider write leaves the source artifact for retry.
    """

    def __init__(
        self,
        *,
        ledger_path: str | Path,
        storage: ObjectStorageProvider,
        providers: dict[str, MemoryProvider],
        timeout: float = 180.0,
        storage_timeout: float = 30.0,
        max_retries: int = 2,
        backoff_base: float = 0.5,
        metrics: IngestionMetricsRecorder | None = None,
    ) -> None:
        self._path = Path(ledger_path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._storage = storage
        self._providers = dict(providers)
        self._timeout = timeout
        self._storage_timeout = storage_timeout
        self._max_retries = max_retries
        self._backoff_base = backoff_base
        self.metrics = metrics or IngestionMetricsRecorder()
        self._storage_sem = asyncio.Semaphore(4)
        self._provider_sems: dict[str, asyncio.Semaphore] = {}
        with sqlite3.connect(self._path, timeout=15.0) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA busy_timeout=5000")
            db.execute(
                """CREATE TABLE IF NOT EXISTS ingestion (
                user_id TEXT NOT NULL, account_id TEXT NOT NULL, provider TEXT NOT NULL,
                source_id TEXT NOT NULL, content_hash TEXT NOT NULL, object_key TEXT NOT NULL,
                PRIMARY KEY(user_id, account_id, provider, source_id))"""
            )
            db.execute(
                """CREATE TABLE IF NOT EXISTS cursors (
                user_id TEXT NOT NULL, account_id TEXT NOT NULL, provider TEXT NOT NULL,
                cursor TEXT, complete INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(user_id, account_id, provider))"""
            )
            db.execute(
                """CREATE TABLE IF NOT EXISTS ingestion_stats (
                user_id TEXT NOT NULL, account_id TEXT NOT NULL, provider TEXT NOT NULL,
                failed_batches INTEGER NOT NULL DEFAULT 0,
                retried_batches INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                PRIMARY KEY(user_id, account_id, provider))"""
            )
            db.execute(
                """CREATE TABLE IF NOT EXISTS artifacts_ledger (
                user_id TEXT NOT NULL, account_id TEXT NOT NULL, source_id TEXT NOT NULL,
                object_key TEXT NOT NULL,
                PRIMARY KEY(user_id, account_id, source_id))"""
            )

    def _provider_sem(self, provider_name: str) -> asyncio.Semaphore:
        if provider_name not in self._provider_sems:
            # Cognee (SQLite+Ladybug) and Mem0 (embedded Qdrant) are single-writer local stores;
            # mock providers can run higher concurrency.
            limit = 4 if provider_name.startswith("mock_") else 1
            self._provider_sems[provider_name] = asyncio.Semaphore(limit)
        return self._provider_sems[provider_name]

    def _get(self, user: str, account: str, provider: str, source: str) -> tuple[str, str] | None:
        with sqlite3.connect(self._path) as db:
            row = db.execute(
                "SELECT content_hash, object_key FROM ingestion WHERE user_id=? AND account_id=? AND provider=? AND source_id=?",
                (user, account, provider, source),
            ).fetchone()
        return tuple(row) if row else None

    def indexed_sources(self, user: str, account: str, provider: str) -> set[str]:
        with sqlite3.connect(self._path) as db:
            return {row[0] for row in db.execute(
                "SELECT source_id FROM ingestion WHERE user_id=? AND account_id=? AND provider=?",
                (user, account, provider),
            )}

    def is_message_ingested(self, *, user_id: str, account_id: str, provider_name: str, message_id: str) -> bool:
        return self._get(user_id, account_id, provider_name, message_id) is not None

    async def _upload_with_limit(self, coro_factory: Any) -> Any:
        async with self._storage_sem:
            t0 = time.perf_counter()
            try:
                return await asyncio.wait_for(coro_factory(), self._storage_timeout)
            finally:
                add_stage_ms("seaweedfs_upload_ms", (time.perf_counter() - t0) * 1000.0)

    async def _already_in_provider(self, provider: MemoryProvider, scope: MemoryScope, source_id: str) -> bool:
        try:
            existing = await asyncio.wait_for(provider.list_memories(scope, limit=10000), 10.0)
            return any(r.metadata.get("source_id") == source_id for r in existing)
        except Exception:
            return False

    async def ingest(self, *, user_id: str, scope: MemoryScope, batch: EmailBatch) -> dict[str, int]:
        if batch.account_id != scope.account_id or not user_id or scope.user_id != user_id:
            raise PermissionError("Email batch and memory namespace account identities differ")
        provider = self._providers.get(scope.provider_name)
        if provider is None:
            raise LookupError(f"Memory provider is not configured: {scope.provider_name}")

        inherited_timings = current_timings()
        batch_timings = StageTimings(emails_count=len(batch.messages))
        token = bind_timings(batch_timings) if inherited_timings is None else None
        t_batch_start = time.perf_counter()
        processed = skipped = retries_in_batch = failures_in_batch = 0
        sem = self._provider_sem(scope.provider_name)

        try:
            pending_items: list[tuple[EmailInput, str, str, MemoryCreateRequest]] = []
            for mail in batch.messages:
                if not mail.message_id.strip():
                    raise ValueError("Stable Gmail message ID is required")
                t_parse = time.perf_counter()
                body = json.dumps(
                    {
                        "message_id": mail.message_id,
                        "thread_id": mail.thread_id,
                        "subject": mail.subject,
                        "sender": mail.sender,
                        "sent_at": mail.sent_at,
                        "body": mail.body,
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                ).encode("utf-8")
                digest = hashlib.sha256(body + b"".join(a.data for a in mail.attachments)).hexdigest()
                add_stage_ms("email_parsing_ms", (time.perf_counter() - t_parse) * 1000.0)

                old = await asyncio.to_thread(self._get, user_id, scope.account_id, scope.provider_name, mail.message_id)
                if old and old[0] == digest:
                    skipped += 1
                    continue

                artifact = await self._upload_with_limit(
                    lambda m=mail, b=body: self._storage.put_object(
                        user_id=user_id,
                        account_id=scope.account_id,
                        relative_path=f"email/{m.message_id}/message.json",
                        data=b,
                        content_type="application/json",
                        session_id=scope.session_id,
                        metadata={"source_id": m.message_id, "thread_id": m.thread_id},
                    )
                )
                attachments = []
                for attachment in mail.attachments:
                    att = await self._upload_with_limit(
                        lambda m=mail, a=attachment: self._storage.put_object(
                            user_id=user_id,
                            account_id=scope.account_id,
                            relative_path=f"email/{m.message_id}/attachments/{a.attachment_id}/{a.filename}",
                            data=a.data,
                            content_type=a.content_type,
                            session_id=scope.session_id,
                            metadata={"source_id": m.message_id, "attachment_id": a.attachment_id},
                        )
                    )
                    attachments.append(
                        {
                            "attachment_id": attachment.attachment_id,
                            "filename": attachment.filename,
                            "object_key": att.object_key,
                            "sha256": hashlib.sha256(attachment.data).hexdigest(),
                        }
                    )
                await finish_db_operation(
                    self._record_artifact, user_id, scope.account_id, mail.message_id, artifact.object_key
                )

                content = f"Email: {mail.subject}\nFrom: {mail.sender}\nDate: {mail.sent_at}\n\n{mail.body}"
                metadata = {
                    **mail.metadata,
                    "source_id": mail.message_id,
                    "email_id": mail.message_id,
                    "thread_id": mail.thread_id,
                    "subject": mail.subject,
                    "sender": mail.sender,
                    "sent_at": mail.sent_at,
                    "object_key": artifact.object_key,
                    "attachments": attachments,
                    "content_sha256": digest,
                }
                req = MemoryCreateRequest(content=content, metadata=metadata, tags=["email", "ingested"])
                pending_items.append((mail, digest, artifact.object_key, req))

            batch_fn = getattr(provider, "add_memories_batch", None)
            if batch_fn is not None and len(pending_items) > 1:
                try:
                    async with sem:
                        await asyncio.wait_for(
                            batch_fn(scope, [x[3] for x in pending_items]),
                            max(self._timeout, 60.0 * len(pending_items)),
                        )
                    t_ckpt = time.perf_counter()
                    for mail, digest, obj_key, _req in pending_items:
                        await finish_db_operation(
                            self._commit, user_id, scope.account_id, scope.provider_name, mail.message_id, digest, obj_key
                        )
                        processed += 1
                    add_stage_ms("checkpoint_persist_ms", (time.perf_counter() - t_ckpt) * 1000.0)
                    pending_items = []
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    # A timed-out batch can already have written source rows. Leave
                    # its ledger uncommitted and let the provider reconcile on replay.
                    await finish_db_operation(
                        self._bump_stats, user_id, scope.account_id, scope.provider_name,
                        failed_delta=1, retried_delta=0, last_error=type(exc).__name__,
                    )
                    raise

            for mail, digest, obj_key, req in pending_items:
                for attempt in range(self._max_retries + 1):
                    try:
                        async with sem:
                            if attempt > 0 and await self._already_in_provider(provider, scope, mail.message_id):
                                break
                            await asyncio.wait_for(provider.add_memory(scope, req), self._timeout)
                        break
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        if "intentionally deleted" in str(exc).casefold():
                            skipped += 1
                            await finish_db_operation(
                                self._commit,
                                user_id,
                                scope.account_id,
                                scope.provider_name,
                                mail.message_id,
                                digest,
                                obj_key,
                            )
                            break
                        if _is_permanent_error(exc) or attempt >= self._max_retries:
                            failures_in_batch += 1
                            await finish_db_operation(
                                self._bump_stats,
                                user_id,
                                scope.account_id,
                                scope.provider_name,
                                failed_delta=1,
                                retried_delta=0,
                                last_error=f"{type(exc).__name__}: {exc}"[:300],
                            )
                            raise
                        retries_in_batch += 1
                        await finish_db_operation(
                            self._bump_stats,
                            user_id,
                            scope.account_id,
                            scope.provider_name,
                            failed_delta=0,
                            retried_delta=1,
                            last_error=None,
                        )
                        await asyncio.sleep(self._backoff_base * (2**attempt))

                t_ckpt = time.perf_counter()
                await finish_db_operation(
                    self._commit, user_id, scope.account_id, scope.provider_name, mail.message_id, digest, obj_key
                )
                add_stage_ms("checkpoint_persist_ms", (time.perf_counter() - t_ckpt) * 1000.0)
                processed += 1

            t_ckpt = time.perf_counter()
            await finish_db_operation(
                self._set_cursor, user_id, scope.account_id, scope.provider_name, batch.next_cursor, batch.complete
            )
            add_stage_ms("checkpoint_persist_ms", (time.perf_counter() - t_ckpt) * 1000.0)
            return {
                "processed": processed,
                "duplicates_skipped": skipped,
            }
        finally:
            total_ms = (time.perf_counter() - t_batch_start) * 1000.0
            active = current_timings()
            if active is not None:
                active.total_batch_ms += total_ms
                active.retries += retries_in_batch
                active.failures += failures_in_batch
                active.emails_count = max(active.emails_count, len(batch.messages))
                self.metrics.record(scope.provider_name, active)
            if token is not None:
                reset_timings(token)

    def _record_artifact(self, user: str, account: str, source: str, object_key: str) -> None:
        with sqlite3.connect(self._path) as db:
            db.execute(
                "INSERT INTO artifacts_ledger VALUES(?,?,?,?) ON CONFLICT(user_id,account_id,source_id) DO UPDATE SET object_key=excluded.object_key",
                (user, account, source, object_key),
            )

    def _bump_stats(
        self,
        user: str,
        account: str,
        provider: str,
        *,
        failed_delta: int,
        retried_delta: int,
        last_error: str | None,
    ) -> None:
        with sqlite3.connect(self._path) as db:
            db.execute(
                """INSERT INTO ingestion_stats(user_id, account_id, provider, failed_batches, retried_batches, last_error)
                VALUES(?,?,?,?,?,?)
                ON CONFLICT(user_id,account_id,provider) DO UPDATE SET
                    failed_batches = ingestion_stats.failed_batches + excluded.failed_batches,
                    retried_batches = ingestion_stats.retried_batches + excluded.retried_batches,
                    last_error = COALESCE(excluded.last_error, ingestion_stats.last_error)""",
                (user, account, provider, failed_delta, retried_delta, last_error),
            )

    def _commit(self, user: str, account: str, provider: str, source: str, digest: str, key: str) -> None:
        with sqlite3.connect(self._path) as db:
            db.execute(
                "INSERT INTO ingestion VALUES(?,?,?,?,?,?) ON CONFLICT(user_id,account_id,provider,source_id) DO UPDATE SET content_hash=excluded.content_hash,object_key=excluded.object_key",
                (user, account, provider, source, digest, key),
            )

    def _set_cursor(self, user: str, account: str, provider: str, cursor: str | None, complete: bool) -> None:
        with sqlite3.connect(self._path) as db:
            db.execute(
                "INSERT INTO cursors VALUES(?,?,?,?,?) ON CONFLICT(user_id,account_id,provider) DO UPDATE SET cursor=excluded.cursor,complete=excluded.complete",
                (user, account, provider, cursor, int(complete)),
            )

    async def coverage(self, *, user_id: str, account_id: str, provider_name: str, available: int) -> IngestionCoverage:
        def read() -> tuple[int, str | None, bool, int, int, int]:
            with sqlite3.connect(self._path, timeout=15.0) as db:
                db.execute("PRAGMA busy_timeout=5000")
                count = db.execute(
                    "SELECT COUNT(*) FROM ingestion WHERE user_id=? AND account_id=? AND provider=?",
                    (user_id, account_id, provider_name),
                ).fetchone()[0]
                row = db.execute(
                    "SELECT cursor,complete FROM cursors WHERE user_id=? AND account_id=? AND provider=?",
                    (user_id, account_id, provider_name),
                ).fetchone()
                art_count = db.execute(
                    "SELECT COUNT(*) FROM artifacts_ledger WHERE user_id=? AND account_id=?",
                    (user_id, account_id),
                ).fetchone()[0]
                stats = db.execute(
                    "SELECT failed_batches, retried_batches FROM ingestion_stats WHERE user_id=? AND account_id=? AND provider=?",
                    (user_id, account_id, provider_name),
                ).fetchone()
            return (
                count,
                (row[0] if row else None),
                bool(row[1]) if row else False,
                art_count,
                (stats[0] if stats else 0),
                (stats[1] if stats else 0),
            )

        count, cursor, complete, art_count, failed_count, retried_count = await asyncio.to_thread(read)
        return IngestionCoverage(
            provider_name=provider_name,
            processed=count,
            available=available,
            complete=complete and count >= available,
            next_cursor=cursor,
            artifacts_stored=art_count,
            failed_count=failed_count,
            retried_count=retried_count,
        )

    async def clear_account(self, user_id: str, account_id: str) -> int:
        def clear() -> int:
            with sqlite3.connect(self._path) as db:
                n = db.execute(
                    "DELETE FROM ingestion WHERE user_id=? AND account_id=?", (user_id, account_id)
                ).rowcount
                db.execute("DELETE FROM cursors WHERE user_id=? AND account_id=?", (user_id, account_id))
                db.execute("DELETE FROM ingestion_stats WHERE user_id=? AND account_id=?", (user_id, account_id))
                db.execute("DELETE FROM artifacts_ledger WHERE user_id=? AND account_id=?", (user_id, account_id))
            return n

        return await asyncio.to_thread(clear)

    def export_account_state(self, user_id: str, account_id: str) -> dict[str, Any]:
        """Export only the checkpoint/ledger rows owned by one account."""
        tables = {
            "ingestion": ("user_id", "account_id", "provider", "source_id", "content_hash", "object_key"),
            "cursors": ("user_id", "account_id", "provider", "cursor", "complete"),
            "ingestion_stats": ("user_id", "account_id", "provider", "failed_batches", "retried_batches", "last_error"),
            "artifacts_ledger": ("user_id", "account_id", "source_id", "object_key"),
        }
        with sqlite3.connect(self._path) as db:
            db.row_factory = sqlite3.Row
            data = {
                name: [dict(row) for row in db.execute(
                    f"SELECT {','.join(columns)} FROM {name} WHERE user_id=? AND account_id=?",
                    (user_id, account_id),
                )]
                for name, columns in tables.items()
            }
        return {"schema_version": 1, "user_id": user_id, "account_id": account_id, "tables": data}

    def restore_account_state(self, *, user_id: str, account_id: str, payload: dict[str, Any]) -> None:
        """Atomically replace one account's ledger rows from a validated export."""
        if payload.get("schema_version") != 1 or payload.get("user_id") != user_id or payload.get("account_id") != account_id:
            raise ValueError("Ingestion ledger snapshot identity or schema mismatch")
        tables = {
            "ingestion": ("user_id", "account_id", "provider", "source_id", "content_hash", "object_key"),
            "cursors": ("user_id", "account_id", "provider", "cursor", "complete"),
            "ingestion_stats": ("user_id", "account_id", "provider", "failed_batches", "retried_batches", "last_error"),
            "artifacts_ledger": ("user_id", "account_id", "source_id", "object_key"),
        }
        table_data = payload.get("tables")
        if not isinstance(table_data, dict):
            raise ValueError("Ingestion ledger snapshot tables are invalid")
        with sqlite3.connect(self._path, timeout=30) as db:
            db.execute("PRAGMA busy_timeout=30000")
            for name in tables:
                db.execute(f"DELETE FROM {name} WHERE user_id=? AND account_id=?", (user_id, account_id))
            for name, columns in tables.items():
                rows = table_data.get(name, [])
                if not isinstance(rows, list):
                    raise ValueError(f"Ingestion ledger table {name} is invalid")
                placeholders = ",".join("?" for _ in columns)
                for row in rows:
                    if not isinstance(row, dict) or row.get("user_id") != user_id or row.get("account_id") != account_id:
                        raise ValueError(f"Ingestion ledger row escapes account scope in {name}")
                    db.execute(
                        f"INSERT INTO {name}({','.join(columns)}) VALUES({placeholders})",
                        tuple(row.get(column) for column in columns),
                    )
