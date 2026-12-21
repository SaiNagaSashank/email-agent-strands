"""Resumable, provider-specific ingestion of progressive email batches."""
from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from app.memory.base import MemoryProvider
from app.models.memory import MemoryCreateRequest, MemoryScope
from app.storage.base import ObjectStorageProvider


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


class EmailMemoryIngestor:
    """Stores source artifacts first and then provider memory with stable IDs.

    The ledger is per provider, so switching back to a provider resumes its own
    checkpoint. A failed provider write leaves the source artifact for retry.
    """
    def __init__(self, *, ledger_path: str | Path, storage: ObjectStorageProvider,
                 providers: dict[str, MemoryProvider], timeout: float = 120) -> None:
        self._path = Path(ledger_path); self._path.parent.mkdir(parents=True, exist_ok=True)
        self._storage, self._providers, self._timeout = storage, dict(providers), timeout
        with sqlite3.connect(self._path) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS ingestion (
                user_id TEXT NOT NULL, account_id TEXT NOT NULL, provider TEXT NOT NULL,
                source_id TEXT NOT NULL, content_hash TEXT NOT NULL, object_key TEXT NOT NULL,
                PRIMARY KEY(user_id, account_id, provider, source_id))""")
            db.execute("""CREATE TABLE IF NOT EXISTS cursors (
                user_id TEXT NOT NULL, account_id TEXT NOT NULL, provider TEXT NOT NULL,
                cursor TEXT, complete INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(user_id, account_id, provider))""")

    def _get(self, user: str, account: str, provider: str, source: str) -> tuple[str, str] | None:
        with sqlite3.connect(self._path) as db:
            row = db.execute("SELECT content_hash, object_key FROM ingestion WHERE user_id=? AND account_id=? AND provider=? AND source_id=?", (user,account,provider,source)).fetchone()
        return tuple(row) if row else None

    async def ingest(self, *, user_id: str, scope: MemoryScope, batch: EmailBatch) -> dict[str, int]:
        if batch.account_id != scope.account_id or not user_id or scope.user_id != user_id:
            raise PermissionError("Email batch and memory namespace account identities differ")
        provider = self._providers.get(scope.provider_name)
        if provider is None: raise LookupError(f"Memory provider is not configured: {scope.provider_name}")
        processed = skipped = 0
        for mail in batch.messages:
            if not mail.message_id.strip(): raise ValueError("Stable Gmail message ID is required")
            body = json.dumps({"message_id": mail.message_id, "thread_id": mail.thread_id,
                "subject": mail.subject, "sender": mail.sender, "sent_at": mail.sent_at,
                "body": mail.body}, ensure_ascii=False, sort_keys=True).encode("utf-8")
            digest = hashlib.sha256(body + b"".join(a.data for a in mail.attachments)).hexdigest()
            old = await asyncio.to_thread(self._get, user_id, scope.account_id, scope.provider_name, mail.message_id)
            if old and old[0] == digest:
                skipped += 1; continue
            artifact = await asyncio.wait_for(self._storage.put_object(user_id=user_id, account_id=scope.account_id,
                relative_path=f"email/{mail.message_id}/message.json", data=body, content_type="application/json",
                session_id=scope.session_id, metadata={"source_id": mail.message_id, "thread_id": mail.thread_id}), self._timeout)
            attachments = []
            for attachment in mail.attachments:
                att = await asyncio.wait_for(self._storage.put_object(user_id=user_id, account_id=scope.account_id,
                    relative_path=f"email/{mail.message_id}/attachments/{attachment.attachment_id}/{attachment.filename}",
                    data=attachment.data, content_type=attachment.content_type, session_id=scope.session_id,
                    metadata={"source_id": mail.message_id, "attachment_id": attachment.attachment_id}), self._timeout)
                attachments.append({"attachment_id": attachment.attachment_id, "filename": attachment.filename,
                    "object_key": att.object_key, "sha256": hashlib.sha256(attachment.data).hexdigest()})
            content = f"Email: {mail.subject}\nFrom: {mail.sender}\nDate: {mail.sent_at}\n\n{mail.body}"
            metadata = {**mail.metadata, "source_id": mail.message_id, "email_id": mail.message_id,
                "thread_id": mail.thread_id, "subject": mail.subject, "sender": mail.sender,
                "sent_at": mail.sent_at, "object_key": artifact.object_key, "attachments": attachments,
                "content_sha256": digest}
            await asyncio.wait_for(provider.add_memory(scope, MemoryCreateRequest(content=content,
                metadata=metadata, tags=["email", "ingested"])), self._timeout)
            await asyncio.to_thread(self._commit, user_id, scope.account_id, scope.provider_name,
                mail.message_id, digest, artifact.object_key)
            processed += 1
        await asyncio.to_thread(self._set_cursor, user_id, scope.account_id, scope.provider_name,
            batch.next_cursor, batch.complete)
        return {"processed": processed, "duplicates_skipped": skipped}

    def _commit(self, user: str, account: str, provider: str, source: str, digest: str, key: str) -> None:
        with sqlite3.connect(self._path) as db:
            db.execute("INSERT INTO ingestion VALUES(?,?,?,?,?,?) ON CONFLICT(user_id,account_id,provider,source_id) DO UPDATE SET content_hash=excluded.content_hash,object_key=excluded.object_key", (user,account,provider,source,digest,key))

    def _set_cursor(self, user: str, account: str, provider: str, cursor: str | None, complete: bool) -> None:
        with sqlite3.connect(self._path) as db:
            db.execute("INSERT INTO cursors VALUES(?,?,?,?,?) ON CONFLICT(user_id,account_id,provider) DO UPDATE SET cursor=excluded.cursor,complete=excluded.complete", (user,account,provider,cursor,int(complete)))

    async def coverage(self, *, user_id: str, account_id: str, provider_name: str, available: int) -> IngestionCoverage:
        def read() -> tuple[int,str|None,bool]:
            with sqlite3.connect(self._path) as db:
                count = db.execute("SELECT COUNT(*) FROM ingestion WHERE user_id=? AND account_id=? AND provider=?", (user_id,account_id,provider_name)).fetchone()[0]
                row = db.execute("SELECT cursor,complete FROM cursors WHERE user_id=? AND account_id=? AND provider=?", (user_id,account_id,provider_name)).fetchone()
            return count, (row[0] if row else None), bool(row[1]) if row else False
        count,cursor,complete = await asyncio.to_thread(read)
        return IngestionCoverage(provider_name, count, available, complete and count >= available, cursor)

    async def clear_account(self, user_id: str, account_id: str) -> int:
        def clear() -> int:
            with sqlite3.connect(self._path) as db:
                n = db.execute("DELETE FROM ingestion WHERE user_id=? AND account_id=?", (user_id,account_id)).rowcount
                db.execute("DELETE FROM cursors WHERE user_id=? AND account_id=?", (user_id,account_id))
            return max(n,0)
        return await asyncio.to_thread(clear)
