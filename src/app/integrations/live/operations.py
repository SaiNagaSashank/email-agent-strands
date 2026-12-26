"""Durable, content-free operation journal for live memory mutations."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator


def content_digest(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def operation_id(namespace_key: str, kind: str, source_id: str,
                 version: int | None, digest: str | None) -> str:
    stable = json.dumps([namespace_key, kind, source_id, version, digest],
                        ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(stable.encode("utf-8")).hexdigest()


class MemoryOperationJournal:
    """SQLite journal storing identifiers and digests, never memory contents."""

    STATES = {"pending", "succeeded", "failed", "uncertain"}

    def __init__(self, path: str | Path) -> None:
        self._path = str(path)
        self._memory_db = sqlite3.connect(":memory:", timeout=10, check_same_thread=False) if self._path == ":memory:" else None
        if self._path != ":memory:":
            Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        with self._session() as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS memory_operations ("
                "namespace_key TEXT NOT NULL, operation_id TEXT NOT NULL, "
                "kind TEXT NOT NULL, source_id TEXT NOT NULL, memory_id TEXT, "
                "version INTEGER, content_digest TEXT, status TEXT NOT NULL "
                "CHECK(status IN ('pending','succeeded','failed','uncertain')), "
                "error_type TEXT, updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, "
                "PRIMARY KEY(namespace_key, operation_id))"
            )

    @contextmanager
    def _session(self) -> Iterator[sqlite3.Connection]:
        if self._memory_db is not None:
            with self._memory_db:
                yield self._memory_db
            return
        db = sqlite3.connect(self._path, timeout=10)
        try:
            db.execute("PRAGMA busy_timeout=10000")
            with db:
                yield db
        finally:
            db.close()

    def get(self, namespace_key: str, op_id: str) -> dict[str, Any] | None:
        with self._session() as db:
            db.row_factory = sqlite3.Row
            row = db.execute(
                "SELECT operation_id, kind, source_id, memory_id, version, "
                "content_digest, status, error_type FROM memory_operations "
                "WHERE namespace_key=? AND operation_id=?", (namespace_key, op_id),
            ).fetchone()
            return dict(row) if row else None

    def find_memory_operation(self, namespace_key: str, kind: str,
                              memory_id: str) -> dict[str, Any] | None:
        with self._session() as db:
            db.row_factory = sqlite3.Row
            row = db.execute(
                "SELECT operation_id, kind, source_id, memory_id, version, content_digest, "
                "status, error_type FROM memory_operations WHERE namespace_key=? AND kind=? "
                "AND memory_id=? ORDER BY updated_at DESC LIMIT 1",
                (namespace_key, kind, memory_id),
            ).fetchone()
            return dict(row) if row else None

    def list_unresolved(self, namespace_key: str) -> list[dict[str, Any]]:
        with self._session() as db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute(
                "SELECT operation_id, kind, source_id, memory_id, version, status "
                "FROM memory_operations WHERE namespace_key=? "
                "AND status IN ('pending','uncertain') ORDER BY updated_at",
                (namespace_key,),
            )]

    def begin(self, namespace_key: str, op_id: str, *, kind: str, source_id: str,
              memory_id: str | None = None, version: int | None = None,
              digest: str | None = None) -> dict[str, Any]:
        with self._session() as db:
            db.execute(
                "INSERT INTO memory_operations(namespace_key, operation_id, kind, source_id, "
                "memory_id, version, content_digest, status) VALUES(?,?,?,?,?,?,?,'pending') "
                "ON CONFLICT(namespace_key, operation_id) DO NOTHING",
                (namespace_key, op_id, kind, source_id, memory_id, version, digest),
            )
        record = self.get(namespace_key, op_id)
        assert record is not None
        return record

    def set_status(self, namespace_key: str, op_id: str, status: str, *,
                   memory_id: str | None = None, error_type: str | None = None) -> None:
        if status not in self.STATES:
            raise ValueError(f"Invalid memory operation status: {status}")
        with self._session() as db:
            db.execute(
                "UPDATE memory_operations SET status=?, memory_id=COALESCE(?,memory_id), "
                "error_type=?, updated_at=CURRENT_TIMESTAMP "
                "WHERE namespace_key=? AND operation_id=?",
                (status, memory_id, error_type, namespace_key, op_id),
            )


class UncertainMemoryOperationError(RuntimeError):
    """The provider may have committed; reconcile this operation before retry."""

    retryable = True

    def __init__(self, operation_id: str, message: str) -> None:
        super().__init__(f"{message} (operation_id={operation_id})")
        self.operation_id = operation_id
