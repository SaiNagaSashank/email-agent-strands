"""Durable source tombstones that stop sync replay from restoring deleted memory."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator


class MemoryTombstones:
    """Persist intentional source deletion by account namespace and source id.

    Rows contain identifiers only, never email content. A pending row is treated
    as deleted too, so a crash during provider cleanup cannot allow replay to
    restore the source while cleanup is retried.
    """

    def __init__(self, path: str | Path) -> None:
        self._path = str(path)
        self._memory_db = sqlite3.connect(":memory:", timeout=10, check_same_thread=False) if self._path == ":memory:" else None
        if self._path != ":memory:":
            Path(self._path).parent.mkdir(parents=True, exist_ok=True)
        with self._session() as db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS memory_tombstones ("
                "namespace_key TEXT NOT NULL, source_id TEXT NOT NULL, "
                "state TEXT NOT NULL CHECK(state IN ('pending','deleted')), "
                "PRIMARY KEY(namespace_key, source_id))"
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

    def contains(self, namespace_key: str, source_id: str) -> bool:
        with self._session() as db:
            return db.execute(
                "SELECT 1 FROM memory_tombstones WHERE namespace_key=? AND source_id=?",
                (namespace_key, source_id),
            ).fetchone() is not None

    def begin(self, namespace_key: str, source_id: str) -> None:
        with self._session() as db:
            db.execute(
                "INSERT INTO memory_tombstones(namespace_key, source_id, state) VALUES(?,?, 'pending') "
                "ON CONFLICT(namespace_key, source_id) DO NOTHING",
                (namespace_key, source_id),
            )

    def finish(self, namespace_key: str, source_id: str) -> None:
        with self._session() as db:
            db.execute(
                "UPDATE memory_tombstones SET state='deleted' WHERE namespace_key=? AND source_id=?",
                (namespace_key, source_id),
            )

    def clear_namespace(self, namespace_key: str) -> None:
        with self._session() as db:
            db.execute("DELETE FROM memory_tombstones WHERE namespace_key=?", (namespace_key,))

    def list_deleted(self, namespace_key: str) -> list[str]:
        with self._session() as db:
            rows = db.execute(
                "SELECT source_id FROM memory_tombstones WHERE namespace_key=?",
                (namespace_key,),
            ).fetchall()
            return [str(r[0]) for r in rows]
