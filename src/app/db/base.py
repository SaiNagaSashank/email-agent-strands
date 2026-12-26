"""SQLAlchemy 2.0 base metadata and database session manager."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from contextlib import contextmanager, nullcontext
from pathlib import Path
from threading import RLock
from typing import Any, TypeVar

from sqlalchemy import Engine, create_engine, event
from sqlalchemy.engine import make_url
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker
from sqlalchemy.pool import StaticPool


class Base(DeclarativeBase):
    """Shared declarative base for SQLite and PostgreSQL schemas."""


class DatabaseManager:
    """Manages SQLAlchemy engine and transactional sessions."""

    def __init__(self, database_url: str) -> None:
        self.database_url = database_url
        self.is_sqlite = database_url.startswith("sqlite")
        self.engine: Engine = self._build_engine(database_url)
        # In-memory SQLite uses one connection for every thread. Serialize its
        # transactions and disposal. File-backed SQLite keeps independent WAL connections.
        self._connection_guard = RLock() if isinstance(self.engine.pool, StaticPool) else nullcontext()
        self._session_factory = sessionmaker(
            bind=self.engine,
            autoflush=False,
            expire_on_commit=False,
            class_=Session,
        )

    @staticmethod
    def _build_engine(database_url: str) -> Engine:
        url = make_url(database_url)
        kwargs: dict[str, Any] = {"future": True}

        if url.get_backend_name() == "sqlite":
            db_path = url.database
            if db_path and db_path != ":memory:":
                Path(db_path).parent.mkdir(parents=True, exist_ok=True)
            kwargs["connect_args"] = {"check_same_thread": False}
            if db_path in (None, "", ":memory:"):
                kwargs["poolclass"] = StaticPool
        else:
            kwargs["pool_pre_ping"] = True

        engine = create_engine(database_url, **kwargs)

        if url.get_backend_name() == "sqlite":
            @event.listens_for(engine, "connect")
            def _enable_sqlite_foreign_keys(dbapi_connection: Any, _: Any) -> None:
                cursor = dbapi_connection.cursor()
                cursor.execute("PRAGMA foreign_keys=ON")
                cursor.close()

        return engine

    def create_schema(self) -> None:
        """Create missing tables (used for local dev and isolated test DBs)."""
        from app.db import orm as _orm  # noqa: F401

        if self.is_sqlite and self.engine.url.database not in (None, "", ":memory:"):
            with self.engine.connect() as conn:
                conn.exec_driver_sql("PRAGMA journal_mode=WAL").scalar()
        Base.metadata.create_all(bind=self.engine)
        # create_all skips indexes on existing tables. The launcher can also use
        # databases originally provisioned without Alembic.
        for table in ("email_threads", "email_messages"):
            for index in Base.metadata.tables[table].indexes:
                if index.name in {"ix_email_threads_scope_last_msg", "ix_email_messages_scope_sent_at"}:
                    index.create(bind=self.engine, checkfirst=True)

    @contextmanager
    def session(self) -> Iterator[Session]:
        """Yield a transactional SQLAlchemy session."""
        with self._connection_guard:
            db_session = self._session_factory()
            try:
                yield db_session
                db_session.commit()
            except Exception:
                db_session.rollback()
                raise
            finally:
                db_session.close()

    def ping(self) -> bool:
        """Verify database connectivity."""
        with self._connection_guard, self.engine.connect() as conn:
            conn.exec_driver_sql("SELECT 1")
        return True

    def dispose(self) -> None:
        """Dispose pooled connections cleanly."""
        with self._connection_guard:
            self.engine.dispose()


T = TypeVar("T")


async def finish_db_operation(write: Callable[..., T], /, *args: Any, **kwargs: Any) -> T:
    """Wait for an SQLite operation even if the async caller is cancelled."""
    task = asyncio.create_task(asyncio.to_thread(write, *args, **kwargs))
    cancelled = False
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            cancelled = True
        except Exception:
            break
    try:
        result = task.result()
    finally:
        if cancelled:
            raise asyncio.CancelledError
    return result
