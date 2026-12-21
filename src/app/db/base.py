"""SQLAlchemy 2.0 base metadata and database session manager."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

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

        Base.metadata.create_all(bind=self.engine)

    @contextmanager
    def session(self) -> Iterator[Session]:
        """Yield a transactional SQLAlchemy session."""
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
        with self.engine.connect() as conn:
            conn.exec_driver_sql("SELECT 1")
        return True

    def dispose(self) -> None:
        """Dispose pooled connections cleanly."""
        self.engine.dispose()
