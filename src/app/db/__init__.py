"""Relational metadata storage (SQLite local default, PostgreSQL-ready)."""

from app.db.base import Base, DatabaseManager

__all__ = ["Base", "DatabaseManager"]
