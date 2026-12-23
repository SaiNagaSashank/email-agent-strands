"""Shared pytest fixtures using isolated in-memory SQLite databases."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.api.deps import AppContainer, build_container
from app.api.main import create_app
from app.config import AppEnvironment, Settings


@pytest.fixture()
def test_settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        app_env=AppEnvironment.TEST,
        database_url="sqlite:///:memory:",
        ingestion_ledger_path=str(tmp_path / "ingestion_ledger.sqlite3"),
        default_memory_provider="mock_cognee",
        enable_live_memory_providers=False,
        agent_provider_mode="mock",
        memory_provider_mode="mock",
        object_storage_provider="mock",
        log_level="WARNING",
        log_format="json",
    )


@pytest.fixture()
def container(test_settings: Settings) -> Iterator[AppContainer]:
    app_container = build_container(test_settings)
    try:
        yield app_container
    finally:
        app_container.db.dispose()


@pytest.fixture()
def client(test_settings: Settings) -> Iterator[TestClient]:
    app = create_app(test_settings)
    with TestClient(app) as test_client:
        yield test_client
