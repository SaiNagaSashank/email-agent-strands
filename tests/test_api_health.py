"""Application startup and health-check endpoint tests."""

from __future__ import annotations

from fastapi.testclient import TestClient


def test_app_startup_and_liveness(client: TestClient) -> None:
    response = client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ok"
    assert body["environment"] == "test"
    assert "X-Request-Id" in response.headers


def test_readiness_endpoint_reports_mock_providers_and_sanitized_config(
    client: TestClient,
) -> None:
    response = client.get("/health/ready")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ready"
    assert body["database"]["healthy"] is True
    assert body["object_storage"]["healthy"] is True
    assert body["object_storage"]["is_mock"] is True

    providers = body["memory_providers"]
    assert providers["mock_cognee"]["healthy"] is True
    assert providers["mock_mem0"]["healthy"] is True
    assert providers["cognee"]["healthy"] is False
    assert providers["cognee"]["status"] == "disabled_stub"
    assert providers["mem0"]["healthy"] is False
    assert providers["mem0"]["status"] == "disabled_stub"

    cfg = body["config"]
    assert cfg["database_dialect"] == "sqlite"
    assert cfg["embedding_dimensions"] == 1024
    # Ensure secret values are never exposed
    assert "aws_bearer_token_bedrock" not in cfg
    assert "bedrock_embedding_api_key" not in cfg
