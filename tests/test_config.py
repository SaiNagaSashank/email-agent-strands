"""Configuration validation and secret-masking tests."""

from __future__ import annotations

import json

import pytest

from app.config import AppEnvironment, load_settings
from app.errors import ConfigurationError


def test_default_dev_settings_valid_without_live_credentials() -> None:
    settings = load_settings(_env_file=None)
    assert settings.database_url.startswith("sqlite")
    assert settings.bedrock_llm_model_id == "nvidia.nemotron-super-3-120b"
    assert settings.bedrock_embedding_model_id == "amazon.titan-embed-text-v2:0"
    assert settings.embedding_dimensions == 1024
    assert settings.aws_default_region == "us-east-1"
    assert settings.bedrock_embedding_region == "ap-south-1"


def test_postgresql_database_url_is_supported() -> None:
    settings = load_settings(
        _env_file=None,
        database_url="postgresql+psycopg://user:pass@localhost:5432/appdb",
    )
    assert settings.safe_summary()["database_dialect"] == "postgresql"


def test_invalid_database_url_rejected() -> None:
    with pytest.raises(ConfigurationError, match="DATABASE_URL"):
        load_settings(_env_file=None, database_url="mysql://localhost/db")


def test_production_mode_requires_bedrock_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AWS_BEARER_TOKEN_BEDROCK", raising=False)
    monkeypatch.delenv("BEDROCK_EMBEDDING_API_KEY", raising=False)
    with pytest.raises(ConfigurationError, match="AWS_BEARER_TOKEN_BEDROCK"):
        load_settings(
            _env_file=None,
            app_env=AppEnvironment.PRODUCTION,
        )


def test_strict_bedrock_flag_requires_both_independent_tokens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("BEDROCK_EMBEDDING_API_KEY", raising=False)
    with pytest.raises(ConfigurationError, match="BEDROCK_EMBEDDING_API_KEY"):
        load_settings(
            _env_file=None,
            require_bedrock_credentials=True,
            aws_bearer_token_bedrock="dummy-llm-token",
        )


def test_seaweedfs_mode_requires_s3_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SEAWEEDFS_ACCESS_KEY", raising=False)
    monkeypatch.delenv("SEAWEEDFS_SECRET_KEY", raising=False)
    with pytest.raises(ConfigurationError, match="SEAWEEDFS_ACCESS_KEY"):
        load_settings(_env_file=None, object_storage_provider="seaweedfs")


def test_invalid_titan_dimensions_rejected() -> None:
    with pytest.raises(ConfigurationError, match="EMBEDDING_DIMENSIONS"):
        load_settings(
            _env_file=None,
            bedrock_embedding_model_id="amazon.titan-embed-text-v2:0",
            embedding_dimensions=768,
        )


def test_secrets_are_masked_in_repr_and_summary() -> None:
    sentinel = "SUPER_SECRET_TOKEN_VALUE_123456"
    settings = load_settings(
        _env_file=None,
        aws_bearer_token_bedrock=sentinel,
        bedrock_embedding_api_key=sentinel,
    )
    assert sentinel not in repr(settings)
    assert sentinel not in str(settings.safe_summary())
    assert settings.safe_summary()["bedrock_llm_token_configured"] is True
    assert settings.safe_summary()["bedrock_embedding_key_configured"] is True


def test_additional_embedding_endpoints_are_configurable_and_secret_safe() -> None:
    key = "additional-endpoint-secret-987"
    settings = load_settings(
        _env_file=None,
        bedrock_additional_embedding_endpoints=json.dumps([
            {"model": "amazon.titan-embed-text-v2:0", "region": "eu-west-1", "api_key": key},
        ]),
    )
    endpoints = settings.embedding_endpoint_configs()
    assert [(item["model"], item["region"]) for item in endpoints[-1:]] == [
        ("amazon.titan-embed-text-v2:0", "eu-west-1"),
    ]
    assert settings.safe_summary()["bedrock_additional_embedding_endpoint_count"] == 1
    assert key not in repr(settings)
    assert key not in str(settings.safe_summary())


@pytest.mark.parametrize("payload", [
        json.dumps([{"model": "amazon.titan-embed-text-v2:0", "region": "ap-south-1", "api_key": "key"}]),
    json.dumps([{"model": "other-model", "region": "eu-west-1", "api_key": "key"}]),
])
def test_additional_embedding_endpoint_rejects_duplicate_region_or_model(payload) -> None:
    with pytest.raises(ConfigurationError):
        load_settings(_env_file=None, bedrock_additional_embedding_endpoints=payload)
