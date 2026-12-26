"""Centralized application configuration with validation and secret masking."""

from __future__ import annotations

import json
from enum import StrEnum
from functools import lru_cache
from typing import Literal, Self

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.errors import ConfigurationError

SUPPORTED_DB_SCHEMES = (
    "sqlite:///",
    "sqlite://",
    "postgresql://",
    "postgresql+psycopg://",
    "postgresql+asyncpg://",
)


class AppEnvironment(StrEnum):
    DEVELOPMENT = "development"
    TEST = "test"
    STAGING = "staging"
    PRODUCTION = "production"


class Settings(BaseSettings):
    """Validated runtime settings loaded from environment variables and `.env`.

    Secrets are wrapped in ``SecretStr`` so they are automatically masked in
    ``repr()`` and safe when serialized unless explicitly unwrapped by an adapter.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
        populate_by_name=True,
    )

    # Application
    app_name: str = Field(default="strands-enterprise-agent", min_length=1)
    app_env: AppEnvironment = Field(default=AppEnvironment.DEVELOPMENT)
    app_version: str = Field(default="0.1.0", min_length=1)
    app_debug: bool = Field(default=False)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = Field(default="INFO")
    log_format: Literal["json", "console"] = Field(default="json")

    # API server
    api_host: str = Field(default="127.0.0.1", min_length=1)
    api_port: int = Field(default=8000, ge=1, le=65535)
    app_secret_key: SecretStr | None = Field(default=None)

    # Gmail OAuth2 (read-only connector)
    gmail_client_id: str | None = Field(default=None)
    gmail_client_secret: SecretStr | None = Field(default=None)
    gmail_redirect_uri: str = Field(
        default="http://127.0.0.1:5173/oauth/gmail/callback",
        min_length=1,
    )
    gmail_sync_batch_size: int = Field(default=25, ge=1, le=100)

    # Relational metadata storage (SQLite local default, PostgreSQL migration target)
    database_url: str = Field(default="sqlite:///./data/app.sqlite3", min_length=1)

    # User-facing startup selects live providers and reports readiness failures.
    default_memory_provider: str = Field(default="cognee", min_length=1)
    enable_live_memory_providers: bool = Field(default=True)
    agent_provider_mode: Literal["mock", "live", "unavailable"] = Field(default="live")
    memory_provider_mode: Literal["mock", "live", "unavailable"] = Field(default="live")
    object_storage_mode: Literal["mock", "live", "unavailable"] = Field(default="mock")
    allow_live_llm_for_gmail: bool = Field(default=False)
    uvicorn_workers: int = Field(default=1, ge=1)

    # Persistent native storage paths (Step 2 live integrations)
    cognee_data_root: str = Field(default="./data/native/cognee-live", min_length=1)
    cognee_parallel_processing_enabled: bool = Field(default=False)
    cognee_extraction_workers: int = Field(default=2, ge=1, le=4)
    cognee_dedicated_retrieval_worker: bool = Field(default=True)
    cognee_min_available_ram_mb: int = Field(default=1024, ge=128)
    cognee_max_queue_size: int = Field(default=256, ge=4)
    mem0_qdrant_path: str = Field(default="./data/native/mem0-qdrant", min_length=1)
    mem0_collection: str = Field(default="email_memories", min_length=1)
    ingestion_ledger_path: str = Field(default="./data/native/ingestion_ledger.sqlite3", min_length=1)

    # AWS Bedrock — LLM (Nemotron Super 3 120B; kept independent from embeddings)
    require_bedrock_credentials: bool = Field(default=False)
    aws_default_region: str = Field(default="us-east-1", min_length=1)
    aws_bearer_token_bedrock: SecretStr | None = Field(default=None)
    bedrock_llm_model_id: str = Field(default="nvidia.nemotron-super-3-120b", min_length=1)

    # AWS Bedrock — Embeddings (Amazon Titan Text Embeddings V2, 1024 dimensions)
    bedrock_embedding_region: str = Field(default="ap-south-1", min_length=1)
    bedrock_embedding_api_key: SecretStr | None = Field(default=None)
    bedrock_embedding_model_id: str = Field(
        default="amazon.titan-embed-text-v2:0",
        min_length=1,
    )
    embedding_dimensions: int = Field(default=1024, gt=0, le=8192)

    # Independent endpoints for routine extraction and regional Titan routing.
    # The flag defaults off for deployments without the additional credentials.
    bedrock_extraction_api_key: SecretStr | None = Field(default=None)
    bedrock_extraction_model: str = Field(default="nvidia.nemotron-nano-3-30b", min_length=1)
    bedrock_extraction_region: str = Field(default="ap-south-1", min_length=1)
    bedrock_secondary_embedding_api_key: SecretStr | None = Field(default=None)
    bedrock_secondary_embedding_model: str = Field(default="amazon.titan-embed-text-v2:0", min_length=1)
    bedrock_secondary_embedding_region: str = Field(default="us-east-1", min_length=1)
    # JSON array of additional {model,region,api_key} endpoint definitions.
    # SecretStr masks the complete value in repr/diagnostics.
    bedrock_additional_embedding_endpoints: SecretStr | None = Field(default=None)
    bedrock_load_balancing_enabled: bool = Field(default=False)
    bedrock_controller_database: str = Field(default="./data/native/bedrock-controller.sqlite3", min_length=1)
    bedrock_endpoint_max_inflight: int = Field(default=4, ge=1, le=16)
    bedrock_memory_batch_size: int = Field(default=5, ge=3, le=10)

    # Optional vector/graph backends (where supported by memory provider)
    qdrant_url: str = Field(default="http://127.0.0.1:16333", min_length=1)
    qdrant_api_key: SecretStr | None = Field(default=None)
    neo4j_uri: str = Field(default="bolt://127.0.0.1:7687", min_length=1)
    neo4j_username: str = Field(default="neo4j", min_length=1)
    neo4j_password: SecretStr | None = Field(default=None)

    # Object storage (SeaweedFS S3-compatible; Step 1 uses mock)
    object_storage_provider: Literal["mock", "seaweedfs"] = Field(default="mock")
    seaweedfs_s3_endpoint: str = Field(default="http://127.0.0.1:18333", min_length=1)
    seaweedfs_s3_bucket: str = Field(default="strands-agent-artifacts", min_length=1)
    seaweedfs_access_key: SecretStr | None = Field(default=None)
    seaweedfs_secret_key: SecretStr | None = Field(default=None)
    seaweedfs_region: str = Field(default="us-east-1", min_length=1)

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned.startswith(SUPPORTED_DB_SCHEMES):
            raise ValueError(
                "DATABASE_URL must use a supported SQLite or PostgreSQL scheme"
            )
        return cleaned

    @field_validator("aws_default_region", "bedrock_embedding_region", "bedrock_extraction_region",
                     "bedrock_secondary_embedding_region", "seaweedfs_region")
    @classmethod
    def validate_region_nonblank(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned or any(ch.isspace() for ch in cleaned):
            raise ValueError("AWS region must be a non-empty identifier without whitespace")
        return cleaned

    @field_validator("default_memory_provider")
    @classmethod
    def validate_provider_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("DEFAULT_MEMORY_PROVIDER must not be blank")
        return cleaned

    @model_validator(mode="after")
    def validate_cross_field_requirements(self) -> Self:
        # Enforce mandatory credential presence in strict/live modes.
        if self.require_bedrock_credentials or self.app_env == AppEnvironment.PRODUCTION:
            missing: list[str] = []
            if not _has_secret(self.aws_bearer_token_bedrock):
                missing.append("AWS_BEARER_TOKEN_BEDROCK")
            if not _has_secret(self.bedrock_embedding_api_key):
                missing.append("BEDROCK_EMBEDDING_API_KEY")
            if missing:
                raise ValueError(
                    f"Missing mandatory environment variable(s): {', '.join(missing)}"
                )

        if self.bedrock_load_balancing_enabled:
            missing_routing: list[str] = []
            if not _has_secret(self.bedrock_extraction_api_key):
                missing_routing.append("BEDROCK_EXTRACTION_API_KEY")
            if not _has_secret(self.bedrock_embedding_api_key):
                missing_routing.append("BEDROCK_EMBEDDING_API_KEY")
            if not _has_secret(self.bedrock_secondary_embedding_api_key):
                missing_routing.append("BEDROCK_SECONDARY_EMBEDDING_API_KEY")
            if not _has_secret(self.aws_bearer_token_bedrock):
                missing_routing.append("AWS_BEARER_TOKEN_BEDROCK (Super fallback)")
            if missing_routing:
                raise ValueError("Missing mandatory environment variable(s) for Bedrock routing: "
                                 + ", ".join(missing_routing))
            if self.bedrock_embedding_model_id != self.bedrock_secondary_embedding_model:
                raise ValueError("Primary and secondary embedding model IDs must match")
            if self.bedrock_embedding_region == self.bedrock_secondary_embedding_region:
                raise ValueError("Primary and secondary embedding regions must be distinct")
        extra_endpoints = self._parse_additional_embedding_endpoints()
        used_regions = {self.bedrock_embedding_region, self.bedrock_secondary_embedding_region}
        for endpoint in extra_endpoints:
            if endpoint["model"] != self.bedrock_embedding_model_id:
                raise ValueError("All Titan embedding endpoints must use the configured embedding model")
            if endpoint["region"] in used_regions:
                raise ValueError("Each Titan embedding endpoint must use a distinct region")
            used_regions.add(endpoint["region"])
            if not endpoint["api_key"]:
                raise ValueError("Each additional Titan embedding endpoint requires an API key")

        if self.object_storage_provider == "seaweedfs":
            missing_s3: list[str] = []
            if not _has_secret(self.seaweedfs_access_key):
                missing_s3.append("SEAWEEDFS_ACCESS_KEY")
            if not _has_secret(self.seaweedfs_secret_key):
                missing_s3.append("SEAWEEDFS_SECRET_KEY")
            if missing_s3:
                raise ValueError(
                    "Missing mandatory SeaweedFS environment variable(s): "
                    f"{', '.join(missing_s3)}"
                )

        if (
            self.bedrock_embedding_model_id == "amazon.titan-embed-text-v2:0"
            and self.embedding_dimensions not in (256, 512, 1024)
        ):
            raise ValueError(
                "EMBEDDING_DIMENSIONS for amazon.titan-embed-text-v2:0 must be 256, 512, or 1024"
            )

        if self.uvicorn_workers != 1 and (
            self.agent_provider_mode == "live"
            or self.memory_provider_mode == "live"
            or self.object_storage_mode == "live"
        ):
            raise ValueError(
                "UVICORN_WORKERS must be 1 when live providers are enabled (process-local coordinator)."
            )

        return self

    def safe_summary(self) -> dict[str, object]:
        """Return non-secret configuration summary suitable for diagnostics/health."""
        return {
            "app_name": self.app_name,
            "app_env": self.app_env.value,
            "app_version": self.app_version,
            "database_dialect": "sqlite" if self.database_url.startswith("sqlite") else "postgresql",
            "default_memory_provider": self.default_memory_provider,
            "enable_live_memory_providers": self.enable_live_memory_providers,
            "agent_provider_mode": self.agent_provider_mode,
            "memory_provider_mode": self.memory_provider_mode,
            "object_storage_mode": self.object_storage_mode,
            "allow_live_llm_for_gmail": self.allow_live_llm_for_gmail,
            "object_storage_provider": self.object_storage_provider,
            "bedrock_llm_region": self.aws_default_region,
            "bedrock_llm_model_id": self.bedrock_llm_model_id,
            "bedrock_llm_token_configured": _has_secret(self.aws_bearer_token_bedrock),
            "bedrock_embedding_region": self.bedrock_embedding_region,
            "bedrock_embedding_model_id": self.bedrock_embedding_model_id,
            "bedrock_embedding_key_configured": _has_secret(self.bedrock_embedding_api_key),
            "embedding_dimensions": self.embedding_dimensions,
            "bedrock_extraction_region": self.bedrock_extraction_region,
            "bedrock_extraction_model": self.bedrock_extraction_model,
            "bedrock_extraction_key_configured": _has_secret(self.bedrock_extraction_api_key),
            "bedrock_secondary_embedding_region": self.bedrock_secondary_embedding_region,
            "bedrock_secondary_embedding_model": self.bedrock_secondary_embedding_model,
            "bedrock_secondary_embedding_key_configured": _has_secret(self.bedrock_secondary_embedding_api_key),
            "bedrock_additional_embedding_endpoint_count": len(self._parse_additional_embedding_endpoints()),
            "bedrock_load_balancing_enabled": self.bedrock_load_balancing_enabled,
            "bedrock_memory_batch_size": self.bedrock_memory_batch_size,
            "gmail_oauth_configured": bool(
                self.gmail_client_id and _has_secret(self.gmail_client_secret)
            ),
        }

    def _parse_additional_embedding_endpoints(self) -> list[dict[str, str]]:
        if not _has_secret(self.bedrock_additional_embedding_endpoints):
            return []
        try:
            payload = json.loads(self.bedrock_additional_embedding_endpoints.get_secret_value())
        except Exception:
            raise ValueError("BEDROCK_ADDITIONAL_EMBEDDING_ENDPOINTS must be a JSON array") from None
        if not isinstance(payload, list):
            raise ValueError("BEDROCK_ADDITIONAL_EMBEDDING_ENDPOINTS must be a JSON array")
        endpoints: list[dict[str, str]] = []
        for item in payload:
            if not isinstance(item, dict):
                raise ValueError("Each additional embedding endpoint must be an object")
            model = str(item.get("model") or "").strip()
            region = str(item.get("region") or "").strip()
            api_key = str(item.get("api_key") or "").strip()
            if not model or not region or not api_key or any(ch.isspace() for ch in region):
                raise ValueError("Each additional embedding endpoint requires model, region and api_key")
            endpoints.append({"model": model, "region": region, "api_key": api_key})
        return endpoints

    def embedding_endpoint_configs(self) -> list[dict[str, str]]:
        """Return configured endpoints for adapters; callers must never log this value."""
        endpoints = [
            {"model": self.bedrock_embedding_model_id, "region": self.bedrock_embedding_region,
             "api_key": self.bedrock_embedding_api_key.get_secret_value()
             if self.bedrock_embedding_api_key else ""},
            {"model": self.bedrock_secondary_embedding_model,
             "region": self.bedrock_secondary_embedding_region,
             "api_key": self.bedrock_secondary_embedding_api_key.get_secret_value()
             if self.bedrock_secondary_embedding_api_key else ""},
        ]
        return endpoints + self._parse_additional_embedding_endpoints()


def _has_secret(secret: SecretStr | None) -> bool:
    return secret is not None and bool(secret.get_secret_value().strip())


def load_settings(**overrides: object) -> Settings:
    """Load and validate settings, raising ``ConfigurationError`` with safe details."""
    try:
        return Settings(**overrides)
    except Exception as exc:
        # Summarize Pydantic error locations/messages without echoing raw secret inputs.
        errors = getattr(exc, "errors", None)
        if callable(errors):
            details = "; ".join(
                f"{'.'.join(str(part) for part in err.get('loc', ())) or 'config'}: {err.get('msg')}"
                for err in errors()
            )
            raise ConfigurationError(f"Invalid application configuration: {details}") from None
        raise ConfigurationError("Invalid application configuration") from None


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached process-wide settings."""
    return load_settings()
