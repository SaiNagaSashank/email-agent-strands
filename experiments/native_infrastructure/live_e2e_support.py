"""Shared, synthetic-only setup for the native application E2E scripts.

The scripts load Bedrock settings through the application's ``Settings`` model.
SeaweedFS credentials come from the documented native S3 identity JSON (or the
application settings when no file is supplied). No secret values are printed.
"""
from __future__ import annotations

import json
import os
import re
from pathlib import Path
from typing import Any

from pydantic import SecretStr

from app.api.deps import AppContainer, build_container
from app.config import AppEnvironment, Settings
from app.email.base import (
    ConnectorAttachmentPayload,
    ConnectorEmailPayload,
    ConnectorSyncBatch,
    ConnectorThreadPayload,
)
from app.email.mock import MockEmailConnector


class ProgressiveSyntheticConnector(MockEmailConnector):
    """Two deterministic synthetic pages; never connects to Gmail."""

    def __init__(self, run_id: str, *, provider_name: str = "mock_gmail") -> None:
        super().__init__(provider_name=provider_name)
        self.run_id = run_id

    def _get_threads(self, account_id: str) -> list[ConnectorThreadPayload]:
        if account_id not in self._threads_by_account:
            from datetime import datetime, timezone

            sent_at = datetime(2026, 12, 22, 9, 0, tzinfo=timezone.utc)
            m1 = ConnectorEmailPayload(
                external_message_id=f"synthetic-{self.run_id}-msg-1",
                external_thread_id=f"synthetic-{self.run_id}-thread-1",
                sender="planner@example.invalid",
                recipients=["reviewer@example.invalid"],
                subject=f"Synthetic Cedar plan {self.run_id}",
                body_text=f"The synthetic Cedar review is Tuesday at 14:00 UTC. Marker {self.run_id}-CEDAR-PLAN.",
                snippet=f"Synthetic Cedar plan {self.run_id}",
                sent_at=sent_at,
                attachments=[ConnectorAttachmentPayload(
                    external_attachment_id=f"synthetic-{self.run_id}-att-1",
                    filename=f"plan-{self.run_id}.txt",
                    content_type="text/plain",
                    size_bytes=len(f"synthetic attachment {self.run_id}"),
                    content_bytes=f"synthetic attachment {self.run_id}".encode(),
                )],
            )
            m2 = ConnectorEmailPayload(
                external_message_id=f"synthetic-{self.run_id}-msg-2",
                external_thread_id=f"synthetic-{self.run_id}-thread-2",
                sender="finance@example.invalid",
                recipients=["reviewer@example.invalid"],
                subject=f"Synthetic Cedar budget {self.run_id}",
                body_text=f"The synthetic Cedar review budget is 42 units. Marker {self.run_id}-CEDAR-BUDGET.",
                snippet=f"Synthetic Cedar budget {self.run_id}",
                sent_at=sent_at,
            )
            self._threads_by_account[account_id] = [
                ConnectorThreadPayload(
                    external_thread_id=m1.external_thread_id,
                    subject=m1.subject,
                    snippet=m1.snippet,
                    participants=[m1.sender, *m1.recipients],
                    last_message_at=sent_at,
                    messages=[m1],
                ),
                ConnectorThreadPayload(
                    external_thread_id=m2.external_thread_id,
                    subject=m2.subject,
                    snippet=m2.snippet,
                    participants=[m2.sender, *m2.recipients],
                    last_message_at=sent_at,
                    messages=[m2],
                ),
            ]
        return self._threads_by_account[account_id]

    async def sync_incremental(self, *, user_id: str, account_id: str,
                               cursor: str | None = None) -> ConnectorSyncBatch:
        threads = self._get_threads(account_id)
        if cursor is None:
            return ConnectorSyncBatch(threads=[threads[0]], next_cursor=f"{self.run_id}-page-2")
        if cursor == f"{self.run_id}-page-2":
            return ConnectorSyncBatch(threads=[threads[1]], next_cursor=f"{self.run_id}-complete")
        return ConnectorSyncBatch(threads=[], next_cursor=f"{self.run_id}-complete")


def load_live_settings(*, run_id: str, endpoint: str | None, s3_config: Path | None,
                       create_run: bool = True) -> tuple[Settings, Path]:
    if not re.fullmatch(r"[A-Za-z0-9]{1,20}", run_id):
        raise ValueError("run ID must contain 1-20 alphanumeric characters")
    settings = Settings()
    if not settings.aws_bearer_token_bedrock or not settings.aws_bearer_token_bedrock.get_secret_value():
        raise RuntimeError("AWS_BEARER_TOKEN_BEDROCK is not configured in application settings")
    if not settings.bedrock_embedding_api_key or not settings.bedrock_embedding_api_key.get_secret_value():
        raise RuntimeError("BEDROCK_EMBEDDING_API_KEY is not configured in application settings")

    access_key = settings.seaweedfs_access_key
    secret_key = settings.seaweedfs_secret_key
    if s3_config is not None:
        payload = json.loads(s3_config.read_text(encoding="utf-8-sig"))
        identity = payload["identities"][0]
        credentials = identity["credentials"][0]
        access_key = SecretStr(str(credentials["accessKey"]))
        secret_key = SecretStr(str(credentials["secretKey"]))
    if not access_key or not access_key.get_secret_value() or not secret_key or not secret_key.get_secret_value():
        raise RuntimeError("SeaweedFS test credentials must come from --s3-config or application settings")

    root = Path("data/native/live-application-e2e").resolve() / run_id
    if create_run:
        if root.exists():
            raise FileExistsError(f"Synthetic run directory already exists: {root}")
        root.mkdir(parents=True)
    elif not root.is_dir():
        raise FileNotFoundError(f"Synthetic run directory does not exist: {root}")
    bucket = f"codex-live-{run_id.lower()}"
    endpoint_value = endpoint or settings.seaweedfs_s3_endpoint
    settings = settings.model_copy(update={
        "app_env": AppEnvironment.DEVELOPMENT,
        "database_url": f"sqlite:///{(root / 'application.sqlite3').as_posix()}",
        "ingestion_ledger_path": str(root / "ingestion.sqlite3"),
        "cognee_data_root": str(root / "cognee"),
        "mem0_qdrant_path": str(root / "mem0-qdrant"),
        "mem0_collection": f"mem0_{run_id.lower()}",
        "default_memory_provider": "cognee",
        "memory_provider_mode": "live",
        "agent_provider_mode": "live",
        "object_storage_mode": "live",
        "object_storage_provider": "seaweedfs",
        "allow_live_llm_for_gmail": False,
        "uvicorn_workers": 1,
        "seaweedfs_s3_endpoint": endpoint_value,
        "seaweedfs_s3_bucket": bucket,
        "seaweedfs_access_key": access_key,
        "seaweedfs_secret_key": secret_key,
    })
    _export_s3_settings(settings)
    _ensure_test_bucket(settings, create=create_run)
    return settings, root


def _export_s3_settings(settings: Settings) -> None:
    os.environ["SEAWEEDFS_S3_ENDPOINT"] = settings.seaweedfs_s3_endpoint
    os.environ["SEAWEEDFS_BUCKET"] = settings.seaweedfs_s3_bucket
    os.environ["SEAWEEDFS_REGION"] = settings.seaweedfs_region
    os.environ["SEAWEEDFS_ACCESS_KEY"] = settings.seaweedfs_access_key.get_secret_value()
    os.environ["SEAWEEDFS_SECRET_KEY"] = settings.seaweedfs_secret_key.get_secret_value()


def _ensure_test_bucket(settings: Settings, *, create: bool) -> None:
    import boto3

    client = boto3.client(
        "s3",
        endpoint_url=settings.seaweedfs_s3_endpoint,
        aws_access_key_id=settings.seaweedfs_access_key.get_secret_value(),
        aws_secret_access_key=settings.seaweedfs_secret_key.get_secret_value(),
        region_name=settings.seaweedfs_region,
    )
    if create:
        client.create_bucket(Bucket=settings.seaweedfs_s3_bucket)
    else:
        client.head_bucket(Bucket=settings.seaweedfs_s3_bucket)
    client.close()


async def make_container(settings: Settings) -> AppContainer:
    container = build_container(settings)
    await container.initialize_live_providers()
    return container


def attach_synthetic_connector(container: AppContainer, connector: ProgressiveSyntheticConnector) -> None:
    container.email_connector = connector
    container.email_sync._default_connector = connector
    container.email_sync._connectors[connector.provider_name] = connector


def print_result(result: dict[str, Any]) -> None:
    print(json.dumps(result, sort_keys=True))
