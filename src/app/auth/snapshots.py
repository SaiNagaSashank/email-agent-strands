"""Workspace archive, snapshot verification, restore, and permanent delete service.

Coordinates with ``WorkspaceCoordinator`` to enforce the single-active-account
barrier, close provider handles, exclude OAuth credentials and AI consent flags
from snapshots, preserve authoritative deletion tombstones, and restore into a
staging directory before activating a fresh workspace generation.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import shutil
import sqlite3
import tempfile
import zipfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Awaitable, Callable

from sqlalchemy import delete, select

from app.db.base import DatabaseManager
from app.db.orm import (
    AgentSessionORM,
    ArtifactMetadataORM,
    ConnectedAccountORM,
    EmailAttachmentORM,
    EmailMessageORM,
    EmailSyncCheckpointORM,
    EmailThreadORM,
    MemoryNamespaceORM,
    MemoryProviderConfigORM,
    MessageORM,
    OAuthStateORM,
    OAuthTokenORM,
    ProviderSyncStatusORM,
    WorkspaceLeaseORM,
    WorkspaceSnapshotORM,
)
from app.errors import ConflictError, NotFoundError, ScopeIsolationError
from app.integrations.live.ingestion import EmailMemoryIngestor
from app.integrations.live.tombstones import MemoryTombstones
from app.jobs.service import BackgroundJobService
from app.logging import get_logger
from app.memory.lifecycle import MemoryLifecycleService
from app.memory.mock import MockMemoryProvider
from app.memory.registry import MemoryProviderRegistry
from app.models.account import AccountStatus, new_id, utc_now
from app.models.memory import MemoryCreateRequest, MemoryScope, build_namespace_key
from app.storage.base import ObjectStorageProvider

logger = get_logger(__name__)

SNAPSHOT_FORMAT = "strands-workspace-snapshot-v1"


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _dt_to_iso(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.isoformat()


def _iso_to_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    return datetime.fromisoformat(value)


def _sqlite_backup(source: Path, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    src = sqlite3.connect(f"file:{source.resolve().as_posix()}?mode=ro", uri=True)
    dst = sqlite3.connect(destination)
    try:
        src.backup(dst)
        row = dst.execute("PRAGMA integrity_check").fetchone()
        if not row or row[0] != "ok":
            raise RuntimeError(f"SQLite backup integrity_check failed for {source.name}")
    finally:
        dst.close()
        src.close()


@dataclass(frozen=True)
class WorkspaceSnapshotInfo:
    snapshot_id: str
    user_id: str
    account_id: str
    email: str | None
    provider: str
    display_label: str
    generation: int
    bucket: str
    object_key: str
    manifest_key: str
    manifest_sha256: str
    size_bytes: int
    file_count: int
    last_sync_at: datetime | None
    memory_coverage: dict[str, int]
    status: str
    progress_stage: str | None
    error_message: str | None
    created_at: datetime
    updated_at: datetime

    @classmethod
    def from_orm(cls, row: WorkspaceSnapshotORM) -> WorkspaceSnapshotInfo:
        return cls(
            snapshot_id=row.snapshot_id,
            user_id=row.user_id,
            account_id=row.account_id,
            email=row.email,
            provider=row.provider,
            display_label=row.display_label,
            generation=row.generation,
            bucket=row.bucket,
            object_key=row.object_key,
            manifest_key=row.manifest_key,
            manifest_sha256=row.manifest_sha256,
            size_bytes=row.size_bytes,
            file_count=row.file_count,
            last_sync_at=row.last_sync_at,
            memory_coverage=dict(row.memory_coverage_json or {}),
            status=row.status,
            progress_stage=row.progress_stage,
            error_message=row.error_message,
            created_at=row.created_at,
            updated_at=row.updated_at,
        )


class WorkspaceSnapshotService:
    """Safe archive, restore, and permanent deletion for single-active workspaces."""

    def __init__(
        self,
        *,
        db: DatabaseManager,
        workspace: Any,
        storage: ObjectStorageProvider,
        memory_registry: MemoryProviderRegistry,
        memory_lifecycle: MemoryLifecycleService,
        ingestor: EmailMemoryIngestor | None = None,
        cognee_data_root: str | None = None,
        mem0_qdrant_path: str | None = None,
        reinit_providers_fn: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self._db = db
        self._workspace = workspace
        self._storage = storage
        self._registry = memory_registry
        self._memory_lifecycle = memory_lifecycle
        self._ingestor = ingestor
        self._cognee_data_root = cognee_data_root
        self._mem0_qdrant_path = mem0_qdrant_path
        self._reinit_providers_fn = reinit_providers_fn
        # Authoritative deletion markers retained across snapshot restorations:
        # (user_id, account_id, provider_name) -> set[source_id]
        self._authoritative_tombstones: dict[tuple[str, str, str], set[str]] = {}

    def record_authoritative_tombstone(
        self, *, user_id: str, account_id: str, provider_name: str, source_id: str
    ) -> None:
        self._authoritative_tombstones.setdefault((user_id, account_id, provider_name), set()).add(
            source_id
        )

    def _collect_authoritative_tombstones(
        self, *, user_id: str, account_id: str, provider_name: str
    ) -> set[str]:
        markers = set(self._authoritative_tombstones.get((user_id, account_id, provider_name), set()))
        ns = build_namespace_key(user_id, account_id, provider_name)
        prov = self._registry.get(provider_name) if provider_name in self._registry.list_names() else None
        if isinstance(prov, MockMemoryProvider):
            scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name=provider_name)
            markers.update(prov.list_tombstones(scope))
        tombstones = getattr(prov, "_tombstones", None)
        if isinstance(tombstones, MemoryTombstones):
            markers.update(tombstones.list_deleted(ns))
        return markers

    def list_snapshots(self, *, user_id: str) -> list[WorkspaceSnapshotInfo]:
        with self._db.session() as db:
            rows = (
                db.execute(
                    select(WorkspaceSnapshotORM)
                    .where(
                        WorkspaceSnapshotORM.user_id == user_id,
                        WorkspaceSnapshotORM.status != "deleted",
                    )
                    .order_by(WorkspaceSnapshotORM.created_at.desc())
                )
                .scalars()
                .all()
            )
            return [WorkspaceSnapshotInfo.from_orm(row) for row in rows]

    def get_latest_snapshot_for_email(
        self, *, user_id: str, email: str
    ) -> WorkspaceSnapshotInfo | None:
        with self._db.session() as db:
            row = (
                db.execute(
                    select(WorkspaceSnapshotORM)
                    .where(
                        WorkspaceSnapshotORM.user_id == user_id,
                        WorkspaceSnapshotORM.email == email,
                        WorkspaceSnapshotORM.status == "archived",
                    )
                    .order_by(WorkspaceSnapshotORM.created_at.desc())
                )
                .scalars()
                .first()
            )
            return WorkspaceSnapshotInfo.from_orm(row) if row is not None else None

    def get_snapshot(self, *, user_id: str, snapshot_id: str) -> WorkspaceSnapshotInfo:
        with self._db.session() as db:
            row = db.get(WorkspaceSnapshotORM, snapshot_id)
            if row is None or row.status == "deleted":
                raise NotFoundError("Workspace snapshot not found")
            if row.user_id != user_id:
                raise ScopeIsolationError("Workspace snapshot does not belong to the authenticated user")
            return WorkspaceSnapshotInfo.from_orm(row)

    def _export_account_sql(self, *, user_id: str, account_id: str) -> tuple[dict[str, Any], datetime | None]:
        """Export account-scoped SQLite tables, explicitly excluding OAuth tokens and AI consent."""
        with self._db.session() as db:
            sessions = db.execute(
                select(AgentSessionORM).where(
                    AgentSessionORM.user_id == user_id, AgentSessionORM.account_id == account_id
                )
            ).scalars().all()
            messages = db.execute(
                select(MessageORM).where(
                    MessageORM.user_id == user_id, MessageORM.account_id == account_id
                )
            ).scalars().all()
            configs = db.execute(
                select(MemoryProviderConfigORM).where(
                    MemoryProviderConfigORM.user_id == user_id,
                    MemoryProviderConfigORM.account_id == account_id,
                )
            ).scalars().all()
            namespaces = db.execute(
                select(MemoryNamespaceORM).where(
                    MemoryNamespaceORM.user_id == user_id,
                    MemoryNamespaceORM.account_id == account_id,
                )
            ).scalars().all()
            artifacts = db.execute(
                select(ArtifactMetadataORM).where(
                    ArtifactMetadataORM.user_id == user_id,
                    ArtifactMetadataORM.account_id == account_id,
                )
            ).scalars().all()
            threads = db.execute(
                select(EmailThreadORM).where(
                    EmailThreadORM.user_id == user_id, EmailThreadORM.account_id == account_id
                )
            ).scalars().all()
            emails = db.execute(
                select(EmailMessageORM).where(
                    EmailMessageORM.user_id == user_id, EmailMessageORM.account_id == account_id
                )
            ).scalars().all()
            attachments = db.execute(
                select(EmailAttachmentORM).where(
                    EmailAttachmentORM.user_id == user_id,
                    EmailAttachmentORM.account_id == account_id,
                )
            ).scalars().all()
            sync_statuses = db.execute(
                select(ProviderSyncStatusORM).where(
                    ProviderSyncStatusORM.user_id == user_id,
                    ProviderSyncStatusORM.account_id == account_id,
                )
            ).scalars().all()
            checkpoints = db.execute(
                select(EmailSyncCheckpointORM).where(
                    EmailSyncCheckpointORM.user_id == user_id,
                    EmailSyncCheckpointORM.account_id == account_id,
                )
            ).scalars().all()

            last_sync_at: datetime | None = None
            for cp in checkpoints:
                if cp.last_synced_at and (last_sync_at is None or cp.last_synced_at > last_sync_at):
                    last_sync_at = cp.last_synced_at

            payload = {
                "agent_sessions": [
                    {
                        "session_id": s.session_id,
                        "user_id": s.user_id,
                        "account_id": s.account_id,
                        "title": s.title,
                        "active_memory_provider": s.active_memory_provider,
                        "status": s.status,
                        "metadata_json": s.metadata_json,
                        "created_at": _dt_to_iso(s.created_at),
                        "updated_at": _dt_to_iso(s.updated_at),
                    }
                    for s in sessions
                ],
                "messages": [
                    {
                        "message_id": m.message_id,
                        "session_id": m.session_id,
                        "user_id": m.user_id,
                        "account_id": m.account_id,
                        "role": m.role,
                        "content": m.content,
                        "memory_provider": m.memory_provider,
                        "metadata_json": m.metadata_json,
                        "created_at": _dt_to_iso(m.created_at),
                    }
                    for m in messages
                ],
                "memory_provider_configs": [
                    {
                        "config_id": c.config_id,
                        "user_id": c.user_id,
                        "account_id": c.account_id,
                        "provider_name": c.provider_name,
                        "is_active": c.is_active,
                        "namespace_key": c.namespace_key,
                        "settings_json": c.settings_json,
                        "created_at": _dt_to_iso(c.created_at),
                        "updated_at": _dt_to_iso(c.updated_at),
                    }
                    for c in configs
                ],
                "memory_namespaces": [
                    {
                        "namespace_id": ns.namespace_id,
                        "user_id": ns.user_id,
                        "account_id": ns.account_id,
                        "provider_name": ns.provider_name,
                        "namespace_key": ns.namespace_key,
                        "status": ns.status,
                        "created_at": _dt_to_iso(ns.created_at),
                        "cleared_at": _dt_to_iso(ns.cleared_at),
                    }
                    for ns in namespaces
                ],
                "artifact_metadata": [
                    {
                        "artifact_id": a.artifact_id,
                        "user_id": a.user_id,
                        "account_id": a.account_id,
                        "session_id": a.session_id,
                        "storage_provider": a.storage_provider,
                        "bucket": a.bucket,
                        "object_key": a.object_key,
                        "content_type": a.content_type,
                        "size_bytes": a.size_bytes,
                        "checksum_sha256": a.checksum_sha256,
                        "metadata_json": a.metadata_json,
                        "created_at": _dt_to_iso(a.created_at),
                    }
                    for a in artifacts
                ],
                "email_threads": [
                    {
                        "thread_id": t.thread_id,
                        "user_id": t.user_id,
                        "account_id": t.account_id,
                        "provider": t.provider,
                        "external_thread_id": t.external_thread_id,
                        "subject": t.subject,
                        "snippet": t.snippet,
                        "participants_json": t.participants_json,
                        "message_count": t.message_count,
                        "last_message_at": _dt_to_iso(t.last_message_at),
                        "created_at": _dt_to_iso(t.created_at),
                        "updated_at": _dt_to_iso(t.updated_at),
                    }
                    for t in threads
                ],
                "emails": [
                    {
                        "email_id": e.email_id,
                        "thread_id": e.thread_id,
                        "user_id": e.user_id,
                        "account_id": e.account_id,
                        "provider": e.provider,
                        "external_message_id": e.external_message_id,
                        "sender": e.sender,
                        "recipients_json": e.recipients_json,
                        "subject": e.subject,
                        "body_text": e.body_text,
                        "snippet": e.snippet,
                        "labels_json": e.labels_json,
                        "is_unread": e.is_unread,
                        "has_attachments": e.has_attachments,
                        "sent_at": _dt_to_iso(e.sent_at),
                        "created_at": _dt_to_iso(e.created_at),
                    }
                    for e in emails
                ],
                "email_attachments": [
                    {
                        "attachment_id": att.attachment_id,
                        "email_id": att.email_id,
                        "user_id": att.user_id,
                        "account_id": att.account_id,
                        "external_attachment_id": att.external_attachment_id,
                        "filename": att.filename,
                        "content_type": att.content_type,
                        "size_bytes": att.size_bytes,
                        "storage_artifact_id": att.storage_artifact_id,
                        "metadata_json": att.metadata_json,
                        "created_at": _dt_to_iso(att.created_at),
                    }
                    for att in attachments
                ],
                "provider_sync_status": [
                    {
                        "sync_id": st.sync_id,
                        "user_id": st.user_id,
                        "account_id": st.account_id,
                        "source_provider": st.source_provider,
                        "target_provider": st.target_provider,
                        "namespace_id": st.namespace_id,
                        "status": st.status,
                        "items_synced": st.items_synced,
                        "items_failed": st.items_failed,
                        "last_synced_at": _dt_to_iso(st.last_synced_at),
                        "error_summary": st.error_summary,
                        "created_at": _dt_to_iso(st.created_at),
                        "updated_at": _dt_to_iso(st.updated_at),
                    }
                    for st in sync_statuses
                ],
                "sync_checkpoints": [
                    {
                        "checkpoint_id": cp.checkpoint_id,
                        "user_id": cp.user_id,
                        "account_id": cp.account_id,
                        "provider": cp.provider,
                        "cursor": cp.cursor,
                        "stage": cp.stage,
                        "page_token": cp.page_token,
                        "progress_percent": cp.progress_percent,
                        "pending_emails": cp.pending_emails,
                        "failed_count": cp.failed_count,
                        "coverage_label": cp.coverage_label,
                        "status": cp.status,
                        "emails_synced": cp.emails_synced,
                        "last_synced_at": _dt_to_iso(cp.last_synced_at),
                        "error_summary": cp.error_summary,
                        "updated_at": _dt_to_iso(cp.updated_at),
                    }
                    for cp in checkpoints
                ],
            }
            return payload, last_sync_at

    def _clear_active_account_sql(self, *, user_id: str, account_id: str) -> None:
        with self._db.session() as db:
            for orm_cls in (
                MessageORM,
                AgentSessionORM,
                ArtifactMetadataORM,
                ProviderSyncStatusORM,
                MemoryNamespaceORM,
                MemoryProviderConfigORM,
                EmailAttachmentORM,
                EmailMessageORM,
                EmailThreadORM,
                EmailSyncCheckpointORM,
                OAuthTokenORM,
                OAuthStateORM,
            ):
                db.execute(
                    delete(orm_cls).where(
                        orm_cls.user_id == user_id,
                        orm_cls.account_id == account_id,
                    )
                )

    def _restore_account_sql(
        self, *, user_id: str, account_id: str, data: dict[str, Any]
    ) -> None:
        self._clear_active_account_sql(user_id=user_id, account_id=account_id)
        with self._db.session() as db:
            for s in data.get("agent_sessions", []):
                db.add(
                    AgentSessionORM(
                        session_id=s["session_id"],
                        user_id=user_id,
                        account_id=account_id,
                        title=s["title"],
                        active_memory_provider=s["active_memory_provider"],
                        status=s["status"],
                        metadata_json=s.get("metadata_json", {}),
                        created_at=_iso_to_dt(s.get("created_at")) or utc_now(),
                        updated_at=_iso_to_dt(s.get("updated_at")) or utc_now(),
                    )
                )
            for m in data.get("messages", []):
                db.add(
                    MessageORM(
                        message_id=m["message_id"],
                        session_id=m["session_id"],
                        user_id=user_id,
                        account_id=account_id,
                        role=m["role"],
                        content=m["content"],
                        memory_provider=m.get("memory_provider"),
                        metadata_json=m.get("metadata_json", {}),
                        created_at=_iso_to_dt(m.get("created_at")) or utc_now(),
                    )
                )
            for c in data.get("memory_provider_configs", []):
                db.add(
                    MemoryProviderConfigORM(
                        config_id=c["config_id"],
                        user_id=user_id,
                        account_id=account_id,
                        provider_name=c["provider_name"],
                        is_active=bool(c["is_active"]),
                        namespace_key=c["namespace_key"],
                        settings_json=c.get("settings_json", {}),
                        created_at=_iso_to_dt(c.get("created_at")) or utc_now(),
                        updated_at=_iso_to_dt(c.get("updated_at")) or utc_now(),
                    )
                )
            for ns in data.get("memory_namespaces", []):
                db.add(
                    MemoryNamespaceORM(
                        namespace_id=ns["namespace_id"],
                        user_id=user_id,
                        account_id=account_id,
                        provider_name=ns["provider_name"],
                        namespace_key=ns["namespace_key"],
                        status=ns.get("status", "active"),
                        created_at=_iso_to_dt(ns.get("created_at")) or utc_now(),
                        cleared_at=_iso_to_dt(ns.get("cleared_at")),
                    )
                )
            for a in data.get("artifact_metadata", []):
                db.add(
                    ArtifactMetadataORM(
                        artifact_id=a["artifact_id"],
                        user_id=user_id,
                        account_id=account_id,
                        session_id=a.get("session_id"),
                        storage_provider=a["storage_provider"],
                        bucket=a["bucket"],
                        object_key=a["object_key"],
                        content_type=a["content_type"],
                        size_bytes=int(a["size_bytes"]),
                        checksum_sha256=a["checksum_sha256"],
                        metadata_json=a.get("metadata_json", {}),
                        created_at=_iso_to_dt(a.get("created_at")) or utc_now(),
                    )
                )
            for t in data.get("email_threads", []):
                db.add(
                    EmailThreadORM(
                        thread_id=t["thread_id"],
                        user_id=user_id,
                        account_id=account_id,
                        provider=t.get("provider", "gmail"),
                        external_thread_id=t["external_thread_id"],
                        subject=t["subject"],
                        snippet=t.get("snippet", ""),
                        participants_json=t.get("participants_json", []),
                        message_count=int(t.get("message_count", 0)),
                        last_message_at=_iso_to_dt(t.get("last_message_at")) or utc_now(),
                        created_at=_iso_to_dt(t.get("created_at")) or utc_now(),
                        updated_at=_iso_to_dt(t.get("updated_at")) or utc_now(),
                    )
                )
            for e in data.get("emails", []):
                db.add(
                    EmailMessageORM(
                        email_id=e["email_id"],
                        thread_id=e["thread_id"],
                        user_id=user_id,
                        account_id=account_id,
                        provider=e.get("provider", "gmail"),
                        external_message_id=e["external_message_id"],
                        sender=e["sender"],
                        recipients_json=e.get("recipients_json", []),
                        subject=e["subject"],
                        body_text=e.get("body_text", ""),
                        snippet=e.get("snippet", ""),
                        labels_json=e.get("labels_json", []),
                        is_unread=bool(e.get("is_unread", False)),
                        has_attachments=bool(e.get("has_attachments", False)),
                        sent_at=_iso_to_dt(e.get("sent_at")) or utc_now(),
                        created_at=_iso_to_dt(e.get("created_at")) or utc_now(),
                    )
                )
            for att in data.get("email_attachments", []):
                db.add(
                    EmailAttachmentORM(
                        attachment_id=att["attachment_id"],
                        email_id=att["email_id"],
                        user_id=user_id,
                        account_id=account_id,
                        external_attachment_id=att["external_attachment_id"],
                        filename=att["filename"],
                        content_type=att["content_type"],
                        size_bytes=int(att.get("size_bytes", 0)),
                        storage_artifact_id=att.get("storage_artifact_id"),
                        metadata_json=att.get("metadata_json", {}),
                        created_at=_iso_to_dt(att.get("created_at")) or utc_now(),
                    )
                )
            for st in data.get("provider_sync_status", []):
                db.add(
                    ProviderSyncStatusORM(
                        sync_id=st["sync_id"],
                        user_id=user_id,
                        account_id=account_id,
                        source_provider=st["source_provider"],
                        target_provider=st["target_provider"],
                        namespace_id=st.get("namespace_id"),
                        status=st["status"],
                        items_synced=int(st.get("items_synced", 0)),
                        items_failed=int(st.get("items_failed", 0)),
                        last_synced_at=_iso_to_dt(st.get("last_synced_at")),
                        error_summary=st.get("error_summary"),
                        created_at=_iso_to_dt(st.get("created_at")) or utc_now(),
                        updated_at=_iso_to_dt(st.get("updated_at")) or utc_now(),
                    )
                )
            for cp in data.get("sync_checkpoints", []):
                db.add(
                    EmailSyncCheckpointORM(
                        checkpoint_id=cp["checkpoint_id"],
                        user_id=user_id,
                        account_id=account_id,
                        provider=cp["provider"],
                        cursor=cp.get("cursor"),
                        stage=cp.get("stage", "idle"),
                        page_token=cp.get("page_token"),
                        progress_percent=int(cp.get("progress_percent", 0)),
                        pending_emails=int(cp.get("pending_emails", 0)),
                        failed_count=int(cp.get("failed_count", 0)),
                        coverage_label=cp.get("coverage_label", "Not synced yet"),
                        status=cp.get("status", "idle"),
                        emails_synced=int(cp.get("emails_synced", 0)),
                        last_synced_at=_iso_to_dt(cp.get("last_synced_at")),
                        error_summary=cp.get("error_summary"),
                        updated_at=_iso_to_dt(cp.get("updated_at")) or utc_now(),
                    )
                )

    async def archive_workspace(
        self,
        *,
        user_id: str,
        account_id: str,
    ) -> WorkspaceSnapshotInfo:
        """Archive an active workspace into SeaweedFS/ObjectStorage, then unload it."""
        async with self._workspace._gate:
            with self._db.session() as db:
                acct = db.get(ConnectedAccountORM, account_id)
                if acct is None or acct.user_id != user_id:
                    raise NotFoundError("Account not found")
                if acct.status in (AccountStatus.ARCHIVED.value, AccountStatus.CLEARING.value):
                    raise ConflictError(f"Account is already {acct.status}")
                acct_snapshot = {
                    "account_id": acct.account_id,
                    "user_id": acct.user_id,
                    "email": acct.email,
                    "provider": acct.provider,
                    "display_label": acct.display_label,
                    "active_memory_provider": acct.active_memory_provider,
                }
                lease_row = self._workspace._get_or_create_row(db, user_id)
                prev_generation = lease_row.generation
                # Step 1: Block new writes and invalidate active generation
                lease_row.generation += 1
                lease_row.workspace_state = "archiving"
                lease_row.operation_stage = "blocking_writes"
                lease_row.operation_error = None
                lease_row.updated_at = utc_now()
                acct.status = AccountStatus.ARCHIVING.value
                acct.updated_at = utc_now()

            snapshot_id = new_id("snap")
            object_key = f"snapshots/{user_id}/{account_id}/{snapshot_id}/workspace.zip"
            tmp_object_key = f"{object_key}.tmp"
            manifest_key = f"snapshots/{user_id}/{account_id}/{snapshot_id}/manifest.json"
            now = utc_now()

            with self._db.session() as db:
                db.add(
                    WorkspaceSnapshotORM(
                        snapshot_id=snapshot_id,
                        user_id=user_id,
                        account_id=account_id,
                        email=acct_snapshot["email"],
                        provider=acct_snapshot["provider"],
                        display_label=acct_snapshot["display_label"],
                        generation=prev_generation,
                        bucket=self._storage.bucket,
                        object_key=object_key,
                        manifest_key=manifest_key,
                        manifest_sha256="",
                        size_bytes=0,
                        file_count=0,
                        last_sync_at=None,
                        memory_coverage_json={},
                        status="archiving",
                        progress_stage="blocking_writes",
                        created_at=now,
                        updated_at=now,
                    )
                )

            closed_live_providers = False
            try:
                # Step 2: Drain or safely cancel in-flight jobs
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="archiving",
                    operation_stage="draining_jobs",
                )
                BackgroundJobService(self._db).cancel_all_for_account(
                    user_id=user_id, account_id=account_id
                )

                # Collect memory records & coverage before closing provider handles
                memory_export: dict[str, Any] = {}
                memory_coverage: dict[str, int] = {}
                for provider_name in self._registry.list_names():
                    prov = self._registry.get(provider_name)
                    scope = MemoryScope.create(
                        user_id=user_id, account_id=account_id, provider_name=provider_name
                    )
                    items: list[dict[str, Any]] = []
                    if prov.capabilities.supports_list:
                        try:
                            records = await prov.list_memories(scope, limit=10000)
                            for rec in records:
                                items.append(rec.model_dump(mode="json"))
                        except Exception:
                            items = []
                    tombstones = sorted(
                        self._collect_authoritative_tombstones(
                            user_id=user_id, account_id=account_id, provider_name=provider_name
                        )
                    )
                    if items or tombstones:
                        memory_export[provider_name] = {
                            "records": items,
                            "tombstones": tombstones,
                        }
                    if not prov.capabilities.is_mock or items:
                        memory_coverage[provider_name] = len(items)

                # Step 3: Close provider storage handles
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="archiving",
                    operation_stage="closing_providers",
                )
                for provider_name in self._registry.list_names():
                    prov = self._registry.get(provider_name)
                    close_fn = getattr(prov, "close", None)
                    if close_fn is not None and not prov.capabilities.is_mock:
                        await close_fn()
                        closed_live_providers = True

                # Step 4: Create and verify the snapshot in a clean staging tree
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="archiving",
                    operation_stage="creating_snapshot",
                )
                sql_export, last_sync_at = self._export_account_sql(
                    user_id=user_id, account_id=account_id
                )

                with tempfile.TemporaryDirectory(prefix=f"snap_{snapshot_id}_") as tmp_dir:
                    stage = Path(tmp_dir) / "stage"
                    stage.mkdir(parents=True, exist_ok=True)
                    (stage / "account_export.json").write_text(
                        json.dumps(sql_export, indent=2), encoding="utf-8"
                    )
                    (stage / "memory_export.json").write_text(
                        json.dumps(memory_export, indent=2), encoding="utf-8"
                    )

                    # Copy closed live provider trees if configured (excluding .env* and *.log)
                    for label, root_str in (
                        ("cognee", self._cognee_data_root),
                        ("mem0", self._mem0_qdrant_path),
                    ):
                        if root_str and Path(root_str).exists():
                            src_root = Path(root_str)
                            dst_root = stage / "providers" / label
                            shutil.copytree(
                                src_root,
                                dst_root,
                                ignore=lambda _d, names: {
                                    n
                                    for n in names
                                    if n.startswith(".env") or n.endswith(".log")
                                },
                            )
                            for db_file in src_root.rglob("*.sqlite3"):
                                rel = db_file.relative_to(src_root)
                                _sqlite_backup(db_file, dst_root / rel)

                    # Export SeaweedFS/ObjectStorage artifacts under account prefix
                    objects = await self._storage.list_account_objects(
                        user_id=user_id, account_id=account_id
                    )
                    seaweed_entries: list[dict[str, Any]] = []
                    for obj in objects:
                        obj_key = str(obj["object_key"])
                        rel_path = str(obj["relative_path"])
                        body = await self._storage.get_object(
                            user_id=user_id, account_id=account_id, object_key=obj_key
                        )
                        target = stage / "seaweedfs-objects" / rel_path
                        target.parent.mkdir(parents=True, exist_ok=True)
                        target.write_bytes(body)
                        seaweed_entries.append(
                            {
                                "object_key": obj_key,
                                "relative_path": rel_path,
                                "sha256": _sha256_bytes(body),
                                "content_type": obj.get("content_type", "application/octet-stream"),
                                "metadata": obj.get("metadata", {}),
                            }
                        )

                    files_manifest = [
                        {
                            "path": p.relative_to(stage).as_posix(),
                            "size": p.stat().st_size,
                            "sha256": _sha256_file(p),
                        }
                        for p in sorted(stage.rglob("*"))
                        if p.is_file()
                    ]
                    manifest = {
                        "format": SNAPSHOT_FORMAT,
                        "snapshot_id": snapshot_id,
                        "user_id": user_id,
                        "account_id": account_id,
                        "email": acct_snapshot["email"],
                        "provider": acct_snapshot["provider"],
                        "display_label": acct_snapshot["display_label"],
                        "active_memory_provider": acct_snapshot["active_memory_provider"],
                        "generation": prev_generation,
                        "created_at": utc_now().isoformat(),
                        "providers_quiesced": True,
                        "memory_coverage": memory_coverage,
                        "seaweedfs_objects": seaweed_entries,
                        "files": files_manifest,
                    }
                    manifest_bytes = json.dumps(manifest, indent=2).encode("utf-8")
                    manifest_sha = _sha256_bytes(manifest_bytes)

                    bundle_path = Path(tmp_dir) / "workspace.zip"
                    with zipfile.ZipFile(bundle_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                        for p in sorted(stage.rglob("*")):
                            if p.is_file():
                                zf.write(p, p.relative_to(stage).as_posix())
                    bundle_bytes = bundle_path.read_bytes()
                    bundle_sha = _sha256_bytes(bundle_bytes)

                    # Verify uploaded bytes via temp key before publishing final manifest
                    self._workspace.set_workspace_operation(
                        user_id=user_id,
                        workspace_state="archiving",
                        operation_stage="verifying_snapshot",
                    )
                    await self._storage.put_snapshot_object(
                        snapshot_key=tmp_object_key,
                        data=bundle_bytes,
                        content_type="application/zip",
                        metadata={"snapshot_id": snapshot_id, "sha256": bundle_sha},
                    )
                    verified_bytes = await self._storage.get_snapshot_object(snapshot_key=tmp_object_key)
                    if _sha256_bytes(verified_bytes) != bundle_sha:
                        raise RuntimeError("Uploaded snapshot checksum verification failed")

                    await self._storage.put_snapshot_object(
                        snapshot_key=object_key,
                        data=bundle_bytes,
                        content_type="application/zip",
                        metadata={"snapshot_id": snapshot_id, "sha256": bundle_sha},
                    )
                    await self._storage.put_snapshot_object(
                        snapshot_key=manifest_key,
                        data=manifest_bytes,
                        content_type="application/json",
                        metadata={"snapshot_id": snapshot_id, "sha256": manifest_sha},
                    )
                    await self._storage.delete_snapshot_object(snapshot_key=tmp_object_key)

                # Step 5: Commit archive manifest
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="archiving",
                    operation_stage="committing_manifest",
                )
                with self._db.session() as db:
                    snap_row = db.get(WorkspaceSnapshotORM, snapshot_id)
                    if snap_row is not None:
                        snap_row.manifest_sha256 = manifest_sha
                        snap_row.size_bytes = len(bundle_bytes)
                        snap_row.file_count = len(files_manifest)
                        snap_row.last_sync_at = last_sync_at
                        snap_row.memory_coverage_json = memory_coverage
                        snap_row.status = "archived"
                        snap_row.progress_stage = "completed"
                        snap_row.updated_at = utc_now()

                # Step 6: Unload active workspace ONLY after successful archiving
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="archiving",
                    operation_stage="unloading_workspace",
                )
                await self._memory_lifecycle.clear_account_memories(
                    user_id=user_id, account_id=account_id
                )
                await self._storage.delete_account_prefix(user_id=user_id, account_id=account_id)
                if self._ingestor is not None:
                    await self._ingestor.clear_account(user_id, account_id)
                self._clear_active_account_sql(user_id=user_id, account_id=account_id)

                with self._db.session() as db:
                    acct = db.get(ConnectedAccountORM, account_id)
                    if acct is not None:
                        acct.status = AccountStatus.ARCHIVED.value
                        acct.disconnected_at = utc_now()
                        acct.updated_at = utc_now()
                    lease_row = self._workspace._get_or_create_row(db, user_id)
                    lease_row.active_account_id = None
                    lease_row.pending_reset_account_id = None
                    lease_row.bedrock_gmail_authorized = False
                    lease_row.workspace_state = "archived"
                    lease_row.operation_stage = "completed"
                    lease_row.operation_error = None
                    lease_row.generation += 1
                    lease_row.updated_at = utc_now()

                if closed_live_providers and self._reinit_providers_fn is not None:
                    await self._reinit_providers_fn()

                return self.get_snapshot(user_id=user_id, snapshot_id=snapshot_id)

            except Exception as exc:
                logger.error(
                    "workspace_archive_failed",
                    user_id=user_id,
                    account_id=account_id,
                    snapshot_id=snapshot_id,
                    error=str(exc),
                )
                try:
                    await self._storage.delete_snapshot_object(snapshot_key=tmp_object_key)
                except Exception:
                    pass
                with self._db.session() as db:
                    snap_row = db.get(WorkspaceSnapshotORM, snapshot_id)
                    if snap_row is not None:
                        snap_row.status = "failed"
                        snap_row.progress_stage = "failed"
                        snap_row.error_message = str(exc)
                        snap_row.updated_at = utc_now()
                    # Preserve previous active workspace on failed archive
                    acct = db.get(ConnectedAccountORM, account_id)
                    if acct is not None:
                        acct.status = AccountStatus.ACTIVE.value
                        acct.updated_at = utc_now()
                    lease_row = self._workspace._get_or_create_row(db, user_id)
                    lease_row.active_account_id = account_id
                    lease_row.workspace_state = "active"
                    lease_row.operation_stage = "failed"
                    lease_row.operation_error = str(exc)
                    lease_row.updated_at = utc_now()
                if closed_live_providers and self._reinit_providers_fn is not None:
                    try:
                        await self._reinit_providers_fn()
                    except Exception:
                        pass
                raise ConflictError(f"Workspace archive failed; previous workspace preserved: {exc}") from exc

    async def restore_workspace(
        self,
        *,
        user_id: str,
        snapshot_id: str,
    ) -> WorkspaceSnapshotInfo:
        """Validate, stage, verify, and activate an archived workspace snapshot."""
        async with self._workspace._gate:
            # Step 1: Verify account ownership and workspace availability
            with self._db.session() as db:
                snap_row = db.get(WorkspaceSnapshotORM, snapshot_id)
                if snap_row is None or snap_row.status == "deleted":
                    raise NotFoundError("Workspace snapshot not found")
                if snap_row.user_id != user_id:
                    raise ScopeIsolationError("Workspace snapshot does not belong to the authenticated user")
                if snap_row.status != "archived":
                    raise ConflictError(f"Snapshot is not restorable (status={snap_row.status})")
                lease_row = self._workspace._get_or_create_row(db, user_id)
                if lease_row.active_account_id and lease_row.active_account_id != snap_row.account_id:
                    raise ConflictError(
                        "Archive or clear the active workspace before restoring another workspace."
                    )
                target_account_id = snap_row.account_id
                manifest_key = snap_row.manifest_key
                object_key = snap_row.object_key
                expected_manifest_sha = snap_row.manifest_sha256

                acct = db.get(ConnectedAccountORM, target_account_id)
                if acct is not None:
                    acct.status = AccountStatus.RESTORING.value
                    acct.updated_at = utc_now()
                lease_row.workspace_state = "restoring"
                lease_row.operation_stage = "validating_snapshot"
                lease_row.operation_error = None
                lease_row.updated_at = utc_now()

            try:
                # Step 2: Validate snapshot compatibility and integrity
                manifest_bytes = await self._storage.get_snapshot_object(snapshot_key=manifest_key)
                if _sha256_bytes(manifest_bytes) != expected_manifest_sha:
                    raise RuntimeError("Snapshot manifest checksum verification failed")
                manifest = json.loads(manifest_bytes.decode("utf-8"))
                if manifest.get("format") != SNAPSHOT_FORMAT:
                    raise RuntimeError(f"Unsupported snapshot format: {manifest.get('format')}")
                if manifest.get("user_id") != user_id or manifest.get("account_id") != target_account_id:
                    raise ScopeIsolationError("Snapshot identity mismatch")

                bundle_bytes = await self._storage.get_snapshot_object(snapshot_key=object_key)

                # Step 3: Restore into a separate staging directory and verify hashes
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="restoring",
                    operation_stage="staging_restore",
                )
                with tempfile.TemporaryDirectory(prefix=f"restore_{snapshot_id}_") as tmp_dir:
                    tmp_path = Path(tmp_dir)
                    bundle_path = tmp_path / "workspace.zip"
                    bundle_path.write_bytes(bundle_bytes)
                    stage = tmp_path / "stage"
                    stage.mkdir(parents=True, exist_ok=True)
                    with zipfile.ZipFile(bundle_path, "r") as zf:
                        zf.extractall(stage)

                    for entry in manifest.get("files", []):
                        file_path = stage / Path(entry["path"])
                        if (
                            not file_path.is_file()
                            or file_path.stat().st_size != int(entry["size"])
                            or _sha256_file(file_path) != entry["sha256"]
                        ):
                            raise RuntimeError(f"Corrupt or missing file in snapshot: {entry['path']}")

                    sql_data = json.loads((stage / "account_export.json").read_text(encoding="utf-8"))
                    mem_data = json.loads((stage / "memory_export.json").read_text(encoding="utf-8"))

                    # Step 4: Initialize and verify restored providers & SeaweedFS objects
                    self._workspace.set_workspace_operation(
                        user_id=user_id,
                        workspace_state="restoring",
                        operation_stage="verifying_providers",
                    )

                    restored_live_tree = False
                    for label, root_str in (
                        ("cognee", self._cognee_data_root),
                        ("mem0", self._mem0_qdrant_path),
                    ):
                        staged_tree = stage / "providers" / label
                        if root_str and staged_tree.exists():
                            restored_live_tree = True
                    if restored_live_tree:
                        for provider_name in self._registry.list_names():
                            prov = self._registry.get(provider_name)
                            close_fn = getattr(prov, "close", None)
                            if close_fn is not None and not prov.capabilities.is_mock:
                                await close_fn()
                        for label, root_str in (
                            ("cognee", self._cognee_data_root),
                            ("mem0", self._mem0_qdrant_path),
                        ):
                            staged_tree = stage / "providers" / label
                            if root_str and staged_tree.exists():
                                dst_root = Path(root_str)
                                if dst_root.exists():
                                    shutil.rmtree(dst_root)
                                shutil.copytree(staged_tree, dst_root)
                        if self._reinit_providers_fn is not None:
                            await self._reinit_providers_fn()

                    # Restore SeaweedFS / ObjectStorage objects under their original scoped keys
                    for obj in manifest.get("seaweedfs_objects", []):
                        rel_path = str(obj["relative_path"])
                        body = (stage / "seaweedfs-objects" / rel_path).read_bytes()
                        if _sha256_bytes(body) != obj["sha256"]:
                            raise RuntimeError(f"SeaweedFS artifact checksum mismatch: {rel_path}")
                        await self._storage.put_object(
                            user_id=user_id,
                            account_id=target_account_id,
                            relative_path=rel_path,
                            data=body,
                            content_type=str(obj.get("content_type", "application/octet-stream")),
                            metadata=dict(obj.get("metadata", {})),
                        )

                    # Restore provider memories while enforcing authoritative deletion markers
                    for provider_name, pdata in mem_data.items():
                        if provider_name not in self._registry.list_names():
                            continue
                        prov = self._registry.get(provider_name)
                        scope = MemoryScope.create(
                            user_id=user_id,
                            account_id=target_account_id,
                            provider_name=provider_name,
                        )
                        auth_tombstones = self._collect_authoritative_tombstones(
                            user_id=user_id,
                            account_id=target_account_id,
                            provider_name=provider_name,
                        )
                        snap_tombstones = set(pdata.get("tombstones", []))
                        merged_tombstones = auth_tombstones | snap_tombstones
                        for sid in merged_tombstones:
                            self.record_authoritative_tombstone(
                                user_id=user_id,
                                account_id=target_account_id,
                                provider_name=provider_name,
                                source_id=sid,
                            )
                        if isinstance(prov, MockMemoryProvider):
                            prov.add_tombstones(scope, merged_tombstones)
                            await prov.clear_namespace(scope)
                            for rec in pdata.get("records", []):
                                meta = dict(rec.get("metadata", {}))
                                source_id = str(meta.get("source_id") or rec.get("memory_id") or "")
                                if source_id in merged_tombstones:
                                    continue
                                await prov.add_memory(
                                    scope,
                                    MemoryCreateRequest(
                                        content=rec["content"],
                                        tags=list(rec.get("tags", [])),
                                        metadata=meta,
                                    ),
                                )
                        else:
                            tombstones_obj = getattr(prov, "_tombstones", None)
                            if isinstance(tombstones_obj, MemoryTombstones):
                                for sid in merged_tombstones:
                                    tombstones_obj.begin(scope.namespace_key, sid)
                                    tombstones_obj.finish(scope.namespace_key, sid)

                    # Ensure ConnectedAccountORM row exists (in RESTORING state) before restoring child FK tables
                    with self._db.session() as db:
                        acct = db.get(ConnectedAccountORM, target_account_id)
                        if acct is None:
                            db.add(
                                ConnectedAccountORM(
                                    account_id=target_account_id,
                                    user_id=user_id,
                                    provider=manifest.get("provider", "gmail"),
                                    external_account_id=manifest.get("email"),
                                    display_label=manifest.get("display_label", "Restored Account"),
                                    email=manifest.get("email"),
                                    status=AccountStatus.RESTORING.value,
                                    active_memory_provider=manifest.get("active_memory_provider", "cognee"),
                                    last_connected_at=utc_now(),
                                    disconnected_at=None,
                                    updated_at=utc_now(),
                                )
                            )
                    # Restore scoped SQLite tables (never OAuth tokens or AI consent)
                    self._restore_account_sql(
                        user_id=user_id, account_id=target_account_id, data=sql_data
                    )

                # Step 5: Activate restored workspace with a fresh generation and closed AI gate
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="restoring",
                    operation_stage="activating",
                )
                with self._db.session() as db:
                    acct = db.get(ConnectedAccountORM, target_account_id)
                    if acct is None:
                        acct = ConnectedAccountORM(
                            account_id=target_account_id,
                            user_id=user_id,
                            provider=manifest.get("provider", "gmail"),
                            external_account_id=manifest.get("email"),
                            display_label=manifest.get("display_label", "Restored Account"),
                            email=manifest.get("email"),
                            status=AccountStatus.ACTIVE.value,
                            active_memory_provider=manifest.get("active_memory_provider", "cognee"),
                            last_connected_at=utc_now(),
                            disconnected_at=None,
                            updated_at=utc_now(),
                        )
                        db.add(acct)
                    else:
                        acct.status = AccountStatus.ACTIVE.value
                        acct.disconnected_at = None
                        acct.last_connected_at = utc_now()
                        acct.updated_at = utc_now()

                    lease_row = self._workspace._get_or_create_row(db, user_id)
                    lease_row.active_account_id = target_account_id
                    lease_row.pending_reset_account_id = None
                    lease_row.generation += 1
                    # Never auto-restore Bedrock AI consent from an archived workspace
                    lease_row.bedrock_gmail_authorized = False
                    lease_row.workspace_state = "active"
                    lease_row.operation_stage = "completed"
                    lease_row.operation_error = None
                    lease_row.updated_at = utc_now()

                    snap_row = db.get(WorkspaceSnapshotORM, snapshot_id)
                    if snap_row is not None:
                        snap_row.progress_stage = "restored"
                        snap_row.error_message = None
                        snap_row.updated_at = utc_now()

                return self.get_snapshot(user_id=user_id, snapshot_id=snapshot_id)

            except Exception as exc:
                logger.error(
                    "workspace_restore_failed",
                    user_id=user_id,
                    snapshot_id=snapshot_id,
                    error=str(exc),
                )
                with self._db.session() as db:
                    acct = db.get(ConnectedAccountORM, target_account_id)
                    if acct is not None and acct.status == AccountStatus.RESTORING.value:
                        acct.status = AccountStatus.ARCHIVED.value
                        acct.updated_at = utc_now()
                    lease_row = self._workspace._get_or_create_row(db, user_id)
                    if lease_row.active_account_id == target_account_id:
                        lease_row.active_account_id = None
                    lease_row.workspace_state = "failed"
                    lease_row.operation_stage = "failed"
                    lease_row.operation_error = str(exc)
                    lease_row.updated_at = utc_now()
                raise ConflictError(f"Workspace restore failed; partial data was not exposed: {exc}") from exc

    async def delete_snapshot(
        self,
        *,
        user_id: str,
        snapshot_id: str,
        confirm_delete: bool = False,
    ) -> dict[str, object]:
        """Permanently delete an archived workspace snapshot after explicit confirmation."""
        if not confirm_delete:
            raise ConflictError(
                "Explicit confirmation (confirm_delete=true) is required to permanently delete a snapshot."
            )
        async with self._workspace._gate:
            with self._db.session() as db:
                row = db.get(WorkspaceSnapshotORM, snapshot_id)
                if row is None or row.status == "deleted":
                    raise NotFoundError("Workspace snapshot not found")
                if row.user_id != user_id:
                    raise ScopeIsolationError("Workspace snapshot does not belong to the authenticated user")
                object_key = row.object_key
                manifest_key = row.manifest_key

            await self._storage.delete_snapshot_object(snapshot_key=object_key)
            await self._storage.delete_snapshot_object(snapshot_key=manifest_key)

            with self._db.session() as db:
                row = db.get(WorkspaceSnapshotORM, snapshot_id)
                if row is not None:
                    row.status = "deleted"
                    row.progress_stage = "deleted"
                    row.updated_at = utc_now()

            return {"snapshot_id": snapshot_id, "deleted": True}
