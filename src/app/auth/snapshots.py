"""Workspace archive, snapshot verification, restore, and permanent delete service.

Coordinates with ``WorkspaceCoordinator`` to enforce the single-active-account
barrier, close provider handles, exclude OAuth credentials and AI consent flags
from snapshots, preserve authoritative deletion tombstones, and restore into a
staging directory before activating a fresh workspace generation.
"""

from __future__ import annotations

import asyncio
import hashlib
import importlib.metadata
import json
import os
import re
import shutil
import sqlite3
import stat
import tempfile
import zipfile
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
from typing import Any, Awaitable, Callable

from sqlalchemy import delete, select

from app.auth.security import TokenCipher
from app.db.base import DatabaseManager
from app.db.orm import (
    AgentSessionORM,
    AuthoritativeMemoryDeletionORM,
    ArtifactMetadataORM,
    ConnectedAccountORM,
    EmailAttachmentORM,
    EmailMessageORM,
    EmailSyncCheckpointORM,
    EmailTaskORM,
    EmailThreadORM,
    TaskExtractionCheckpointORM,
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

SNAPSHOT_FORMAT = "strands-workspace-snapshot-v2"
SNAPSHOT_SCHEMA_VERSION = "0004_authoritative_memory_deletions"
MAX_SNAPSHOT_FILES = 10_000
MAX_SNAPSHOT_UNCOMPRESSED_BYTES = 8 * 1024 * 1024 * 1024


def _provider_versions() -> dict[str, str]:
    versions: dict[str, str] = {}
    for package in ("cognee", "mem0ai", "qdrant-client", "lancedb", "real-ladybug"):
        try:
            versions[package] = importlib.metadata.version(package)
        except importlib.metadata.PackageNotFoundError:
            versions[package] = "not-installed"
    return versions


def _safe_metadata(value: Any) -> Any:
    """Remove credential-shaped keys from serialized application metadata."""
    blocked = {
        "access_token", "refresh_token", "client_secret", "client_secret_key",
        "api_key", "authorization", "password", "private_key", "secret_key",
        "aws_bearer_token_bedrock", "seaweedfs_access_key", "seaweedfs_secret_key",
    }
    if isinstance(value, dict):
        cleaned: dict[str, Any] = {}
        for key, child in value.items():
            normalized = re.sub(r"[^a-z0-9]+", "_", str(key).casefold()).strip("_")
            if normalized in blocked:
                continue
            cleaned[str(key)] = _safe_metadata(child)
        return cleaned
    if isinstance(value, list):
        return [_safe_metadata(child) for child in value]
    return value


def _safe_extract_zip(bundle: Path, destination: Path) -> set[str]:
    """Extract a bounded ZIP without allowing traversal, links, or duplicate paths."""
    destination = destination.resolve()
    extracted: set[str] = set()
    total_size = 0
    with zipfile.ZipFile(bundle, "r") as archive:
        members = archive.infolist()
        if len(members) > MAX_SNAPSHOT_FILES:
            raise RuntimeError("Snapshot contains too many files")
        for info in members:
            raw_name = info.filename
            if not raw_name or "\\" in raw_name or "\x00" in raw_name:
                raise RuntimeError("Snapshot contains an unsafe archive path")
            rel = PurePosixPath(raw_name)
            if rel.is_absolute() or any(part in {"", ".", ".."} for part in rel.parts):
                raise RuntimeError("Snapshot contains an unsafe archive path")
            if rel.parts and ":" in rel.parts[0]:
                raise RuntimeError("Snapshot contains a drive-qualified archive path")
            normalized = rel.as_posix().rstrip("/")
            if not normalized:
                continue
            target = (destination / Path(*rel.parts)).resolve()
            if not target.is_relative_to(destination):
                raise RuntimeError("Snapshot archive path escapes the restore stage")
            mode = (info.external_attr >> 16) & 0xFFFF
            if stat.S_ISLNK(mode):
                raise RuntimeError("Snapshot archive links are not allowed")
            if info.is_dir():
                target.mkdir(parents=True, exist_ok=True)
                continue
            if normalized in extracted:
                raise RuntimeError("Snapshot contains duplicate archive paths")
            total_size += info.file_size
            if info.file_size < 0 or total_size > MAX_SNAPSHOT_UNCOMPRESSED_BYTES:
                raise RuntimeError("Snapshot exceeds the configured extraction size limit")
            target.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(info, "r") as source, target.open("xb") as output:
                shutil.copyfileobj(source, output, length=1024 * 1024)
            if target.stat().st_size != info.file_size:
                raise RuntimeError("Snapshot member size changed during extraction")
            extracted.add(normalized)
    return extracted


def _install_provider_trees(
    source_roots: dict[str, Path], destinations: dict[str, Path], *, operation_id: str
) -> list["ProviderTreeTransaction"]:
    """Install provider roots with verified, durable rollback copies.

    Every transaction journal and original-tree backup is durable before the
    first destination mutation. Windows directory-lock fallback copies files
    through sibling temporary files and never moves the only original copy.
    """
    transactions: list[ProviderTreeTransaction] = []
    try:
        for label, source in source_roots.items():
            source = source.resolve()
            destination = destinations[label].resolve()
            destination.parent.mkdir(parents=True, exist_ok=True)
            staged = _provider_transaction_path(destination, operation_id, "stage")
            backup = _provider_transaction_path(destination, operation_id, "backup")
            displaced = _provider_transaction_path(destination, operation_id, "displaced")
            journal = destination.parent / f".{destination.name}.{operation_id}.restore-journal.json"
            if journal.exists() or backup.exists() or displaced.exists():
                raise RuntimeError(f"Unresolved previous restore transaction exists for {label}")
            if staged.exists():
                shutil.rmtree(staged)
            original_exists = destination.exists()
            original_inventory = _provider_tree_inventory(destination) if original_exists else {}
            new_inventory = _provider_tree_inventory(source)
            shutil.copytree(source, staged)
            transaction = ProviderTreeTransaction(
                provider=label,
                operation_id=operation_id,
                destination=destination,
                staged=staged,
                backup=backup if original_exists else None,
                displaced=displaced if original_exists else None,
                journal=journal,
                original_exists=original_exists,
                original_inventory=original_inventory,
                new_inventory=new_inventory,
                phase="prepared",
            )
            # Register rollback responsibility before backup or install work.
            transactions.append(transaction)
            _write_provider_transaction_journal(transaction)
            if original_exists:
                _write_provider_transaction_journal(transaction, phase="backup_copying")
                shutil.copytree(destination, backup)
                if _provider_tree_inventory(backup) != original_inventory:
                    raise RuntimeError(f"Provider backup verification failed for {label}")
            if _provider_tree_inventory(staged) != new_inventory:
                raise RuntimeError(f"Provider staging verification failed for {label}")
            _write_provider_transaction_journal(transaction, phase="backup_ready")

        # All old trees have verified backups before any provider root changes.
        for transaction in transactions:
            _write_provider_transaction_journal(transaction, phase="installing")
            destination = transaction.destination
            if transaction.original_exists:
                try:
                    os.replace(destination, transaction.displaced)
                    _write_provider_transaction_journal(transaction, phase="original_directory_renamed")
                    try:
                        os.replace(transaction.staged, destination)
                    except Exception:
                        # The copied backup remains authoritative even if the
                        # old directory rename succeeded and the staged rename did not.
                        raise
                except PermissionError:
                    # Windows may refuse the root rename while SDK handles are
                    # still closing. Copy-on-write fallback keeps the original
                    # files in place and has the verified backup for rollback.
                    _install_provider_tree_contents(
                        transaction.staged, destination, transaction.new_inventory
                    )
            else:
                destination.mkdir(parents=True, exist_ok=True)
                _install_provider_tree_contents(
                    transaction.staged, destination, transaction.new_inventory
                )
            if _provider_tree_inventory(destination) != transaction.new_inventory:
                raise RuntimeError(f"Installed provider tree verification failed for {transaction.provider}")
            _write_provider_transaction_journal(transaction, phase="installed")
        return transactions
    except Exception as install_error:
        try:
            _rollback_provider_trees(transactions)
        except Exception as rollback_error:
            failure_status = (
                "file_lock_detected"
                if _is_windows_file_lock_error(install_error) or _is_windows_file_lock_error(rollback_error)
                else "installation_failed"
            )
            raise ProviderTreeRecoveryPending(
                transactions,
                failure_status=failure_status,
                failure_type=type(install_error).__name__,
            ) from rollback_error
        raise


def _provider_transaction_path(destination: Path, operation_id: str, role: str) -> Path:
    """Return a short sibling path for Windows MAX_PATH-safe tree operations.

    LanceDB segment filenames can already bring a valid provider path close to
    the legacy 260-character Win32 limit. Transaction directory names therefore
    must stay compact. The operation digest prevents collisions while keeping
    the added path length bounded. Journal paths remain human-readable and
    version 1 journals retain their original naming convention.
    """
    if role not in {"stage", "backup", "displaced"}:
        raise ValueError("Unknown provider transaction path role")
    digest = hashlib.sha256(operation_id.encode("utf-8")).hexdigest()[:12]
    provider_code = hashlib.sha256(destination.name.casefold().encode("utf-8")).hexdigest()[:2]
    role_code = {"stage": "s", "backup": "b", "displaced": "d"}[role]
    return destination.parent / f".{provider_code}-{digest}-{role_code}"


@dataclass
class ProviderTreeTransaction:
    provider: str
    operation_id: str
    destination: Path
    staged: Path
    backup: Path | None
    displaced: Path | None
    journal: Path
    original_exists: bool
    original_inventory: dict[str, dict[str, object]]
    new_inventory: dict[str, dict[str, object]]
    phase: str


class ProviderTreeRecoveryPending(RuntimeError):
    """Provider install failed and rollback remains blocked by filesystem state."""

    def __init__(
        self,
        transactions: list[ProviderTreeTransaction],
        *,
        failure_status: str,
        failure_type: str,
    ) -> None:
        super().__init__("Provider tree recovery is pending; verified backup and journal were preserved")
        self.transactions = tuple(transactions)
        self.failure_status = failure_status
        self.failure_type = failure_type


def _is_windows_file_lock_error(exc: BaseException) -> bool:
    if isinstance(exc, PermissionError):
        return True
    return isinstance(exc, OSError) and getattr(exc, "winerror", None) in {5, 32, 33}


def _provider_tree_inventory(root: Path) -> dict[str, dict[str, object]]:
    inventory: dict[str, dict[str, object]] = {}
    if not root.exists():
        return inventory
    if root.is_symlink() or not root.is_dir():
        raise RuntimeError(f"Provider root is not a regular directory: {root}")
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise RuntimeError(f"Provider tree contains a symbolic link: {path}")
        if not path.is_file():
            continue
        rel = path.relative_to(root).as_posix()
        inventory[rel] = {"size": path.stat().st_size, "sha256": _sha256_file(path)}
    return inventory


def _fsync_parent(path: Path) -> None:
    if os.name == "nt":
        return
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _write_provider_transaction_journal(
    transaction: ProviderTreeTransaction, *, phase: str | None = None
) -> None:
    if phase is not None:
        transaction.phase = phase
    payload = {
        "version": 2,
        "operation_id": transaction.operation_id,
        "provider": transaction.provider,
        "destination": str(transaction.destination),
        "staged": str(transaction.staged),
        "backup": str(transaction.backup) if transaction.backup else None,
        "displaced": str(transaction.displaced) if transaction.displaced else None,
        "original_exists": transaction.original_exists,
        "original_inventory": transaction.original_inventory,
        "new_inventory": transaction.new_inventory,
        "phase": transaction.phase,
        "updated_at": utc_now().isoformat(),
    }
    temporary = transaction.journal.with_suffix(transaction.journal.suffix + ".tmp")
    with temporary.open("wb") as stream:
        stream.write(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8"))
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, transaction.journal)
    _fsync_parent(transaction.journal.parent)


def _install_provider_tree_contents(
    source: Path, destination: Path, expected_inventory: dict[str, dict[str, object]]
) -> None:
    if _provider_tree_inventory(source) != expected_inventory:
        raise RuntimeError(f"Provider source tree changed before installation: {source}")
    destination.mkdir(parents=True, exist_ok=True)
    for relative, expected in sorted(expected_inventory.items()):
        source_file = source / Path(relative)
        target_file = destination / Path(relative)
        target_file.parent.mkdir(parents=True, exist_ok=True)
        temporary = target_file.with_name(f".{target_file.name}.{os.getpid()}.restore-tmp")
        try:
            shutil.copy2(source_file, temporary)
            with temporary.open("rb+") as stream:
                stream.flush()
                os.fsync(stream.fileno())
            if temporary.stat().st_size != int(expected["size"]) or _sha256_file(temporary) != expected["sha256"]:
                raise RuntimeError(f"Provider file copy verification failed: {relative}")
            os.replace(temporary, target_file)
        finally:
            if temporary.exists():
                temporary.unlink()
    expected_names = set(expected_inventory)
    existing_files = [path for path in destination.rglob("*") if path.is_file() and not path.is_symlink()]
    for path in existing_files:
        if path.relative_to(destination).as_posix() not in expected_names:
            path.unlink()
    for path in sorted((p for p in destination.rglob("*") if p.is_dir()), key=lambda p: len(p.parts), reverse=True):
        try:
            path.rmdir()
        except OSError:
            pass
    if _provider_tree_inventory(destination) != expected_inventory:
        raise RuntimeError(f"Provider tree inventory verification failed after install: {destination}")


def _restore_transaction_original(transaction: ProviderTreeTransaction) -> None:
    if transaction.phase == "rolled_back":
        expected = transaction.original_inventory if transaction.original_exists else {}
        if _provider_tree_inventory(transaction.destination) != expected:
            raise RuntimeError(f"Previously rolled-back provider changed: {transaction.provider}")
        _cleanup_provider_transaction(transaction)
        return
    if transaction.phase in {"prepared", "backup_copying", "backup_ready"}:
        current = _provider_tree_inventory(transaction.destination)
        original_unchanged = current == transaction.original_inventory
        if original_unchanged:
            # Backup copy may have been interrupted, but the original tree was
            # never touched. It is safe to discard an incomplete backup copy.
            _write_provider_transaction_journal(transaction, phase="rolled_back")
            _cleanup_provider_transaction(transaction)
            return
        if not original_unchanged:
            if transaction.original_exists and transaction.backup and transaction.backup.exists():
                if _provider_tree_inventory(transaction.backup) != transaction.original_inventory:
                    raise RuntimeError(f"Provider backup is incomplete for {transaction.provider}")
            else:
                raise RuntimeError(f"Provider tree changed before backup completed: {transaction.provider}")
    if transaction.original_exists:
        if transaction.backup is None or not transaction.backup.exists():
            if _provider_tree_inventory(transaction.destination) != transaction.original_inventory:
                raise RuntimeError(f"No verified original provider copy remains for {transaction.provider}")
        else:
            if _provider_tree_inventory(transaction.backup) != transaction.original_inventory:
                raise RuntimeError(f"Provider backup checksum mismatch for {transaction.provider}")
            _install_provider_tree_contents(
                transaction.backup, transaction.destination, transaction.original_inventory
            )
        if _provider_tree_inventory(transaction.destination) != transaction.original_inventory:
            raise RuntimeError(f"Original provider tree was not restored: {transaction.provider}")
    elif transaction.destination.exists():
        current = _provider_tree_inventory(transaction.destination)
        if any(name not in transaction.new_inventory for name in current):
            raise RuntimeError(f"Refusing to remove unknown provider files for {transaction.provider}")
        for name, value in current.items():
            if value != transaction.new_inventory[name]:
                raise RuntimeError(f"Refusing to remove changed provider file {name}")
        shutil.rmtree(transaction.destination)
        if transaction.destination.exists():
            raise RuntimeError(f"New provider tree could not be removed: {transaction.provider}")
    _write_provider_transaction_journal(transaction, phase="rolled_back")
    _cleanup_provider_transaction(transaction)


def _cleanup_provider_transaction(transaction: ProviderTreeTransaction) -> None:
    for path in (transaction.backup, transaction.displaced, transaction.staged):
        if path is not None and path.exists():
            shutil.rmtree(path)
    if transaction.journal.exists():
        transaction.journal.unlink()
    _fsync_parent(transaction.journal.parent)


def _rollback_provider_trees(transactions: list[ProviderTreeTransaction]) -> None:
    failures: list[str] = []
    for transaction in reversed(transactions):
        try:
            _restore_transaction_original(transaction)
        except Exception as exc:
            failures.append(f"{transaction.provider}: {type(exc).__name__}: {exc}")
    if failures:
        raise RuntimeError("Provider rollback remains pending: " + "; ".join(failures))


def _commit_provider_trees(installed: list[ProviderTreeTransaction]) -> None:
    """Mark the installed tree set committed, then clean backups best-effort."""
    failures: list[str] = []
    for transaction in installed:
        try:
            if _provider_tree_inventory(transaction.destination) != transaction.new_inventory:
                raise RuntimeError(f"Committed provider tree changed: {transaction.provider}")
            _write_provider_transaction_journal(transaction, phase="committed")
            _cleanup_provider_transaction(transaction)
        except Exception as exc:
            # Workspace/app DB activation has already committed. Preserve the
            # journal and backup for startup cleanup; never roll back a committed DB.
            failures.append(f"{transaction.provider}: {type(exc).__name__}")
    if failures:
        logger.warning("provider_restore_backup_cleanup_pending", failures=failures)


def _read_provider_transaction_journal(
    journal: Path, *, expected_destination: Path
) -> ProviderTreeTransaction:
    payload = json.loads(journal.read_text(encoding="utf-8"))
    version = payload.get("version")
    if version not in {1, 2}:
        raise RuntimeError("Unsupported provider restore journal version")
    destination = Path(payload["destination"]).resolve()
    expected_destination = expected_destination.resolve()
    if destination != expected_destination or journal.parent.resolve() != destination.parent:
        raise RuntimeError("Provider restore journal paths do not match configured storage roots")
    operation_id = str(payload["operation_id"])
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", operation_id):
        raise RuntimeError("Provider restore journal has an unsafe operation id")
    expected_journal = destination.parent / f".{destination.name}.{operation_id}.restore-journal.json"
    if journal.resolve() != expected_journal.resolve():
        raise RuntimeError("Provider restore journal filename does not match its operation id")
    staged = Path(payload["staged"]).resolve()
    backup = Path(payload["backup"]).resolve() if payload.get("backup") else None
    displaced = Path(payload["displaced"]).resolve() if payload.get("displaced") else None
    expected_staged = (
        _provider_transaction_path(destination, operation_id, "stage")
        if version == 2 else destination.parent / f".{destination.name}.{operation_id}.restore-stage"
    )
    expected_backup = (
        _provider_transaction_path(destination, operation_id, "backup")
        if version == 2 else destination.parent / f".{destination.name}.{operation_id}.restore-backup"
    )
    expected_displaced = (
        _provider_transaction_path(destination, operation_id, "displaced")
        if version == 2 else destination.parent / f".{destination.name}.{operation_id}.restore-displaced"
    )
    if staged != expected_staged.resolve():
        raise RuntimeError("Provider restore staged path does not match its operation id")
    if not isinstance(payload.get("original_exists"), bool):
        raise RuntimeError("Provider restore journal original-tree state is invalid")
    if payload.get("phase") not in {
        "prepared", "backup_copying", "backup_ready", "installing",
        "original_directory_renamed", "installed", "rolled_back", "committed",
    }:
        raise RuntimeError("Provider restore journal phase is invalid")
    if bool(backup) != payload["original_exists"]:
        raise RuntimeError("Provider restore backup presence does not match original tree state")
    if bool(displaced) != payload["original_exists"]:
        raise RuntimeError("Provider restore displaced path does not match original tree state")
    if backup is not None and backup != expected_backup.resolve():
        raise RuntimeError("Provider restore backup path does not match its operation id")
    if displaced is not None and displaced != expected_displaced.resolve():
        raise RuntimeError("Provider restore displaced path does not match its operation id")
    if payload.get("provider") not in {"cognee", "mem0"}:
        raise RuntimeError("Provider restore journal names an unknown provider")
    for inventory_name in ("original_inventory", "new_inventory"):
        inventory = payload.get(inventory_name)
        if not isinstance(inventory, dict):
            raise RuntimeError("Provider restore journal inventory is invalid")
        for relative, details in inventory.items():
            rel_path = PurePosixPath(str(relative))
            if (
                not relative or "\\" in str(relative) or rel_path.is_absolute()
                or any(part in {"", ".", ".."} for part in rel_path.parts)
                or not isinstance(details, dict)
                or not isinstance(details.get("size"), int)
                or details["size"] < 0
                or not re.fullmatch(r"[0-9a-f]{64}", str(details.get("sha256", "")))
            ):
                raise RuntimeError("Provider restore journal contains an unsafe inventory entry")
    for path in (staged, backup, displaced):
        if path is not None and path.parent != destination.parent.resolve():
            raise RuntimeError("Provider restore transaction path escaped its storage directory")
    return ProviderTreeTransaction(
        provider=str(payload["provider"]),
        operation_id=operation_id,
        destination=destination,
        staged=staged,
        backup=backup,
        displaced=displaced,
        journal=journal,
        original_exists=payload["original_exists"],
        original_inventory=dict(payload["original_inventory"]),
        new_inventory=dict(payload["new_inventory"]),
        phase=str(payload["phase"]),
    )


def _recover_provider_tree_transaction(
    journal: Path, *, expected_destination: Path, committed: bool
) -> str:
    transaction = _read_provider_transaction_journal(journal, expected_destination=expected_destination)
    if committed or transaction.phase == "committed":
        if _provider_tree_inventory(transaction.destination) != transaction.new_inventory:
            raise RuntimeError(f"Committed provider tree failed verification: {transaction.provider}")
        _cleanup_provider_transaction(transaction)
        return "committed_cleanup"
    _restore_transaction_original(transaction)
    return "rolled_back"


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
        snapshot_cipher: TokenCipher | None = None,
        model_config_ids: dict[str, str] | None = None,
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
        self._snapshot_cipher = snapshot_cipher
        self._model_config_ids = dict(model_config_ids or {})
        # Authoritative deletion markers retained across snapshot restorations:
        # (user_id, account_id, provider_name) -> set[source_id]
        self._authoritative_tombstones: dict[tuple[str, str, str], set[str]] = {}

    def _encrypt_snapshot_payload(self, payload: bytes) -> bytes:
        if self._snapshot_cipher is None or not self._snapshot_cipher.has_stable_key:
            raise RuntimeError("A stable APP_SECRET_KEY is required to create or restore workspace snapshots")
        return self._snapshot_cipher.encrypt_bytes(payload)

    def _decrypt_snapshot_payload(self, payload: bytes) -> bytes:
        if self._snapshot_cipher is None or not self._snapshot_cipher.has_stable_key:
            raise RuntimeError("A stable APP_SECRET_KEY is required to create or restore workspace snapshots")
        return self._snapshot_cipher.decrypt_bytes(payload)

    def record_authoritative_tombstone(
        self, *, user_id: str, account_id: str, provider_name: str, source_id: str
    ) -> None:
        self._authoritative_tombstones.setdefault((user_id, account_id, provider_name), set()).add(
            source_id
        )
        marker_id = hashlib.sha256(
            json.dumps([user_id, account_id, provider_name, source_id], separators=(",", ":")).encode()
        ).hexdigest()
        with self._db.session() as db:
            existing = db.get(AuthoritativeMemoryDeletionORM, marker_id)
            if existing is None:
                db.add(AuthoritativeMemoryDeletionORM(
                    marker_id=marker_id,
                    user_id=user_id,
                    account_id=account_id,
                    provider_name=provider_name,
                    source_id=source_id,
                    deleted_at=utc_now(),
                ))

    def _collect_authoritative_tombstones(
        self, *, user_id: str, account_id: str, provider_name: str
    ) -> set[str]:
        markers = set(self._authoritative_tombstones.get((user_id, account_id, provider_name), set()))
        with self._db.session() as db:
            durable = db.execute(
                select(AuthoritativeMemoryDeletionORM.source_id).where(
                    AuthoritativeMemoryDeletionORM.user_id == user_id,
                    AuthoritativeMemoryDeletionORM.account_id == account_id,
                    AuthoritativeMemoryDeletionORM.provider_name == provider_name,
                )
            ).scalars().all()
            markers.update(str(source_id) for source_id in durable)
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
                        WorkspaceSnapshotORM.status.notin_(("deleted", "deleting")),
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
            if row is None or row.status in {"deleted", "deleting"}:
                raise NotFoundError("Workspace snapshot not found")
            if row.user_id != user_id:
                raise ScopeIsolationError("Workspace snapshot does not belong to the authenticated user")
            return WorkspaceSnapshotInfo.from_orm(row)

    def list_account_snapshots(self, *, user_id: str, account_id: str) -> list[WorkspaceSnapshotInfo]:
        return [item for item in self.list_snapshots(user_id=user_id) if item.account_id == account_id]

    async def validate_snapshot(
        self, *, user_id: str, snapshot_id: str, _allow_archiving: bool = False
    ) -> dict[str, Any]:
        """Authenticate, decrypt, inventory-check, and verify all snapshot references."""
        snapshot = self.get_snapshot(user_id=user_id, snapshot_id=snapshot_id)
        if snapshot.status != "archived" and not (_allow_archiving and snapshot.status == "archiving"):
            raise ConflictError(f"Snapshot is not restorable (status={snapshot.status})")
        if self._snapshot_cipher is None or not self._snapshot_cipher.has_stable_key:
            raise ConflictError("Configure the original stable APP_SECRET_KEY before validating snapshots")
        encrypted_manifest = await self._storage.get_snapshot_object(snapshot_key=snapshot.manifest_key)
        if _sha256_bytes(encrypted_manifest) != snapshot.manifest_sha256:
            raise RuntimeError("Snapshot manifest checksum verification failed")
        manifest = json.loads(self._decrypt_snapshot_payload(encrypted_manifest).decode("utf-8"))
        if (manifest.get("format") != SNAPSHOT_FORMAT
                or manifest.get("completion_status") != "complete"
                or manifest.get("snapshot_id") != snapshot_id
                or manifest.get("user_id") != user_id
                or manifest.get("account_id") != snapshot.account_id):
            raise RuntimeError("Snapshot manifest identity, format, or completion state is invalid")
        if manifest.get("schema_versions", {}).get("application") != SNAPSHOT_SCHEMA_VERSION:
            raise RuntimeError("Snapshot application schema is incompatible")
        if manifest.get("provider_versions") != _provider_versions():
            raise RuntimeError("Snapshot provider versions are incompatible with this application")
        if manifest.get("model_config_ids", {}) != self._model_config_ids:
            raise RuntimeError("Snapshot model configuration is incompatible with this application")
        encrypted_bundle = await self._storage.get_snapshot_object(snapshot_key=snapshot.object_key)
        if _sha256_bytes(encrypted_bundle) != manifest.get("bundle_sha256"):
            raise RuntimeError("Snapshot archive checksum verification failed")
        plain_bundle = self._decrypt_snapshot_payload(encrypted_bundle)
        with tempfile.TemporaryDirectory(prefix=f"validate_{snapshot_id}_") as tmp:
            root = Path(tmp)
            archive_path = root / "workspace.zip"
            archive_path.write_bytes(plain_bundle)
            stage = root / "stage"
            stage.mkdir()
            extracted = _safe_extract_zip(archive_path, stage)
            entries = manifest.get("files")
            if not isinstance(entries, list) or len(entries) > MAX_SNAPSHOT_FILES:
                raise RuntimeError("Snapshot file inventory is missing or exceeds limits")
            expected = {str(entry.get("path", "")) for entry in entries if isinstance(entry, dict)}
            if len(expected) != len(entries) or extracted != expected:
                raise RuntimeError("Snapshot archive does not match its file inventory")
            for entry in entries:
                file_path = stage / Path(entry["path"])
                if (not file_path.is_file() or file_path.stat().st_size != int(entry["size"])
                        or _sha256_file(file_path) != entry["sha256"]):
                    raise RuntimeError(f"Corrupt or missing file in snapshot: {entry['path']}")
        from app.storage.base import assert_key_in_account_scope
        for obj in manifest.get("seaweedfs_objects", []):
            key = str(obj["object_key"])
            assert_key_in_account_scope(user_id, snapshot.account_id, key)
            expected_prefix = f"users/{user_id}/accounts/{snapshot.account_id}/"
            if str(obj["relative_path"]) != key.removeprefix(expected_prefix):
                raise RuntimeError("Snapshot artifact reference is outside its account prefix")
            body = await self._storage.get_object(
                user_id=user_id, account_id=snapshot.account_id, object_key=key
            )
            if _sha256_bytes(body) != obj.get("sha256"):
                raise RuntimeError(f"Referenced artifact checksum mismatch: {obj['relative_path']}")
        return manifest

    async def inspect_snapshot_metadata(self, *, user_id: str, snapshot_id: str) -> dict[str, Any]:
        return await self.validate_snapshot(user_id=user_id, snapshot_id=snapshot_id)

    async def recover_provider_install_transactions(self) -> dict[str, int]:
        """Recover durable provider-tree transactions before providers are opened.

        An activated snapshot is identified by the committed SQLite marker
        (`progress_stage=restored`, active account, and active workspace state).
        All other journals restore their verified original trees first.
        """
        result = {"rolled_back": 0, "committed_cleanup": 0, "recovery_required": 0}
        failures: list[str] = []
        async with self._workspace.lifecycle_barrier():
            for root_value in (self._cognee_data_root, self._mem0_qdrant_path):
                if not root_value:
                    continue
                destination = Path(root_value).expanduser().resolve()
                parent = destination.parent
                if not parent.exists():
                    continue
                pattern = f".{destination.name}.*.restore-journal.json"
                for journal in sorted(parent.glob(pattern)):
                    try:
                        transaction = _read_provider_transaction_journal(
                            journal, expected_destination=destination
                        )
                        with self._db.session() as db:
                            snapshot = db.get(WorkspaceSnapshotORM, transaction.operation_id)
                            lease = db.get(WorkspaceLeaseORM, snapshot.user_id) if snapshot is not None else None
                            account = (
                                db.get(ConnectedAccountORM, snapshot.account_id)
                                if snapshot is not None else None
                            )
                            committed = bool(
                                snapshot is not None
                                and snapshot.progress_stage == "restored"
                                and lease is not None
                                and lease.workspace_state == "active"
                                and lease.active_account_id == snapshot.account_id
                                and account is not None
                                and account.status == AccountStatus.ACTIVE.value
                            )
                        outcome = _recover_provider_tree_transaction(
                            journal, expected_destination=destination, committed=committed
                        )
                        result[outcome] += 1
                        if outcome == "rolled_back":
                            with self._db.session() as db:
                                snapshot = db.get(WorkspaceSnapshotORM, transaction.operation_id)
                                if snapshot is not None:
                                    lease = self._workspace._get_or_create_row(db, snapshot.user_id)
                                    account = db.get(ConnectedAccountORM, snapshot.account_id)
                                    lease.active_account_id = None
                                    lease.workspace_state = "failed"
                                    lease.operation_stage = "recovery_completed"
                                    lease.operation_error = None
                                    lease.generation += 1
                                    lease.updated_at = utc_now()
                                    if account is not None and account.status == AccountStatus.RESTORING.value:
                                        account.status = AccountStatus.ARCHIVED.value
                                        account.updated_at = utc_now()
                                    snapshot.progress_stage = "restore_failed"
                                    snapshot.error_message = None
                                    snapshot.updated_at = utc_now()
                    except Exception as exc:
                        failure_status = (
                            "file_lock_detected" if _is_windows_file_lock_error(exc)
                            else "rollback_pending"
                        )
                        failures.append(f"{journal.name}: {failure_status}")
                        logger.error(
                            "provider_restore_recovery_pending",
                            recovery_status=failure_status,
                            error_type=type(exc).__name__,
                        )
                        try:
                            transaction = _read_provider_transaction_journal(
                                journal, expected_destination=destination
                            )
                            with self._db.session() as db:
                                snapshot = db.get(WorkspaceSnapshotORM, transaction.operation_id)
                                user_id = snapshot.user_id if snapshot is not None else None
                                if user_id:
                                    lease = self._workspace._get_or_create_row(db, user_id)
                                    lease.active_account_id = None
                                    lease.workspace_state = "failed"
                                    lease.operation_stage = "rollback_pending"
                                    lease.operation_error = failure_status
                                    lease.generation += 1
                                    lease.updated_at = utc_now()
                                    if snapshot is not None:
                                        snapshot.progress_stage = "rollback_pending"
                                        snapshot.error_message = failure_status
                                        snapshot.updated_at = utc_now()
                        except Exception:
                            pass
                        result["recovery_required"] += 1
        if failures:
            raise ConflictError(
                "Provider restore recovery could not finish; provider initialization is blocked. "
                + "; ".join(failures)
            )
        return result

    def mark_provider_recovery_ready(self) -> int:
        """Allow provider probes after startup reopened a recovered tree."""
        changed = 0
        with self._db.session() as db:
            leases = db.execute(select(WorkspaceLeaseORM).where(
                WorkspaceLeaseORM.operation_stage.in_(
                    ("recovery_completed", "provider_shutdown_failed", "provider_readiness_failed")
                )
            )).scalars().all()
            for lease in leases:
                # The account remains inactive. This only records that the
                # provider lifecycle reopened the verified old tree.
                lease.operation_stage = "restore_failed"
                lease.operation_error = None
                lease.updated_at = utc_now()
                changed += 1
        return changed

    async def recover_interrupted_operations(self) -> dict[str, int]:
        """Reconcile incomplete archive/delete/restore records and keep workspaces fenced."""
        result = {"archives_completed": 0, "archives_failed": 0, "restores_fenced": 0,
                  "deletions_completed": 0, "deletions_pending": 0}
        async with self._workspace.lifecycle_barrier():
            with self._db.session() as db:
                rows = db.execute(select(WorkspaceSnapshotORM).where(
                    WorkspaceSnapshotORM.status.in_(("archiving", "deleting"))
                )).scalars().all()
                interrupted_leases = db.execute(select(WorkspaceLeaseORM).where(
                    WorkspaceLeaseORM.workspace_state.in_(("archiving", "restoring"))
                )).scalars().all()
                interrupted_restore_rows = db.execute(select(WorkspaceSnapshotORM).where(
                    WorkspaceSnapshotORM.status == "archived",
                    WorkspaceSnapshotORM.progress_stage.in_((
                        "validating_restore", "staging_restore", "verifying_providers",
                        "restoring_account_data", "activating", "restore_failed",
                    )),
                )).scalars().all()

            for snapshot in rows:
                if snapshot.status == "deleting":
                    try:
                        await self._storage.delete_snapshot_object(snapshot_key=snapshot.object_key)
                        await self._storage.delete_snapshot_object(snapshot_key=snapshot.manifest_key)
                    except Exception as exc:
                        with self._db.session() as db:
                            row = db.get(WorkspaceSnapshotORM, snapshot.snapshot_id)
                            if row is not None:
                                row.error_message = f"Snapshot deletion pending ({type(exc).__name__})"
                                row.updated_at = utc_now()
                        result["deletions_pending"] += 1
                    else:
                        with self._db.session() as db:
                            row = db.get(WorkspaceSnapshotORM, snapshot.snapshot_id)
                            if row is not None:
                                row.status = "deleted"
                                row.progress_stage = "deleted"
                                row.error_message = None
                                row.updated_at = utc_now()
                        result["deletions_completed"] += 1
                    continue

                try:
                    await self.validate_snapshot(
                        user_id=snapshot.user_id, snapshot_id=snapshot.snapshot_id, _allow_archiving=True
                    )
                except Exception:
                    stage = snapshot.progress_stage or ""
                    was_unloading = stage == "unloading_workspace"
                    with self._db.session() as db:
                        row = db.get(WorkspaceSnapshotORM, snapshot.snapshot_id)
                        if row is not None:
                            row.status = "failed"
                            row.progress_stage = "recovery_failed"
                            row.error_message = "Interrupted archive has no authenticated complete manifest"
                            row.updated_at = utc_now()
                        account = db.get(ConnectedAccountORM, snapshot.account_id)
                        lease = self._workspace._get_or_create_row(db, snapshot.user_id)
                        if was_unloading:
                            if account is not None:
                                account.status = AccountStatus.ARCHIVED.value
                            lease.active_account_id = None
                            lease.workspace_state = "failed"
                            lease.operation_stage = "archive_recovery_required"
                            result["archives_failed"] += 1
                        else:
                            if account is not None:
                                account.status = AccountStatus.ACTIVE.value
                            lease.active_account_id = snapshot.account_id
                            lease.workspace_state = "active"
                            lease.operation_stage = "recovered_archive_abort"
                            result["archives_failed"] += 1
                        lease.generation += 1
                        lease.pending_reset_account_id = None
                        lease.operation_error = "Interrupted snapshot archive was not committed"
                        lease.updated_at = utc_now()
                    continue
                with self._db.session() as db:
                    row = db.get(WorkspaceSnapshotORM, snapshot.snapshot_id)
                    if row is not None:
                        row.status = "archived"
                        row.progress_stage = "recovered_complete"
                        row.error_message = None
                        row.updated_at = utc_now()
                    account = db.get(ConnectedAccountORM, snapshot.account_id)
                    if account is not None:
                        account.status = AccountStatus.ARCHIVED.value
                    lease = self._workspace._get_or_create_row(db, snapshot.user_id)
                    lease.active_account_id = None
                    lease.pending_reset_account_id = None
                    lease.generation += 1
                    lease.workspace_state = "archived"
                    lease.operation_stage = "recovered_archive_complete"
                    lease.operation_error = None
                    lease.updated_at = utc_now()
                result["archives_completed"] += 1

            for lease_snapshot in interrupted_leases:
                # A process may die after replacing one provider tree. Never
                # expose it automatically; the authenticated snapshot remains
                # available for an explicit staged restore retry.
                if lease_snapshot.workspace_state == "archiving":
                    with self._db.session() as db:
                        account_id = lease_snapshot.active_account_id
                        archive_row = db.execute(select(WorkspaceSnapshotORM).where(
                            WorkspaceSnapshotORM.user_id == lease_snapshot.user_id,
                            WorkspaceSnapshotORM.account_id == account_id,
                            WorkspaceSnapshotORM.status == "archived",
                        ).order_by(WorkspaceSnapshotORM.created_at.desc())).scalars().first() if account_id else None
                    valid_archive = False
                    if archive_row is not None:
                        try:
                            await self.validate_snapshot(user_id=archive_row.user_id,
                                snapshot_id=archive_row.snapshot_id)
                            valid_archive = True
                        except Exception:
                            valid_archive = False
                    with self._db.session() as db:
                        lease = self._workspace._get_or_create_row(db, lease_snapshot.user_id)
                        if valid_archive and archive_row is not None:
                            account = db.get(ConnectedAccountORM, archive_row.account_id)
                            if account is not None:
                                account.status = AccountStatus.ARCHIVED.value
                            lease.active_account_id = None
                            lease.workspace_state = "archived"
                            lease.operation_stage = "recovered_archive_complete"
                            result["archives_completed"] += 1
                        else:
                            account = db.get(ConnectedAccountORM, account_id) if account_id else None
                            if account is not None and account.status != AccountStatus.CLEARING.value:
                                account.status = AccountStatus.ACTIVE.value
                                lease.active_account_id = account.account_id
                                lease.workspace_state = "active"
                                lease.operation_stage = "recovered_archive_abort"
                            else:
                                lease.active_account_id = None
                                lease.workspace_state = "failed"
                                lease.operation_stage = "archive_recovery_required"
                            result["archives_failed"] += 1
                        lease.pending_reset_account_id = None
                        lease.generation += 1
                        lease.operation_error = None if lease.workspace_state == "archived" else "Interrupted archive needs review"
                        lease.updated_at = utc_now()
                    continue
                if lease_snapshot.workspace_state != "restoring":
                    continue
                with self._db.session() as db:
                    lease = self._workspace._get_or_create_row(db, lease_snapshot.user_id)
                    account_id = lease.active_account_id
                    if account_id:
                        account = db.get(ConnectedAccountORM, account_id)
                        if account is not None:
                            account.status = AccountStatus.ARCHIVED.value
                    lease.active_account_id = None
                    lease.pending_reset_account_id = None
                    lease.generation += 1
                    lease.workspace_state = "failed"
                    lease.operation_stage = "restore_interrupted"
                    lease.operation_error = "Interrupted restore must be retried from an authenticated snapshot"
                    lease.updated_at = utc_now()
                result["restores_fenced"] += 1

            for restore_row in interrupted_restore_rows:
                with self._db.session() as db:
                    account = db.get(ConnectedAccountORM, restore_row.account_id)
                    if account is not None and account.status == AccountStatus.RESTORING.value:
                        account.status = AccountStatus.ARCHIVED.value
                    lease = self._workspace._get_or_create_row(db, restore_row.user_id)
                    if lease.workspace_state == "restoring":
                        lease.active_account_id = None
                        lease.pending_reset_account_id = None
                        lease.generation += 1
                        lease.workspace_state = "failed"
                        lease.operation_stage = "restore_interrupted"
                        lease.operation_error = "Interrupted restore must be retried from an authenticated snapshot"
                        lease.updated_at = utc_now()
                        result["restores_fenced"] += 1
            return result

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
            tasks = db.execute(
                select(EmailTaskORM).where(
                    EmailTaskORM.user_id == user_id,
                    EmailTaskORM.account_id == account_id,
                )
            ).scalars().all()
            task_checkpoints = db.execute(
                select(TaskExtractionCheckpointORM).where(
                    TaskExtractionCheckpointORM.user_id == user_id,
                    TaskExtractionCheckpointORM.account_id == account_id,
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
                        "metadata_json": _safe_metadata(s.metadata_json),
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
                        "metadata_json": _safe_metadata(m.metadata_json),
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
                        "settings_json": _safe_metadata(c.settings_json),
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
                        "metadata_json": _safe_metadata(a.metadata_json),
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
                        "body_html": e.body_html,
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
                        "metadata_json": _safe_metadata(att.metadata_json),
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
                        "paused": cp.paused,
                        "consecutive_failures": cp.consecutive_failures,
                        "next_retry_at": _dt_to_iso(cp.next_retry_at),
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
                "email_tasks": [
                    {
                        "task_id": tk.task_id,
                        "user_id": tk.user_id,
                        "account_id": tk.account_id,
                        "title": tk.title,
                        "description": tk.description,
                        "due_at": _dt_to_iso(tk.due_at),
                        "due_timezone": tk.due_timezone,
                        "status": tk.status,
                        "priority": tk.priority,
                        "source_email_id": tk.source_email_id,
                        "source_thread_id": tk.source_thread_id,
                        "source_evidence": tk.source_evidence,
                        "confidence": tk.confidence,
                        "uncertainty_reason": tk.uncertainty_reason,
                        "dedupe_key": tk.dedupe_key,
                        "created_at": _dt_to_iso(tk.created_at),
                        "updated_at": _dt_to_iso(tk.updated_at),
                    }
                    for tk in tasks
                ],
                "task_extraction_checkpoints": [
                    {
                        "checkpoint_id": tcp.checkpoint_id,
                        "user_id": tcp.user_id,
                        "account_id": tcp.account_id,
                        "last_processed_email_at": _dt_to_iso(tcp.last_processed_email_at),
                        "last_email_id": tcp.last_email_id,
                        "processed_count": tcp.processed_count,
                        "extracted_count": tcp.extracted_count,
                        "skipped_count": tcp.skipped_count,
                        "failed_count": tcp.failed_count,
                        "status": tcp.status,
                        "last_error": tcp.last_error,
                        "updated_at": _dt_to_iso(tcp.updated_at),
                    }
                    for tcp in task_checkpoints
                ],
            }
            return payload, last_sync_at

    def _clear_active_account_sql(self, *, user_id: str, account_id: str) -> None:
        with self._db.session() as db:
            self._delete_active_account_sql_rows(db, user_id=user_id, account_id=account_id)

    @staticmethod
    def _delete_active_account_sql_rows(db: Any, *, user_id: str, account_id: str) -> None:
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
            EmailTaskORM,
            TaskExtractionCheckpointORM,
            OAuthTokenORM,
            OAuthStateORM,
        ):
            db.execute(delete(orm_cls).where(orm_cls.user_id == user_id, orm_cls.account_id == account_id))

    def _restore_account_sql(
        self, *, user_id: str, account_id: str, data: dict[str, Any]
    ) -> None:
        with self._db.session() as db:
            self._delete_active_account_sql_rows(db, user_id=user_id, account_id=account_id)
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
            db.flush()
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
            db.flush()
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
                        body_html=e.get("body_html"),
                        snippet=e.get("snippet", ""),
                        labels_json=e.get("labels_json", []),
                        is_unread=bool(e.get("is_unread", False)),
                        has_attachments=bool(e.get("has_attachments", False)),
                        sent_at=_iso_to_dt(e.get("sent_at")) or utc_now(),
                        created_at=_iso_to_dt(e.get("created_at")) or utc_now(),
                    )
                )
            db.flush()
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
                        paused=bool(cp.get("paused", False)),
                        consecutive_failures=int(cp.get("consecutive_failures", 0)),
                        next_retry_at=_iso_to_dt(cp.get("next_retry_at")),
                        emails_synced=int(cp.get("emails_synced", 0)),
                        last_synced_at=_iso_to_dt(cp.get("last_synced_at")),
                        error_summary=cp.get("error_summary"),
                        updated_at=_iso_to_dt(cp.get("updated_at")) or utc_now(),
                    )
                )
            for tk in data.get("email_tasks", []):
                db.add(
                    EmailTaskORM(
                        task_id=tk["task_id"],
                        user_id=user_id,
                        account_id=account_id,
                        title=tk["title"],
                        description=tk.get("description", ""),
                        due_at=_iso_to_dt(tk.get("due_at")),
                        due_timezone=tk.get("due_timezone"),
                        status=tk.get("status", "open"),
                        priority=tk.get("priority", "medium"),
                        source_email_id=tk.get("source_email_id"),
                        source_thread_id=tk.get("source_thread_id"),
                        source_evidence=tk.get("source_evidence", ""),
                        confidence=float(tk.get("confidence", 0.8)),
                        uncertainty_reason=tk.get("uncertainty_reason"),
                        dedupe_key=tk.get("dedupe_key", ""),
                        created_at=_iso_to_dt(tk.get("created_at")) or utc_now(),
                        updated_at=_iso_to_dt(tk.get("updated_at")) or utc_now(),
                    )
                )
            for tcp in data.get("task_extraction_checkpoints", []):
                db.add(
                    TaskExtractionCheckpointORM(
                        checkpoint_id=tcp["checkpoint_id"],
                        user_id=user_id,
                        account_id=account_id,
                        last_processed_email_at=_iso_to_dt(tcp.get("last_processed_email_at")),
                        last_email_id=tcp.get("last_email_id"),
                        processed_count=int(tcp.get("processed_count", 0)),
                        extracted_count=int(tcp.get("extracted_count", 0)),
                        skipped_count=int(tcp.get("skipped_count", 0)),
                        failed_count=int(tcp.get("failed_count", 0)),
                        status=tcp.get("status", "idle"),
                        last_error=tcp.get("last_error"),
                        updated_at=_iso_to_dt(tcp.get("updated_at")) or utc_now(),
                    )
                )

    async def archive_workspace(
        self,
        *,
        user_id: str,
        account_id: str,
    ) -> WorkspaceSnapshotInfo:
        """Archive an active workspace into SeaweedFS/ObjectStorage, then unload it."""
        if self._snapshot_cipher is None or not self._snapshot_cipher.has_stable_key:
            raise ConflictError("Configure a stable APP_SECRET_KEY before creating workspace snapshots")
        async with self._workspace.lifecycle_barrier():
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
            archive_committed = False
            unload_started = False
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
                    operation_journal = getattr(prov, "_operations", None)
                    items: list[dict[str, Any]] = []
                    listed_records: list[Any] | None = None
                    if operation_journal is not None:
                        unresolved = operation_journal.list_unresolved(scope.namespace_key)
                        if unresolved and prov.capabilities.supports_list:
                            try:
                                listed_records = await prov.list_memories(scope, limit=10000)
                            except Exception:
                                listed_records = None
                            if listed_records is not None:
                                present_ids = {r.memory_id for r in listed_records}
                                allow_pending_discard = not bool(getattr(prov, "rpc_busy", False))
                                for op_row in unresolved:
                                    op_status = op_row.get("status")
                                    if op_status != "uncertain" and not (allow_pending_discard and op_status == "pending"):
                                        continue
                                    op_kind = op_row.get("kind")
                                    op_mem_id = op_row.get("memory_id")
                                    if op_kind == "create":
                                        if op_mem_id and op_mem_id in present_ids:
                                            operation_journal.set_status(
                                                scope.namespace_key,
                                                str(op_row["operation_id"]),
                                                "succeeded",
                                                memory_id=str(op_mem_id),
                                            )
                                        else:
                                            operation_journal.set_status(
                                                scope.namespace_key,
                                                str(op_row["operation_id"]),
                                                "failed",
                                                error_type="reconciled_absent_before_snapshot",
                                            )
                                    elif op_kind == "delete" and op_mem_id and op_mem_id not in present_ids:
                                        operation_journal.set_status(
                                            scope.namespace_key,
                                            str(op_row["operation_id"]),
                                            "succeeded",
                                            memory_id=str(op_mem_id),
                                        )
                                unresolved = operation_journal.list_unresolved(scope.namespace_key)
                        if unresolved:
                            ids = ", ".join(str(row["operation_id"]) for row in unresolved[:8])
                            raise ConflictError(
                                f"Cannot snapshot provider {provider_name} with unresolved memory operations: {ids}"
                            )
                    if prov.capabilities.supports_list:
                        try:
                            records = listed_records if listed_records is not None else await prov.list_memories(scope, limit=10000)
                            for rec in records:
                                items.append(rec.model_dump(mode="json"))
                        except Exception as exc:
                            root_by_provider = {
                                "cognee": self._cognee_data_root,
                                "mem0": self._mem0_qdrant_path,
                            }
                            provider_root = root_by_provider.get(provider_name)
                            has_persisted_state = False
                            if provider_root:
                                root_path = Path(provider_root)
                                has_persisted_state = root_path.exists() and any(
                                    item.is_file() for item in root_path.rglob("*")
                                )
                            if prov.capabilities.is_mock or not has_persisted_state:
                                # Test adapters may intentionally omit durable listing;
                                # an unavailable provider with no on-disk state has no
                                # persisted memory to export. A populated live store
                                # must fail closed rather than omit its coverage.
                                records = []
                            else:
                                raise ConflictError(
                                    f"Cannot snapshot provider {provider_name}: scoped memory export failed "
                                    f"({type(exc).__name__})"
                                ) from exc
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

                # Step 3: Quiesce, drain, and close provider storage handles
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="archiving",
                    operation_stage="closing_providers",
                )
                for provider_name in self._registry.list_names():
                    prov = self._registry.get(provider_name)
                    if prov.capabilities.is_mock:
                        continue
                    quiesce_fn = getattr(prov, "quiesce", None)
                    if quiesce_fn is not None:
                        await quiesce_fn()
                for provider_name in self._registry.list_names():
                    prov = self._registry.get(provider_name)
                    if prov.capabilities.is_mock:
                        continue
                    close_fn = getattr(prov, "close", None)
                    if close_fn is not None:
                        await close_fn()
                        closed_live_providers = True
                    confirm_fn = getattr(prov, "confirm_handles_released", None)
                    if confirm_fn is not None and not confirm_fn():
                        raise RuntimeError(
                            f"Provider {provider_name} did not confirm handle release before archive"
                        )

                # Step 4: Create and verify the snapshot in a clean staging tree
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="archiving",
                    operation_stage="creating_snapshot",
                )
                sql_export, last_sync_at = self._export_account_sql(
                    user_id=user_id, account_id=account_id
                )
                ingestion_export = (
                    await asyncio.to_thread(self._ingestor.export_account_state, user_id, account_id)
                    if self._ingestor is not None
                    else {"schema_version": 1, "user_id": user_id, "account_id": account_id, "tables": {}}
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
                    (stage / "ingestion_ledger.json").write_text(
                        json.dumps(ingestion_export, indent=2), encoding="utf-8"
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
                                    if n.startswith(".env")
                                    or n.casefold().endswith(".log")
                                    or n.casefold() in {
                                        "credentials", "credentials.json", "client_secret.json",
                                        "token.json", "oauth-token.json", "oauth-token.db",
                                    }
                                    or Path(n).suffix.casefold() in {".pem", ".p12", ".pfx", ".key"}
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
                        from app.storage.base import assert_key_in_account_scope
                        assert_key_in_account_scope(user_id, account_id, obj_key)
                        body = await self._storage.get_object(
                            user_id=user_id, account_id=account_id, object_key=obj_key
                        )
                        reported_size = obj.get("size_bytes")
                        if reported_size is not None and int(reported_size) != len(body):
                            raise RuntimeError(f"Artifact size mismatch during snapshot: {rel_path}")
                        seaweed_entries.append(
                            {
                                "object_key": obj_key,
                                "relative_path": rel_path,
                                "sha256": _sha256_bytes(body),
                                "content_type": obj.get("content_type", "application/octet-stream"),
                                "metadata": _safe_metadata(obj.get("metadata", {})),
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
                        "completion_status": "complete",
                        "snapshot_id": snapshot_id,
                        "user_id": user_id,
                        "account_id": account_id,
                        "email": acct_snapshot["email"],
                        "provider": acct_snapshot["provider"],
                        "display_label": acct_snapshot["display_label"],
                        "active_memory_provider": acct_snapshot["active_memory_provider"],
                        "generation": prev_generation,
                        "created_at": utc_now().isoformat(),
                        "provider_versions": _provider_versions(),
                        "schema_versions": {
                            "application": SNAPSHOT_SCHEMA_VERSION,
                            "snapshot": SNAPSHOT_FORMAT,
                        },
                        "model_config_ids": self._model_config_ids,
                        "providers_quiesced": True,
                        "memory_coverage": memory_coverage,
                        "seaweedfs_objects": seaweed_entries,
                        "files": files_manifest,
                    }
                    bundle_path = Path(tmp_dir) / "workspace.zip"
                    with zipfile.ZipFile(bundle_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                        for p in sorted(stage.rglob("*")):
                            if p.is_file():
                                zf.write(p, p.relative_to(stage).as_posix())
                    plain_bundle_bytes = bundle_path.read_bytes()
                    bundle_bytes = self._encrypt_snapshot_payload(plain_bundle_bytes)
                    bundle_sha = _sha256_bytes(bundle_bytes)
                    manifest["bundle_sha256"] = bundle_sha
                    manifest_plain_bytes = json.dumps(manifest, indent=2).encode("utf-8")
                    manifest_bytes = self._encrypt_snapshot_payload(manifest_plain_bytes)
                    manifest_sha = _sha256_bytes(manifest_bytes)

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
                    committed_bundle = await self._storage.get_snapshot_object(snapshot_key=object_key)
                    if _sha256_bytes(committed_bundle) != bundle_sha:
                        raise RuntimeError("Committed snapshot archive checksum verification failed")
                    await self._storage.put_snapshot_object(
                        snapshot_key=manifest_key,
                        data=manifest_bytes,
                        content_type="application/json",
                        metadata={"snapshot_id": snapshot_id, "sha256": manifest_sha},
                    )
                    committed_manifest = await self._storage.get_snapshot_object(snapshot_key=manifest_key)
                    if _sha256_bytes(committed_manifest) != manifest_sha:
                        raise RuntimeError("Committed snapshot manifest checksum verification failed")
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
                archive_committed = True

                # Reopen provider handles before namespace cleanup; close() is
                # terminal for embedded Qdrant and may leave a Cognee SDK closed.
                if closed_live_providers:
                    if self._reinit_providers_fn is None:
                        raise RuntimeError("Provider shutdown completed but no provider reopen hook is configured")
                    await self._reinit_providers_fn()
                    closed_live_providers = False

                # Step 6: Unload active workspace ONLY after successful archiving
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="archiving",
                    operation_stage="unloading_workspace",
                )
                with self._db.session() as db:
                    snap_row = db.get(WorkspaceSnapshotORM, snapshot_id)
                    if snap_row is not None:
                        snap_row.progress_stage = "unloading_workspace"
                        snap_row.updated_at = utc_now()
                unload_started = True
                if closed_live_providers and self._reinit_providers_fn is not None:
                    await self._reinit_providers_fn()
                    closed_live_providers = False
                await self._memory_lifecycle.clear_account_memories(
                    user_id=user_id, account_id=account_id
                )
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
                    snap_row = db.get(WorkspaceSnapshotORM, snapshot_id)
                    if snap_row is not None:
                        snap_row.progress_stage = "completed"
                        snap_row.error_message = None
                        snap_row.updated_at = utc_now()

                return self.get_snapshot(user_id=user_id, snapshot_id=snapshot_id)

            except BaseException as exc:
                logger.error(
                    "workspace_archive_failed",
                    user_id=user_id,
                    account_id=account_id,
                    snapshot_id=snapshot_id,
                    error=str(exc),
                )
                reopen_ok = not closed_live_providers
                if not archive_committed and not unload_started and closed_live_providers:
                    if self._reinit_providers_fn is not None:
                        try:
                            await self._reinit_providers_fn()
                            reopen_ok = True
                            closed_live_providers = False
                        except Exception:
                            reopen_ok = False
                try:
                    await self._storage.delete_snapshot_object(snapshot_key=tmp_object_key)
                except Exception:
                    pass
                if not archive_committed:
                    for incomplete_key in (object_key, manifest_key):
                        try:
                            await self._storage.delete_snapshot_object(snapshot_key=incomplete_key)
                        except Exception:
                            pass
                with self._db.session() as db:
                    snap_row = db.get(WorkspaceSnapshotORM, snapshot_id)
                    if snap_row is not None and not archive_committed:
                        snap_row.status = "failed"
                        snap_row.progress_stage = "failed"
                        snap_row.error_message = str(exc)
                        snap_row.updated_at = utc_now()
                    acct = db.get(ConnectedAccountORM, account_id)
                    lease_row = self._workspace._get_or_create_row(db, user_id)
                    if unload_started or archive_committed:
                        if acct is not None:
                            acct.status = AccountStatus.ARCHIVED.value
                        lease_row.active_account_id = None
                        lease_row.pending_reset_account_id = None
                        lease_row.generation += 1
                        lease_row.workspace_state = "failed"
                        lease_row.operation_stage = "archive_recovery_required"
                    else:
                        # Pre-unload failures preserve the original workspace,
                        # but only reactivate it after provider reopen succeeds.
                        if acct is not None:
                            acct.status = (
                                AccountStatus.ACTIVE.value if reopen_ok else AccountStatus.ARCHIVING.value
                            )
                            acct.updated_at = utc_now()
                        lease_row.active_account_id = account_id if reopen_ok else None
                        lease_row.generation += 1
                        lease_row.workspace_state = "active" if reopen_ok else "failed"
                        lease_row.operation_stage = "failed" if reopen_ok else "provider_reopen_required"
                    lease_row.operation_error = str(exc)
                    lease_row.updated_at = utc_now()
                if not isinstance(exc, Exception):
                    raise
                raise ConflictError(f"Workspace archive failed; inspect workspace recovery status: {type(exc).__name__}") from exc

    async def restore_workspace(
        self,
        *,
        user_id: str,
        snapshot_id: str,
    ) -> WorkspaceSnapshotInfo:
        """Validate, stage, verify, and activate an archived workspace snapshot."""
        if self._snapshot_cipher is None or not self._snapshot_cipher.has_stable_key:
            raise ConflictError("Configure the original stable APP_SECRET_KEY before restoring snapshots")
        async with self._workspace.lifecycle_barrier():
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
                # Invalidate every previously issued lease before restoration
                # can mutate provider roots. The coordinator gate is held for
                # the full restore, so already-running fenced writes have
                # drained and queued stale writes will fail this generation.
                lease_row.active_account_id = None
                lease_row.generation += 1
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
                snap_row.progress_stage = "validating_restore"
                snap_row.updated_at = utc_now()

            installed_provider_trees: list[ProviderTreeTransaction] = []
            providers_closed = False
            provider_reopen_attempted = False
            provider_reopen_failed = False
            restore_phase = "snapshot_preflight"
            try:
                # Step 2: Validate snapshot compatibility and integrity
                manifest_bytes = await self._storage.get_snapshot_object(snapshot_key=manifest_key)
                if _sha256_bytes(manifest_bytes) != expected_manifest_sha:
                    raise RuntimeError("Snapshot manifest checksum verification failed")
                manifest_plain = self._decrypt_snapshot_payload(manifest_bytes)
                manifest = json.loads(manifest_plain.decode("utf-8"))
                if manifest.get("format") != SNAPSHOT_FORMAT:
                    raise RuntimeError(f"Unsupported snapshot format: {manifest.get('format')}")
                if manifest.get("completion_status") != "complete":
                    raise RuntimeError("Snapshot manifest is not marked complete")
                if manifest.get("user_id") != user_id or manifest.get("account_id") != target_account_id:
                    raise ScopeIsolationError("Snapshot identity mismatch")
                if manifest.get("snapshot_id") != snapshot_id:
                    raise ScopeIsolationError("Snapshot identifier mismatch")
                if manifest.get("schema_versions", {}).get("application") != SNAPSHOT_SCHEMA_VERSION:
                    raise RuntimeError("Snapshot application schema is incompatible")
                if manifest.get("provider_versions") != _provider_versions():
                    raise RuntimeError("Snapshot provider versions are incompatible with this application")
                if manifest.get("model_config_ids", {}) != self._model_config_ids:
                    raise RuntimeError("Snapshot model configuration is incompatible with this application")

                encrypted_bundle = await self._storage.get_snapshot_object(snapshot_key=object_key)
                if _sha256_bytes(encrypted_bundle) != manifest.get("bundle_sha256"):
                    raise RuntimeError("Snapshot archive checksum verification failed")
                bundle_bytes = self._decrypt_snapshot_payload(encrypted_bundle)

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
                    extracted_paths = _safe_extract_zip(bundle_path, stage)

                    entries = manifest.get("files")
                    if not isinstance(entries, list) or len(entries) > MAX_SNAPSHOT_FILES:
                        raise RuntimeError("Snapshot file inventory is missing or exceeds limits")
                    expected_paths = {str(entry.get("path", "")) for entry in entries if isinstance(entry, dict)}
                    if len(expected_paths) != len(entries) or extracted_paths != expected_paths:
                        raise RuntimeError("Snapshot archive does not match its file inventory")
                    for entry in entries:
                        file_path = stage / Path(entry["path"])
                        if (
                            not file_path.is_file()
                            or file_path.stat().st_size != int(entry["size"])
                            or _sha256_file(file_path) != entry["sha256"]
                        ):
                            raise RuntimeError(f"Corrupt or missing file in snapshot: {entry['path']}")

                    sql_data = json.loads((stage / "account_export.json").read_text(encoding="utf-8"))
                    mem_data = json.loads((stage / "memory_export.json").read_text(encoding="utf-8"))
                    ingestion_data = json.loads((stage / "ingestion_ledger.json").read_text(encoding="utf-8"))

                    # Validate all retained object references before changing
                    # provider roots or application rows.
                    for obj in manifest.get("seaweedfs_objects", []):
                        rel_path = str(obj["relative_path"])
                        object_key = str(obj["object_key"])
                        from app.storage.base import assert_key_in_account_scope
                        assert_key_in_account_scope(user_id, target_account_id, object_key)
                        expected_prefix = f"users/{user_id}/accounts/{target_account_id}/"
                        if rel_path != object_key.removeprefix(expected_prefix):
                            raise RuntimeError("Snapshot artifact reference is outside its account prefix")
                        body = await self._storage.get_object(
                            user_id=user_id, account_id=target_account_id, object_key=object_key
                        )
                        if _sha256_bytes(body) != obj.get("sha256"):
                            raise RuntimeError(f"Referenced SeaweedFS artifact checksum mismatch: {rel_path}")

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
                        restore_phase = "provider_preflight"
                        live_names = [
                            name for name in self._registry.list_names()
                            if not self._registry.get(name).capabilities.is_mock
                        ]
                        if live_names and self._reinit_providers_fn is None:
                            raise RuntimeError("Live provider restart hook is unavailable")
                        if any(
                            not callable(getattr(self._registry.get(name), "close", None))
                            for name in live_names
                        ):
                            raise RuntimeError("Live provider shutdown hook is unavailable")
                        # Mark the provider lifecycle as interrupted before the
                        # first close call: a later close can fail after earlier
                        # handles have already been shut down.
                        providers_closed = True
                        restore_phase = "provider_shutdown"
                        for provider_name in self._registry.list_names():
                            prov = self._registry.get(provider_name)
                            if prov.capabilities.is_mock:
                                continue
                            quiesce_fn = getattr(prov, "quiesce", None)
                            if quiesce_fn is not None:
                                await quiesce_fn()
                        for provider_name in self._registry.list_names():
                            prov = self._registry.get(provider_name)
                            if prov.capabilities.is_mock:
                                continue
                            close_fn = getattr(prov, "close", None)
                            if close_fn is not None:
                                await close_fn()
                            confirm_fn = getattr(prov, "confirm_handles_released", None)
                            if confirm_fn is not None and not confirm_fn():
                                raise RuntimeError(
                                    f"Provider {provider_name} did not confirm handle release before restore"
                                )
                        source_roots: dict[str, Path] = {}
                        destinations: dict[str, Path] = {}
                        for label, root_str in (("cognee", self._cognee_data_root), ("mem0", self._mem0_qdrant_path)):
                            staged_tree = stage / "providers" / label
                            if root_str and staged_tree.exists():
                                source_roots[label] = staged_tree
                                destinations[label] = Path(root_str)
                        restore_phase = "provider_installation"
                        installed_provider_trees = _install_provider_trees(
                            source_roots, destinations, operation_id=snapshot_id
                        )
                        for label, dest_root in destinations.items():
                            if label == "mem0":
                                try:
                                    (dest_root / ".lock").unlink(missing_ok=True)
                                except OSError:
                                    pass
                        if self._reinit_providers_fn is not None:
                            restore_phase = "provider_reopen"
                            provider_reopen_attempted = True
                            await self._reinit_providers_fn()
                            for name in ("cognee", "mem0"):
                                if not self._registry.has(name):
                                    continue
                                provider = self._registry.get(name)
                                if provider.capabilities.is_mock:
                                    continue
                                health = await provider.health_check()
                                if not health.healthy:
                                    raise RuntimeError(f"Provider readiness failed: {name}")
                        providers_closed = False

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
                            if merged_tombstones and prov.capabilities.supports_list and prov.capabilities.supports_delete:
                                live_rows = await prov.list_memories(scope, limit=10000)
                                for record in live_rows:
                                    if str(record.metadata.get("source_id", "")) in merged_tombstones:
                                        await prov.delete_memory(scope, record.memory_id)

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
                    restore_phase = "sqlite_restoration"
                    self._restore_account_sql(
                        user_id=user_id, account_id=target_account_id, data=sql_data
                    )
                    if self._ingestor is not None:
                        await asyncio.to_thread(
                            self._ingestor.restore_account_state,
                            user_id=user_id,
                            account_id=target_account_id,
                            payload=ingestion_data,
                        )

                # Step 5: Activate restored workspace with a fresh generation and closed AI gate
                self._workspace.set_workspace_operation(
                    user_id=user_id,
                    workspace_state="restoring",
                    operation_stage="activating",
                )
                restore_phase = "final_activation"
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

                _commit_provider_trees(installed_provider_trees)

                return self.get_snapshot(user_id=user_id, snapshot_id=snapshot_id)

            except BaseException as exc:
                if isinstance(exc, ProviderTreeRecoveryPending):
                    installed_provider_trees = list(exc.transactions)
                logger.error(
                    "workspace_restore_failed",
                    user_id=user_id,
                    snapshot_id=snapshot_id,
                    phase=restore_phase,
                    recovery_status=(
                        exc.failure_status if isinstance(exc, ProviderTreeRecoveryPending)
                        else "installation_failed" if restore_phase == "provider_installation"
                        else "provider_readiness_failed" if restore_phase == "provider_reopen"
                        else "provider_shutdown_failed" if restore_phase in {"provider_preflight", "provider_shutdown"}
                        else "restore_failed"
                    ),
                    error_type=type(exc).__name__,
                )
                rollback_ok = not installed_provider_trees and restore_phase not in {
                    "provider_preflight", "provider_shutdown"
                }
                rollback_error: Exception | None = None
                if isinstance(exc, ProviderTreeRecoveryPending):
                    rollback_ok = False
                if installed_provider_trees:
                    try:
                        if provider_reopen_attempted or not providers_closed:
                            for provider_name in self._registry.list_names():
                                close_fn = getattr(self._registry.get(provider_name), "close", None)
                                if close_fn is None and not self._registry.get(provider_name).capabilities.is_mock:
                                    raise RuntimeError("Live provider has no shutdown hook")
                                if close_fn is not None and not self._registry.get(provider_name).capabilities.is_mock:
                                    await close_fn()
                        _rollback_provider_trees(installed_provider_trees)
                        rollback_ok = True
                    except Exception as rollback_exc:
                        rollback_error = rollback_exc
                        logger.error(
                            "workspace_restore_rollback_failed",
                            user_id=user_id,
                            snapshot_id=snapshot_id,
                            recovery_status=(
                                "file_lock_detected" if _is_windows_file_lock_error(rollback_exc)
                                else "rollback_pending"
                            ),
                            error_type=type(rollback_exc).__name__,
                        )
                if (
                    providers_closed
                    and rollback_ok
                    and restore_phase not in {"provider_preflight", "provider_shutdown"}
                    and self._reinit_providers_fn is not None
                ):
                    try:
                        provider_reopen_attempted = True
                        await self._reinit_providers_fn()
                    except Exception as reopen_exc:
                        rollback_ok = False
                        rollback_error = reopen_exc
                        provider_reopen_failed = True
                with self._db.session() as db:
                    acct = db.get(ConnectedAccountORM, target_account_id)
                    if acct is not None and acct.status == AccountStatus.RESTORING.value:
                        acct.status = AccountStatus.ARCHIVED.value
                        acct.updated_at = utc_now()
                    lease_row = self._workspace._get_or_create_row(db, user_id)
                    if lease_row.active_account_id == target_account_id:
                        lease_row.active_account_id = None
                    lease_row.workspace_state = "failed"
                    if provider_reopen_failed:
                        lease_row.operation_stage = "provider_readiness_failed"
                        lease_row.operation_error = "Provider restart/readiness failed after rollback"
                    elif isinstance(exc, ProviderTreeRecoveryPending) and not rollback_ok:
                        lease_row.operation_stage = "rollback_pending"
                        lease_row.operation_error = exc.failure_status
                    elif isinstance(exc, ProviderTreeRecoveryPending):
                        lease_row.operation_stage = exc.failure_status
                        lease_row.operation_error = "Provider installation failed; original workspace was restored"
                    elif restore_phase in {"provider_preflight", "provider_shutdown"}:
                        lease_row.operation_stage = "provider_shutdown_failed"
                        lease_row.operation_error = "Provider shutdown was not confirmed; provider files were untouched"
                    elif restore_phase == "provider_reopen":
                        lease_row.operation_stage = "provider_readiness_failed"
                        lease_row.operation_error = (
                            "Provider restart or rollback is pending" if not rollback_ok
                            else "Provider readiness failed; original workspace was restored"
                        )
                    elif restore_phase == "provider_installation" and rollback_ok:
                        lease_row.operation_stage = (
                            "file_lock_detected" if isinstance(exc, PermissionError)
                            else "installation_failed"
                        )
                        lease_row.operation_error = "Provider installation failed; original workspace was restored"
                    elif not rollback_ok:
                        lease_row.operation_stage = "rollback_pending"
                        lease_row.operation_error = "Provider rollback is pending; verified backup and journal were retained"
                    else:
                        lease_row.operation_stage = "restore_failed"
                        lease_row.operation_error = f"Restore failed during {restore_phase} ({type(exc).__name__})"
                    lease_row.updated_at = utc_now()
                    snap_row = db.get(WorkspaceSnapshotORM, snapshot_id)
                    if snap_row is not None and snap_row.status == "archived":
                        snap_row.progress_stage = lease_row.operation_stage
                        snap_row.error_message = lease_row.operation_error
                        snap_row.updated_at = utc_now()
                if not isinstance(exc, Exception):
                    raise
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
        with self._db.session() as db:
            row = db.get(WorkspaceSnapshotORM, snapshot_id)
            if row is None or row.status in {"deleted", "deleting"}:
                raise NotFoundError("Workspace snapshot not found")
            if row.status == "restoring":
                raise ConflictError("Cannot delete a snapshot while restoration is in progress.")
            if row.user_id != user_id:
                raise ScopeIsolationError("Workspace snapshot does not belong to the authenticated user")
            object_key = row.object_key
            manifest_key = row.manifest_key
            row.status = "deleting"
            row.progress_stage = "deleting_objects"
            row.updated_at = utc_now()
        try:
            await self._delete_snapshot_objects(object_key, manifest_key)
        except Exception as exc:
            with self._db.session() as db:
                row = db.get(WorkspaceSnapshotORM, snapshot_id)
                if row is not None:
                    row.error_message = f"Snapshot deletion pending ({type(exc).__name__})"
                    row.updated_at = utc_now()
            raise ConflictError("Snapshot is invalidated; object cleanup is pending recovery") from exc

        with self._db.session() as db:
            row = db.get(WorkspaceSnapshotORM, snapshot_id)
            if row is not None:
                row.status = "deleted"
                row.progress_stage = "deleted"
                row.updated_at = utc_now()

        return {"snapshot_id": snapshot_id, "deleted": True}

    async def _delete_snapshot_objects(self, object_key: str, manifest_key: str) -> None:
        await self._storage.delete_snapshot_object(snapshot_key=object_key)
        await self._storage.delete_snapshot_object(snapshot_key=manifest_key)

    async def invalidate_account_snapshots(self, user_id: str, account_id: str) -> None:
        """Invalidate every archive before account purge, then remove its objects."""
        with self._db.session() as db:
            rows = db.execute(select(WorkspaceSnapshotORM).where(
                WorkspaceSnapshotORM.user_id == user_id,
                WorkspaceSnapshotORM.account_id == account_id,
                WorkspaceSnapshotORM.status != "deleted",
            )).scalars().all()
            snapshot_ids = [row.snapshot_id for row in rows]
            for row in rows:
                row.status = "deleting"
                row.progress_stage = "permanent_account_deletion"
                row.error_message = None
                row.updated_at = utc_now()
        failures: list[str] = []
        for snapshot_id in snapshot_ids:
            with self._db.session() as db:
                row = db.get(WorkspaceSnapshotORM, snapshot_id)
                if row is None:
                    continue
                object_key, manifest_key = row.object_key, row.manifest_key
            try:
                await self._delete_snapshot_objects(object_key, manifest_key)
            except Exception as exc:
                failures.append(f"{snapshot_id}:{type(exc).__name__}")
                continue
            with self._db.session() as db:
                row = db.get(WorkspaceSnapshotORM, snapshot_id)
                if row is not None:
                    row.status = "deleted"
                    row.progress_stage = "deleted"
                    row.error_message = None
                    row.updated_at = utc_now()
        if failures:
            raise ConflictError(
                "Account data was cleared and snapshots were invalidated, but object deletion needs recovery"
            )
