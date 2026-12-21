"""Abstract S3-compatible object storage contract with account prefix isolation."""

from __future__ import annotations

import re
from abc import ABC, abstractmethod

from app.errors import ScopeIsolationError
from app.models.artifact import ArtifactMetadata

_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def build_account_prefix(user_id: str, account_id: str) -> str:
    if not _SEGMENT_RE.match(user_id) or not _SEGMENT_RE.match(account_id):
        raise ScopeIsolationError("Invalid user_id or account_id for object storage prefix")
    return f"users/{user_id}/accounts/{account_id}/"


def build_account_object_key(user_id: str, account_id: str, relative_path: str) -> str:
    """Build a normalized, traversal-safe object key inside the account prefix."""
    cleaned = relative_path.replace("\\", "/").lstrip("/")
    if not cleaned or ".." in cleaned.split("/"):
        raise ScopeIsolationError("Invalid relative object path")
    return f"{build_account_prefix(user_id, account_id)}{cleaned}"


def assert_key_in_account_scope(user_id: str, account_id: str, object_key: str) -> None:
    prefix = build_account_prefix(user_id, account_id)
    if not object_key.startswith(prefix) or ".." in object_key.split("/"):
        raise ScopeIsolationError("Object key falls outside the owning account prefix")


class ObjectStorageProvider(ABC):
    """Provider-neutral interface for S3-compatible artifact storage."""

    @property
    @abstractmethod
    def provider_name(self) -> str:
        """Storage backend identifier (e.g., ``mock``, ``seaweedfs``)."""

    @property
    @abstractmethod
    def bucket(self) -> str:
        """Default target bucket name."""

    @abstractmethod
    async def put_object(
        self,
        *,
        user_id: str,
        account_id: str,
        relative_path: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        session_id: str | None = None,
        metadata: dict[str, object] | None = None,
    ) -> ArtifactMetadata:
        """Store bytes beneath the owning ``(user_id, account_id)`` prefix."""

    @abstractmethod
    async def get_object(
        self,
        *,
        user_id: str,
        account_id: str,
        object_key: str,
    ) -> bytes:
        """Fetch bytes only if ``object_key`` belongs to ``(user_id, account_id)``."""

    @abstractmethod
    async def delete_object(
        self,
        *,
        user_id: str,
        account_id: str,
        object_key: str,
    ) -> bool:
        """Delete a single object belonging to ``(user_id, account_id)``."""

    @abstractmethod
    async def delete_account_prefix(
        self,
        *,
        user_id: str,
        account_id: str,
    ) -> int:
        """Delete all objects strictly inside the account's prefix."""

    @abstractmethod
    async def health_check(self) -> dict[str, object]:
        """Return sanitized backend availability status."""
