"""In-memory mock object storage backend for Step 1 testing."""

from __future__ import annotations

import hashlib

from app.errors import NotFoundError
from app.models.artifact import ArtifactMetadata
from app.storage.base import (
    ObjectStorageProvider,
    assert_key_in_account_scope,
    build_account_object_key,
    build_account_prefix,
)


class InMemoryObjectStorage(ObjectStorageProvider):
    """Stores artifacts in memory while enforcing strict account key prefixes."""

    def __init__(self, bucket: str = "strands-agent-artifacts-mock") -> None:
        self._bucket = bucket
        self._objects: dict[str, bytes] = {}

    @property
    def provider_name(self) -> str:
        return "mock"

    @property
    def bucket(self) -> str:
        return self._bucket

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
        object_key = build_account_object_key(user_id, account_id, relative_path)
        self._objects[object_key] = bytes(data)
        digest = hashlib.sha256(data).hexdigest()
        return ArtifactMetadata(
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
            storage_provider=self.provider_name,
            bucket=self._bucket,
            object_key=object_key,
            content_type=content_type,
            size_bytes=len(data),
            checksum_sha256=digest,
            metadata=dict(metadata or {}),
        )

    async def get_object(self, *, user_id: str, account_id: str, object_key: str) -> bytes:
        assert_key_in_account_scope(user_id, account_id, object_key)
        try:
            return self._objects[object_key]
        except KeyError:
            raise NotFoundError("Artifact object not found") from None

    async def delete_object(self, *, user_id: str, account_id: str, object_key: str) -> bool:
        assert_key_in_account_scope(user_id, account_id, object_key)
        return self._objects.pop(object_key, None) is not None

    async def delete_account_prefix(self, *, user_id: str, account_id: str) -> int:
        prefix = build_account_prefix(user_id, account_id)
        matching = [key for key in self._objects if key.startswith(prefix)]
        for key in matching:
            del self._objects[key]
        return len(matching)

    async def health_check(self) -> dict[str, object]:
        return {
            "provider": self.provider_name,
            "healthy": True,
            "status": "ok",
            "is_mock": True,
            "object_count": len(self._objects),
        }
