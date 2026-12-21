"""SeaweedFS S3-compatible storage stub (Step 1: no live S3 calls)."""

from __future__ import annotations

from app.errors import ProviderUnavailableError
from app.models.artifact import ArtifactMetadata
from app.storage.base import ObjectStorageProvider


class SeaweedFSStorageStub(ObjectStorageProvider):
    """Contract stub reserved for live SeaweedFS integration in a later step."""

    def __init__(self, *, endpoint: str, bucket: str, region: str = "us-east-1") -> None:
        self._endpoint = endpoint
        self._bucket = bucket
        self._region = region

    @property
    def provider_name(self) -> str:
        return "seaweedfs"

    @property
    def bucket(self) -> str:
        return self._bucket

    def _disabled(self, operation: str) -> ProviderUnavailableError:
        return ProviderUnavailableError(
            f"SeaweedFS live operation '{operation}' is disabled in Step 1 foundation."
        )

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
        raise self._disabled("put_object")

    async def get_object(self, *, user_id: str, account_id: str, object_key: str) -> bytes:
        raise self._disabled("get_object")

    async def delete_object(self, *, user_id: str, account_id: str, object_key: str) -> bool:
        raise self._disabled("delete_object")

    async def delete_account_prefix(self, *, user_id: str, account_id: str) -> int:
        raise self._disabled("delete_account_prefix")

    async def health_check(self) -> dict[str, object]:
        return {
            "provider": self.provider_name,
            "healthy": False,
            "status": "disabled_stub",
            "is_mock": False,
            "endpoint": self._endpoint,
            "bucket": self._bucket,
            "region": self._region,
        }
