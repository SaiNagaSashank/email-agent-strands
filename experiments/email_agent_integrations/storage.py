"""SeaweedFS S3 adapter for explicitly scoped isolated email artifacts."""

from __future__ import annotations

import asyncio
import hashlib
from typing import Any

from app.models.artifact import ArtifactMetadata
from app.storage.base import (
    assert_key_in_account_scope,
    build_account_object_key,
    build_account_prefix,
)


class StorageRequestError(RuntimeError):
    """Sanitized request failure retaining only the service error code."""

    def __init__(self, method: str, error_type: str, code: str | None) -> None:
        super().__init__(f"SeaweedFS {method} failed ({error_type})")
        self.code = code


class SeaweedEmailArtifacts:
    """Boto3 adapter. Construct explicitly; this module never reads `.env`."""

    def __init__(self, client: Any, bucket: str, *, max_attempts: int = 3) -> None:
        if not bucket.strip():
            raise ValueError("An explicit SeaweedFS test bucket is required")
        self._client = client
        self._bucket = bucket
        self._max_attempts = max(1, min(max_attempts, 5))

    async def put(self, *, user_id: str, account_id: str, relative_path: str,
                  data: bytes, content_type: str, source_id: str) -> ArtifactMetadata:
        key = build_account_object_key(user_id, account_id, relative_path)
        digest = hashlib.sha256(data).hexdigest()
        await self._call(
            "put_object", Bucket=self._bucket, Key=key, Body=data,
            ContentType=content_type,
            Metadata={"user-id": user_id, "account-id": account_id,
                      "source-id": source_id, "sha256": digest},
        )
        return ArtifactMetadata(
            user_id=user_id, account_id=account_id, storage_provider="seaweedfs",
            bucket=self._bucket, object_key=key, content_type=content_type,
            size_bytes=len(data), checksum_sha256=digest,
            metadata={"source_id": source_id},
        )

    async def get(self, *, user_id: str, account_id: str, object_key: str) -> bytes:
        assert_key_in_account_scope(user_id, account_id, object_key)
        response = await self._call("get_object", Bucket=self._bucket, Key=object_key)
        body = response["Body"]
        return await asyncio.to_thread(body.read)

    async def exists(self, *, user_id: str, account_id: str, object_key: str) -> bool:
        assert_key_in_account_scope(user_id, account_id, object_key)
        try:
            await self._call("head_object", Bucket=self._bucket, Key=object_key)
            return True
        except Exception as exc:
            code = _error_code(exc)
            if code in {"404", "NoSuchKey", "NotFound"}:
                return False
            raise

    async def list_account(self, *, user_id: str, account_id: str) -> list[str]:
        prefix = build_account_prefix(user_id, account_id)
        paginator = self._client.get_paginator("list_objects_v2")
        result: list[str] = []
        pages = await asyncio.to_thread(
            lambda: list(paginator.paginate(Bucket=self._bucket, Prefix=prefix))
        )
        for page in pages:
            for item in page.get("Contents", []):
                key = item["Key"]
                assert_key_in_account_scope(user_id, account_id, key)
                result.append(key)
        return result

    async def delete_test_object(self, *, user_id: str, account_id: str,
                                 object_key: str) -> bool:
        assert_key_in_account_scope(user_id, account_id, object_key)
        marker = f"users/{user_id}/accounts/{account_id}/agent-artifacts/email-agent-integrations/"
        if not object_key.startswith(marker):
            raise PermissionError("Refusing deletion outside the isolated email integration test prefix")
        await self._call("delete_object", Bucket=self._bucket, Key=object_key)
        return True

    async def _call(self, method: str, **kwargs: Any) -> Any:
        function = getattr(self._client, method)
        last_error: Exception | None = None
        for attempt in range(self._max_attempts):
            try:
                return await asyncio.wait_for(asyncio.to_thread(function, **kwargs), timeout=10)
            except Exception as exc:
                last_error = exc
                if attempt + 1 < self._max_attempts:
                    await asyncio.sleep(min(0.2 * (2 ** attempt), 1.0))
        raise StorageRequestError(method, type(last_error).__name__, _error_code(last_error)) from None


def _error_code(exc: Exception) -> str | None:
    if isinstance(exc, StorageRequestError):
        return exc.code
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        error = response.get("Error") or {}
        return str(error.get("Code", "")) or None
    return None
