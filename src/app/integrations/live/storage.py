"""SeaweedFS S3 compatible object storage adapter."""
from __future__ import annotations

import asyncio
import hashlib
import os
from typing import Any

from app.models.artifact import ArtifactMetadata
from app.storage.base import (ObjectStorageProvider, assert_key_in_account_scope,
    build_account_object_key, build_account_prefix)


class SeaweedFSObjectStorage(ObjectStorageProvider):
    """Async contract over boto3; blocking SDK calls run in worker threads."""
    def __init__(self, client: Any, bucket_name: str, *, timeout: float = 20,
                 owns_client: bool = True) -> None:
        if not bucket_name.strip(): raise ValueError("SeaweedFS bucket name is required")
        self._client, self._bucket, self._timeout = client, bucket_name, timeout
        self._owns_client = owns_client

    @classmethod
    def from_env(cls, *, timeout: float = 20) -> "SeaweedFSObjectStorage":
        import boto3
        endpoint = os.environ.get("SEAWEEDFS_S3_ENDPOINT")
        bucket = os.environ.get("SEAWEEDFS_BUCKET")
        if not endpoint or not bucket: raise RuntimeError("SEAWEEDFS_S3_ENDPOINT and SEAWEEDFS_BUCKET are required")
        client = boto3.client("s3", endpoint_url=endpoint,
            aws_access_key_id=os.getenv("SEAWEEDFS_ACCESS_KEY", "admin"),
            aws_secret_access_key=os.getenv("SEAWEEDFS_SECRET_KEY", "admin"),
            region_name=os.getenv("SEAWEEDFS_REGION", "us-east-1"))
        return cls(client, bucket, timeout=timeout)

    @property
    def provider_name(self) -> str: return "seaweedfs"
    @property
    def bucket(self) -> str: return self._bucket

    async def close(self) -> None:
        """Close the owned boto3 client transport during application shutdown."""
        close = getattr(self._client, "close", None)
        if self._owns_client and close:
            await asyncio.wait_for(asyncio.to_thread(close), self._timeout)

    async def _call(self, method: str, **kwargs: Any) -> Any:
        task = asyncio.create_task(asyncio.to_thread(getattr(self._client, method), **kwargs))
        try: return await asyncio.wait_for(asyncio.shield(task), self._timeout)
        except asyncio.TimeoutError:
            await task
            raise
        except asyncio.CancelledError:
            await task
            raise

    async def put_object(self, *, user_id: str, account_id: str, relative_path: str,
        data: bytes, content_type: str = "application/octet-stream", session_id: str | None = None,
        metadata: dict[str, object] | None = None) -> ArtifactMetadata:
        if not isinstance(data, bytes): raise TypeError("object data must be bytes")
        key = build_account_object_key(user_id, account_id, relative_path)
        digest = hashlib.sha256(data).hexdigest()
        await self._call("put_object", Bucket=self.bucket, Key=key, Body=data,
            ContentType=content_type, Metadata={"user-id": user_id, "account-id": account_id,
                "sha256": digest, **{str(k).replace("_", "-"): str(v) for k,v in (metadata or {}).items()}})
        return ArtifactMetadata(user_id=user_id, account_id=account_id, session_id=session_id,
            storage_provider=self.provider_name, bucket=self.bucket, object_key=key,
            content_type=content_type, size_bytes=len(data), checksum_sha256=digest,
            metadata=dict(metadata or {}))

    async def get_object(self, *, user_id: str, account_id: str, object_key: str) -> bytes:
        assert_key_in_account_scope(user_id, account_id, object_key)
        response = await self._call("get_object", Bucket=self.bucket, Key=object_key)
        try: return await asyncio.wait_for(asyncio.to_thread(response["Body"].read), self._timeout)
        finally: response["Body"].close()

    async def delete_object(self, *, user_id: str, account_id: str, object_key: str) -> bool:
        assert_key_in_account_scope(user_id, account_id, object_key)
        await self._call("delete_object", Bucket=self.bucket, Key=object_key)
        return True

    async def delete_account_prefix(self, *, user_id: str, account_id: str) -> int:
        prefix = build_account_prefix(user_id, account_id); deleted = 0
        paginator = self._client.get_paginator("list_objects_v2")
        pages = await asyncio.wait_for(asyncio.to_thread(lambda: list(paginator.paginate(Bucket=self.bucket, Prefix=prefix))), self._timeout)
        for page in pages:
            keys = []
            for obj in page.get("Contents", []):
                key = obj["Key"]; assert_key_in_account_scope(user_id, account_id, key); keys.append({"Key": key})
            if keys:
                receipt = await self._call("delete_objects", Bucket=self.bucket, Delete={"Objects": keys, "Quiet": True})
                if receipt.get("Errors"): raise RuntimeError("SeaweedFS reported errors during account reset")
                deleted += len(keys)
        # Confirm no objects remain in the precise account prefix.
        check = await asyncio.wait_for(asyncio.to_thread(lambda: list(paginator.paginate(Bucket=self.bucket, Prefix=prefix))), self._timeout)
        if any(page.get("Contents") for page in check): raise RuntimeError("SeaweedFS account reset verification failed")
        return deleted

    async def list_account_objects(self, *, user_id: str, account_id: str) -> list[dict[str, object]]:
        prefix = build_account_prefix(user_id, account_id)
        paginator = self._client.get_paginator("list_objects_v2")
        pages = await asyncio.wait_for(asyncio.to_thread(lambda: list(paginator.paginate(Bucket=self.bucket, Prefix=prefix))), self._timeout)
        items: list[dict[str, object]] = []
        for page in pages:
            for obj in page.get("Contents", []):
                key = str(obj["Key"])
                assert_key_in_account_scope(user_id, account_id, key)
                head = await self._call("head_object", Bucket=self.bucket, Key=key)
                items.append({
                    "object_key": key,
                    "relative_path": key[len(prefix):],
                    "size_bytes": int(obj.get("Size", 0)),
                    "content_type": str(head.get("ContentType", "application/octet-stream")),
                    "metadata": dict(head.get("Metadata", {})),
                })
        return items

    async def put_snapshot_object(
        self,
        *,
        snapshot_key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: dict[str, str] | None = None,
    ) -> None:
        from app.storage.base import assert_snapshot_key
        assert_snapshot_key(snapshot_key)
        await self._call(
            "put_object",
            Bucket=self.bucket,
            Key=snapshot_key,
            Body=data,
            ContentType=content_type,
            Metadata={str(k).replace("_", "-"): str(v) for k, v in (metadata or {}).items()},
        )

    async def get_snapshot_object(self, *, snapshot_key: str) -> bytes:
        from app.storage.base import assert_snapshot_key
        assert_snapshot_key(snapshot_key)
        response = await self._call("get_object", Bucket=self.bucket, Key=snapshot_key)
        try:
            return await asyncio.wait_for(asyncio.to_thread(response["Body"].read), self._timeout)
        finally:
            response["Body"].close()

    async def delete_snapshot_object(self, *, snapshot_key: str) -> bool:
        from app.storage.base import assert_snapshot_key
        assert_snapshot_key(snapshot_key)
        await self._call("delete_object", Bucket=self.bucket, Key=snapshot_key)
        return True

    async def health_check(self) -> dict[str, object]:
        try:
            await self._call("head_bucket", Bucket=self.bucket)
            return {"provider": self.provider_name, "healthy": True, "status": "ready", "bucket": self.bucket}
        except Exception as exc:
            response = getattr(exc, "response", None) or {}
            code = str((response.get("Error") or {}).get("Code") or "")
            status_code = (response.get("ResponseMetadata") or {}).get("HTTPStatusCode")
            if code in {"404", "NoSuchBucket"} or status_code == 404:
                try:
                    await self._call("create_bucket", Bucket=self.bucket)
                    await self._call("head_bucket", Bucket=self.bucket)
                    return {"provider": self.provider_name, "healthy": True, "status": "ready", "bucket": self.bucket}
                except Exception as retry_exc:
                    exc = retry_exc
            return {"provider": self.provider_name, "healthy": False, "status": "unavailable", "error_type": type(exc).__name__}
