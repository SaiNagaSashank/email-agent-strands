"""Object storage abstraction for SeaweedFS (S3-compatible) and mock storage."""

from app.storage.base import ObjectStorageProvider, build_account_object_key
from app.storage.mock import InMemoryObjectStorage
from app.storage.seaweedfs import SeaweedFSStorageStub

__all__ = [
    "InMemoryObjectStorage",
    "ObjectStorageProvider",
    "SeaweedFSStorageStub",
    "build_account_object_key",
]
