# Object Storage Service Contract

**Owner modules:** `src/app/storage/base.py` (`ObjectStorageProvider`), `src/app/models/artifact.py` (`ArtifactMetadata`)
**Future integration:** SeaweedFS S3-compatible endpoint (`SEAWEEDFS_S3_ENDPOINT`)

## Key Isolation Contract

All objects must live under the account-scoped prefix:

```text
users/{user_id}/accounts/{account_id}/{relative_path}
```

Path traversal (`..`) or cross-account key access must raise `ScopeIsolationError`.

## Required Operations

- `put_object(*, user_id, account_id, relative_path, data, content_type, session_id, metadata) -> ArtifactMetadata`
- `get_object(*, user_id, account_id, object_key) -> bytes`
- `delete_object(*, user_id, account_id, object_key) -> bool`
- `delete_account_prefix(*, user_id, account_id) -> int`
- `health_check() -> dict[str, object]`

## Reconnection & Deletion Rules

- `delete_account_prefix` is invoked only during explicit, confirmed account clearing (`confirm_clear=True`).
- Metadata rows in `artifact_metadata` must be reconciled alongside object deletion.
- Supports independent `mock`, `live`, and `unavailable` modes reported via `GET /api/v1/providers/status`.
