# Workspace snapshot hardening

The existing `WorkspaceSnapshotService` remains the only archive/restore implementation. This hardening adds authenticated private archives, compatibility and integrity validation, account ownership checks, bounded extraction, durable deletion markers, restart recovery, and fail-closed provider replacement.

## Service and API operations

- `archive_workspace(user_id, account_id)` commits an encrypted archive to the account's snapshot prefix before clearing active provider and application state.
- `validate_snapshot(user_id, snapshot_id)` authenticates/decrypts the manifest and bundle, checks format/schema/provider/model compatibility, inventory hashes, and account-scoped SeaweedFS references.
- `list_account_snapshots(user_id, account_id)` returns only snapshots owned by that user and account.
- `restore_workspace(user_id, snapshot_id)` validates first, stages on disk, verifies references, closes providers, replaces provider roots with rollback copies, restores scoped application rows/ingestion state, reconciles durable tombstones, then activates a new generation.
- `inspect_snapshot_metadata` is the ownership-checked, fully verified manifest view.
- `delete_snapshot(..., confirm_delete=True)` marks a snapshot non-restorable before deleting objects; startup recovery completes interrupted deletion.
- `recover_interrupted_operations()` reconciles incomplete archive, restore, and delete state during startup.

Corresponding routes are under `/api/v1/accounts` (`/{account_id}/archive`, `/snapshots`, `/snapshots/{snapshot_id}`, `/snapshots/{snapshot_id}/validate`, `/snapshots/{snapshot_id}/restore`, and `/snapshots/{snapshot_id}` DELETE).

## Safety properties

Archive/restore run while holding the task-owned `WorkspaceCoordinator` gate. A generation is invalidated at archive start; new fenced writes fail. A write already holding the gate finishes before archive obtains it. Session creation, message writes, assistant turns, and stream lifetime are fenced. Email batch persistence and memory ingestion also use the generation fence; retrieval that started before archive cannot commit after the generation changes.

Provider operation journals are checked before archive. Pending or uncertain operations block capture. Live provider listing failures block capture when the corresponding configured provider root contains persisted files; empty/unavailable providers and mock adapters without durable listing do not invent an export.

The archive and manifest are encrypted with the same authenticated application key mechanism used by OAuth tokens. Snapshot operations require a configured stable `APP_SECRET_KEY`; archives do not fall back to plaintext. OAuth token/state tables, environment files, credential-like files, logs, and account-external rows are excluded. Consent is deliberately not restored.

Restore rejects wrong-owner IDs, incomplete manifests, mismatched schema/provider/model versions, checksum failures, unsafe paths, links, duplicate members, and oversized archives. Provider roots are staged and individually atomically replaced, with rollback trees retained until application restore commits. The workspace stays unavailable if provider reopen, rollback, or account restore fails.

Archived attachment and message objects remain in the account's existing SeaweedFS prefix. Manifests carry ownership-checked object keys and checksums; active account cleanup uses `users/{user_id}/accounts/{account_id}/` and cannot delete `snapshots/{user_id}/{account_id}/{snapshot_id}/...` objects.

Authoritative deletion markers are persisted in application SQLite independently from snapshots. Restore merges all current markers with archived markers and removes matching live records before activation. Account permanent deletion first invalidates and deletes that account's snapshots; unrelated account archives are retained.

## Limits and compatibility notes

- The coordinator and provider files assume the documented one-process/one-worker local POC. It does not provide cross-process distributed fencing.
- Provider roots are filesystem snapshots only after the provider's supported shutdown/checkpoint hooks return. A provider that cannot release its handles causes archive/restore to fail closed.
- Provider roots are copied as configured local roots. Deployments that place unrelated users in one shared provider root need an account-scoped provider export before using this service; the current local design relies on single-active-account cleanup and verified account namespaces.
- Restore rollback is not a single transaction across filesystems, object storage, and SQLite. It is a staged saga: the workspace remains unavailable while recovery/rollback is pending.
- Referenced SeaweedFS artifacts are validated but not duplicated into the snapshot. Permanent account deletion removes the account artifact prefix in addition to invalidating snapshots according to the existing account retention route.

## Verification

Focused tests cover encrypted archive contents, no OAuth/consent export, account-scoped permanent deletion, unrelated snapshot preservation, durable tombstones, traversal/incompatible schema rejection, failed snapshot object deletion recovery, and stream fence lifetime. The full regression command is:

```powershell
$env:PYTHONPATH = 'src'
.\.venv\Scripts\python.exe -m pytest -q -p no:cacheprovider
```

Native live provider exercises continue to use the documented synthetic scripts in `experiments/native_infrastructure`. Live tests require outbound Bedrock access to the configured model regions and a loopback native SeaweedFS instance. Never authorize `gmail` provider data for this verification.

## Candidate verification record

For the hardening branch based on `d1ae766216ea665b0e08ba06cf6eece2fc8a5e0e`:

- Python 3.11.9; Cognee 1.6.14, Mem0 2.2.1, LanceDB 0.39.0, Qdrant client 1.21.0.
- Full Python regression suite: **80 passed**, 14 dependency deprecation warnings, 206.72 seconds.
- Native SeaweedFS: synthetic S3 put/get/scoped-delete passed on isolated loopback port 18343.
- Live `run_live_e2e.py exercise --run-id SnapHard1` reached the real Cognee 1.6.14 path and stored the synthetic source document in the dedicated Cognee data root. Titan embedding failed repeatedly because the runtime could not open outbound TLS to `bedrock-runtime.ap-south-1.amazonaws.com:443` (`Access is denied`). The operation did not complete, so no live archive/restore, Mem0, or Strands result is claimed.
- Frontend build was attempted using the available Node 24.19.0 toolchain. It failed because `react` and React type declarations are absent from installed dependencies in this worktree; no dependency install was attempted.

These results establish unit-level hardening and native object storage only. They do not establish live snapshot round-trip acceptance. Re-run the synthetic live workflows in an environment with Bedrock network access and the frontend dependencies installed before approving a real Gmail demonstration.
