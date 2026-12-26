# Provider Lifecycle Barrier Contract

**Owner:** Antigravity provider lifecycle implementation (`AppContainer.initialize_live_providers` and each live provider's shutdown hook)
**Coordinator:** `WorkspaceSnapshotService` and `WorkspaceCoordinator`

This contract is required for snapshot restore and account replacement. It does
not prescribe a worker, process, or adapter architecture. Cognee lifecycle and
subprocess isolation remain owned by Antigravity.

## Shutdown

- The workspace coordinator blocks new fenced writes and waits for current
  writes, ingestion batches, and assistant streams to finish before provider
  shutdown begins.
- A live provider shutdown hook is required whenever a configured provider
  tree will be replaced. It must stop accepting work, drain or safely cancel
  provider work, close every database/vector/graph handle, stop owned child
  processes, and wait for those processes to exit.
- The hook returns successfully only after handle release and worker exit are
  confirmed. It raises on timeout, incomplete shutdown, or an unknown process
  state. Snapshot code must not mutate provider files after a failed shutdown.
- Shutdown is idempotent. A repeated shutdown after a partial shutdown must be
  safe.

## Restore and restart

- Provider installation begins only after all required shutdown hooks return
  successfully and staging plus the original backup have been verified.
- Provider initialization/reopen begins only after every installed provider
  tree passes its inventory and checksum verification.
- Initialization returns only after providers can serve requests. Snapshot
  restore runs a readiness check before account activation; a failed check
  causes rollback and keeps the workspace unavailable.
- A provider health check must not reopen a database, create storage, or start
  a worker while a workspace transition is active or recovery is pending. API
  health routes must use `AppContainer.memory_health_checks`, which serializes
  probes behind the workspace barrier and returns unavailable without probing
  unresolved provider trees.
- A recovery journal or `rollback_pending` workspace state blocks provider
  initialization on application startup. Recovery must run before Cognee or
  Mem0 opens its files.
- After durable file recovery, health probes remain blocked until the
  application lifecycle has reopened the provider roots. Startup calls
  `mark_provider_recovery_ready` only after its provider initialization hook
  returns; this leaves the account inactive while allowing read-only readiness
  checks against the reopened old workspace.

## Status contract

`GET /api/v1/accounts/workspace-status` reports `recovery_status` and a
sanitized `recovery_cause` in addition to the existing operation fields.

| Status | Meaning |
| --- | --- |
| `provider_shutdown_failed` | Shutdown could not be confirmed; no provider tree was mutated. |
| `file_lock_detected` | A Windows sharing/lock error prevented install or rollback. |
| `installation_failed` | Installation failed, but verified original files were restored. |
| `rollback_pending` | Restore is fenced; journal and verified backups remain for retry. |
| `recovery_completed` | Durable rollback completed; workspace remains inactive pending an explicit restore. |
| `provider_readiness_failed` | Provider startup/readiness failed; account activation was withheld. |

Diagnostics may include provider name, phase, exception class, and status. They
must not include email content, tokens, credentials, or raw database paths.
