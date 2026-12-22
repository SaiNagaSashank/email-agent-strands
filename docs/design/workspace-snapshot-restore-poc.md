# Workspace snapshot and restore POC

## Recommended archive model

Keep the running local workspace as the sole writable copy. A snapshot is a
versioned, checksummed archive in a dedicated SeaweedFS S3 prefix. The archive
contains Cognee's complete private data root (Ladybug graph, LanceDB tables,
Cognee relational metadata and raw source files), Mem0's complete embedded
Qdrant path plus Mem0 metadata, and a SQLite backup of application metadata and
ingestion ledgers. SeaweedFS email artifacts are enumerated by bucket/key and
copied into the archive with content hashes and object metadata.

Snapshot creation is a coordinator operation: close admission to writes, wait
for active jobs and provider SDK calls to drain, close Cognee and Mem0 handles,
checkpoint/close embedded databases where supported, and stop all app SQLite
writers. While quiesced, copy immutable database trees and use SQLite's online
backup API for each SQLite database. Record package and storage format versions
in a manifest, hash every file and artifact, write the archive to a temporary
SeaweedFS key, verify the uploaded bytes, then publish the final manifest/key.
Never copy a live Ladybug, LanceDB, or embedded Qdrant directory.

Restore into a new staging directory. Verify archive hashes and format/runtime
compatibility before opening databases. Reopen Cognee and Mem0 using the
application's current secure configuration, validate namespace/source and
graph/vector reads, verify the app checkpoint and tombstone/operation journals,
and restore SeaweedFS objects under their original scoped keys. Make the
staged workspace active only after all checks pass. A failed restore leaves the
current workspace untouched and the staged workspace unavailable.

## Compatibility findings

- Ladybug persists an on-disk database together with temporary/WAL files while
  open. Its `CHECKPOINT` operation requires no active transaction. The safe
  POC boundary is provider close and quiescence before copying. Keep the exact
  compatible Ladybug runtime in the manifest; the prototype's current
  `real-ladybug==0.15.3` opens the restored graph through Cognee, while direct
  library version compatibility is a separate preflight concern.
- LanceDB is a directory-based embedded store. The POC verifies its tables and
  chunk rows after close/copy/reopen. No cross-store atomic snapshot API is
  available to make a concurrent Ladybug/LanceDB capture consistent, so the
  workspace coordinator must quiesce both providers as one boundary.
- Cognee's configured relational metadata lives inside the Cognee data root in
  this baseline. The app database and ingestion ledger are SQLite and should
  use SQLite's backup API rather than a raw file copy.
- Mem0's embedded Qdrant is persisted with `QdrantClient(path=...)`. The Python
  embedded client does not provide the server snapshot endpoints; use its
  supported persistence directory only after all clients close. Reopen and
  verify collections and filtered application memories before activation.
- SeaweedFS S3 is suitable for immutable archive objects and scoped email
  artifact restoration. Store each snapshot under a unique account/workspace
  and generation prefix. Restore uses explicit object keys and must preserve
  unrelated objects.

## Isolated prototype result

`experiments/workspace_snapshot_poc/snapshot_roundtrip.py` requires an explicit
`--source-quiesced` assertion and uses only a synthetic workspace. It excludes
environment files and logs, creates a SQLite application checkpoint, adds
synthetic operation-journal and deletion-marker rows, bundles the closed
provider files with SHA-256 checksums, uploads/downloads the archive through
native SeaweedFS S3, and restores a synthetic attachment under its scoped key.

Verified on 2026-12-22 with Cognee 1.6.14, Mem0 2.2.1, Qdrant client 1.21.0,
LanceDB 0.39.0 and Ladybug 0.15.3. The real restored providers retained
Cognee sources `phase4a-alpha-source` and `phase4a-bravo-source`, Mem0 source
`phase4a-mem0-source`, Cognee graph-search results, LanceDB chunk vectors,
Qdrant collection data, the synthetic batch cursor, operation journals,
tombstones, and the SeaweedFS artifact. An unrelated synthetic SeaweedFS key
remained intact. The archive was 259,742 bytes and tracked 138 files in that
run. The experiment did not copy any open provider files.

The POC currently depends on the caller's quiescence assertion; it is not a
production snapshot coordinator and does not itself acquire the application's
workspace write fence or stop provider owners. Integration must replace that
assertion with the task-owned coordinator and provider lifecycle hooks.

## Integration sequence

1. Add coordinator-level `snapshot()` and `restore()` lifecycle operations;
   hold the workspace unavailable while draining, closing, validating, and
   reopening providers.
2. Add provider close/checkpoint/read-only validation hooks and expose storage
   version metadata. Reject unsupported version combinations before restore.
3. Store immutable encrypted archives and manifests in a restricted SeaweedFS
   bucket/prefix, with retention and integrity checks.
4. Restore to a generation-specific staging root, validate all five storage
   components and source/deletion indexes, then atomically switch the local
   workspace pointer under the existing generation fence.
5. Add restart, interrupted-snapshot and interrupted-restore tests using
   synthetic workspaces before account archive UI or account-management work.

## References

- [Ladybug on-disk files and WAL](https://docs.ladybugdb.com/developer-guide/files/)
- [Ladybug checkpoint transaction requirements](https://docs.ladybugdb.com/cypher/transaction/)
- [Cognee dataset item deletion](https://docs.cognee.ai/api-reference/introduction)
- [Qdrant Python client persistent local mode](https://qdrant.tech/documentation/integrations/langchain/)
- [Qdrant server snapshot operations](https://qdrant.tech/documentation/snapshots/)
- [LanceDB storage guarantees](https://docs.lancedb.com/enterprise/v1-16-0/basics/guarantees)
