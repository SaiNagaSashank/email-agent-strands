# Memory Service Contract

**Owner modules:** `src/app/memory/base.py` (`MemoryProvider`), `src/app/memory/registry.py`, `src/app/memory/lifecycle.py`, `src/app/memory/sync.py`
**Live integrations:** Cognee 1.6.14 (LanceDB + Ladybug) and Mem0 2.2.1 (embedded Qdrant)

## Scope Boundary

Every provider method receives an immutable `MemoryScope`:

- `user_id`: stable internal user ID
- `account_id`: stable internal connected account ID
- `provider_name`: registered provider key (`cognee`, `mem0`, `mock_cognee`, `mock_mem0`)
- `namespace_key`: deterministic key `u_{user_id}__a_{account_id}__p_{provider_name}`
- `session_id`: optional conversation ID

## Required Operations

- `add_memory(scope, request: MemoryCreateRequest) -> MemoryRecord`
- `search_memories(scope, query: str, *, top_k: int = 5) -> list[MemorySearchResult]`
- `update_memory(scope, memory_id: str, request: MemoryUpdateRequest) -> MemoryRecord`
- `delete_memory(scope, memory_id: str) -> bool`
- `list_memories(scope, *, limit: int = 100) -> list[MemoryRecord]`
- `clear_namespace(scope) -> int`
- `health_check() -> MemoryHealthStatus`

## Memory Lifecycle API (Phase 4A)

All item routes require the same authenticated account scope as the email API.
The provider is selected with the optional `provider_name` query parameter; if
omitted, the active account provider is used.

- `POST /api/v1/memory/items` creates one item and returns its stable `memory_id`.
- `PUT /api/v1/memory/items/{memory_id}` replaces its content and returns the
  updated record. `content` is required for live Cognee updates. Tags and
  metadata are optional and omitted values are preserved.
- `DELETE /api/v1/memory/items/{memory_id}` returns `{"deleted": true}` only
  after the provider confirms that the item is no longer stored/retrievable;
  unknown or already absent items return `{"deleted": false}`.
- `GET /api/v1/memory/providers` publishes `supports_update` / `supports_delete`
  and `update_mode` / `delete_mode`. Modes are `native`, `application_emulated`,
  or `unsupported`.

Cognee uses native `cognee.update(data_id, data, dataset_id)` and
`cognee.datasets.delete_data(dataset_id, data_id)`. Update preserves Cognee's
data ID and increments `metadata.memory_version`; item deletion verifies the
native deletion receipt and record absence. Mem0 uses native `update` and
`delete`. Both live providers persist source tombstones outside provider memory
so sync replay cannot restore an intentionally deleted source. Tombstones are
scoped by the application namespace and source ID and contain no email text.
An add of a tombstoned source fails permanently. Workspace/provider reset removes
the account's derived memory but retains these deletion markers, so a later sync
cannot restore an item the user intentionally deleted. Marker cleanup requires
explicit maintenance of the tombstone store.

Each live provider also persists a SQLite operation journal for create, update,
and delete. Operation IDs are deterministic over the provider namespace, source
ID, operation kind, and requested content digest. Journal states are `pending`,
`succeeded`, `failed`, and `uncertain`; records contain only IDs, versions,
digests, state, and error type. When an SDK call times out or raises after a
possible write, the adapter checks the stored source/version and retrieval state
before returning success or allowing another write. An unresolved operation
raises `UncertainMemoryOperationError` with its operation ID; callers must not
blindly repeat it. A confirmed unchanged prior version is eligible for retry.
The provider call remains inside the workspace write fence until the blocking
SDK work has completed, even after the caller deadline expires.

Update and delete remain behind the workspace generation fence and existing
external-AI privacy authorization. Cognee update performs extraction and
embeddings, so it requires AI processing consent. Cognee delete is native storage
cleanup; the existing lifecycle service currently applies its live-provider
privacy gate to all lifecycle operations.

## Provider Modes & Readiness

Every provider reports an independent mode (`mock`, `live`, `unavailable`) and readiness status via `GET /api/v1/providers/status`:

- `mock_cognee` / `mock_mem0`: `mode="mock"`, `ready=True` for local/synthetic validation.
- `cognee` / `mem0`: mode and readiness reflect initialization and storage checks. The live implementations require explicit synthetic-data verification before use with Gmail.

## Provider Switching & Deletion Rules

- Switching active providers updates only the account/session pointer and marks `ProviderSyncStatus` as `out_of_sync`. It **never** deletes, merges, or transfers memories automatically.
- `clear_namespace(scope)` must delete only records matching `scope` and never perform a global reset.
- Embeddings use `BEDROCK_EMBEDDING_API_KEY` + `BEDROCK_EMBEDDING_REGION` (`ap-south-1`, `amazon.titan-embed-text-v2:0`, `1024` dimensions).
