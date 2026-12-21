# Memory Service Contract

**Owner modules:** `src/app/memory/base.py` (`MemoryProvider`), `src/app/memory/registry.py`, `src/app/memory/lifecycle.py`, `src/app/memory/sync.py`
**Future integrations:** Cognee (`cognee[neo4j]` + Qdrant/Neo4j) and Mem0 (`mem0ai` + Qdrant)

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

## Provider Modes & Readiness

Every provider reports an independent mode (`mock`, `live`, `unavailable`) and readiness status via `GET /api/v1/providers/status`:

- `mock_cognee` / `mock_mem0`: `mode="mock"`, `ready=True` for local/synthetic validation.
- `cognee` / `mem0`: `mode="unavailable"`, `ready=False` while Cognee/Mem0 deployment & persistence issues remain unresolved. Unverified memory providers must not be enabled for real Gmail data.

## Provider Switching & Deletion Rules

- Switching active providers updates only the account/session pointer and marks `ProviderSyncStatus` as `out_of_sync`. It **never** deletes, merges, or transfers memories automatically.
- `clear_namespace(scope)` must delete only records matching `scope` and never perform a global reset.
- Embeddings use `BEDROCK_EMBEDDING_API_KEY` + `BEDROCK_EMBEDDING_REGION` (`ap-south-1`, `amazon.titan-embed-text-v2:0`, `1024` dimensions).
