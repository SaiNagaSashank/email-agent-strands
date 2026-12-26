# Cognee 1.6.14 Parallel Processing & Independent Retrieval Architecture

## 1. Cognee 1.6.14 Internal Investigation Findings

Inspection of the installed `cognee==1.6.14` package (`cognee/api/v1/cognify/cognify.py`, `cognee/infrastructure/databases/graph/ladybug/adapter.py`):

- **Pipeline stage separation:** `get_default_tasks()` splits `cognify` into:
  1. **Extract / Chunk** (`classify_documents`, `extract_chunks_from_documents`)
  2. **Transform / Bedrock LLM** (`extract_graph_and_summarize`) — async LLM calls producing in-memory `DataPoint` objects
  3. **Load / Embeddings & DB writes** (`add_data_points`) — Titan V2 embeddings + Ladybug graph upserts + LanceDB vector writes
- **Storage locking constraints:**
  - Embedded **Ladybug** (`ladybug.database.Database(db_path)`) acquires an exclusive process-level lock on `db_path`. Two independent OS processes cannot safely mutate the same Ladybug directory concurrently.
  - Embedded **LanceDB** and Cognee's SQLite metadata DB do not support concurrent multi-process writes without lock contention or partial visibility.

## 2. Implemented Architecture (`src/app/integrations/live/cognee_parallel.py`)

Guarded by feature flag `COGNEE_PARALLEL_PROCESSING_ENABLED` (default `false`):

1. **Shared Persistent Queue (`PersistentCogneeQueue`):** SQLite WAL queue (`cognee_parallel_queue`) with atomic `BEGIN IMMEDIATE` batch claiming and `UNIQUE(namespace_key, batch_digest)` deduplication.
2. **Parallel Extraction Workers + Host Resource Guard (`HostResourceGuard`):** Up to 2 workers claim disjoint batches; automatically falls back to `1` worker if Windows available RAM drops below `COGNEE_MIN_AVAILABLE_RAM_MB` (`768 MB`).
3. **Single Coordinated DB Writer (`CogneeSubprocessProvider`):** Serializes all Ladybug/LanceDB/SQLite mutations into one unified logical knowledge base.
4. **Dedicated Retrieval Worker + Atomic Published Read-Store (`PublishedReadStore`):** Atomically stages and swaps committed DB snapshots (`published/v{N}`) for a dedicated reader subprocess so assistant queries, Memory Explorer, and Memory Visualizer never block behind indexing. Shared `MemoryTombstones` and generation fencing prevent deleted-memory resurrection and enforce immediate account/access revocation.
5. **Bedrock Controller Seam (`BedrockControllerHook`):** Plugs directly into Codex's adaptive Bedrock load balancer without competing rate limiters or extra credentials.
