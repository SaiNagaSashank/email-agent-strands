# Strands Enterprise AI Agent — Foundation (Step 1)

Modular FastAPI foundation for an enterprise-oriented AI agent built around **Strands Agents**, independent switchable **Cognee** and **Mem0** memory providers, **SeaweedFS** (S3-compatible) object storage, and **SQLite → PostgreSQL** relational metadata storage.

> **Scope notice (Step 1 only):** This repository establishes the modular architecture, data models, strict account/session/provider isolation, configuration validation, redacted structured logging, mock memory/storage providers, live adapter stubs, health endpoints, and automated tests. Live integrations with Strands Agents, Cognee, Mem0, Bedrock, Qdrant, Neo4j, SeaweedFS, and external email authentication are intentionally deferred to later steps.

## Architecture

```mermaid
flowchart TD
    Client["API Client / Test Harness<br/>(X-User-Id, X-Account-Id)"] --> API["FastAPI Layer<br/>src/app/api/"]
    API --> Health["/health & /health/ready"]
    API --> Accounts["AccountService<br/>src/app/auth/"]
    API --> Sessions["SessionService<br/>src/app/sessions/"]
    API --> Memory["MemoryLifecycleService<br/>src/app/memory/lifecycle.py"]
    API --> Sync["ProviderSyncService<br/>src/app/memory/sync.py"]

    Orchestrator["AgentOrchestrator<br/>src/app/agents/ (provider-neutral)"] --> Sessions
    Orchestrator --> Memory

    Accounts --> DB["SQLAlchemy 2.0 + Alembic<br/>SQLite local / PostgreSQL target"]
    Sessions --> DB
    Memory --> DB
    Sync --> DB

    Accounts --> Storage["ObjectStorageProvider<br/>src/app/storage/"]
    Storage --> MockS3["InMemoryObjectStorage (Step 1)"]
    Storage --> SeaweedStub["SeaweedFSStorageStub (deferred)"]

    Memory --> Registry["MemoryProviderRegistry"]
    Registry --> MockCognee["MockMemoryProvider: mock_cognee"]
    Registry --> MockMem0["MockMemoryProvider: mock_mem0"]
    Registry --> CogneeStub["CogneeMemoryAdapter (stub)"]
    Registry --> Mem0Stub["Mem0MemoryAdapter (stub)"]
```

## Key Design Guarantees

- **Stable identity keys:** Every entity and data-access call is scoped by internal UUIDs (`user_id`, `account_id`) — never `email` as the sole key.
- **Account isolation:** Connecting Account A, switching to Account B, and switching back restores Account A's retained data without exposing Account B's data. Disconnected accounts reject mutations; reconnecting supports explicit `retain` vs `clear` actions. Clearing one account removes only that account's sessions, messages, memory namespaces, artifact metadata/objects, provider configs, and sync statuses.
- **Memory provider isolation:** Every provider receives an immutable `MemoryScope(user_id, account_id, provider_name, namespace_key)`. Switching active providers updates only the active pointer and records an `out_of_sync` entry in `provider_sync_status` — it never deletes, transfers, or merges memories automatically.
- **Backend capability realism:** `CogneeMemoryAdapter` and `Mem0MemoryAdapter` declare separate capability flags (Cognee: vector + graph / Qdrant + Neo4j; Mem0: vector / Qdrant, graph not assumed identical).
- **Security & observability:** Centralized `pydantic-settings` config wraps all secrets in `SecretStr`, rejects missing mandatory credentials in strict/production modes, validates `EMBEDDING_DIMENSIONS` for Titan V2, and configures `structlog` to automatically redact tokens, AWS keys, authorization headers, and sensitive conversation content.

## Environment & Compatibility Notes

- **Workspace:** `f:\mark\strands` (existing `.env` and `prompt.txt` preserved unmodified).
- **Host Python:** `3.14.7` (global environment) — contains `strands-agents 1.70.0`, `cognee 1.1.2`, `cognee-integration-strands 0.2.0`, `fastapi 0.143.1`, `SQLAlchemy 2.0.59`, `pydantic 2.14.1`, `pydantic-settings 2.16.4`, `structlog 25.5.0`, `pytest 9.1.1`. Does **not** contain `mem0ai`, `qdrant-client`, or `neo4j`.
- **Sibling POC venv (`f:\mark\cognee\.venv`):** Python `3.11.9` — contains `cognee 1.6.14`, `mem0ai 2.2.1`, `qdrant-client 1.20.1`, `neo4j 5.28.8`, `strands-agents 1.70.0`, `fastapi 0.168.1`.
- **Recommendation:** Standardize the application runtime on a dedicated **Python 3.11** virtual environment before Step 2 live integrations to avoid version drift (`cognee 1.1.2` vs `1.6.14`, missing `mem0ai`/`qdrant-client`/`neo4j` on Py3.14).
- **Bedrock split configuration:** Keep `AWS_BEARER_TOKEN_BEDROCK` + `AWS_DEFAULT_REGION` (`us-east-1`, `nvidia.nemotron-super-3-120b`) separate from `BEDROCK_EMBEDDING_API_KEY` + `BEDROCK_EMBEDDING_REGION` (`ap-south-1`, `amazon.titan-embed-text-v2:0`, `1024` dims).
- **Docker:** Docker Desktop daemon was not running during assessment. When starting services in future steps, note that sibling POC Compose files use ports `16333/16334` (Qdrant), `7474/7687` (Neo4j), and `18333` (SeaweedFS S3) to avoid conflicts with `6333/6334/8333`.

## Setup (Python 3.11 Dedicated Environment)

Create and install into the dedicated Python 3.11 virtual environment:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
```

Configure environment variables by copying `.env.example` to `.env` (do not overwrite an existing `.env` containing real tokens). Note that `APP_DEBUG` is used instead of `DEBUG` to avoid colliding with OS/tooling environment variables (e.g., `DEBUG=release`).

### Manual Gmail OAuth Setup (Optional — Read-Only)

If Google OAuth credentials are not configured, the app runs in **Mock / Simulated** mode (`mock_gmail`). To enable live read-only Gmail connectivity:

1. In Google Cloud Console, enable the **Gmail API**.
2. Configure an OAuth Consent Screen with the minimum read-only scope: `https://www.googleapis.com/auth/gmail.readonly`.
3. Create an **OAuth 2.0 Client ID** (Web application) with Authorized Redirect URI `http://127.0.0.1:5173/oauth/gmail/callback`.
4. Set `GMAIL_CLIENT_ID`, `GMAIL_CLIENT_SECRET`, `GMAIL_REDIRECT_URI`, and a 32+ character `APP_SECRET_KEY` in `.env`.

## Running the API

```powershell
$env:PYTHONPATH = "src"
python -m uvicorn app.api.main:create_app --factory --host 127.0.0.1 --port 8000 --reload
```

Endpoints:

- `GET /health` — Liveness probe (sanitized metadata).
- `GET /health/ready` — Readiness probe (DB connectivity, object storage, memory providers, safe config summary).
- `POST /api/v1/users`, `POST /api/v1/accounts`, `GET /api/v1/accounts`, `POST /api/v1/accounts/{account_id}/switch`, `POST /api/v1/accounts/{account_id}/disconnect`, `POST /api/v1/accounts/{account_id}/reconnect`, `DELETE /api/v1/accounts/{account_id}/data`
- `POST /api/v1/sessions`, `GET /api/v1/sessions`, `GET /api/v1/sessions/{session_id}`, `POST /api/v1/sessions/{session_id}/messages`, `GET /api/v1/sessions/{session_id}/messages`
- `GET /api/v1/memory/providers`, `GET /api/v1/memory/providers/health`, `POST /api/v1/memory/switch`, `GET /api/v1/memory/namespaces`, `GET /api/v1/memory/sync-status`, `POST /api/v1/memory/items`, `GET /api/v1/memory/items`, `POST /api/v1/memory/search`

Protected endpoints require explicit `X-User-Id` (and `X-Account-Id` for session/memory routes) headers in Step 1 local dev mode.

## Running the Frontend UI (React + Vite)

```powershell
Set-Location frontend
npm.cmd install
npm.cmd run dev
```

Open http://127.0.0.1:5173 (proxies `/api` and `/health` to FastAPI on `127.0.0.1:8000`). All simulated/mock integrations are clearly badged in the UI.

## Integration Contracts

Published under `docs/contracts/`:

- [docs/contracts/README.md](docs/contracts/README.md)
- [docs/contracts/agent-service.md](docs/contracts/agent-service.md)
- [docs/contracts/memory-service.md](docs/contracts/memory-service.md)
- [docs/contracts/object-storage-service.md](docs/contracts/object-storage-service.md)
- [docs/contracts/email-connector-service.md](docs/contracts/email-connector-service.md)

## Running Tests

```powershell
python -m pytest -v
```

## Database Migrations (SQLite → PostgreSQL)

Alembic is scaffolded via `alembic.ini` and `migrations/env.py`, reading `DATABASE_URL` directly from `app.config.get_settings()`. When moving to PostgreSQL:

1. Install the optional extra: `pip install -e ".[postgres]"`.
2. Set `DATABASE_URL=postgresql+psycopg://USER:PASS@HOST:5432/DBNAME`.
3. Generate and apply migrations with `alembic revision --autogenerate -m "initial"` and `alembic upgrade head`.

## Reusable Components Identified in Sibling POCs

No files were modified or deleted in sibling directories. The following patterns can be adapted in Step 2+:

- `f:\mark\cognee\src\providers\bedrock_routing.py` — Per-request Bedrock regional routing and bounded retry/pacing for Titan embeddings in `ap-south-1`.
- `f:\mark\cognee\src\providers\cognee_config.py`, `cognee_provider.py`, `mem0_config.py`, `mem0_provider.py` — Provider-specific configuration and adapter wiring.
- `f:\mark\cognee\src\storage\seaweedfs_client.py` and `artifact_manager.py` — SeaweedFS S3 client and artifact persistence logic.
- `f:\mark\cognee\src\harness\strands_client.py` and `memory_tool.py` — Strands Agents integration harness patterns.
- `f:\mark\agent_memory\src\agent_memory\auth.py` and `storage.py` — API key scoping and SeaweedFS snapshot/audit ideas.
