# Native live integration package

The reusable adapters are in `src/app/integrations/live`. They implement the async memory and S3 object storage contracts and provide a Strands Bedrock service shape. Provider SDK imports are lazy; the base app still defaults to mock providers.

## Install and configure

From the feature worktree's PowerShell prompt:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev,native-live]"
.\.venv\Scripts\python.exe -m pip check
```

Set Bedrock credentials in the process environment. The integration expects Titan V2 at 1024 dimensions in `TITAN_REGION` (default `ap-south-1`) and Nemotron in `BEDROCK_REGION` (default `us-east-1`). Cognee uses LanceDB + Ladybug by default. Use a new, dedicated `data_root` for each POC installation. Mem0 requires `MEM0_QDRANT_PATH` and always uses embedded Qdrant; this avoids the observed Windows NTFS failure of its remote Qdrant mode. SeaweedFS requires `SEAWEEDFS_S3_ENDPOINT` and `SEAWEEDFS_BUCKET`, plus optional access and secret keys.

```python
from app.integrations.live import (
    CogneeMemoryProvider, Mem0MemoryProvider,
    SeaweedFSObjectStorage, EmailMemoryIngestor, WorkspaceCoordinator,
)

cognee = await CogneeMemoryProvider.initialize(data_root="data/native/cognee-live")
mem0 = Mem0MemoryProvider.from_env()
storage = SeaweedFSObjectStorage.from_env()
```

Use `MemoryScope.create(user_id=..., account_id=..., provider_name="cognee"|"mem0")` on every memory operation. The provider namespaces are independent. Switching providers changes the selected adapter and ingestion checkpoint only; it never merges or clears memory. The ingestor takes progressive `EmailBatch` values and writes email and attachment bytes under the app account key prefix before storing the extracted memory with stable Gmail message ID provenance. Replaying a batch for a provider skips already committed message IDs. A provider's `coverage(...)` reports its own processed count, completion flag, and cursor.

Cognee's SDK ACL is disabled in this POC because the app contract does not pass Cognee principal credentials. Access must stay behind the application service and its checked `MemoryScope`, opaque dataset IDs, and single-process workspace fence. Do not expose the Cognee SDK or its internal API directly. This setting must be revisited before multi-user or multi-worker production deployment.

`WorkspaceCoordinator.activate(account_id)` resets both memory namespaces, the exact account's SeaweedFS prefix, and the per-provider ingestion ledger before it activates a different account. `run_write(account_id, generation, operation)` fences stale jobs. Reset exceptions leave a durable pending-reset marker and block activation. The gate waits for a started integration write to finish, including caller cancellation, before reset proceeds.

## Operational limits

The coordinator is intentionally single-process. Its JSON state marker survives restart, but its lock is not a cross-process lease. Do not run multiple API workers or independently launched ingestion processes against the same workspace. A multi-process deployment needs a database-backed fencing lease and provider-side write transaction coordination.

Cognee's dataset reset is supported through `forget(dataset=..., clean_history=True)`. Cognee item update/delete are explicitly unsupported in this adapter because a per-item destructive API was not verified; reset is dataset scoped. Mem0 clear enumerates only the exact account namespace and refuses a capped enumeration. SeaweedFS clear lists/deletes only the target account prefix and confirms it is empty.

The Strands adapter creates a fresh agent with account-bound search tool closures per request. Its async `stream_turn` currently emits response chunks after the Strands invocation completes; it does not expose Bedrock token events yet. Live Gmail use remains subject to the app's consent gate. Only synthetic POC messages should be sent during integration verification.

## Contract review notes

The app's latest docs define async provider contracts and progressive email sync, but do not define provider-specific ingestion checkpoints. This package supplies `EmailMemoryIngestor` without changing those APIs. The application reset service currently skips providers that are unregistered or lack scoped clear, so strict reset must be orchestrated through `WorkspaceCoordinator` and must stop account activation on any failure. The existing app account replacement path does not hold a shared fence across external provider writes; use the coordinator for this POC. Do not enable the package as a production live provider until those coordinator guarantees are integrated at the app lifecycle boundary.

For a reproducible run of the live package workflow, first configure Bedrock and SeaweedFS environment variables as described in `LIVE_INTEGRATIONS.md` and start a dedicated native SeaweedFS test instance with a test bucket. Then run:

```powershell
.\.venv\Scripts\python.exe experiments\native_infrastructure\verify_live_package.py exercise --run-id synthetic01
# Restart the Python process and SeaweedFS test instance, then:
.\.venv\Scripts\python.exe experiments\native_infrastructure\verify_live_package.py verify --run-id synthetic01
```
