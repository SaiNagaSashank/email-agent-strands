# Application-Level Live E2E Verification

Reproducible live verification scripts for the integrated single-active-account application using actual **Strands + Bedrock**, **Cognee 1.6.14 (LanceDB + Ladybug)**, **Mem0 2.2.1 (embedded Qdrant)**, and **native SeaweedFS** (no Docker), without touching real Gmail data.

## Environment Requirements

1. Python 3.11 `.venv` with pinned dependencies (`pip check` clean).
2. `.env` (or process environment) containing valid Bedrock credentials/regions loaded by `app.config.Settings`.
3. Native SeaweedFS S3 server running on an isolated port (e.g., `127.0.0.1:23333`) with UTF-8 (no-BOM) `s3.json` and `DEBUG` unset.

## Execution Commands

```powershell
Set-Location f:\mark\strands
$env:PYTHONUNBUFFERED = "1"
$env:PYTHONPATH = "src"

# 1. Core live E2E + restart persistence
.\.venv\Scripts\python.exe experiments\native_infrastructure\run_live_e2e.py exercise --run-id Demo620 --endpoint http://127.0.0.1:23333 --s3-config data\native\e2e-live-test\s3.json
.\.venv\Scripts\python.exe experiments\native_infrastructure\run_live_e2e.py verify --run-id Demo620 --endpoint http://127.0.0.1:23333 --s3-config data\native\e2e-live-test\s3.json

# 2. Progressive sync, duplicate prevention, and account replacement
.\.venv\Scripts\python.exe experiments\native_infrastructure\run_live_progressive_and_replace.py --run-id Replace620 --endpoint http://127.0.0.1:23333 --s3-config data\native\e2e-live-test\s3.json
```
