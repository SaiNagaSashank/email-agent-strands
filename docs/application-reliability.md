# Application reliability verification

The fix is based on `15f33eebe8439469496c5411e3ddfb8b4a577610`. The canonical process previously accepted TCP connections but returned no response within five seconds on `/health`, `/api/v1/accounts`, `/api/v1/email/threads`, and `/api/v1/providers/status`. `/docs` and `/openapi.json` also stalled, so a slow Cognee response or an inbox SQL query alone cannot explain the whole incident. Cognee logs recorded repeated Titan 429 responses. Read-only SQLite inspection found 5,152 cached email rows across all scopes, three OAuth rows marked active, and rollback-journal mode. Those OAuth statuses describe local records and do not prove Google would accept the credentials.

Cached account and inbox reads use short SQLite sessions and never acquire the provider write barrier. Workspace generations are checked around cached inbox, conversation and task list reads. Provider health endpoints read bounded background observations and invalidate memory observations across lifecycle changes. Native startup exposes cached reads after filesystem recovery, with mutations blocked until provider initialization and interrupted-operation recovery finish.

The launcher uses SQLite WAL and ensures the two mailbox activity indexes exist on databases originally provisioned with `create_all`. Migration `0006_cached_mail_indexes` also persists the same indexes for databases managed with Alembic. No manual change to the existing demonstration database is required before integration.

Email synchronization through the UI now wakes the existing scheduler. Pause persists immediately and lets a current indexing batch finish safely. Account maintenance still drains the scheduler before it changes the workspace. Indexing uses a short batch with the existing task-owned workspace fence and holds that fence until worker and ledger writes have finished. A busy provider can still delay provider-backed operations or account maintenance. Ordinary cached reads do not wait for it.

Gmail OAuth does not grant AI consent. A valid browser session can renew for the same user. An expired or missing local credential cannot claim an existing mailbox based on account size. Users with an already expired legacy application session require an authenticated recovery path. Gmail OAuth alone does not silently merge or transfer local ownership.

## Reproduce

Use an isolated Windows worktree, a Python environment with the native live dependencies, and a disposable native SeaweedFS service. Use fresh master, filer, volume and S3 ports and a UTF-8 S3 configuration without a BOM. Clear `DEBUG` from the SeaweedFS process environment. Never point the exercise at the production SQLite or provider paths.

```powershell
$env:PYTHONPATH = (Join-Path (Get-Location) 'src')
npm.cmd --prefix frontend ci
npm.cmd --prefix frontend run build
python experiments/native_infrastructure/run_reliability_http.py `
  --run-id Reliability01 --env-file '<local Bedrock configuration>' `
  --endpoint 'http://127.0.0.1:<isolated S3 port>' `
  --s3-config '<isolated S3 identity JSON>' --serve-built `
  --chrome 'C:\Program Files\Google\Chrome\Application\chrome.exe'
```

The exercise disables Gmail OAuth, generates 2,750 synthetic messages, and writes only to `data/native/live-application-e2e/<run-id>` and the new run bucket. It prints timings for 25 real HTTP calls per route, measures Chrome startup and the inbox, and writes `inbox.png` in the synthetic run directory. Startup cached reads and live Cognee indexing are reported separately. If provider startup fails, the cached-read results can still be verified but the live indexing phase cannot pass.

For the regression suite, set `MEMORY_PROVIDER_MODE=mock`, `AGENT_PROVIDER_MODE=mock`, and `OBJECT_STORAGE_MODE=mock` in the test shell, then run `python -m pytest -q`. Tests with an explicitly configured provider still exercise that explicit provider. The test settings do not change the normal UI or deployment configuration.
