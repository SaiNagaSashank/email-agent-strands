# Native Windows integration lab

This is an isolated Step 1B lab in the `feature/native-email-infrastructure` worktree. It does not change `src/` application modules and never starts container tooling. Native test data is written under ignored `data/native/`; binaries and local generated credentials stay under ignored `.tools/native/`. Neither path is a migration of historical Docker volume contents.

## Setup and lifecycle

Run from this worktree in PowerShell:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev,strands,cognee,mem0]"
.\.venv\Scripts\python.exe -m pip check
.\experiments\native_infrastructure\Install-NativeInfrastructure.ps1
.\experiments\native_infrastructure\Start-NativeInfrastructure.ps1
.\experiments\native_infrastructure\Test-NativeInfrastructure.ps1
.\experiments\native_infrastructure\Stop-NativeInfrastructure.ps1
```

The installers pin Qdrant 1.20.4, Neo4j Community 2026.11.0 and SeaweedFS 4.57. Qdrant's archive SHA-256 is checked against the downloaded official release artifact. The local config is `config.json`; ports and data paths can be changed there. Services bind to loopback. SeaweedFS credentials and the Neo4j initial test password are generated locally and ignored by Git. Do not commit them or use this test configuration outside loopback development. Neo4j runs in its native console window because Neo4j documents Ctrl+C as the clean stop for a console launch. `Stop-NativeInfrastructure.ps1` sends Ctrl+C to the tracked Neo4j console and waits for Bolt to stop before closing a remaining wrapper window.

Endpoints: Qdrant REST `127.0.0.1:16333`, gRPC `16334`; Neo4j HTTP `17474`, Bolt `17687`; SeaweedFS master `19333`, volume `18080`, filer `18888`, S3 `18333`.

Cognee 1.6.14 uses its built-in LanceDB vector store in the recommended native setup; no Qdrant community adapter is required. For the single-active-account workflow, Cognee uses one dedicated workspace dataset and calls `forget(everything=True, clean_history=True)` before activating a different account. This reset passed against both Ladybug and a disposable Neo4j Community default database. Neo4j Community can serve the single shared Cognee graph when per-dataset database handlers are disabled; it cannot run Cognee's per-dataset Neo4j handler because `CREATE DATABASE` is unsupported. Mem0 uses embedded Qdrant with an explicit dedicated `path`. The remote Qdrant server mode fails on Windows NTFS during collection creation, so it is not the Mem0 configuration to use here. The stale-session fencing and provider/S3 reset coordinator is an experimental single-process interface and is not enabled for real Gmail traffic.

## Backups and historical data

`Backup-NativeInfrastructure.ps1` uses Neo4j's supported offline database dump and Qdrant collection snapshots. Stop Neo4j with Ctrl+C and stop SeaweedFS first while keeping Qdrant available, then run the backup; the script rejects running Neo4j/SeaweedFS to preserve consistency. The Neo4j dump command passed, but coordinated backup and restore with disposable service data remain unverified. Earlier Docker volumes are not inspected, removed, overwritten, or migrated by these scripts. Accessing/migrating them remains unresolved unless separately approved and performed through their original storage path.

## Verification status

`verify_integrations.py` performs disposable Qdrant collection schema CRUD (including the 1024-dimension schema) and SeaweedFS S3 bucket/object create, upload, download, list, byte comparison and exact-object deletion. Its Strands probe makes a real Bedrock call and only becomes live verified when AWS credentials and model access succeed. Runtime outputs show `LIVE VERIFIED` or `BLOCKED`; a blocked network or auth probe is not a passing integration test. Separate live Cognee and Mem0 probes are described in `VERIFICATION.md`.

## Compatibility and observed verification

Declared and resolved versions: Python 3.11.9; Strands Agents 1.70.0; Cognee 1.6.14; Mem0 2.2.1; qdrant-client 1.20.1; Neo4j Python driver 5.28.8; boto3 1.45.5; pytest 9.2.0; pytest-asyncio 1.5.0. Cognee 1.6.14 native LanceDB plus either Ladybug or Neo4j Community passed the synthetic one-active-account reset and restart test. The Qdrant community adapter wheel 0.4.0 still pins `cognee==1.4.2` and remains unnecessary. Mem0 using embedded Qdrant passed a fresh-process persistence test. Mem0 using the remote Qdrant server on NTFS failed collection creation with a path error; see `VERIFICATION.md` for the graceful-shutdown behavior and the unmodified disposable process.

Real Bedrock calls may incur AWS charges. Tests use fixed synthetic email fixtures and redact secret values in diagnostic reports. Live Bedrock, Titan, and Strands probes succeeded with authorized host egress. Cognee 1.6.14/LanceDB reset and restart tests passed on Ladybug and Neo4j Community. Mem0 embedded Qdrant persistence passed across a fresh process; remote server mode failed on NTFS. Live SeaweedFS prefix reset, coordinated backup/restore, and live provider switching remain untested. The experimental coordinator protects one process; use durable shared fencing before any multi-worker deployment. See `VERIFICATION.md` for evidence and blockers.

The reusable integrations are now available in `src/app/integrations/live`; install them with `pip install -e ".[dev,native-live]"` and read `LIVE_INTEGRATIONS.md`. Live synthetic workflow verification covered Cognee↔Mem0 switching, duplicate-safe ingestion, SeaweedFS prefix reset, stale-job rejection, and post-restart absence. The coordinator is single-process and the Strands stream adapter currently chunks only after model completion; see the verification addendum for details.
