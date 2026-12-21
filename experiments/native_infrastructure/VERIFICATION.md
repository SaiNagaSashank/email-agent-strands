# Native infrastructure verification

Run date: 2026-12-21. Worktree: `feature/native-email-infrastructure`. The separate application agent worktree was not modified. This branch now contains an opt-in `src/app/integrations/live` package; default app provider settings remain mock. No Docker, Podman, Kubernetes, or WSL container commands were run.

## Architecture and local paths

Native Windows processes bind to loopback only:

| Service | Version | Endpoints | Persistent directory | Status |
|---|---|---|---|---|
| Qdrant | 1.20.4 | REST `127.0.0.1:16333`, gRPC `16334` | `data/native/qdrant` | LIVE VERIFIED |
| Neo4j Community | 2026.11.0 | HTTP `127.0.0.1:17474`, Bolt `17687` | `data/native/neo4j-data`; logs and run state under `data/native/neo4j-logs` and `data/native/neo4j-run` | LIVE VERIFIED |
| SeaweedFS | 4.57 | master `19333`, volume `18080`, filer `18888`, S3 `18333` | `data/native/seaweedfs` | LIVE VERIFIED |

Neo4j runs with the installed Java 25.0.4 runtime. Neo4j Community is treated as a single user database; account/provider scoping is enforced with dataset/entity metadata and application filters, not multiple named databases. Local test credentials are generated under ignored `.tools/native/`, and the S3 test user is limited to local development. Endpoints bind to loopback; SeaweedFS S3 authentication was used for all object calls.

Qdrant startup logged that filesystem type validation is unsupported on this Windows platform. Mem0 with embedded Qdrant and a dedicated local `path` passed fresh-process persistence and adapter close/reopen checks. The separate server mode on NTFS failed collection creation and a prior server wrapper did not exit after graceful Ctrl+C. Use only embedded Qdrant for this native POC; do not mix its path with the server data directory. Qdrant's installation notes describe POSIX filesystem requirements for server persistence: [Qdrant installation](https://qdrant.tech/documentation/installation/).

## Dependency compatibility

| Package/runtime | Resolved version | Evidence |
|---|---:|---|
| Python | 3.11.9 | Dedicated worktree `.venv` |
| strands-agents | 1.70.0 | Installed from project extra |
| cognee | 1.6.14 | Installed from project extra |
| mem0ai | 2.2.1 | Installed from project extra |
| qdrant-client | 1.20.1 | Installed from project extra |
| neo4j Python driver | 5.28.8 | Installed from project extra |
| boto3 | 1.45.5 | Installed from project extra |
| pytest / pytest-asyncio | 9.2.0 / 1.5.0 | Installed; pytest asyncio fixture scope is configured in `pyproject.toml` |

`pip check` reported **No broken requirements found**. A metadata-only download of `cognee-community-vector-adapter-qdrant==0.4.0` showed `Requires-Dist: cognee==1.4.2` and `qdrant-client>=1.18.0`. It cannot be installed alongside the project’s Cognee 1.6.14 pin without changing one of those versions. The adapter was not installed and Cognee was not downgraded. Cognee’s current configuration guide also requires installing and registering its community Qdrant adapter: [Cognee vector stores](https://docs.cognee.ai/setup-configuration/vector-stores).

## Executed results

| Integration | Classification | Result |
|---|---|---|
| Native Qdrant REST | LIVE VERIFIED | Created, inspected and deleted an isolated collection with vector size 1024. Completed in 2.88 s. |
| Neo4j Bolt | LIVE VERIFIED | Authenticated with the local test user and executed `RETURN 1`; 207 ms. |
| SeaweedFS S3 | LIVE VERIFIED | Authenticated bucket/object create, upload, download, list, byte equality and exact-key deletion; 547 ms. |
| Native persistence | LIVE VERIFIED | Wrote synthetic Qdrant, Neo4j and S3 canaries; stopped/restarted the services; read all three back and compared the S3 SHA-256; then removed all canaries. Verification phase took about 7.27 s. |
| Native account/provider storage separation | LIVE VERIFIED | Two synthetic accounts × two provider-named Qdrant collections, plus account-specific SeaweedFS prefixes; verified no cross-listing/payload crossover and deleted test records. |
| Strands + Bedrock Nemotron | LIVE VERIFIED | Direct Bedrock Converse with `nvidia.nemotron-super-3-120b` succeeded in `us-east-1` (25 input, 6 output, 31 total tokens). A Strands agent with a synthetic email lookup tool returned the expected Tuesday 14:00 UTC answer. The initial socket error was sandbox egress denial; the same configuration succeeded with authorized network access. |
| Titan V2 1024 embeddings | LIVE VERIFIED | `amazon.titan-embed-text-v2:0` in `ap-south-1` returned a 1024-dimensional vector. The direct probe verified a model response, not only configuration. |
| Cognee + Qdrant adapter | PARTIAL | Community adapter 0.4.0 pins Cognee 1.4.2. It was evaluated in isolated `.tools/native/cognee-compat-venv` with Cognee 1.4.2 and Qdrant client 1.20.1; the main environment remains on Cognee 1.6.14. |
| Cognee shared-mode leakage | ROOT CAUSE VERIFIED | The failing run explicitly set `ENABLE_BACKEND_ACCESS_CONTROL=false`. Cognee 1.4.2 source says dataset-scoped search is only available in access-control mode. With it off, Cognee runs a shared graph/vector context, and the two private datasets were exposed to the same graph retrieval. |
| Cognee dataset isolation | LIVE VERIFIED | With backend access control on, Cognee assigned each synthetic account dataset its own Ladybug graph file and its own Qdrant `database_name` namespace. Semantic chunks, graph completion, multi-hop/shared-entity queries, sequential account switching and concurrent account searches returned only the selected account marker. Account A update and account B deletion persisted across a new Cognee process; after restart B had zero dataset rows and zero Qdrant points. |
| Cognee + Neo4j Community dataset mode | BLOCKED | Cognee’s built-in Neo4j dataset handler creates one Neo4j database per Cognee dataset. The installed Neo4j Community server returned `Unsupported administration command: CREATE DATABASE`; its edition permits one user database. Keep existing Neo4j for its current role, but do not configure it as the Cognee per-dataset graph handler. |
| Cognee 1.6.14 + LanceDB + Ladybug | LIVE VERIFIED | With a dedicated system root/database, one stable workspace dataset, and `cognee.forget(everything=True, clean_history=True)` between synthetic A and B, A was absent immediately after reset and after B was ingested. B retrieval survived a fresh process. Native LanceDB is built in and no Qdrant adapter is used. |
| Cognee 1.6.14 + LanceDB + Neo4j Community | LIVE VERIFIED | Repeated the same A/reset/B/restart test against a separate disposable Neo4j Community 2026.11.0 data directory. The default `neo4j` database was used; no dataset handler or `CREATE DATABASE` was used. A’s marker was absent after reset and restart; B survived restart. A direct disposable `CREATE DATABASE` still fails, as expected. |
| Mem0 + embedded Qdrant | LIVE VERIFIED | Mem0 2.2.1 with `vector_store.provider=qdrant` and a dedicated local `path` passed real Bedrock/Titan add, account-scoped search, update and delete. A new Python process opened the same path and verified the updated A record persisted, its account metadata filter remained scoped, and deleted B did not reappear. Process exit closed the embedded Qdrant client without a separate server shutdown. |
| Mem0 + remote Qdrant on NTFS | FAILED | A disposable server with a separate data path and ports started, but Mem0 collection creation failed with Qdrant `IO Error: The system cannot find the path specified`. Ctrl+C closed its listeners but the process did not exit during the safe wait. No forced stop was used. The separate disposable process and its PID marker remain untouched; the pre-existing Qdrant process/data were not accessed. |
| Cognee/Mem0 provider switching | MOCK VERIFIED | Existing prototype tests exercise fake Cognee/Mem0 providers, separate state, account scoping and route mismatch rejection. Live storage reset is now tested per provider, but switching a production integration between live providers is still untested. |
| Neo4j graceful stop and dump | LIVE VERIFIED | Windows console Ctrl+C stopped Neo4j Bolt, with targeted `WM_CLOSE` fallback to close the tracked launcher console. `neo4j-admin database dump neo4j --to-path .tools/native/neo4j-dump-probe` then succeeded (31 files, 990.6 KiB). The earlier dump failure was caused by the database still holding its logical log after force-stop. |
| Full backup and restore | NOT VERIFIED | No restore against disposable service data has been completed. The successful Neo4j dump proves only the Neo4j offline dump path, not the coordinated Qdrant snapshot and SeaweedFS copy or restore procedure. |

The provider packages are OSS libraries that can use configurable LLMs, embedders and local Qdrant. Bedrock inference succeeded when host egress was allowed; the default sandboxed command path cannot reach the endpoint. Mem0’s configuration model is documented in its OSS guide: [Mem0 OSS configuration](https://docs.mem0.ai/open-source/overview).

### Live diagnostic details and architecture recommendation

- `experiments/native_infrastructure/diagnose_bedrock.py` compares root and POC configuration without printing secrets, checks DNS/TCP/TLS, and exercises Bedrock, Titan, and Strands. Redacted live result: `data/native/bedrock-diagnostics-20261221T102238Z.json` (ignored). Current credentials and model identifiers match the successful POC. The startup socket error was environmental egress denial, not a wrong region or model identifier. References: [Bedrock API keys](https://docs.aws.amazon.com/bedrock/latest/userguide/api-keys.html), [Nemotron model card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-nvidia-nemotron-super-3-120b.html), [Titan V2 model card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-amazon-titan-embed-text-v2.html).
- `experiments/native_infrastructure/verify_mem0.py` executes real Mem0 CRUD against Qdrant in `server` or `embedded` mode. The embedded path passed persistence in a separate process. Remote server mode failed on NTFS as recorded above. Mem0 2.2.1’s built-in AWS provider detector omits NVIDIA; its default Amazon route selected legacy InvokeModel and failed because the Nemotron endpoint expects the Converse messages schema. The probe uses Mem0’s provider override to reach the compatible structured Converse route.
- `experiments/native_infrastructure/verify_cognee_isolation.py` now tests backend access control with per-dataset Ladybug and Qdrant handlers. Run IDs `c914ce9d` completed: two stores created, six semantic/graph/multi-hop retrieval checks passed with overlapping Dr Mira Shah entities, concurrent account searches passed, A update and B deletion passed, and a separate process verified their persisted state. The earlier `d1680d6f` leak is explained by access control being deliberately disabled for that test.
- Cognee’s built-in `Neo4jDatasetDatabaseHandler` creates a graph database for each dataset. A direct disposable `CREATE DATABASE cogneeprobe20261221 IF NOT EXISTS` query to the installed Neo4j Community service returned `Unsupported administration command`. This matches Neo4j’s current edition limits: [Neo4j database administration](https://neo4j.com/docs/operations-manual/current/database-administration/), and Cognee’s isolation requirements: [Cognee security and multi-user isolation](https://docs.cognee.ai/setup-configuration/security).
- Cognee 1.4.2 with backend access control and Qdrant uses the adapter’s `QdrantDatasetDatabaseHandler`; its source sets the vector database name to the dataset UUID. The tested graph alternative was Ladybug’s per-dataset file handler. Ladybug emitted a JSON extension download 404 warning for its bundled v0.18.1 extension, but the tested ingestion and graph queries still succeeded; temporal/JSON-dependent paths remain untested. The current Cognee 1.6.14 dependency still conflicts with Qdrant adapter 0.4.0, which requires exactly Cognee 1.4.2.
- Cognee 1.4.2 uses APOC procedures during graph extraction. The installed Neo4j distribution includes matching `labs/apoc-2026.11.0-core.jar`; the native start script copies it into plugins and enables only the required `apoc.coll.toSet`, `apoc.create.addLabels`, and `apoc.merge.relationship` procedures. This fixed `ProcedureNotFound` and enabled live graph construction. References: [APOC installation](https://neo4j.com/docs/apoc/current/installation/), [Windows operations](https://neo4j.com/docs/operations-manual/current/installation/windows/).
- Live Mem0/Cognee provider switching was later performed; results are in the live integration package addendum below.
- `experiments/native_infrastructure/verify_cognee_single_workspace.py` runs Cognee 1.6.14 with native LanceDB and either Ladybug or Neo4j. Run IDs `activeA01` and `activeN01` passed: A was forgotten before B was added, A did not return from semantic search after reset or process restart, and B retrieval survived restart. The Neo4j test used a separately configured disposable Community data directory and its default database.
- `experiments/email_agent_integrations/workspace.py` contains the experimental reset/ingestion coordinator. Unit tests cover reset waiting for an in-flight write, stale lease rejection, both memory provider clear hooks, SeaweedFS prefix reset, SQLite Gmail-ID dedupe and duplicate batch replay. This coordinator is process-local; it needs a shared durable lock/fence before a multi-worker rollout.

Recommended native single-active-account architecture: keep Cognee 1.6.14 on its built-in LanceDB storage and use one active workspace dataset. Ladybug is the simpler default graph store because Cognee's backend ACL handler can isolate dataset files without remote services. Neo4j Community is also usable for one active workspace with its one default database when access control/per-dataset Neo4j handling is disabled and the application serializes all writes against a full reset before changing accounts. Never use Cognee's `neo4j` per-dataset handler with Community; it requires `CREATE DATABASE`. The Cognee 1.4.2 Qdrant community adapter is no longer needed and should not be installed.

Use Mem0 2.2.1 with embedded Qdrant `path` on native Windows, not the remote Qdrant server on NTFS. Keep its local file path separate from Cognee's LanceDB directory and use the dedicated Mem0 account metadata filter. The live embedded test passed persistence across a new process; the remote server test reproduced the Windows path failure. Clear the old account from both provider stores and its SeaweedFS account prefix before activating another account. Keep real Gmail integration disabled until the workspace coordinator is backed by durable shared state/locking for the chosen deployment process model. The prototype file gate covers one process and fences stale queued jobs; it is not a cross-process lock.

## Test commands and outcomes

- `powershell.exe -NoProfile -ExecutionPolicy Bypass -File experiments/native_infrastructure/Test-NativeInfrastructure.ps1 -ConfigPath <absolute-config-path> -HealthOnly` â€” Qdrant, Neo4j HTTP, and SeaweedFS S3 TCP endpoints reported reachable. Windows PowerShell 5.1 needs the explicit path because the script's default parameter expression sees an empty `$PSScriptRoot` in that host.
- `.tools\\native\\cognee-compat-venv\\Scripts\\python.exe -m py_compile experiments\\native_infrastructure\\verify_cognee_qdrant_compat.py experiments\\native_infrastructure\\verify_cognee_isolation.py` â€” passed.

- `.venv\Scripts\python.exe -m pip check` — passed, no broken requirements.
- `.venv\Scripts\python.exe -m pytest experiments\email_agent_integrations\test_prototypes.py -q --basetemp .tools\native\pytest-active-workspace` — **10 passed**. These are prototype/unit tests, not live provider tests. The default Windows temporary directory was denied by the sandbox, so the test runner used a worktree-local temporary directory.
- PowerShell parser check for all native `*.ps1` scripts — passed.
- `py_compile` for the Python verification scripts and `git diff --check` — passed on final review.

## Data preservation and remaining work

No earlier Docker volume was opened, deleted, overwritten, rebuilt, or migrated. Its contents remain an unresolved migration requirement because this run did not use Docker to access them. Cognee and Mem0 tests use dedicated synthetic roots under ignored `.tools/native/`; the reset workflow removed target-account records while preserving an unrelated account object. Earlier Cognee run folders and Mem0 quarantine directories remain intact. No files in the separate application agent worktree were changed.

The earlier Cognee 1.4.2 adapter version conflict does not affect the recommended 1.6.14/LanceDB setup. Remaining work includes durable cross-process fencing and coordinated backup/restore. The live integration package results below supersede the earlier claims that SeaweedFS reset and provider switching were untested. No actual Gmail messages were used, and no branch was merged.

## Live integration package verification addendum

The earlier paragraphs describing mock-only switching and untested SeaweedFS reset are superseded by this addendum. Tests below ran on 2026-12-21 using fresh synthetic namespaces in the feature worktree. No Gmail connector or real email content was used. SeaweedFS ran on separate loopback ports and an ignored test data directory, then stopped with Ctrl+C.

| Component / workflow | Result |
|---|---|
| `Mem0MemoryProvider` | LIVE VERIFIED. Synthetic add, filtered search, namespace clear, explicit close of both embedded Qdrant handles, reopen, and no old result. |
| `CogneeMemoryProvider` | LIVE VERIFIED. Cognee 1.6.14, native LanceDB and Ladybug; synthetic add/cognify, Titan V2 semantic search, scoped dataset forget, and empty search after reset. |
| `SeaweedFSObjectStorage` | LIVE VERIFIED. Authenticated put/get and account-prefix deletion. An unrelated account object survived target-account reset and a SeaweedFS restart. |
| Progressive ingestion | LIVE VERIFIED with a synthetic email and attachment. Stored both artifacts, preserved message/thread/source IDs, skipped batch replay, and retrieved the memory. |
| StrandsAgentService | LIVE VERIFIED with Bedrock Nemotron and a fixed synthetic email fixture. The scoped search tool returned the fixture; Strands answered with Tuesday 14:00 UTC and emitted the expected event names. |
| Provider switch | LIVE VERIFIED. Ingested and searched Cognee, ingested and searched Mem0 under its independent checkpoint, switched back and retrieved Cognee's earlier memory. No merge occurred. |
| Coordinated reset | LIVE VERIFIED. Cleared Cognee and Mem0 (one memory each), SeaweedFS (two objects), and two provider ledger rows. The prior generation was rejected; an unrelated account object remained. |
| Restart absence | LIVE VERIFIED in a fresh Python process and restarted SeaweedFS process: old Cognee/Mem0 markers and the target account object stayed absent; the unrelated object remained. |
| Local automated suite | 11 prototype/reset/ledger tests passed, including cancelled in-flight write drainage in the new coordinator; Python compileall, package import, `pip check` and `git diff --check` passed. |

Mem0 emitted warnings that optional spaCy models are absent and telemetry created multiple clients; live vector, LLM, search and reset operations passed. Cognee's token-count warning falls back to approximate TikToken counts for Titan; actual Titan embeddings succeeded.

The coordinator is process-local and must not be used with multiple API workers. It writes a durable pending-reset marker and serializes reset against in-process writes. SDK calls are drained on cancellation/timeout before releasing that gate because a worker thread cannot be terminated safely. This does not fence another process. Cognee ACL is disabled for this POC because the app API does not pass Cognee principals; keep the Cognee SDK private behind checked app scopes, opaque dataset names and the single-process fence. Cognee item update/delete are declared unsupported; dataset reset is supported. Strands `stream_turn` emits response chunks after the model call completes; Bedrock token streaming is not yet forwarded. These boundaries require app-level follow-up before production enablement.
