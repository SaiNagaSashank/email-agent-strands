# Integration readiness assessment

> This initial assessment was written before the Step 1 foundation files arrived
> in `F:\mark\strands`. Its original statement that this folder contained only
> prompts is superseded by [the Step 1B email prototype report](email_agent_step1b.md).
> The POC checkout observations remain read-only evidence.

Assessment date: 2026-12-21 (client local date)

## Scope and evidence

The requested working directory, `F:\mark\strands`, contains the user-provided
prompts and `.env`, but has no `.git` directory, Python project manifest, source
tree, tests, or service configuration. Credential values in `.env` were not read.

A likely related POC exists in `F:\mark\cognee`. It is a Git checkout on branch
`one` with numerous pre-existing modified and untracked files. It was inspected
read-only; none of its files, Git state, data, environment or services were
changed. Since its working tree is dirty, it is not a safe base for a new branch
without creating an isolated Git worktree. The requested path is not a Git repo,
and creating that worktree would require writing to the POC's Git metadata outside
the writable workspace. This report and experiments therefore live in the
requested writable workspace, but cannot truthfully claim to be on
`feature/integration-readiness`.

Evidence labels used below:

- **Verified locally**: observed from the POC's source/configuration or installed
  package metadata, without invoking a live provider or mutating its state.
- **Docs-supported**: described by official current product documentation.
- **Experiment passed**: executed with its actual output recorded below.
- **Not tested**: no local execution evidence; do not treat as compatible proof.

## Repository and environment assessment

### Reusable POC implementations

The read-only POC has useful independent integration code under `src/providers`,
`src/harness`, `src/storage`, and `src/models`, with tests under `tests/`. It
contains a provider-neutral memory interface and concrete Cognee and Mem0
adapters; a Strands client; Bedrock routing/client code; and a Boto3 SeaweedFS
client/artifact manager. POC configuration selects Cognee 1.6.14, Mem0 2.2.1,
Nemotron `nvidia.nemotron-super-3-120b`, Titan Text Embeddings V2
`amazon.titan-embed-text-v2:0` at 1024 dimensions, Cognee LanceDB + Neo4j, and
Mem0 Qdrant. This code is evidence of implementation choices, not evidence that
every external integration is supported or production-ready.

The POC branch is dirty. `git diff --stat` reports existing modifications in
README, prompt, requirements and provider code, plus numerous untracked modules
and tests. Do not cherry-pick, reset, stash, or edit that checkout during this
readiness task.

### Installed package inventory (POC virtualenv, read-only)

| Package | Installed version | Assessment |
|---|---:|---|
| Python | 3.11.9 | POC virtualenv runtime |
| strands-agents | 1.70.0 | Installed; integration smoke not run here |
| cognee | 1.6.14 | Installed |
| cognee-community-vector-adapter-qdrant | absent | Qdrant adapter cannot be exercised from this environment |
| mem0ai | 2.2.1 | Installed |
| qdrant-client | 1.20.1 | Installed |
| neo4j | 5.28.8 | Installed |
| boto3 | 1.45.1 | Installed |
| fastapi | 0.168.1 | Installed in POC only; no application in target workspace |
| httpx | 0.29.0 | Installed |
| pydantic | 2.14.4 | Installed |
| graphiti-core | 0.32.1 | Installed in POC; not in requested stack |
| lancedb | 0.39.0 | Installed; POC Cognee backend |

The POC `requirements.in` pins Cognee 1.6.14, Mem0 2.2.1, Graphiti 0.32.1 and
Strands 1.70.0 but leaves `boto3`, `qdrant-client`, `neo4j`, FastAPI and several
other direct dependencies unpinned. Its resolved `requirements.txt` is a
snapshot, not a declared compatibility range. No dependency resolution was
performed in this task. No Qdrant Cognee adapter is installed, so its exact
compatibility cannot be proven from this environment.

Existing POC tests cover Strands, provider interface, Cognee, Mem0, Bedrock,
SeaweedFS, and storage. The POC validation report says 71 source records and 50
evaluation cases validated, but explicitly says live provider/OpenCode runs were
not performed for that report. Existing `results/` files include completed
provider runs and verification reports; those were not independently replayed
here. `docker ps` returned no running containers in this environment. No
SeaweedFS binary was found on PATH. Historical POC run reports and test results
should be consulted before assuming a previous failure remains current.

## Dependency compatibility matrix

| Integration | Documentation/evidence | Status | Blocker / next check |
|---|---|---|---|
| Strands + Bedrock | Strands Python SDK documents Bedrock as the default model provider and also exposes `BedrockModel`; AWS lists Nemotron 3 Super 120B on `bedrock-runtime` and `bedrock-mantle`. | Docs-supported; local packages installed | Make a minimal text generation call using the configured model/region and verify IAM/model access. No credentials or live call used. |
| Titan V2 + 1024 | AWS model is available through Bedrock; POC configs and adapter code specify Titan V2 and 1024. | Docs-supported + locally configured | Validate request body, output vector length and region using the actual account. Dimension is a request/config option; provider-specific integrations must pass it consistently. |
| Cognee + Bedrock LLM | Cognee settings use `llm_provider: bedrock`; Cognee's core supports configurable providers and Bedrock can be routed via LiteLLM/provider configuration. | POC configured; docs/provider path supported | Verify exact Cognee 1.6.14 + chosen model request format and auth mode in an isolated fresh env. |
| Cognee + Bedrock/Titan embeddings | POC has custom per-request LiteLLM routing for Titan region and configures 1024 dimensions. | POC implementation present; not independently rerun | Directly validate embedder request, regional auth, output dimension and retries. Nemotron is not an embedding model. |
| Cognee + Qdrant | Current Cognee docs describe Qdrant as a separate community vector adapter, not a core built-in; POC uses LanceDB. Older issue #1756 reported adapter/config misuse. Community issue #91 documented a Cognee 0.5.5 vs adapter 0.2.3 pin conflict; that historical pair is not the current POC version. | Documented adapter path; compatibility unverified | Install adapter in a new disposable venv, resolve dependencies, inspect adapter registration API, then run one namespaced add/search/delete cycle. Do not set only `VECTOR_DB_PROVIDER=qdrant` without registering the community adapter. |
| Cognee + Neo4j | Cognee has a Neo4j graph option; POC uses Neo4j graph with LanceDB vectors. | Docs-supported; package installed; no service running | Verify Neo4j version/driver/auth in dedicated test instance, then CRUD and tenant filters. |
| Mem0 + Bedrock LLM | Mem0 documents an AWS Bedrock LLM provider for Python. | Docs-supported; POC custom integration present | Confirm Nemotron model ID, invocation form and Bedrock bearer token support; Python documented support alone does not establish this exact model/auth combination. |
| Mem0 + Bedrock/Titan embeddings | Mem0 documents AWS Bedrock as an embedding provider in Python; provider config allows dimensions. | Docs-supported; POC configured | Confirm Titan V2 request and `1024` output in a disposable namespace. No live call. |
| Mem0 + Qdrant | Mem0 OSS defaults to local Qdrant and supports configurable vector stores. POC has qdrant-client 1.20.1 and a dedicated collection naming function. | Docs-supported; package installed | Validate the POC Mem0/Qdrant adapter's schema, metadata filters, deletes and persistence on a disposable collection. |
| Mem0 + Neo4j graph | Mem0 graph store integrations are configurable; the exact built-in support matrix is version-dependent. | Unverified for installed Mem0 2.2.1 in this task | Confirm official config reference for current Python GraphStore providers and run add/search/delete in a dedicated graph namespace. Do not assume Cognee Neo4j support implies Mem0 support. |
| SeaweedFS S3 + Boto3 | POC implements an S3 client using Boto3 path-style addressing and object metadata; SeaweedFS provides an S3 API. | POC implementation present; service unavailable | Against dedicated empty test bucket only, verify put/head/get/list/delete, metadata roundtrip, pagination, versioning and exact-key cleanup. |

## Strands integration design

Use the Strands Python SDK for orchestration with an explicit `BedrockModel`
configuration containing the model ID, region, retries and timeouts. Keep model
configuration separate from the agent. The SDK's default Bedrock provider is
available, but explicit model construction makes the selected model and region
auditable. Prefer Bedrock Runtime/Converse through the SDK's supported provider
mechanism; do not hand-roll the agent protocol.

Keep application session identity in the application database and pass a stable
internal `session_id` into the Strands session manager. Strands session managers
persist conversation state; this is distinct from durable semantic memory. Use
session state for conversation continuity and provider adapters for long-lived
memory. Never derive account identity solely from an email or model-generated
text.

Lifecycle: authenticate and authorize account, resolve session, retrieve memory
for `(account_id, provider_id, namespace, user_id, optional agent_id/session_id)`
before invocation, attach only a bounded and provenance-tagged context block,
invoke the agent with registered tools, then capture eligible user/assistant
facts after a completed turn. Retrieval and capture belong in an application
orchestration wrapper or Strands hooks, not in arbitrary tools. Capture should
be policy-gated, idempotent by stable turn/event ID, and avoid persisting secrets,
tool output or transient chat unless intended. Hook callbacks should emit
redacted metrics and must not write hidden chain-of-thought.

Agent lifecycle: create a configured agent per request/session or use a bounded
registry keyed by model/tools/policy; close async resources at application
shutdown. Avoid sharing mutable agent session state between accounts. Tool
functions must receive an authenticated scope from the server rather than trust
scope fields supplied by model-generated tool arguments.

The isolated example is `experiments/integration_readiness/strands_bedrock.py`.
It uses Strands `Agent` and `BedrockModel`, reads model/region from environment,
and is intentionally not wired into a production app. It has not made an AWS
request.

## Cognee integration design

Use Cognee as a separate provider adapter behind a provider-neutral interface.
Treat Cognee's graph, relational metadata, vector store and internal file storage
as distinct persistence components. Pin Cognee and community adapter versions
together only after a fresh resolver check. Core Qdrant support must not be
assumed: current docs describe Qdrant as a community vector adapter, which must
be imported/registered using that adapter's supported API. The POC's current
configuration uses LanceDB, not Qdrant.

Cognee supports datasets and user-scoped operations in its API, but dataset
names alone are not an authorization boundary. Derive a stable opaque dataset
scope from internal account ID + provider + namespace, enforce authorization in
the service, and use per-tenant database/collection or server-side filters where
supported. Never permit clients to choose arbitrary dataset names. Keep graph
and vector filters aligned; test cross-tenant negative cases.

Ingestion is a pipeline (add data then cognify/index); it is not necessarily an
immediate one-row memory write. Updates should use stable source identity and
reprocess or replace according to versioned source semantics. Deletion must
cover source files, graph entities/edges, vectors, and derived artifacts. Verify
what each Cognee version actually removes; do not assume deleting a dataset
cleans every backend. Record source IDs, version/hash, dataset, ingestion run,
and state transitions in application metadata. Bound ingestion jobs and make
them restartable.

Potential Cognee/Qdrant blocker: package resolver compatibility and adapter
registration have changed across versions. Historical issue #91 (adapter 0.2.3
required Cognee 0.5.5 while app asked for >=0.5.6) demonstrates a real version
pin conflict, but does not show that the exact Cognee 1.6.14/current adapter pair
is incompatible. That exact pair remains untested. Historical core issue #1756
also showed setting a vector provider name alone could be rejected/misrouted;
community registration is required by current guidance.

## Mem0 integration design

Use Mem0's Python OSS `Memory`/configured class behind its own adapter. It is
independent from Cognee: its memory extraction, update/delete behavior, vector
collections and history store must not share mutable state or IDs with Cognee.
Mem0 supports user, agent and run/session dimensions in supported APIs/configs;
choose stable internal IDs and supply `user_id=internal_user_id`,
`agent_id=internal_agent_id`, and `run_id=internal_session_id` where the chosen
version exposes them. Add explicit account/provider metadata filters as well.
The server must bind these fields, not accept caller-controlled filters.

Implement create/add, semantic search, update, get/list, delete by ID and
provider health as discrete adapter methods. Mem0 APIs are version-specific, so
check `Memory` method signatures in the pinned 2.2.1 package before coding
against them. Bulk clear must target an exact account-scoped collection or
enumerated record IDs; never use a global reset in a shared deployment.

For isolation, derive a deterministic opaque Qdrant collection name from
`mem0` + account ID + provider config generation. Use payload metadata for user,
agent, session, account and namespace and mandatory filters on every read/write.
If Qdrant collection-per-account is too expensive, use a shared collection with
server-enforced payload filters and strict index/payload tests. Do not use email
as collection name. Include provider instance and model/embedding fingerprint
to prevent incompatible dimension/model states from mixing.

Mem0's Bedrock LLM and embedding components are documented, but exact Nemotron
Super 3 and Titan V2 1024 plus bearer-token configuration has not been tested.
Graph store support and config names are version dependent; confirm against
Mem0 2.2.1 Python docs/package before choosing Neo4j. The POC's Mem0 config
selects Bedrock/Titan and its provider code addresses Qdrant. Those are reusable
references, not a passing test in this task.

## SeaweedFS object storage design

Use S3 API via Boto3 with path-style addressing for the local SeaweedFS endpoint.
Represent each object through an internal `Artifact` record: immutable artifact
ID, account ID, media type, byte length, SHA-256, creation time, retention class,
provider/run provenance, and an S3 reference `(endpoint_alias, bucket, key,
version_id?)`. Treat keys as opaque and do not expose them as authorization
tokens.

Recommended key shape:

```text
accounts/{account_id}/artifacts/{yyyy}/{mm}/{artifact_id}/{safe_filename}
accounts/{account_id}/memory/{provider_id}/{namespace_id}/{artifact_id}
accounts/{account_id}/exports/{export_id}/{artifact_id}
```

Use UUID/ULID opaque internal account IDs, never user-provided names. Keep
provider and namespace as path-safe internal IDs. Enforce account scope in the
application before every S3 operation, and use bucket credentials/policies as a
second boundary if the deployment supports them. Store content hash and source
IDs in metadata, but avoid sensitive text in metadata because it may appear in
list/head responses and logs. Verify metadata limits and SeaweedFS behavior
against the deployed version.

Deletion must be a durable workflow: mark artifact pending deletion, delete
exact object (and all versions if versioning is on), verify absence, then mark
complete. Idempotency and retry records avoid losing track after partial
failure. Account deletion must enumerate only that account prefix and account
metadata; block deletion if inventory reconciliation fails. Do not use prefix
deletion based on a caller-supplied string. Backups need both filer metadata and
volume data, consistent snapshots, encryption, and restore drills. S3 object
versioning can help recover accidental writes/deletes but is not a backup by
itself. No object data or volume is to be deleted/migrated during readiness.

## Provider switching and synchronization proposal

Represent each provider instance as a separate state namespace keyed by
`(account_id, provider_id, provider_config_id, namespace_id)`. Active provider
selection is a pointer on the account/session and switches immediately without
copying, clearing or merging data. A switching request records old/new provider
and configuration generation; the serving path reads only the selected state.

Optional sync is a separate durable job with `queued/running/partial/complete/
failed/cancelled` state, cursor, source and target IDs, counts, timestamps,
error category, and idempotency key. Build a provider-neutral export envelope
with stable logical memory ID, text, metadata, source references, created/updated
times, content hash, and embedding/model fingerprint. Never copy provider-native
vector IDs as logical IDs. Target adapter upserts by a deterministic sync key
and keeps source IDs in metadata. Replays become no-ops when content hash and
target mapping match.

Conflict detection compares source revision/hash against the last sync record
and target revision/hash. If both sides changed independently, flag conflict for
policy/manual resolution; do not use last-write-wins silently. Duplicate
prevention uses an account-scoped unique key over source provider + logical
memory ID + target provider + target namespace, plus normalized-content hashes
as a secondary diagnostic (not the only identity, because identical facts may
be legitimate). Keep tombstones for source deletes and require explicit policy
before propagating deletion. Sync and migration never switch the serving pointer
automatically.

## Account isolation strategy

Use stable internal account and user UUIDs. Every repository method requires an
`AccountScope` constructed from authenticated server context. Enforce that scope
for relational rows, session IDs, provider calls, vector payload filters, graph
queries, object keys, job records, cache keys, logs and exports. Use database
foreign keys and composite uniqueness `(account_id, local_id)`; avoid globally
addressable provider IDs in API routes. Ensure background workers rehydrate and
validate scope before each operation. Test switching A→B→A, guessed IDs, empty
scope, provider switch, deletion and sync paths with synthetic identities.

For Cognee dataset IDs and Mem0 user/agent/run filters, use opaque stable IDs
derived from account records. Isolation requires both application authorization
and provider-level partition/filtering. Separate credentials or deployment
instances are the strongest boundary for high assurance. For shared backends,
mandatory server-owned filters and tenant-aware graph queries are essential;
namespace strings alone are not access control.

## Experiments and results

### Completed read-only checks

- **Passed:** inspected target workspace and confirmed it is not a Git repo and
  contains no app/source/test manifest.
- **Passed:** inspected POC Git state read-only; found existing user changes and
  left them untouched.
- **Passed:** queried package metadata in POC's existing isolated Python 3.11.9
  virtualenv. Version table above is the actual output. Qdrant Cognee adapter is
  absent.
- **Passed:** ran `experiments/integration_readiness/check_installed.py` with
  that virtualenv; its output matched the package inventory above. Parsed both
  new Python experiments with Python's `ast` module; both reported `AST OK`.
- **Passed:** read POC source/config and its stored validation report. It uses
  Cognee/LanceDB/Neo4j and Mem0/Qdrant/Bedrock as configured; stored report has
  71 sources and 50 cases validated and states live-provider runs were not done.
- **Passed:** checked running containers; none were listed. This is a point-in-
  time local observation, not proof services are unavailable elsewhere.
- **Failed/blocked:** `git status` in requested workspace reports “not a git
  repository”; no requested branch can be created there.
- **Not run:** AWS inference, memory CRUD, Cognee Qdrant adapter resolution,
  Neo4j CRUD, Mem0 graph integration, S3 CRUD, benchmarks, or POC test suite.
  Those require live credentials/services or a separate disposable environment.

The minimal Strands script is deliberately not executed because this task has
no target app checkout and live model calls would incur external side effects.
It can be run later with explicit model access in the isolated POC environment.

## Known limitations and unresolved blockers

1. The user-provided target directory still has no Git metadata. The branch
   `feature/integration-readiness` cannot be created here.
2. The POC is outside the writable root and already has uncommitted changes;
   it must remain untouched. Git worktree metadata would be written to that
   repository, so no worktree was created.
3. No fresh isolated dependency resolution was run; the installed POC environment
   contains dependencies not available from this folder and does not include the
   Cognee Qdrant adapter.
4. Current documentation establishes supported mechanisms, but exact model/auth
   combinations, Bedrock account permissions, regional availability, adapter
   compatibility and live CRUD remain untested.
5. No production app code or provider sync code was changed or created.
6. SeaweedFS version/capabilities and backup/restore setup were not inspectable
   from the target workspace; POC service config is only a reference.

## Recommended integration approach for Step 2

1. Put the approved target repository in this workspace or provide a clean,
   isolated worktree with branch `feature/integration-readiness`; retain the
   existing POC checkout unchanged.
2. Create a fresh Python 3.11 or 3.12 virtualenv with a constraints file and
   resolver lock. Try Cognee + Qdrant adapter registration first; reject the
   pair if constraints conflict, and use Cognee's supported LanceDB/PGVector
   path or isolate Cognee's vector store if needed.
3. Implement and run a tiny Strands Bedrock call plus Titan 1024 embedding check
   with the exact account/regions, recording request IDs, model IDs, vector
   dimensions and sanitized outcomes.
4. Run CRUD/isolation experiments in newly created test-only Qdrant collection,
   Neo4j database/labels, and SeaweedFS bucket/key prefix. Require teardown
   verification and never point tests at existing datasets.
5. Proceed in production with adapters, account scope and sync lifecycle only
   after those experiments pass and the POC owner reviews the evidence.

## Primary references

- [Strands quickstart: model provider abstraction](https://strandsagents.com/latest/documentation/docs/user-guide/quickstart/overview/)
- [Strands Amazon Bedrock provider](https://strandsagents.com/latest/documentation/docs/user-guide/concepts/model-providers/amazon-bedrock/)
- [Strands documentation feature matrix](https://strandsagents.com/docs/)
- [AWS Bedrock NVIDIA model card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-cards-nvidia.html)
- [AWS Bedrock endpoint availability](https://docs.aws.amazon.com/bedrock/latest/userguide/models-endpoint-availability.html)
- [AWS Bedrock Nemotron Super 3 120B model card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-card-nvidia-nemotron-super-3-120b.html)
- [Cognee community adapter skill guidance](https://github.com/topoteretes/cognee/blob/main/.agents/skills/cognee-integrations/SKILL.md)
- [Cognee community adapter packages](https://github.com/topoteretes/cognee-community)
- [Cognee historical Qdrant configuration issue #1756](https://github.com/topoteretes/cognee/issues/1756)
- [Cognee community adapter dependency issue #91](https://github.com/topoteretes/cognee-community/issues/91)
- [Mem0 open-source overview](https://docs.mem0.ai/open-source/overview)
- [Mem0 LLM providers](https://docs.mem0.ai/components/llms/overview)
- [Mem0 embedding providers](https://docs.mem0.ai/components/embedders/overview)
- [SeaweedFS S3 API FAQ](https://github.com/seaweedfs/seaweedfs/wiki/S3-API-FAQ)
- [SeaweedFS S3 versioning guide](https://github.com/seaweedfs/seaweedfs/wiki/s3-object-versioning)
