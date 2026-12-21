# Step 1B email agent integration prototype

Date: 2026-12-21 (Asia/Calcutta)

## Scope and boundaries

The current repository has a Step 1 foundation under `src/` and tests under
`tests/`. This work adds isolated prototypes only under
`experiments/email_agent_integrations/` and findings here. No application source,
migrations, dependency manifest, `.env`, container, data, or service setting was
changed. No OAuth or production connector is included.

The workspace still has no Git metadata, so `feature/email-agent-integrations`
and a separate worktree could not be created. The prototype is isolated by path
only; this is a known workflow blocker.

## Prototype map

| File | Purpose | Evidence level |
|---|---|---|
| `emails.py` | Synthetic account-scoped email corpus, search/get/thread/attachment metadata tools, untrusted evidence serialization | Executed in local tests; no real email connector |
| `agent.py` | Fresh Strands `Agent` per turn, explicit Bedrock model ID/region, memory retrieval before agent, preference-only capture after answer | Agent constructed locally; no model request |
| `providers.py` | Mem0 OSS CRUD wrapper, Cognee dataset/graph wrapper, provider router | Mem0 adapter tested against an API-shaped fake; Cognee wrapper tested against an API-shaped fake. Neither live backend was contacted |
| `storage.py` | Boto3 SeaweedFS S3 wrapper with scoped keys, metadata/hash, list/get/head/delete, bounded retry | Tested against a fake S3 client only; SeaweedFS is offline |
| `run_synthetic_demo.py` | Explicit opt-in synthetic email question using Bedrock | Not run; requires `--live-bedrock` and may incur AWS charges |
| `test_prototypes.py` | Tool scope, prompt trust boundary, Strands construction, Mem0/Cognee fake contracts, provider/account switching and S3 fake isolation | 7 tests passed |

## Architecture

```mermaid
flowchart LR
    Auth[Antigravity authenticated user/account] --> Turn[Isolated email turn]
    Turn --> Route[ProviderRouter: selected provider + scoped namespace]
    Route --> Mem0[Mem0 adapter]
    Route --> Cognee[Cognee adapter]
    Turn --> Recall[Retrieve selected provider memory]
    Recall --> Agent[Fresh Strands Agent per account/session turn]
    Agent --> Tools[Account-bound mock email tools]
    Tools --> Corpus[Synthetic emails for current account]
    Agent --> Capture[Preference-gated memory capture]
    Capture --> Route
    Corpus -.raw messages/attachment metadata only.-> Storage[SeaweedFS S3 adapter]
```

Raw email bytes and attachment bytes belong in account-scoped object storage.
The prototype tool returns attachment metadata only. A future real connector
should upload raw source and attachment bytes to a test-only SeaweedFS prefix,
then pass the opaque source reference and extracted text to memory.

## Turn sequence

```mermaid
sequenceDiagram
    participant API as Antigravity API
    participant Router as ProviderRouter
    participant Memory as Selected memory adapter
    participant Agent as Fresh Strands Agent
    participant Email as Account-bound email tools
    API->>Router: choose provider with authenticated user/account/session
    Router->>Memory: search scoped memory before generation
    Memory-->>Router: matching results only
    API->>Agent: question + bounded untrusted memory context
    Agent->>Email: search/get/thread/attachment metadata tool call
    Email-->>Agent: current account's synthetic evidence
    Agent-->>API: answer with message IDs/dates and uncertainty
    API->>Router: capture explicit durable preference if eligible
    Router->>Memory: add to same provider/account namespace
```

Each call creates a new agent and closes tools over a server-selected
`EmailAccount`. Account/provider/session values are not model-generated tool
arguments. This avoids cross-account tool reuse and cached email context in this
prototype. Memory/provider switching only changes the selected adapter; it does
not copy, merge or clear state.

Provider search and capture have deadlines. A search error or timeout produces
an email-only answer with a sanitized error type in the turn result; capture
failure does not discard the answer. Writes are not retried blindly. SeaweedFS
requests use bounded retries and return sanitized operation/type errors. A
timed-out worker-thread request can continue in the background, so callers must
reconcile status before replaying ambiguous writes.

## Integration contracts proposed for Antigravity review

### Agent and email tools

```text
build_agent(account: EmailAccount, store: EmailToolProvider, model?) -> Agent
email_turn(account, provider_name, provider, query, session_id, model?) -> TurnResult
```

The production API should supply immutable authenticated `user_id`,
`account_id`, and `session_id` values. Tool functions accept only email search
terms, an email ID, a thread ID, or an email ID for attachment metadata. They do
not accept scope IDs. Tool results include source message IDs and timestamps.
Attachment byte retrieval is a separate authorized service operation.

### Memory provider

The prototype `MemoryBackend` contract has `add`, `search`, `list`, `update`,
`delete`, `delete_account`, and `health`. Every data operation requires the
foundation `MemoryScope`. Cognee graph retrieval is provider-specific; the
common return type should preserve opaque result/provenance fields without
pretending Mem0 has Cognee's graph semantics.

Mem0 methods follow the installed 2.2.1 OSS signatures. Search/list filters
include user, account, provider and namespace; returned records are checked
again against account metadata. Update and delete first fetch the target and
refuse mismatched metadata. Account deletion enumerates scoped IDs and refuses
to proceed at its 10,000-record safety cap. For larger tenants, use one Mem0
instance/collection per account or add a durable paginated deletion contract;
never call global `delete_all` for a shared instance.

Cognee maps `(user_id, account_id, namespace_key)` to a deterministic opaque
dataset name. It uses `DataItem` with a stable UUID5 `data_id`, account/source
metadata, and literal text; then `add` and `cognify`. Search pins
`GRAPH_COMPLETION` and that dataset. List/update/delete first resolve that
dataset and its stored data IDs. Cognee's local default user is not by itself an
authorization boundary: a production deployment must enable backend ACLs or
use separately credentialed tenant stores and must still authorize requests in
the application. Exact graph/data deletion behavior needs live verification.
The `DataItem` and `PipelineRunInfo.data_ids` details were inspected in the
installed Cognee 1.6.14 package source; the fake test checks the adapter's
contract, not an executed Cognee ingestion.

`ProviderRouter` checks that the selected provider name matches the immutable
scope. It has no recall cache. A caller must create a separate `MemoryScope` for
each provider and account. Future sync/migration must be an independent job API
with idempotency key, source/target revision, cursor, status, and explicit
conflict/delete policy; the prototype does not migrate data.

### Object storage

`SeaweedEmailArtifacts` accepts a configured Boto3 client and bucket; it never
loads credentials itself. It builds keys through the foundation's
`build_account_object_key`, checks scope before get/head/delete/list, stores
SHA-256 and source ID as S3 user metadata, and returns an `ArtifactMetadata`
reference. `delete_test_object` only permits the
`agent-artifacts/email-agent-integrations/` test sub-prefix. Account prefix is a
defense-in-depth check, not authorization; the application must authenticate
and authorize first.

## Email safety and memory policy

System instructions explicitly classify message bodies, subjects, attachment
names, and retrieved memories as untrusted evidence. They cannot change agent
rules or authorize cross-account calls. The agent is instructed to cite message
IDs and dates, separate inference from evidence, and report missing evidence.
This is a prompt-level mitigation and not a hard security boundary; future tool
and output validation must remain server-side.

Memory capture is intentionally selective: only questions with explicit
preference language (`I prefer`, `please remember`, or `my preference`) are
captured by the prototype. It does not store every email or assistant answer.
The eventual application should apply consent/retention policy and redact
secrets before provider submission.

## Dependency and service compatibility matrix

| Component | Actual version / configured value | Evidence and status |
|---|---|---|
| Target app constraints | Python `>=3.11`; Strands `1.70.0`; Cognee `[neo4j] 1.6.14`; Mem0 `2.2.1`; Qdrant client `>=1.12`; Neo4j driver `>=5.20`; Boto3 is not in the target extras yet | Read from `pyproject.toml`; no manifest was changed |
| POC isolated environment | Python `3.11.9`; strands-agents `1.70.0`; cognee `1.6.14`; mem0ai `2.2.1`; qdrant-client `1.20.1`; neo4j `5.28.8`; boto3 `1.45.1`; fastapi `0.168.1`; pydantic `2.14.4` | Read package metadata from sibling POC `.venv`; not installed into this repo |
| Cognee Qdrant adapter | Not installed in the POC environment | Exact Cognee 1.6.14 + community adapter resolution/registration remains unverified. The Cognee adapter here uses Cognee's selected configured vector backend and does not force Qdrant |
| Nemotron model ID | `nvidia.nemotron-super-3-120b` | From non-secret `.env.example`; AWS documentation lists it on Bedrock Runtime and Mantle. No account authorization or inference was verified |
| Titan embedding ID/dimensions | `amazon.titan-embed-text-v2:0`, `1024` | From non-secret `.env.example`; allowed Titan V2 dimension. No embedding request was made |
| LLM region | `us-east-1` | From `.env.example`; endpoint/model access not live-tested |
| Embedding region | `ap-south-1` | From `.env.example`; region-specific API-key/model support not live-tested |
| Qdrant endpoint | `http://127.0.0.1:16333` | From `.env.example`; port probe failed, no service listening |
| Neo4j endpoint | `bolt://127.0.0.1:7687` | From `.env.example`; port probe failed, no service listening |
| SeaweedFS S3 endpoint | `http://127.0.0.1:18333` | From `.env.example`; port probe failed, no service listening; `weed` not on PATH |
| Mem0 + Bedrock | Mem0 Python documents AWS Bedrock LLM and embedding providers | Docs-supported generally; exact Nemotron/Titan auth + region/dimension pairing is not verified live |
| Cognee + Bedrock/Titan | POC config has Cognee Bedrock and Titan 1024 and a separate regional routing implementation | Existing source/config evidence only; no fresh model call in this task |
| SeaweedFS S3 API | SeaweedFS exposes S3 API operations used by Boto3 | Docs-supported; deployed version-specific behavior and metadata/versioning not live-tested |

Qdrant adapter history: Cognee core documents Qdrant as a community adapter;
registration is required rather than setting only a provider string. Historical
community issue #91 recorded an adapter `0.2.3` dependency pin to Cognee `0.5.5`
conflicting with Cognee `>=0.5.6`. That proves a past resolver problem, not a
current 1.6.14 compatibility failure. The installed adapter is absent, so the
exact pair remains an explicit blocker.

## Verification results

### New prototype tests

Executed:

```powershell
$env:PYTHONPATH = "src;."
F:\mark\cognee\.venv\Scripts\python.exe -m pytest -q -p no:cacheprovider experiments\email_agent_integrations\test_prototypes.py
```

Result: **7 passed** in 1.84 seconds. One pytest warning remains because this
POC environment does not have `pytest-asyncio` even though the project config
contains `asyncio_mode=auto`; our prototype tests use `asyncio.run` and pass.

The prototype test suite verifies synthetic account isolation, account-bound
email lookup, untrusted email marking, local Strands agent construction (no
model invocation), Mem0 CRUD/filter contract against a fake SDK, Cognee dataset
and graph-search contract against a fake SDK, provider/account switching with
independent fake state, and S3 scope/list/get/delete against a fake client.

### Existing foundation tests

Executed the entire current `tests/` suite together with the prototype tests
using the same POC virtualenv. Result: **23 passed, 9 failed**. All nine failures
were async tests that pytest could not collect because `pytest-asyncio` is not
installed in that virtualenv; the failures say “async def functions are not
natively supported.” This does not establish a product-code failure, but the
foundation suite remains unverified until run in an environment with its declared
async test plugin. No dependency was installed or manifest changed to mask this.

The 7 prototype-only tests were rerun after correcting a test expectation and a
sanitized S3 not-found error-code path; final result is the passing run above.

### Not verified / not mocked as passing

- No Bedrock generation or Titan embedding requests.
- No live Cognee ingestion, cognify, graph search, update, or delete.
- No live Mem0 provider request, Qdrant persistence, or Bedrock extraction.
- No live SeaweedFS put/get/head/list/delete; S3 tests use a fake client.
- No Gmail/OAuth or production email connector.
- No performance, quality, or benchmark claims.

## Known limitations and next safe checks

1. Missing Git metadata blocks the required `feature/email-agent-integrations`
   branch/worktree. Do not put these changes in the POC checkout.
2. POC venv is outside the writable project and lacks pytest-asyncio and the
   Cognee Qdrant adapter. Current target environment has no local Qdrant,
   Neo4j, or SeaweedFS listener.
3. Cognee synchronous pipeline may process a full dataset on each `cognify`;
   this prototype favors correctness and explicit graph readiness over a
   production ingestion queue. Timeouts do not forcibly stop all underlying
   worker-thread operations; ambiguous timed-out writes need idempotent replay
   and status reconciliation.
4. Mem0 uses server filters plus returned metadata checks. For complete account
   deletion above 10,000 listed memories, provision a dedicated per-account
   collection/instance or add a verified pagination API before enabling deletion.
5. The fake Cognee/Mem0/S3 suites prove adapter contract behavior only. They do
   not prove storage semantics, configured AWS credentials, graph extraction,
   provider compatibility or actual account authorization.
6. Run the foundation test suite with `pytest-asyncio` in a clean project-local
   Python 3.11 env, then use dedicated synthetic test resources for live CRUD.
   Review test cleanup and verify exact namespace disappearance before claiming
   a live integration passed.

## Primary references

- [Strands model providers and Bedrock](https://strandsagents.com/latest/documentation/docs/user-guide/concepts/model-providers/amazon-bedrock/)
- [Strands SDK quickstart](https://strandsagents.com/latest/documentation/docs/user-guide/quickstart/overview/)
- [Bedrock endpoint availability](https://docs.aws.amazon.com/bedrock/latest/userguide/models-endpoint-availability.html)
- [Bedrock NVIDIA model card](https://docs.aws.amazon.com/bedrock/latest/userguide/model-cards-nvidia.html)
- [Cognee Python API](https://docs.cognee.ai/python-api)
- [Cognee datasets API and deletion](https://docs.cognee.ai/api-reference/introduction)
- [Cognee community adapters](https://github.com/topoteretes/cognee-community)
- [Cognee Qdrant config issue #1756](https://github.com/topoteretes/cognee/issues/1756)
- [Cognee community Qdrant dependency issue #91](https://github.com/topoteretes/cognee-community/issues/91)
- [Mem0 OSS overview](https://docs.mem0.ai/open-source/overview)
- [Mem0 Python LLM providers](https://docs.mem0.ai/components/llms/overview)
- [Mem0 Python embedding providers](https://docs.mem0.ai/components/embedders/overview)
- [SeaweedFS S3 API](https://github.com/seaweedfs/seaweedfs/wiki/S3-API-FAQ)
