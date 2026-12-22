# Provider Fix Review

This branch fixes provider configuration and adapter behavior on top of
`0c3d9ea`. It does not change application workspace coordination or ingestion
orchestration.

## Bedrock configuration

The standalone Cognee verification supplied `AWS_BEARER_TOKEN_BEDROCK` as
`LLM_API_KEY`, set `LLM_ARGS` with the LLM region, and separately supplied
`EMBEDDING_API_KEY` for Titan. The app previously omitted `LLM_API_KEY` and
`LLM_ARGS`, so Cognee's LiteLLM LLM request failed authentication while the
independently configured Titan request succeeded. The adapter now receives the
existing bearer token from `Settings`, isolates Cognee's `.env` lookup below
`COGNEE_DATA_ROOT`, and applies the LLM and embedding regions separately.
Titan's LiteLLM call is explicitly routed to the configured embedding region;
otherwise it inherits the LLM's `AWS_DEFAULT_REGION`.

Strands' `BedrockModel` uses botocore credential resolution. In live mode the
app now exports the configured bearer token and region to the same process
before constructing the model. No token values are logged or written into the
Cognee `.env` file.

## Mem0 readiness and extraction

Mem0 readiness checks `collection_exists` for the configured embedded Qdrant
collection. This is scoped to one collection and does not read memory records.
Malformed Mem0 JSON is validated before Mem0 can write extracted facts. The
provider retries malformed structured output at most three times; an exhausted
extraction raises `RetryableMemoryProviderError` (`retryable = True`). Auth,
access, unsupported-model, and validation failures are classified as
`PermanentMemoryProviderError` (`retryable = False`). On downstream exceptions,
the adapter checks the stable source ID before returning a retryable error so a
partially completed write cannot be blindly duplicated.

## Native SeaweedFS

The verified SeaweedFS 4.57 executable was present only in an ignored
`.tools/native/` directory in a different worktree, so it was not visible in a
fresh checkout. The repository's native installer places `weed.exe` under
`.tools/native/seaweedfs/`; no Docker is required. The native start script also
clears the inherited `debug=release` value before launching `weed` (SeaweedFS
expects a boolean there). For custom S3 identity JSON, write UTF-8 without a
BOM. The S3 endpoint and bucket supplied to the app must match that service.

Live review used a newly generated S3 identity, a new bucket, loopback ports
22333/22080/22888/22334, and a new data directory under the worktree's ignored
`data/native/provider-fix-live/`. Existing SeaweedFS directories were not
opened or changed.

## Retry contract

Provider errors expose a boolean `retryable` attribute. Application ingestion
should mark a source complete only after a successful provider receipt, retry
only errors whose `retryable` value is true, and use the stable email/artifact
source ID on each attempt. Provider writes still need Antigravity's application
workspace generation/fencing contract; this branch intentionally adds no
second workspace coordinator.
