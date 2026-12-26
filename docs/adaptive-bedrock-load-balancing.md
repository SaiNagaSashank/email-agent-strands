# Adaptive Bedrock routing

The routing flag is `BEDROCK_LOAD_BALANCING_ENABLED`. It defaults to `false`
so deployments without the additional regional credentials retain the existing
single-endpoint behavior. When enabled, application startup makes a synthetic
Titan compatibility probe before provider startup or vector writes. The probe
checks output dimensions and finite values for seven fixed synthetic texts,
then checks cosine similarity and nearest-neighbor ranking consistency across
the two endpoints. A failed or throttled probe prevents provider startup.

## Workload routing

| Call path | Route when enabled | Priority |
| --- | --- | --- |
| Strands chat and complex reasoning | Existing Super 120B model and region | Interactive |
| Cognee extraction | Nano 30B in Mumbai; one bounded Super fallback for non-throttle errors or invalid empty output | Background unless request context is interactive |
| Mem0 extraction | Nano 30B in Mumbai; Super fallback only after bounded invalid-JSON retries | Background |
| Titan embeddings | Matching V2 model in Mumbai or Virginia | Search/update calls interactive; ingestion calls background |
| Task extraction | Existing local deterministic parser; no Bedrock request exists in the current implementation | Local |

Cognee, Mem0, and Strands share a SQLite-backed request controller. It stores
only model/region endpoint identifiers, capacity, in-flight counts, latency,
throttle timestamps and request totals. Bearer keys stay in the owning process
and are not stored in the controller database. Boto clients are endpoint
specific and use their own bearer auth hook; LiteLLM receives the key per call.

The controller scores eligible endpoints by in-flight capacity, latency EWMA,
recent throttles and cooldown. A 429 lowers endpoint concurrency, observes a
numeric `Retry-After` when present, applies jittered exponential cooldown, and
allows a healthy alternate endpoint to accept the request. Successes recover
capacity gradually. If no endpoint is ready, the request returns a retryable
deferred failure; the ingestion ledger remains responsible for resuming work.
Interactive waiters take precedence over queued background work.

Additional Titan regions can be supplied without code changes using
`BEDROCK_ADDITIONAL_EMBEDDING_ENDPOINTS`, a JSON array of objects with the same
model ID and distinct region/key pairs, for example:

```dotenv
BEDROCK_ADDITIONAL_EMBEDDING_ENDPOINTS=[{"model":"amazon.titan-embed-text-v2:0","region":"eu-west-1","api_key":"<regional-key>"}]
```

The full value is stored as a secret setting. Health summaries expose only the
endpoint count. Startup's synthetic compatibility probe covers the configured
regions before vector writes.

## Matched live synthetic benchmark

Executed on Windows with the project's Python 3.11 environment, Cognee 1.6.14,
Ladybug, LanceDB and real Bedrock endpoints. Each mode received two matched
five-record synthetic batches in alternating ABBA order. Provider startup was
excluded from ingestion duration. The controller recorded request attempts,
successes and throttling; `request_attempts - successes` is the number of
controller-observed throttles for these runs.

| Mode | Batch durations (s) | Mean (s) | Aggregate emails/min | Requests | Throttled attempts | Retrieval |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Legacy, one embedding region and Super | 89.222, 78.368 | 83.795 | 3.57 | 238 | 124 (52.1%) | 2/2 confirmed |
| Adaptive, Nano extraction and two Titan regions | 35.995, 38.675 | 37.335 | 8.04 | 128 | 9 (7.0%) | 2/2 confirmed |

In this run adaptive throughput was about 2.25x the legacy rate (about 125%
higher), with about 55% lower mean batch duration. Adaptive routing still saw
429s. Excluding the one post-batch retrieval embedding per repetition, its
Titan ingestion requests distributed 50 attempts to Mumbai and 68 to Virginia;
legacy sent all 228 Titan ingestion attempts to Mumbai. Adaptive made 10 Nano extraction
requests; legacy made 10 Super extraction requests. Cognee's own bounded retry
decorators remain visible in end-to-end latency after the controller has
deferred a throttled request. These four batches are too small to estimate
sustainable capacity or tail latency, and service quota or warm-up changes
could materially change the result.

Four additional live routed Titan requests completed across both actual
regions: three in Mumbai and one in Virginia, all returning 1024-dimensional
vectors. A separate seven-text compatibility run measured minimum
cross-region cosine 1.0 with identical synthetic nearest-neighbor rankings.
An actual Mem0 synthetic add/search run succeeded using the routed Nano/Titan
clients. In the expanded five-case extraction check, both models returned valid
JSON for all five synthetic emails. Nano matched 23/26 labeled terms (88.5%),
mean model latency 858 ms, and mean input-plus-output usage 280 tokens. Super
matched 22/26 (84.6%) at 1,598 ms and 269 tokens. The samples covered separate
deadlines, commitments, named entities and ownership, dependencies, technical
details, and a meeting/action. This keyword-based score is a narrow indicator;
it does not establish semantic equivalence or production quality. No actual
Gmail content was used.

## Interactive work during indexing

An isolated live run used actual Cognee 1.6.14/LanceDB/Ladybug, embedded
Qdrant through Mem0, Strands, Titan and Bedrock with two synthetic email
records. Cognee indexed both records while a Strands assistant request streamed
and a Mem0 retrieval ran concurrently. The assistant produced one text chunk
with first delta at 1,975 ms; the Mem0 retrieval returned one result in 410 ms.
The controller recorded no throttling in this small run across routed Nano,
Super and Titan calls in Mumbai and Virginia. This shows the exercised path
remained responsive for this tiny batch, not an application-level p95 guarantee
under sustained load. The provider worker closed cleanly at the end.

## Limitations

- The matched benchmark has two repetitions per mode only. The observed
  throughput improvement is not a sustainable or tail-latency guarantee.
- Token consumption and assistant latency need a larger, sustained concurrent
  application workload before p95 responsiveness can be accepted.
- Extraction quality was measured on five synthetic cases with a simple
  expected-term metric; a broader labeled corpus is still required.
- Bedrock quotas remain account-level external limits. The controller reduces
  retries and routes around observed throttling but cannot guarantee capacity.
- Task extraction in the current application is deterministic and local, so it
  has no LLM call to route to Nano.
- The original configuration remains immediately available by setting
  `BEDROCK_LOAD_BALANCING_ENABLED=false`; adaptive routing stays disabled by
  default until deployment acceptance.

## Verification command

From the feature worktree, with the authorized development `.env` available:

```powershell
$env:PYTHONPATH = (Get-Location).Path + '\src'
python experiments\adaptive_bedrock\benchmark_synthetic_batches.py F:\mark\strands\.env $env:TEMP\adaptive-benchmark.json
python experiments\adaptive_bedrock\compare_extraction_quality.py F:\mark\strands\.env $env:TEMP\adaptive-quality.json
python experiments\adaptive_bedrock\verify_interactive_during_indexing.py F:\mark\strands\.env
Remove-Item Env:PYTHONPATH
```

The script prints model/region endpoint identifiers and counts only. It never
prints credential values, and it deletes each isolated provider tree only after
the managed worker confirms shutdown.
