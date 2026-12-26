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

## Synthetic benchmark on the development Windows host

Executed against real Cognee 1.6.14, Ladybug, LanceDB, Bedrock Nano and Titan,
using isolated temporary directories and synthetic email-like records. Each
size was run once. Startup is shown separately and is excluded from indexed
throughput.

| Batch | Startup (s) | Batch (s) | Emails/min | Records | Retrieval |
| ---: | ---: | ---: | ---: | ---: | --- |
| 3 | 59.59 | 53.01 | 3.40 | 3 | Confirmed |
| 5 | 28.72 | 26.85 | 11.17 | 5 | Confirmed |
| 10 | 32.44 | 78.58 | 7.64 | 10 | Confirmed |

The observed 5-email batch was fastest in this single sample. A 429 occurred
during the 5/10-email runs and the live Cognee workflow completed using the
other region. These three observations are not repeated or load-test evidence;
they do not establish sustainable throughput or a 2x improvement over the
previous implementation. Batch size 5 is selected only when adaptive routing
is enabled; the prior batch size 3 remains selected when it is disabled.

Four additional live routed Titan requests completed across both actual
regions: three in Mumbai and one in Virginia, all returning 1024-dimensional
vectors. A separate seven-text compatibility run measured minimum
cross-region cosine 1.0 with identical synthetic nearest-neighbor rankings.
An actual Mem0 synthetic add/search run succeeded using the routed Nano/Titan
clients; its controller recorded two Mumbai embedding requests, one Virginia
embedding request, and one Nano extraction request, all successful. On a
separate five-email synthetic extraction set, Nano and Super each emitted valid
JSON and contained all 18 labeled facts; a second five-case deadline/owner
check was 5/5 for both. The five-call fact run used 429 input / 409 output
tokens with Nano and 429 input / 368 output tokens with Super. This small
synthetic sample found no fact or task-score regression, but it is not broad
quality evidence and token counts are not cost estimates. No real Gmail content
was processed.

## Limitations

- The benchmark has one run per batch size and no before/after baseline under
  an identical workload. No 2x throughput claim is made.
- Token consumption, model cost and assistant latency under concurrent indexing
  were not measured here.
- Extraction quality comparison against Super 120B needs a larger labeled
  synthetic corpus. The feature flag must remain off for existing Gmail
  accounts until that acceptance is complete.
- Bedrock quotas remain account-level external limits. The controller reduces
  retries and routes around observed throttling but cannot guarantee capacity.
- Task extraction in the current application is deterministic and local, so it
  has no LLM call to route to Nano.

## Verification command

From the feature worktree, with the authorized development `.env` available:

```powershell
$env:PYTHONPATH = (Get-Location).Path + '\src'
python experiments\adaptive_bedrock\benchmark_synthetic_batches.py F:\mark\strands\.env
Remove-Item Env:PYTHONPATH
```

The script prints model/region endpoint identifiers and counts only. It never
prints credential values, and it deletes each isolated provider tree only after
the managed worker confirms shutdown.
