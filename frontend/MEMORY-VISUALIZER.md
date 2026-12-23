# Memory Visualizer integration

This frontend uses the existing authenticated GET /api/v1/memory/items with the selected account header, provider name and default maximum of 100. It loads only on entry, refresh or scope change. Leaving aborts the browser request. Server cancellation and query cost are backend concerns. The canvas uses neither search nor generation.

Each record belongs to one group based on an explicit category field, sender or first tag. Missing fields have a separate bucket. Percentages divide group size by all returned records, including those on other canvas pages. The first returned item supplies the preview. Colors and curves encode visual membership only. Sender and tag groups are not inferred semantic clusters. Cognee currently lists source records. It does not return graph entities here.

Select a group to center it, then select a memory and follow its scoped thread reference. The reader supports attachment preview. Click the center to return or collapse. Drag the background or cards, scroll to zoom or use arrows, +, - and 0 with canvas focus. Layout changes are temporary.

## Handoff after performance stabilization

Keep Antigravity's app and streaming changes. Integrate the lazy page and navigation in App.tsx and forward the optional AbortSignal in listMemoryItems. Preserve authenticated user, account, active provider and workspace generation checks in the backend. Do not expose database handles or use model calls on view.

Requested read-only contracts, pending agreement with Antigravity:

- Aggregate overview with provider total, stable group IDs, counts, grouping method, bounded previews and a continuation cursor for members. Include provider-issued semantic cluster IDs and labels where available. Use a consistent revision across pages. Only label counts account-wide with this contract.
- Cognee only, return bounded one-hop pages with entity IDs, labels, edge IDs, source and target IDs, predicates and supporting source references. Return authorized nodes only. Render directed factual edges separately from visual group lines.
- Both providers, return a deterministic bounded sample of precomputed 2D coordinates, memory IDs, projection method, sample size, population and optional cluster memberships. Do not send raw embeddings. Label proximity as similarity only.
- Reject stale generations, cross-account source IDs and requests during restore. Disable unavailable modes until the contracts exist. Provide internal email and thread IDs for each source along with permitted attachment IDs.

Run the synthetic Edge exercise from REVIEW.md after building. Fixtures in review.mjs are confined to intercepted test requests.
