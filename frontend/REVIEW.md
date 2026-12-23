# Strands interface handoff

Base `c91687c3feac592d6fec4a1a61f7628b440f99a1`. Only the frontend changed. In frontend run `npm.cmd ci`, `npm.cmd run build`, then `node review.mjs` with Microsoft Edge installed. The script starts Vite preview on loopback port 14982, intercepts API requests, blocks external traffic, and writes synthetic screenshots to review/. Run `npm.cmd run dev` for interactive use with your local backend.

## Integration with Antigravity

Keep Antigravity's backend and API client changes. App.tsx now composes the shell. Port concurrent changes to initialization, session lifecycle, sync and stream callbacks from the previous App.tsx to useWorkspace.tsx. Keep the stream abort controller, account and selection revisions, pending submission check, terminal done handling and restored consent readback. Reconcile any new event names in Assistant.tsx. Mail.tsx handles debounced account searches and local pages of 30 returned conversations. Tools.tsx contains account, provider and archive controls. Keep the base sessionStorage key and OAuth redirect route. Run the synthetic review again after integration, then verify the actual session, source IDs and stream cancellation against the integrated services.

## Contract requests

- The Gmail connector's _extract_body_and_attachments walks plain parts only. HTML-only mail falls back to the snippet. Please expose optional body_html on thread detail messages alongside body_text. Select the intended display alternative from multipart/alternative, exclude attached messages and unrelated parts, and decode the declared charset on the backend. No MIME inference is performed in React. The browser fixture supplies both alternatives directly. Inline cid resources would need a scoped attachment mapping. The reader allows raster data images, removes sender CSS and forms, and requires opt-in per message for remote images. External links open separately.
- Thread summaries have participants but no definitive sender, unread or attachment flags. The list uses the first participant until message metadata is available. Add summary fields for reliable badges without fetching every thread. Search filters apply only to returned messages. Server pagination would need cursors.
- Preserve internal and external thread and message IDs for citations. Preview is limited to preview_text. Coverage uses available and processed independently. Health is a point-in-time report. No graph query or hybrid retrieval endpoint is assumed.
- The Edge fixture exercises client behavior with synthetic event frames. It does not verify upstream latency, Gmail OAuth, provider durability or real email delivery. Automated axe checks cover both inbox themes only.
