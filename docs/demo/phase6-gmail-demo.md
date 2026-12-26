# Phase 6 controlled Gmail demonstration

## Safety and scope

The launcher sets `ALLOW_LIVE_LLM_FOR_GMAIL=false` for its backend process and does not change `.env`, stored OAuth credentials, or any account consent record. A newly created workspace starts with Bedrock Gmail authorization off. Keep the UI authorization checkbox off during preparation. Gmail sync and memory extraction must not be started against live Gmail data until the user explicitly authorizes external processing.

Use synthetic email data for all preparation scenarios. Do not use mock-looking account labels for a connected Gmail account; the UI now shows the agent provider mode and opens cited source emails from chat.

## Windows setup

From `F:\mark\strands\.worktrees\gmail-demo-preparation` in PowerShell:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[native-live]"
Set-Location frontend
npm.cmd install
Set-Location ..
```

Configure the existing local `.env` manually. The launcher never writes it. Required settings are:

```text
APP_SECRET_KEY=<existing local random secret, at least 32 characters>
GMAIL_CLIENT_ID=<configured OAuth client>
GMAIL_CLIENT_SECRET=<configured OAuth secret>
GMAIL_REDIRECT_URI=http://127.0.0.1:5173/oauth/gmail/callback
AGENT_PROVIDER_MODE=live
MEMORY_PROVIDER_MODE=live
OBJECT_STORAGE_MODE=live
OBJECT_STORAGE_PROVIDER=seaweedfs
DEFAULT_MEMORY_PROVIDER=cognee
SEAWEEDFS_S3_ENDPOINT=http://127.0.0.1:18333
SEAWEEDFS_ACCESS_KEY=<local SeaweedFS access key>
SEAWEEDFS_SECRET_KEY=<local SeaweedFS secret key>
ALLOW_LIVE_LLM_FOR_GMAIL=false
UVICORN_WORKERS=1
```

Do not paste credentials into a terminal command or commit `.env`. For this branch, the launcher uses the isolated `strands-gmail-demo` bucket and `data/demo/` SeaweedFS store. It finds `weed.exe` under `.tools/native/seaweedfs/weed.exe` or accepts `SEAWEEDFS_WEED_EXE` pointing to the verified native executable.

Start and stop:

```powershell
.\scripts\demo\Start-EmailAgentDemo.ps1
# Open http://127.0.0.1:5173
.\scripts\demo\Stop-EmailAgentDemo.ps1
```

The scripts check Python configuration, package consistency, frontend dependencies, provider readiness, service health, and port ownership. They start one FastAPI worker; Cognee’s managed subprocess is owned and stopped by FastAPI’s lifespan shutdown. A port occupied by an untracked process is left untouched. Stop requests are graceful; on timeout, the script preserves the PID marker and data rather than force-killing a process.

Launcher status output contains no credential values. Child output is written locally under `data/demo/logs/`; application structured logs apply the app’s secret redaction. Review and scrub those files before sharing diagnostics. Credentials used by the local S3 service are written to `data/demo/private/seaweedfs-s3.json` with current-user-only ACLs.

## Demonstration checklist

Before each scenario, verify the header shows the intended account mode, the provider status panel shows live and ready, the workspace is active, and the Bedrock Gmail authorization checkbox is off unless the user has explicitly approved external processing.

1. **Email search:** sync the synthetic account incrementally; search a unique subject, sender, and phrase; verify returned messages belong to the active account.
2. **Email summary:** with synthetic content and explicit external-processing approval, ask for a short summary; confirm the response cites the source email and that clicking the citation opens the source thread.
3. **Conversation reasoning:** ask a question spanning multiple messages in one synthetic thread; check that the answer distinguishes sender/date and cites each supporting source.
4. **Attachment retrieval:** open a synthetic text attachment from its email, inspect the preview and confirm the attachment is scoped to that account.
5. **Cognee retrieval:** select Cognee, ingest the synthetic batch, then ask a question about a relationship represented across messages; verify the answer and source references.
6. **Mem0 retrieval:** switch to Mem0, check its coverage and pending/failed counts, backfill the synthetic messages, and query a fact; ensure the UI reports incomplete coverage rather than implying data was merged.
7. **Provider switching:** switch Cognee → Mem0 → Cognee; confirm each provider keeps its independent state and the selected provider is shown in the session.
8. **Archive and restore:** archive the synthetic account, inspect operation stage/status, restore it, and verify messages, conversation, provider memories, attachments, and sync checkpoint. Confirm the restored workspace remains active and consent is still off.
9. **Failure messaging:** use an isolated disposable environment to stop a provider or interrupt an archive; confirm the UI shows a failed/recovery state and does not present a partial workspace as active.

## Remaining limitations

- No live Gmail sync or external AI call was run during preparation.
- Gmail OAuth and Bedrock availability depend on the user’s existing local configuration and network authorization.
- The UI’s existing memory explorer and coverage views are usable, but provider-specific graph visualization is out of scope.
- The startup scripts were added for native Windows only and currently use the documented local ports. SeaweedFS persists under `data/demo/`; do not point that path at historical storage.
- Child log files can contain operational context beyond the launcher’s sanitized status messages. Scrub them before sharing.
