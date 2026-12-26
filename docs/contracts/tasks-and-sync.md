# Tasks, Deadlines, MIME Content & Automatic Sync API Contract

**Owner:** Application Backend (`SyncScheduler`, `TaskExtractionService`, `GmailOAuthConnector`)  
**Consumers:** React Frontend & Codex Integration Modules

All endpoints require `Authorization: Bearer <token>` and `X-Account-Id: <account_id>` headers, validated server-side via `require_account_scope`.

## 1. Automatic Background Synchronization

- `POST /api/v1/email/sync?background=true&batch_size=...`: Runs an immediate raw sync batch and ensures the backend `SyncScheduler` continues through `initial_100 -> recent_30d -> historical` and incremental polling automatically.
- `POST /api/v1/email/sync/pause`: Cancels active scheduler loop for the account and persists `paused=true` on `EmailSyncCheckpoint`.
- `POST /api/v1/email/sync/resume`: Clears `paused`, wakes the scheduler, and resumes from the last committed checkpoint without duplicating emails.
- `POST /api/v1/email/sync/retry`: Resets `consecutive_failures` / `next_retry_at` and triggers an immediate retry.
- `GET /api/v1/email/sync-status`: Returns `{ account_id, checkpoint, scheduler }` where `scheduler` includes `{ scheduler_running, paused, consecutive_failures, next_retry_at, last_error }`.

### Raw Sync vs. Memory Indexing Separation
- Raw email synchronization (`ingest_memories=False`) persists threads, messages, MIME bodies, attachments, and checkpoints without waiting on Cognee/Mem0.
- Local email search (`GET /api/v1/email/messages`, deterministic lookup) remains immediately responsive during ingestion.
- Background memory indexing runs separately for the account's selected `active_memory_provider` only, and only when explicit AI processing consent is present.

## 2. Parsed MIME Email Content

- `EmailMessage` (`GET /api/v1/email/threads/{thread_id}`, `GET /api/v1/email/messages`) includes:
  - `body_text: str` (clean readable plain text with huge raw tracking URLs shortened)
  - `body_html: str | None` (available sanitized MIME HTML part; `null` for legacy rows without requiring full resynchronization)

## 3. Tasks & Deadlines API (`/api/v1/tasks`)

- `GET /api/v1/tasks?status=&priority=&due_from=&due_to=`: Lists account-scoped tasks; supports calendar date-range queries via ISO-8601 `due_from` / `due_to`.
- `POST /api/v1/tasks`: Manually create a task (`title`, `description`, `due_at`, `due_timezone`, `priority`, optional `source_email_id`/`source_thread_id`).
- `PATCH /api/v1/tasks/{task_id}`: Edit fields, mark `completed`, or mark `dismissed`.
- `DELETE /api/v1/tasks/{task_id}`: Permanently delete a task in account scope.
- `GET /api/v1/tasks/extraction-status`: Returns incremental `TaskExtractionStatus` (`processed_count`, `extracted_count`, `skipped_count`, `failed_count`, `status`, `last_processed_email_at`).
- `POST /api/v1/tasks/extract`: Enqueues an incremental background task extraction job.

## 4. Safety & Snapshot Guarantees
- Task extraction never invents deadlines, filters marketing CTAs, deduplicates across threads, and never marks tasks completed merely from reading an email.
- `email_tasks` and `task_extraction_checkpoints` are included in account-scoped snapshot archive, restore, and permanent account deletion.
