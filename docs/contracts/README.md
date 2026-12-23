# Integration Contracts (Step 1A)

This directory defines the stable service contracts between the application foundation (`src/app/`) and the external integration prototypes being developed independently by Codex (Strands Agents, Cognee, Mem0, SeaweedFS) and future OAuth email connectors (Gmail, Outlook).

## Core Security & Isolation Rules

1. **Validated scope on every call:** Every operation touching private data MUST receive an authenticated `user_id` (via `Authorization: Bearer <token>`) and a server-verified `(user_id, account_id)` scope. Never trust an `account_id` supplied by the frontend without verifying ownership via `AccountService.get_account(user_id=..., account_id=...)`.
2. **Immutable internal IDs:** Use `user_id` and `account_id` UUIDs as identity keys — never email addresses alone.
3. **No competing production adapters:** Step 1A uses mocks and contract stubs only. Production Strands, Cognee, Mem0, and SeaweedFS adapters plug into these contracts in Step 2.
4. **Read-only email access:** Email connectors in Step 1A are strictly read-only (`gmail.readonly` minimum scope) and never send, delete, archive, or modify external emails.

## Single-Active-Gmail Cleanup Order (Coordinated with Codex)

When replacing an active Gmail account with a different account, the backend enforces this strict order before activating the new workspace:

1. Verify the new account identity (`users/me/profile`).
2. Require explicit user confirmation (`confirm_clear=True`).
3. Cancel and invalidate all background jobs belonging to the previous account.
4. Clear memory namespaces (`MemoryLifecycleService.clear_account_memories`), object storage prefixes (`ObjectStorageProvider.delete_account_prefix`), and local SQLite metadata (`emails`, `threads`, `attachments`, `checkpoints`, `sessions`, `messages`, `oauth_tokens`).
5. Activate the new account workspace **only if cleanup succeeds**. If cleanup fails, block activation until resolved.

## Contracts

- [Agent Service Contract](agent-service.md)
- [Memory Service Contract](memory-service.md)
- [Object Storage Service Contract](object-storage-service.md)
- [Email Connector Service Contract](email-connector-service.md)
- [Provider Lifecycle Barrier Contract](provider-lifecycle.md)
- [Tasks, MIME Content & Automatic Sync Contract](tasks-and-sync.md)
