# Integration Contracts (Step 1A)

This directory defines the stable service contracts between the application foundation (`src/app/`) and the external integration prototypes being developed independently by Codex (Strands Agents, Cognee, Mem0, SeaweedFS) and future OAuth email connectors (Gmail, Outlook).

## Core Security & Isolation Rules

1. **Validated scope on every call:** Every operation touching private data MUST receive an authenticated `user_id` (via `Authorization: Bearer <token>`) and a server-verified `(user_id, account_id)` scope. Never trust an `account_id` supplied by the frontend without verifying ownership via `AccountService.get_account(user_id=..., account_id=...)`.
2. **Immutable internal IDs:** Use `user_id` and `account_id` UUIDs as identity keys — never email addresses alone.
3. **No competing production adapters:** Step 1A uses mocks and contract stubs only. Production Strands, Cognee, Mem0, and SeaweedFS adapters plug into these contracts in Step 2.
4. **Read-only email access:** Email connectors in Step 1A are strictly read-only (`gmail.readonly` minimum scope) and never send, delete, archive, or modify external emails.

## Contracts

- [Agent Service Contract](agent-service.md)
- [Memory Service Contract](memory-service.md)
- [Object Storage Service Contract](object-storage-service.md)
- [Email Connector Service Contract](email-connector-service.md)
