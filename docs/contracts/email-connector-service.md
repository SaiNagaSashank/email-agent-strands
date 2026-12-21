# Email Connector Service Contract

**Owner modules:** `src/app/email/base.py` (`EmailConnector`), `src/app/email/gmail.py` (`GmailOAuthConnector`), `src/app/email/sync.py` (`EmailSyncService`)
**Initial target:** Gmail OAuth2 (`https://www.googleapis.com/auth/gmail.readonly`), extensible to Outlook/IMAP

## Authentication & Token Security

- User API requests must authenticate with `Authorization: Bearer <token>` (verified by `AuthSessionService`). Bare `X-User-Id` headers are rejected.
- OAuth2 `state` tokens are generated and validated server-side with single-use expiry.
- Gmail `access_token` and `refresh_token` are encrypted at rest via `TokenCipher` (`cryptography.fernet.Fernet` keyed by `APP_SECRET_KEY`) and never returned in API responses or logs.

## Read-Only Guarantee (Step 1A)

Connectors in Step 1A MUST be strictly read-only:

- Minimum OAuth scope: `https://www.googleapis.com/auth/gmail.readonly`
- Never send, delete, archive, label, or modify external emails.
- Clearing application data removes only local cached threads, emails, attachments, and checkpoints — never source emails on the provider.

## Required Operations

- `authorize_account(*, user_id, account_id, auth_code=None) -> dict[str, object]`
- `disconnect_account(*, user_id, account_id) -> None`
- `list_emails(*, user_id, account_id, limit=50) -> list[ConnectorEmailPayload]`
- `get_email(*, user_id, account_id, external_message_id) -> ConnectorEmailPayload`
- `get_thread(*, user_id, account_id, external_thread_id) -> ConnectorThreadPayload`
- `search_emails(*, user_id, account_id, query, limit=25) -> list[ConnectorEmailPayload]`
- `get_attachment(*, user_id, account_id, external_message_id, external_attachment_id) -> ConnectorAttachmentPayload`
- `sync_incremental(*, user_id, account_id, cursor=None) -> ConnectorSyncBatch`

## Gmail OAuth2 Setup Requirements

To enable live Google OAuth in `GmailOAuthConnector`, configure:

- `GMAIL_CLIENT_ID`
- `GMAIL_CLIENT_SECRET`
- `GMAIL_REDIRECT_URI` (default: `http://127.0.0.1:5173/oauth/gmail/callback`)
- `APP_SECRET_KEY` (32+ char secret for Fernet token encryption at rest)

Without Google OAuth credentials, `GET /api/v1/email/connectors` reports `gmail_oauth_configured: false` and `POST /api/v1/email/gmail/authorize` returns `503` while `MockEmailConnector` (`mock_gmail`) remains active.
