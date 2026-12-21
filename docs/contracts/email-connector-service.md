# Email Connector Service Contract

**Owner modules:** `src/app/email/base.py` (`EmailConnector`), `src/app/email/sync.py` (`EmailSyncService`)
**Initial target:** Gmail OAuth2 (`https://www.googleapis.com/auth/gmail.readonly`), extensible to Outlook/IMAP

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

## Gmail OAuth2 Setup Requirements (Deferred)

To enable `GmailOAuthConnectorStub` in a later phase, configure:

- `GMAIL_CLIENT_ID`
- `GMAIL_CLIENT_SECRET`
- `GMAIL_REDIRECT_URI`

Without these values, the application falls back to `MockEmailConnector` (`mock_gmail`) without blocking development.
