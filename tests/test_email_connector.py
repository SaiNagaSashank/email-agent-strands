"""Email connector interface, mock connector, and Gmail OAuth stub tests."""

from __future__ import annotations

import pytest

from app.email.gmail_stub import GmailOAuthConnectorStub
from app.email.mock import MockEmailConnector
from app.errors import ProviderUnavailableError


async def test_mock_email_connector_is_read_only_and_account_isolated() -> None:
    connector = MockEmailConnector()
    assert connector.capabilities.read_only is True
    assert connector.capabilities.is_mock is True

    batch_a = await connector.sync_incremental(user_id="usr_1", account_id="acct_aaa111")
    batch_b = await connector.sync_incremental(user_id="usr_1", account_id="acct_bbb222")
    assert len(batch_a.threads) == 2
    assert len(batch_b.threads) == 2
    assert batch_a.threads[0].external_thread_id != batch_b.threads[0].external_thread_id

    hits_a = await connector.search_emails(
        user_id="usr_1", account_id="acct_aaa111", query="Nemotron"
    )
    assert len(hits_a) >= 1
    att = await connector.get_attachment(
        user_id="usr_1",
        account_id="acct_aaa111",
        external_message_id=hits_a[0].external_message_id,
        external_attachment_id=hits_a[0].attachments[0].external_attachment_id,
    )
    assert b"Account isolation verified" in att.content_bytes


async def test_gmail_oauth_stub_uses_readonly_scope_and_fails_safely() -> None:
    stub = GmailOAuthConnectorStub()
    assert stub.capabilities.read_only is True
    assert stub.capabilities.required_scopes == [
        "https://www.googleapis.com/auth/gmail.readonly"
    ]
    assert stub.is_configured() is False

    with pytest.raises(ProviderUnavailableError):
        await stub.list_emails(user_id="usr_1", account_id="acct_1")
