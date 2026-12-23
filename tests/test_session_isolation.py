"""Session and message isolation tests across users and accounts."""

from __future__ import annotations

import pytest

from app.api.deps import AppContainer
from app.errors import AccountInactiveError, NotFoundError
from app.models.session import MessageRole


def test_cross_account_and_cross_user_session_access_blocked(container: AppContainer) -> None:
    user_1 = container.accounts.create_user(display_name="User 1")
    user_2 = container.accounts.create_user(display_name="User 2")

    acct_1a = container.accounts.connect_account(user_id=user_1.user_id, display_label="1A")
    acct_1b = container.accounts.connect_account(user_id=user_1.user_id, display_label="1B")
    acct_2 = container.accounts.connect_account(user_id=user_2.user_id, display_label="2")

    sess_1a = container.sessions.create_session(
        user_id=user_1.user_id, account_id=acct_1a.account_id, title="Private 1A"
    )
    container.sessions.add_message(
        user_id=user_1.user_id,
        account_id=acct_1a.account_id,
        session_id=sess_1a.session_id,
        role=MessageRole.USER,
        content="Confidential",
    )

    # Same user, different account cannot read or append
    with pytest.raises(NotFoundError):
        container.sessions.get_session(
            user_id=user_1.user_id,
            account_id=acct_1b.account_id,
            session_id=sess_1a.session_id,
        )
    with pytest.raises(NotFoundError):
        container.sessions.list_messages(
            user_id=user_1.user_id,
            account_id=acct_1b.account_id,
            session_id=sess_1a.session_id,
        )
    with pytest.raises(NotFoundError):
        container.sessions.add_message(
            user_id=user_1.user_id,
            account_id=acct_1b.account_id,
            session_id=sess_1a.session_id,
            role=MessageRole.USER,
            content="Injected",
        )

    # Different user cannot read even if supplying acct_1a.account_id
    with pytest.raises(NotFoundError):
        container.sessions.get_session(
            user_id=user_2.user_id,
            account_id=acct_1a.account_id,
            session_id=sess_1a.session_id,
        )
    assert container.sessions.list_sessions(user_id=user_2.user_id, account_id=acct_2.account_id) == []
    # Cross-account delete returns False and preserves session
    assert (
        container.sessions.delete_session(
            user_id=user_1.user_id,
            account_id=acct_1b.account_id,
            session_id=sess_1a.session_id,
        )
        is False
    )
    assert (
        container.sessions.get_session(
            user_id=user_1.user_id,
            account_id=acct_1a.account_id,
            session_id=sess_1a.session_id,
        ).session_id
        == sess_1a.session_id
    )


def test_disconnected_account_cannot_create_session(container: AppContainer) -> None:
    user = container.accounts.create_user(display_name="Carol")
    acct = container.accounts.connect_account(user_id=user.user_id, display_label="Main")
    container.accounts.disconnect_account(user_id=user.user_id, account_id=acct.account_id)

    with pytest.raises(AccountInactiveError):
        container.sessions.create_session(user_id=user.user_id, account_id=acct.account_id)


def test_session_rename_and_delete_stay_account_scoped(container: AppContainer) -> None:
    user = container.accounts.create_user(display_name="Session owner")
    owned = container.accounts.connect_account(user_id=user.user_id, display_label="Owned")
    other = container.accounts.connect_account(user_id=user.user_id, display_label="Other")
    session = container.sessions.create_session(user_id=user.user_id, account_id=owned.account_id, title="First message")
    renamed = container.sessions.rename_session(user_id=user.user_id, account_id=owned.account_id, session_id=session.session_id, title="Project notes")
    assert renamed.title == "Project notes"
    with pytest.raises(NotFoundError):
        container.sessions.rename_session(user_id=user.user_id, account_id=other.account_id, session_id=session.session_id, title="Cross account")
    assert container.sessions.delete_session(user_id=user.user_id, account_id=other.account_id, session_id=session.session_id) is False
    assert container.sessions.get_session(user_id=user.user_id, account_id=owned.account_id, session_id=session.session_id).title == "Project notes"
    assert container.sessions.delete_session(user_id=user.user_id, account_id=owned.account_id, session_id=session.session_id) is True
