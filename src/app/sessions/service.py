"""Session service enforcing explicit ``(user_id, account_id)`` isolation."""

from __future__ import annotations

from app.db.base import DatabaseManager
from app.db.repositories import AccountRepository, MessageRepository, SessionRepository
from app.errors import AccountInactiveError, NotFoundError
from app.logging import get_logger
from app.models.account import AccountStatus
from app.models.session import AgentSession, Message, MessageRole

logger = get_logger(__name__)


class SessionService:
    """Manages agent sessions and messages scoped to one user and account."""

    def __init__(self, db: DatabaseManager) -> None:
        self._db = db
        self._accounts = AccountRepository()
        self._sessions = SessionRepository()
        self._messages = MessageRepository()

    def create_session(
        self,
        *,
        user_id: str,
        account_id: str,
        title: str = "New Session",
        memory_provider: str | None = None,
        metadata: dict[str, object] | None = None,
    ) -> AgentSession:
        with self._db.session() as db:
            account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
            if account is None:
                raise NotFoundError("Account not found in user scope")
            if account.status != AccountStatus.ACTIVE:
                raise AccountInactiveError("Account must be active to create a session")
            session = self._sessions.create(
                db,
                AgentSession(
                    user_id=user_id,
                    account_id=account_id,
                    title=title,
                    active_memory_provider=memory_provider or account.active_memory_provider,
                    metadata=dict(metadata or {}),
                ),
            )
        logger.info(
            "session_created",
            user_id=user_id,
            account_id=account_id,
            session_id=session.session_id,
            memory_provider=session.active_memory_provider,
        )
        return session

    def get_session(self, *, user_id: str, account_id: str, session_id: str) -> AgentSession:
        with self._db.session() as db:
            session = self._sessions.get_scoped(
                db, user_id=user_id, account_id=account_id, session_id=session_id
            )
        if session is None:
            raise NotFoundError("Session not found in account scope")
        return session

    def list_sessions(self, *, user_id: str, account_id: str) -> list[AgentSession]:
        with self._db.session() as db:
            return self._sessions.list_scoped(db, user_id=user_id, account_id=account_id)

    def delete_session(self, *, user_id: str, account_id: str, session_id: str) -> bool:
        with self._db.session() as db:
            return self._sessions.delete_scoped(
                db, user_id=user_id, account_id=account_id, session_id=session_id
            )

    def rename_session(self, *, user_id: str, account_id: str, session_id: str, title: str) -> AgentSession:
        with self._db.session() as db:
            session = self._sessions.update_title(db, user_id=user_id, account_id=account_id, session_id=session_id, title=title)
        if session is None:
            raise NotFoundError("Session not found in account scope")
        return session

    def add_message(
        self,
        *,
        user_id: str,
        account_id: str,
        session_id: str,
        role: MessageRole,
        content: str,
        metadata: dict[str, object] | None = None,
    ) -> Message:
        with self._db.session() as db:
            session = self._sessions.get_scoped(
                db, user_id=user_id, account_id=account_id, session_id=session_id
            )
            if session is None:
                raise NotFoundError("Session not found in account scope")
            message = self._messages.create(
                db,
                Message(
                    session_id=session_id,
                    user_id=user_id,
                    account_id=account_id,
                    role=role,
                    content=content,
                    memory_provider=session.active_memory_provider,
                    metadata=dict(metadata or {}),
                ),
            )
        # Never log message content.
        logger.info(
            "message_recorded",
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
            message_id=message.message_id,
            role=role.value,
        )
        return message

    def list_messages(self, *, user_id: str, account_id: str, session_id: str) -> list[Message]:
        with self._db.session() as db:
            session = self._sessions.get_scoped(
                db, user_id=user_id, account_id=account_id, session_id=session_id
            )
            if session is None:
                raise NotFoundError("Session not found in account scope")
            return self._messages.list_for_session(
                db, user_id=user_id, account_id=account_id, session_id=session_id
            )
