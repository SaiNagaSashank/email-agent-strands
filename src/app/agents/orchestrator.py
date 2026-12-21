"""Provider-neutral agent orchestrator (Step 1 foundation).

This module deliberately contains NO Cognee-specific, Mem0-specific, or live
Strands SDK calls. It depends strictly on the ``MemoryLifecycleService`` and
``SessionService`` abstractions so future Strands Agents integration plugs in
cleanly without coupling orchestration logic to memory providers.
"""

from __future__ import annotations

from dataclasses import dataclass

from app.email.sync import EmailSyncService
from app.memory.lifecycle import MemoryLifecycleService
from app.models.memory import MemoryCreateRequest, MemorySearchResult
from app.models.session import Message, MessageRole
from app.sessions.service import SessionService


@dataclass(frozen=True)
class AgentTurnResult:
    """Output of a single provider-neutral orchestrated turn."""

    user_message: Message
    assistant_message: Message
    recalled_memories: list[MemorySearchResult]
    matched_email_subjects: list[str]
    memory_provider: str
    namespace_key: str


class AgentOrchestrator:
    """Coordinates session messages, scoped email search, and scoped memory recall/write."""

    def __init__(
        self,
        sessions: SessionService,
        memory_lifecycle: MemoryLifecycleService,
        email_sync: EmailSyncService | None = None,
    ) -> None:
        self._sessions = sessions
        self._memory = memory_lifecycle
        self._email_sync = email_sync

    async def handle_turn(
        self,
        *,
        user_id: str,
        account_id: str,
        session_id: str,
        user_input: str,
        top_k: int = 5,
        remember_input: bool = True,
    ) -> AgentTurnResult:
        """Process a simulated email-assistant turn using only the active account scope."""
        scope = self._memory.resolve_scope(
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
        )
        recalled = await self._memory.search_memories(
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
            provider_name=scope.provider_name,
            query=user_input,
            top_k=top_k,
        )
        matched_emails: list[str] = []
        if self._email_sync is not None:
            hits = self._email_sync.list_messages(
                user_id=user_id,
                account_id=account_id,
                query=user_input,
            )
            matched_emails = [f"{m.subject} (from {m.sender})" for m in hits[:3]]
            if not matched_emails:
                recent = self._email_sync.list_messages(user_id=user_id, account_id=account_id)[:2]
                matched_emails = [f"{m.subject} (from {m.sender})" for m in recent]

        user_msg = self._sessions.add_message(
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
            role=MessageRole.USER,
            content=user_input,
        )
        if remember_input:
            await self._memory.add_memory(
                user_id=user_id,
                account_id=account_id,
                session_id=session_id,
                provider_name=scope.provider_name,
                request=MemoryCreateRequest(content=user_input),
            )
        email_context = "; ".join(matched_emails) if matched_emails else "none cached"
        assistant_reply = (
            f"[simulated-email-assistant] provider={scope.provider_name} | "
            f"recalled_memories={len(recalled)} | scoped_emails={email_context}"
        )
        assistant_msg = self._sessions.add_message(
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
            role=MessageRole.ASSISTANT,
            content=assistant_reply,
        )
        return AgentTurnResult(
            user_message=user_msg,
            assistant_message=assistant_msg,
            recalled_memories=recalled,
            matched_email_subjects=matched_emails,
            memory_provider=scope.provider_name,
            namespace_key=scope.namespace_key,
        )
