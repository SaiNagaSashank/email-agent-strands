"""Mock/simulated AgentService using account-scoped email tools and memory."""

from __future__ import annotations

from collections.abc import AsyncIterator

from app.agents.base import (
    AgentHealthStatus,
    AgentService,
    AgentStreamEvent,
    AgentTurnResult,
    ProviderMode,
    SourceReference,
)
from app.agents.tools import AccountScopedEmailTools
from app.email.sync import EmailSyncService
from app.memory.lifecycle import MemoryLifecycleService
from app.models.memory import MemoryCreateRequest
from app.models.session import MessageRole
from app.sessions.service import SessionService


class MockAgentService(AgentService):
    """Deterministic local AgentService for synthetic & offline email assistant flows."""

    def __init__(
        self,
        *,
        sessions: SessionService,
        memory_lifecycle: MemoryLifecycleService,
        email_sync: EmailSyncService | None = None,
    ) -> None:
        self._sessions = sessions
        self._memory = memory_lifecycle
        self._email_sync = email_sync

    @property
    def provider_name(self) -> str:
        return "mock_agent"

    @property
    def mode(self) -> ProviderMode:
        return ProviderMode.MOCK

    async def health_check(self) -> AgentHealthStatus:
        return AgentHealthStatus(
            provider_name=self.provider_name,
            mode=self.mode,
            healthy=True,
            ready=True,
            status="ready",
            reason="Simulated agent active (no external LLM requests made).",
        )

    def _gather_sources(
        self,
        *,
        user_id: str,
        account_id: str,
        user_input: str,
    ) -> tuple[list[SourceReference], list[str]]:
        if self._email_sync is None:
            return [], []
        tools = AccountScopedEmailTools(
            self._email_sync,
            user_id=user_id,
            account_id=account_id,
        )
        hits = tools.search_emails(user_input, limit=3)
        if not hits:
            hits = tools.search_emails("", limit=2)
        sources: list[SourceReference] = [hit["source"] for hit in hits]  # type: ignore[misc]
        subjects = [f"{s.subject} (from {s.sender})" for s in sources]
        return sources, subjects

    async def run_turn(
        self,
        *,
        user_id: str,
        account_id: str,
        session_id: str,
        user_input: str,
        top_k: int = 5,
        remember_input: bool = True,
    ) -> AgentTurnResult:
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
        sources, subjects = self._gather_sources(
            user_id=user_id, account_id=account_id, user_input=user_input
        )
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

        email_summary = "; ".join(subjects) if subjects else "none cached"
        assistant_reply = (
            f"[simulated-email-assistant] provider={scope.provider_name} | "
            f"recalled_memories={len(recalled)} | sources={len(sources)} ({email_summary})"
        )
        assistant_msg = self._sessions.add_message(
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
            role=MessageRole.ASSISTANT,
            content=assistant_reply,
            metadata={"sources": [s.model_dump(mode="json") for s in sources]},
        )
        return AgentTurnResult(
            user_message=user_msg,
            assistant_message=assistant_msg,
            recalled_memories=recalled,
            sources=sources,
            matched_email_subjects=subjects,
            memory_provider=scope.provider_name,
            namespace_key=scope.namespace_key,
            agent_provider=self.provider_name,
            agent_mode=self.mode,
        )

    async def stream_turn(
        self,
        *,
        user_id: str,
        account_id: str,
        session_id: str,
        user_input: str,
        top_k: int = 5,
        remember_input: bool = True,
    ) -> AsyncIterator[AgentStreamEvent]:
        yield AgentStreamEvent(
            event="status",
            data={"stage": "searching_memory_and_emails", "agent_provider": self.provider_name},
        )
        result = await self.run_turn(
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
            user_input=user_input,
            top_k=top_k,
            remember_input=remember_input,
        )
        yield AgentStreamEvent(
            event="sources",
            data={"sources": [s.model_dump(mode="json") for s in result.sources]},
        )
        words = result.assistant_message.content.split(" ")
        for idx, word in enumerate(words):
            chunk = word if idx == 0 else f" {word}"
            yield AgentStreamEvent(event="delta", data={"text": chunk})
        yield AgentStreamEvent(
            event="done",
            data={
                "user_message": result.user_message.model_dump(mode="json"),
                "assistant_message": result.assistant_message.model_dump(mode="json"),
                "sources": [s.model_dump(mode="json") for s in result.sources],
                "memory_provider": result.memory_provider,
                "namespace_key": result.namespace_key,
                "agent_provider": result.agent_provider,
                "agent_mode": result.agent_mode.value,
            },
        )
