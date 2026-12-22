"""Provider-neutral agent orchestrator delegating to the configured AgentService."""

from __future__ import annotations

from collections.abc import AsyncIterator

from app.agents.base import (
    AgentHealthStatus,
    AgentService,
    AgentStreamEvent,
    AgentTurnResult,
)
from app.agents.mock import MockAgentService
from app.email.sync import EmailSyncService
from app.memory.lifecycle import MemoryLifecycleService
from app.sessions.service import SessionService


class AgentOrchestrator:
    """Facade delegating turns and streaming to the active ``AgentService``."""

    def __init__(
        self,
        sessions: SessionService,
        memory_lifecycle: MemoryLifecycleService,
        email_sync: EmailSyncService | None = None,
        agent_service: AgentService | None = None,
    ) -> None:
        self._service: AgentService = agent_service or MockAgentService(
            sessions=sessions,
            memory_lifecycle=memory_lifecycle,
            email_sync=email_sync,
        )

    @property
    def service(self) -> AgentService:
        return self._service

    async def health_check(self) -> AgentHealthStatus:
        return await self._service.health_check()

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
        return await self._service.run_turn(
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
            user_input=user_input,
            top_k=top_k,
            remember_input=remember_input,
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
        cancel_signal: object | None = None,
    ) -> AsyncIterator[AgentStreamEvent]:
        import inspect

        kwargs: dict[str, object] = {
            "user_id": user_id,
            "account_id": account_id,
            "session_id": session_id,
            "user_input": user_input,
            "top_k": top_k,
            "remember_input": remember_input,
        }
        if "cancel_signal" in inspect.signature(self._service.stream_turn).parameters:
            kwargs["cancel_signal"] = cancel_signal
        async for event in self._service.stream_turn(**kwargs):  # type: ignore[arg-type]
            yield event
