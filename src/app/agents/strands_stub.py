"""Configurable Strands/Bedrock AgentService integration boundary.

Enforces the privacy gate: real Gmail contents are never sent to Bedrock
unless ``allow_live_llm_for_gmail`` is explicitly enabled by the user.
"""

from __future__ import annotations

from collections.abc import AsyncIterator

from app.agents.base import (
    AgentHealthStatus,
    AgentService,
    AgentStreamEvent,
    AgentTurnResult,
    ProviderMode,
)
from app.auth.workspace import WorkspaceCoordinator
from app.db.base import DatabaseManager
from app.db.repositories import AccountRepository
from app.errors import NotFoundError, ProviderUnavailableError, ScopeIsolationError


class StrandsAgentBoundaryService(AgentService):
    """Integration boundary for Codex's Strands + Bedrock agent prototype."""

    def __init__(
        self,
        *,
        db: DatabaseManager,
        mode: ProviderMode = ProviderMode.UNAVAILABLE,
        allow_live_llm_for_gmail: bool = False,
        workspace: WorkspaceCoordinator | None = None,
        reason: str = "Strands/Bedrock live integration package is not mounted in this runtime.",
    ) -> None:
        self._db = db
        self._mode = mode
        self._allow_live_llm_for_gmail = allow_live_llm_for_gmail
        self._workspace = workspace or WorkspaceCoordinator(db)
        self._reason = reason
        self._accounts = AccountRepository()

    @property
    def provider_name(self) -> str:
        return "strands_bedrock"

    @property
    def mode(self) -> ProviderMode:
        return self._mode

    async def health_check(self) -> AgentHealthStatus:
        is_ready = self._mode == ProviderMode.LIVE
        return AgentHealthStatus(
            provider_name=self.provider_name,
            mode=self._mode,
            healthy=is_ready,
            ready=is_ready,
            status="ready" if is_ready else "unavailable",
            reason=None if is_ready else self._reason,
        )

    def _guard_gmail_privacy(self, *, user_id: str, account_id: str) -> None:
        with self._db.session() as db:
            acct = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
            if acct is None:
                raise NotFoundError("Account not found in user scope")
            user_consented = self._workspace.is_bedrock_gmail_authorized(user_id=user_id)
            if acct.provider == "gmail" and not (self._allow_live_llm_for_gmail or user_consented):
                raise ScopeIsolationError(
                    "Sending real Gmail contents to AWS Bedrock is disabled. "
                    "Enable explicit Bedrock privacy authorization first."
                )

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
        self._guard_gmail_privacy(user_id=user_id, account_id=account_id)
        raise ProviderUnavailableError(self._reason)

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
        self._guard_gmail_privacy(user_id=user_id, account_id=account_id)
        raise ProviderUnavailableError(self._reason)
        yield  # pragma: no cover
