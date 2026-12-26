"""Adapter bridging Codex's live `StrandsAgentService` into the app `AgentService`."""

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
from app.auth.workspace import WorkspaceCoordinator
from app.errors import ProviderUnavailableError, ScopeIsolationError
from app.integrations.live.agent import StrandsAgentService


class LiveStrandsAgentAdapter(AgentService):
    """Wraps Codex's `StrandsAgentService` with the app's privacy gate and error mapping.

    Note: Codex's `StrandsAgentService.stream_turn` currently chunks the final
    response after model completion (`post_completion_chunked`) rather than
    streaming live Bedrock token events.
    """

    def __init__(
        self,
        *,
        inner: StrandsAgentService,
        workspace: WorkspaceCoordinator,
        allow_live_llm_for_gmail: bool = False,
    ) -> None:
        self._inner = inner
        self._workspace = workspace
        self._allow_gmail = allow_live_llm_for_gmail

    @property
    def provider_name(self) -> str:
        return "strands_bedrock"

    @property
    def mode(self) -> ProviderMode:
        return ProviderMode.LIVE

    async def close(self) -> None:
        await self._inner.close()

    async def health_check(self) -> AgentHealthStatus:
        raw = await self._inner.health_check()
        return AgentHealthStatus(
            provider_name=raw.provider_name,
            mode=ProviderMode.LIVE if raw.ready else ProviderMode.UNAVAILABLE,
            healthy=raw.healthy,
            ready=raw.ready,
            status=raw.status,
            reason=raw.reason,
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
        self._workspace.assert_ai_processing_allowed(
            user_id=user_id,
            account_id=account_id,
            operation="strands_bedrock:inference",
            allow_live_llm_for_gmail=self._allow_gmail,
        )
        try:
            if lease := self._workspace.get_lease(user_id=user_id):
                if lease.account_id == account_id:
                    raw = await self._workspace.run_fenced_write(
                        lease,
                        lambda: self._inner.run_turn(
                            user_id=user_id,
                            account_id=account_id,
                            session_id=session_id,
                            user_input=user_input,
                            top_k=top_k,
                            remember_input=remember_input,
                        ),
                    )
                else:
                    raise ScopeIsolationError("Active workspace lease does not match account")
            else:
                raw = await self._inner.run_turn(
                    user_id=user_id,
                    account_id=account_id,
                    session_id=session_id,
                    user_input=user_input,
                    top_k=top_k,
                    remember_input=remember_input,
                )
        except (PermissionError, ScopeIsolationError):
            raise
        except Exception as exc:
            raise ProviderUnavailableError(
                f"Live Strands/Bedrock inference failed ({type(exc).__name__}); no silent fallback."
            ) from exc

        sources = [
            SourceReference(
                email_id=s.email_id,
                thread_id=s.thread_id,
                subject=s.subject,
                sender=s.sender,
                sent_at=s.sent_at,
            )
            for s in raw.sources
        ]
        return AgentTurnResult(
            user_message=raw.user_message,
            assistant_message=raw.assistant_message,
            recalled_memories=raw.recalled_memories,
            sources=sources,
            matched_email_subjects=raw.matched_email_subjects,
            memory_provider=raw.memory_provider,
            namespace_key=raw.namespace_key,
            agent_provider=raw.agent_provider,
            agent_mode=ProviderMode.LIVE,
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
        cancel_signal: Any = None,
    ) -> AsyncIterator[AgentStreamEvent]:
        self._workspace.assert_ai_processing_allowed(
            user_id=user_id,
            account_id=account_id,
            operation="strands_bedrock:stream_inference",
            allow_live_llm_for_gmail=self._allow_gmail,
        )
        try:
            lease = self._workspace.get_lease(user_id=user_id)
            if lease is not None and lease.account_id != account_id:
                raise ScopeIsolationError("Active workspace lease does not match account")
            def source():
                return self._inner.stream_turn(
                    user_id=user_id,
                    account_id=account_id,
                    session_id=session_id,
                    user_input=user_input,
                    top_k=top_k,
                    remember_input=remember_input,
                    cancel_signal=cancel_signal,
                )

            fenced_stream = (
                self._workspace.stream_fenced_interactive(lease, source) if lease is not None else source()
            )
            async for evt in fenced_stream:
                data = dict(evt.data)
                if evt.event == "status" and "stream_mode" not in data:
                    data["stream_mode"] = "upstream_bedrock"
                yield AgentStreamEvent(event=evt.event, data=data)
        except (PermissionError, ScopeIsolationError):
            raise
        except Exception as exc:
            raise ProviderUnavailableError(
                f"Live Strands/Bedrock stream failed ({type(exc).__name__}); no silent fallback."
            ) from exc
