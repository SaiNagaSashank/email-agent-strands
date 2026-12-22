"""Strands Agents service adapter for Bedrock with account-bound email tools."""
from __future__ import annotations

import asyncio
import inspect
import os
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from app.models.memory import MemoryCreateRequest
from app.models.memory import MemorySearchResult
from app.models.session import Message, MessageRole


class AgentEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event: str
    data: dict[str, Any] = Field(default_factory=dict)


class AgentSource(BaseModel):
    model_config = ConfigDict(extra="forbid")
    email_id: str
    thread_id: str
    subject: str
    sender: str
    sent_at: datetime


class AgentHealthStatus(BaseModel):
    provider_name: str
    mode: str
    healthy: bool
    ready: bool
    status: str
    reason: str | None = None


class AgentTurnResult(BaseModel):
    user_message: Message
    assistant_message: Message
    recalled_memories: list[MemorySearchResult] = Field(default_factory=list)
    sources: list[AgentSource] = Field(default_factory=list)
    matched_email_subjects: list[str] = Field(default_factory=list)
    memory_provider: str
    namespace_key: str
    agent_provider: str
    agent_mode: str


class StrandsAgentService:
    """Implements the documented AgentService method shape.

    `sessions` and `memory_lifecycle` are the application services. A fresh
    Strands Agent is created per turn so tool closures cannot cross accounts.
    Set `allow_live_llm_for_gmail` only after explicit user consent.
    """
    provider_name = "strands_bedrock"
    mode = "live"

    def __init__(self, *, sessions: Any, memory_lifecycle: Any, email_sync: Any,
                 model: Any | None = None, allow_live_llm_for_gmail: bool = False,
                 agent_factory: Any | None = None) -> None:
        self._sessions, self._memory, self._email_sync = sessions, memory_lifecycle, email_sync
        self._model, self._allow_gmail, self._factory = model, allow_live_llm_for_gmail, agent_factory

    @classmethod
    def from_bedrock(cls, **kwargs: Any) -> "StrandsAgentService":
        from strands.models import BedrockModel
        model = BedrockModel(model_id=os.getenv("BEDROCK_MODEL_ID", "nvidia.nemotron-super-3-120b"),
            region_name=os.getenv("BEDROCK_REGION", "ap-south-1"))
        return cls(model=model, **kwargs)

    async def close(self) -> None:
        """Close the Bedrock SDK transport when the service owns one."""
        client = getattr(self._model, "client", None)
        close = getattr(client, "close", None)
        if close: await asyncio.to_thread(close)

    async def health_check(self) -> Any:
        try:
            import strands
            ready = self._model is not None
            return AgentHealthStatus(provider_name=self.provider_name, mode="live", healthy=bool(ready),
                ready=bool(ready), status="ready" if ready else "unavailable",
                reason=None if ready else "Bedrock model is not configured")
        except Exception as exc:
            return AgentHealthStatus(provider_name=self.provider_name, mode="unavailable", healthy=False,
                ready=False, status="unavailable", reason=type(exc).__name__)

    def _email_hits(self, user_id: str, account_id: str, query: str) -> list[Any]:
        if self._email_sync is None: return []
        return self._email_sync.list_messages(user_id=user_id, account_id=account_id, query=query)[:5]

    def _agent(self, user_id: str, account_id: str, collected_hits: list[Any] | None = None) -> Any:
        factory = self._factory
        if factory is None:
            from strands import Agent
            from strands import tool
            factory = Agent

            # Closure holds the explicit account identity; the model cannot
            # provide another user/account argument to this tool.
            @tool
            def search_emails(query: str) -> str:
                """Search cached email for this active account."""
                hits = self._email_hits(user_id, account_id, query)
                if collected_hits is not None:
                    collected_hits.extend(hits)
                return "\n".join(f"id={m.email_id} thread={m.thread_id} subject={m.subject} from={m.sender} date={m.sent_at}\n{m.body_text[:5000]}" for m in hits) or "No matching cached email."
            tools = [search_emails]
        else: tools = []
        return factory(model=self._model, tools=tools,
            system_prompt="Answer from the user's scoped email and memory. Cite email IDs in your answer. Never claim a source you did not retrieve.")

    async def run_turn(self, *, user_id: str, account_id: str, session_id: str,
            user_input: str, top_k: int = 5, remember_input: bool = True) -> Any:
        account = self._sessions.get_session(user_id=user_id, account_id=account_id, session_id=session_id)
        if getattr(account, "metadata", {}).get("provider") == "gmail" and not self._allow_gmail:
            raise PermissionError("Live Bedrock use with Gmail content requires explicit consent")
        scope = self._memory.resolve_scope(user_id=user_id, account_id=account_id, session_id=session_id)
        recalled = await self._memory.search_memories(user_id=user_id, account_id=account_id,
            session_id=session_id, provider_name=scope.provider_name, query=user_input, top_k=top_k)
        hits = self._email_hits(user_id, account_id, user_input)
        prompt = "Relevant account memories:\n" + "\n".join(x.record.content for x in recalled)
        prompt += "\n\nUser request:\n" + user_input
        user_msg = self._sessions.add_message(user_id=user_id, account_id=account_id,
            session_id=session_id, role=MessageRole.USER, content=user_input)
        if remember_input:
            await self._memory.add_memory(user_id=user_id, account_id=account_id, session_id=session_id,
                provider_name=scope.provider_name, request=MemoryCreateRequest(content=user_input))
        tool_hits: list[Any] = []
        agent = self._agent(user_id, account_id, collected_hits=tool_hits)
        result = await asyncio.wait_for(asyncio.to_thread(agent, prompt), timeout=180)
        text = str(getattr(result, "message", result))
        # AgentResult's final message is structured; extract assistant text safely.
        if hasattr(result, "message"):
            message = result.message
            if isinstance(message, dict):
                blocks = message.get("content", [])
                text = "\n".join(str(b.get("text", "")) for b in blocks if isinstance(b, dict) and b.get("text")) or str(message)
        dedup_hits = list({m.email_id: m for m in (*hits, *tool_hits)}.values())
        sources = [AgentSource(email_id=m.email_id, thread_id=m.thread_id, subject=m.subject,
            sender=m.sender, sent_at=m.sent_at if isinstance(m.sent_at, datetime) else datetime.now(timezone.utc)) for m in dedup_hits]
        assistant = self._sessions.add_message(user_id=user_id, account_id=account_id,
            session_id=session_id, role=MessageRole.ASSISTANT, content=text,
            metadata={"sources": [s.model_dump(mode="json") for s in sources]})
        return AgentTurnResult(user_message=user_msg, assistant_message=assistant, recalled_memories=recalled,
            sources=sources, matched_email_subjects=[x.subject for x in hits], memory_provider=scope.provider_name,
            namespace_key=scope.namespace_key, agent_provider=self.provider_name, agent_mode="live")

    async def stream_turn(self, *, user_id: str, account_id: str, session_id: str,
            user_input: str, top_k: int = 5, remember_input: bool = True) -> AsyncIterator[AgentEvent]:
        yield AgentEvent(event="status", data={"stage": "calling_bedrock", "agent_provider": self.provider_name})
        result = await self.run_turn(user_id=user_id, account_id=account_id, session_id=session_id,
            user_input=user_input, top_k=top_k, remember_input=remember_input)
        yield AgentEvent(event="sources", data={"sources": [s.model_dump(mode="json") for s in result.sources]})
        text = result.assistant_message.content
        for start in range(0, len(text), 128): yield AgentEvent(event="delta", data={"text": text[start:start+128]})
        yield AgentEvent(event="done", data={"user_message": result.user_message.model_dump(mode="json"),
            "assistant_message": result.assistant_message.model_dump(mode="json"),
            "sources": [s.model_dump(mode="json") for s in result.sources], "memory_provider": result.memory_provider,
            "namespace_key": result.namespace_key, "agent_provider": self.provider_name, "agent_mode": "live"})
