"""Strands Agents service adapter for Bedrock with account-bound email tools."""
from __future__ import annotations

import asyncio
import inspect
import os
import threading
import time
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
            region_name=os.getenv("BEDROCK_REGION") or os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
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
        if self._email_sync is None:
            return []
        from app.email.search import parse_email_lookup, search_local_emails_fast

        parsed = parse_email_lookup(query)
        fts_terms = [*parsed.sender_terms, *parsed.keyword_terms]
        fts_query = " ".join(fts_terms).strip() or parsed.search_query
        if fts_query:
            fts_candidates = self._email_sync.list_messages(
                user_id=user_id, account_id=account_id, query=fts_query, limit=25
            )
            if not fts_candidates and len(fts_terms) > 1:
                seen: dict[str, Any] = {}
                for term in fts_terms[:4]:
                    for m in self._email_sync.list_messages(
                        user_id=user_id, account_id=account_id, query=term, limit=25
                    ):
                        seen.setdefault(m.email_id, m)
                fts_candidates = list(seen.values())
            if fts_candidates:
                _s, _c, combined = search_local_emails_fast(fts_candidates, parsed, limit=5)
                if combined:
                    return combined
        all_local = self._email_sync.list_messages(user_id=user_id, account_id=account_id, query=None)
        _s, _c, combined = search_local_emails_fast(all_local, parsed, limit=5)
        return combined

    async def _fast_lookup(
        self, user_id: str, account_id: str, query: str
    ) -> tuple[bool, list[Any], list[Any], list[Any], bool]:
        if self._email_sync is None:
            return False, [], [], [], False
        from app.email.search import parse_email_lookup, search_local_emails_fast

        parsed = parse_email_lookup(query)
        if not parsed.is_deterministic_lookup:
            return False, [], [], [], False
        search_fast = getattr(self._email_sync, "search_emails_fast", None)
        if callable(search_fast):
            s_hits, c_hits, combined, gmail_checked = await search_fast(
                user_id=user_id, account_id=account_id, query=query, limit=5
            )
            return True, s_hits, c_hits, combined, gmail_checked
        all_local = self._email_sync.list_messages(user_id=user_id, account_id=account_id, query=None)
        s_hits, c_hits, combined = search_local_emails_fast(all_local, parsed, limit=5)
        return True, s_hits, c_hits, combined, False

    def _agent(
        self,
        user_id: str,
        account_id: str,
        collected_hits: list[Any] | None = None,
        *,
        suppress_stdout: bool = False,
        include_tools: bool = True,
    ) -> Any:
        factory = self._factory
        if factory is None and include_tools:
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
        else:
            if factory is None:
                from strands import Agent
                factory = Agent
            tools = []
        kwargs: dict[str, Any] = {
            "model": self._model,
            "tools": tools,
            "system_prompt": (
                "Answer from the user's scoped email and memory. Cite email IDs in your answer. Never claim a source you did not retrieve."
                if include_tools
                else "You are Strands, a helpful AI assistant. Answer concisely and directly."
            ),
        }
        if suppress_stdout:
            kwargs["callback_handler"] = None
        return factory(**kwargs)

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

    async def stream_turn(
        self,
        *,
        user_id: str,
        account_id: str,
        session_id: str,
        user_input: str,
        top_k: int = 5,
        remember_input: bool = True,
        cancel_signal: threading.Event | None = None,
        stream_timeout: float = 180.0,
        memory_timeout: float = 8.0,
    ) -> AsyncIterator[AgentEvent]:
        t_start = time.perf_counter()
        account = self._sessions.get_session(user_id=user_id, account_id=account_id, session_id=session_id)

        yield AgentEvent(
            event="accepted",
            data={"session_id": session_id, "agent_provider": self.provider_name, "stream_mode": "upstream_bedrock"},
        )

        scope = self._memory.resolve_scope(user_id=user_id, account_id=account_id, session_id=session_id)

        # Priority 1: Fast deterministic local (and optional read-only Gmail API) email lookup
        # without waiting on Cognee/Mem0 ingestion or invoking Bedrock LLM.
        from app.email.search import format_deterministic_lookup_answer, parse_email_lookup

        parsed_lookup = parse_email_lookup(user_input)
        if parsed_lookup.is_deterministic_lookup and self._email_sync is not None:
            yield AgentEvent(
                event="status",
                data={"stage": "local_email_search_started", "agent_provider": self.provider_name, "stream_mode": "local_lookup"},
            )
            _is_lookup, sender_hits, content_hits, hits, gmail_checked = await self._fast_lookup(
                user_id, account_id, user_input
            )
            sources = [
                AgentSource(
                    email_id=m.email_id,
                    thread_id=m.thread_id,
                    subject=m.subject,
                    sender=m.sender,
                    sent_at=m.sent_at if isinstance(m.sent_at, datetime) else datetime.now(timezone.utc),
                )
                for m in hits
            ]
            if sources:
                yield AgentEvent(event="sources", data={"sources": [s.model_dump(mode="json") for s in sources]})
            answer = format_deterministic_lookup_answer(
                parsed_lookup, sender_hits, content_hits, gmail_api_checked=gmail_checked
            )
            user_msg = self._sessions.add_message(
                user_id=user_id, account_id=account_id, session_id=session_id,
                role=MessageRole.USER, content=user_input,
            )
            yield AgentEvent(event="delta", data={"text": answer})
            assistant = self._sessions.add_message(
                user_id=user_id, account_id=account_id, session_id=session_id,
                role=MessageRole.ASSISTANT, content=answer,
                metadata={"sources": [s.model_dump(mode="json") for s in sources], "lookup_mode": "deterministic_local"},
            )
            elapsed_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
            yield AgentEvent(event="done", data={
                "user_message": user_msg.model_dump(mode="json"),
                "assistant_message": assistant.model_dump(mode="json"),
                "sources": [s.model_dump(mode="json") for s in sources],
                "memory_provider": scope.provider_name,
                "namespace_key": scope.namespace_key,
                "agent_provider": self.provider_name,
                "agent_mode": "local_lookup",
                "delta_count": 1,
                "ttft_ms": elapsed_ms,
                "total_ms": elapsed_ms,
            })
            return

        if getattr(account, "metadata", {}).get("provider") == "gmail" and not self._allow_gmail:
            raise PermissionError("Live Bedrock use with Gmail content requires explicit consent")

        normalized_greeting = user_input.strip().lower().strip("!.?, ")
        if normalized_greeting in {
            "hi", "hello", "hey", "hi there", "hello there",
            "good morning", "good afternoon", "good evening",
            "how are you", "thanks", "thank you",
        }:
            greeting_reply = (
                "You're welcome! Let me know if you need anything else."
                if normalized_greeting in {"thanks", "thank you"}
                else "Hello! How can I help you today? You can ask me about your emails, tasks, or anything else."
            )
            user_msg = self._sessions.add_message(
                user_id=user_id, account_id=account_id, session_id=session_id,
                role=MessageRole.USER, content=user_input,
            )
            yield AgentEvent(event="delta", data={"text": greeting_reply})
            assistant = self._sessions.add_message(
                user_id=user_id, account_id=account_id, session_id=session_id,
                role=MessageRole.ASSISTANT, content=greeting_reply,
                metadata={"sources": [], "fast_greeting": True},
            )
            elapsed_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
            yield AgentEvent(event="done", data={
                "user_message": user_msg.model_dump(mode="json"),
                "assistant_message": assistant.model_dump(mode="json"),
                "sources": [],
                "memory_provider": scope.provider_name,
                "namespace_key": scope.namespace_key,
                "agent_provider": self.provider_name,
                "agent_mode": "fast_greeting",
                "delta_count": 1,
                "ttft_ms": elapsed_ms,
                "total_ms": elapsed_ms,
            })
            return

        email_or_memory_terms = (
            "email", "emails", "mail", "mails", "inbox", "gmail", "thread", "threads",
            "attachment", "attachments", "sender", "subject", "reply", "replied", "sent",
            "received", "remember", "memory", "memories", "task", "tasks", "deadline",
            "deadlines", "calendar", "meeting", "schedule", "interview", "approval",
            "follow-up", "followup", "newsletter", "invoice", "receipt", "notification",
            "from ", "who ", "summarize", "summary",
        )
        low_input = f" {user_input.strip().lower()} "
        wants_email_context = any(term in low_input for term in email_or_memory_terms)
        explicit_memory_terms = (
            "memory", "memories", "remember", "knowledge graph", "graph",
            "cognee", "mem0", "relationship", "relationships", "entity",
            "entities", "connected", "related to",
        )
        wants_explicit_memory = any(term in low_input for term in explicit_memory_terms)

        # Keep local source discovery consistent with run_turn. It is a bounded,
        # deterministic SQLite search and does not invoke external providers.
        # This also supplies citations when a message names an email topic but
        # does not contain generic words such as "email" or "inbox".
        hits = (
            await asyncio.to_thread(self._email_hits, user_id, account_id, user_input)
            if self._email_sync is not None
            else []
        )
        if wants_email_context:
            yield AgentEvent(
                event="status",
                data={"stage": "local_email_search_started", "agent_provider": self.provider_name, "stream_mode": "upstream_bedrock"},
            )

        recalled: list[Any] = []
        if wants_explicit_memory or (wants_email_context and not hits):
            is_busy_fn = getattr(self._memory, "is_provider_busy", None)
            if not wants_explicit_memory and callable(is_busy_fn) and is_busy_fn(scope.provider_name):
                yield AgentEvent(
                    event="status",
                    data={"stage": "memory_retrieval_skipped_busy", "agent_provider": self.provider_name, "stream_mode": "upstream_bedrock"},
                )
            else:
                yield AgentEvent(
                    event="status",
                    data={"stage": "memory_retrieval_started", "agent_provider": self.provider_name, "stream_mode": "upstream_bedrock"},
                )
                effective_mem_timeout = max(memory_timeout, 25.0) if wants_explicit_memory else memory_timeout
                try:
                    recalled = await asyncio.wait_for(
                        self._memory.search_memories(
                            user_id=user_id, account_id=account_id, session_id=session_id,
                            provider_name=scope.provider_name, query=user_input, top_k=top_k,
                        ),
                        timeout=effective_mem_timeout,
                    )
                except asyncio.TimeoutError:
                    yield AgentEvent(
                        event="status",
                        data={"stage": "memory_retrieval_skipped_busy", "agent_provider": self.provider_name, "stream_mode": "upstream_bedrock"},
                    )
        elif wants_email_context and hits:
            yield AgentEvent(
                event="status",
                data={"stage": "memory_retrieval_skipped_local_hits", "agent_provider": self.provider_name, "stream_mode": "upstream_bedrock"},
            )

        yield AgentEvent(
            event="status",
            data={"stage": "llm_inference_started", "agent_provider": self.provider_name, "stream_mode": "upstream_bedrock"},
        )
        if wants_email_context or hits or recalled:
            prompt = "Relevant account memories:\n" + "\n".join(x.record.content for x in recalled)
            if hits:
                prompt += "\n\nMatching local emails:\n" + "\n".join(
                    f"id={m.email_id} subject={m.subject} from={m.sender} date={m.sent_at}\n{m.body_text[:1500]}"
                    for m in hits
                )
            prompt += "\n\nUser request:\n" + user_input
        else:
            prompt = user_input

        user_msg = self._sessions.add_message(
            user_id=user_id, account_id=account_id, session_id=session_id,
            role=MessageRole.USER, content=user_input,
        )

        tool_hits: list[Any] = []
        agent = self._agent(
            user_id,
            account_id,
            collected_hits=tool_hits,
            suppress_stdout=True,
            include_tools=wants_email_context or bool(hits) or bool(recalled),
        )
        stream_fn = getattr(agent, "stream_async", None)
        if stream_fn is None:
            # Test-double fallback when a custom agent_factory does not implement stream_async.
            result = await asyncio.wait_for(asyncio.to_thread(agent, prompt), timeout=stream_timeout)
            text = str(getattr(result, "message", result))
            if hasattr(result, "message") and isinstance(result.message, dict):
                blocks = result.message.get("content", [])
                text = "\n".join(str(b.get("text", "")) for b in blocks if isinstance(b, dict) and b.get("text")) or str(result.message)
            dedup_hits = list({m.email_id: m for m in (*hits, *tool_hits)}.values())
            sources = [AgentSource(email_id=m.email_id, thread_id=m.thread_id, subject=m.subject,
                sender=m.sender, sent_at=m.sent_at if isinstance(m.sent_at, datetime) else datetime.now(timezone.utc)) for m in dedup_hits]
            yield AgentEvent(event="sources", data={"sources": [s.model_dump(mode="json") for s in sources]})
            yield AgentEvent(event="delta", data={"text": text})
            assistant = self._sessions.add_message(
                user_id=user_id, account_id=account_id, session_id=session_id,
                role=MessageRole.ASSISTANT, content=text,
                metadata={"sources": [s.model_dump(mode="json") for s in sources]},
            )
            yield AgentEvent(event="done", data={
                "user_message": user_msg.model_dump(mode="json"),
                "assistant_message": assistant.model_dump(mode="json"),
                "sources": [s.model_dump(mode="json") for s in sources],
                "memory_provider": scope.provider_name,
                "namespace_key": scope.namespace_key,
                "agent_provider": self.provider_name,
                "agent_mode": "live",
                "delta_count": 1,
                "ttft_ms": round((time.perf_counter() - t_start) * 1000.0, 2),
                "total_ms": round((time.perf_counter() - t_start) * 1000.0, 2),
            })
            return

        sig = cancel_signal or threading.Event()
        chunks: list[str] = []
        seen_tools: set[str] = set()
        delta_count = 0
        ttft_ms: float | None = None
        completed_result: Any = None

        try:
            async with asyncio.timeout(stream_timeout):
                async for evt in stream_fn(prompt, cancel_signal=sig):
                    if sig.is_set():
                        yield AgentEvent(
                            event="error",
                            data={"error": "CancelledError", "detail": "Generation stopped by user.", "completed": False, "partial_chars": sum(len(c) for c in chunks)},
                        )
                        return
                    if not isinstance(evt, dict):
                        continue
                    tool_use = evt.get("current_tool_use")
                    if isinstance(tool_use, dict) and tool_use.get("name"):
                        t_id = str(tool_use.get("toolUseId") or tool_use.get("name"))
                        if t_id not in seen_tools:
                            seen_tools.add(t_id)
                            yield AgentEvent(
                                event="tool_execution",
                                data={"tool_name": str(tool_use["name"]), "tool_use_id": t_id},
                            )
                    delta = evt.get("data")
                    if isinstance(delta, str) and delta:
                        if ttft_ms is None:
                            ttft_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
                        delta_count += 1
                        chunks.append(delta)
                        yield AgentEvent(event="delta", data={"text": delta})
                    if "result" in evt:
                        completed_result = evt["result"]
        except TimeoutError:
            yield AgentEvent(
                event="error",
                data={"error": "TimeoutError", "detail": f"Model stream exceeded {stream_timeout}s timeout.", "completed": False, "partial_chars": sum(len(c) for c in chunks)},
            )
            return
        except asyncio.CancelledError:
            sig.set()
            raise

        if sig.is_set():
            yield AgentEvent(
                event="error",
                data={"error": "CancelledError", "detail": "Generation stopped before completion.", "completed": False, "partial_chars": sum(len(c) for c in chunks)},
            )
            return

        text = "".join(chunks)
        if not text and completed_result is not None and hasattr(completed_result, "message"):
            message = completed_result.message
            if isinstance(message, dict):
                blocks = message.get("content", [])
                text = "\n".join(str(b.get("text", "")) for b in blocks if isinstance(b, dict) and b.get("text"))

        dedup_hits = list({m.email_id: m for m in (*hits, *tool_hits)}.values())
        sources = [AgentSource(email_id=m.email_id, thread_id=m.thread_id, subject=m.subject,
            sender=m.sender, sent_at=m.sent_at if isinstance(m.sent_at, datetime) else datetime.now(timezone.utc)) for m in dedup_hits]
        yield AgentEvent(event="sources", data={"sources": [s.model_dump(mode="json") for s in sources]})
        assistant = self._sessions.add_message(
            user_id=user_id, account_id=account_id, session_id=session_id,
            role=MessageRole.ASSISTANT, content=text,
            metadata={"sources": [s.model_dump(mode="json") for s in sources]},
        )
        total_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
        yield AgentEvent(event="done", data={
            "user_message": user_msg.model_dump(mode="json"),
            "assistant_message": assistant.model_dump(mode="json"),
            "sources": [s.model_dump(mode="json") for s in sources],
            "memory_provider": scope.provider_name,
            "namespace_key": scope.namespace_key,
            "agent_provider": self.provider_name,
            "agent_mode": "live",
            "delta_count": delta_count,
            "ttft_ms": ttft_ms if ttft_ms is not None else total_ms,
            "total_ms": total_ms,
        })
