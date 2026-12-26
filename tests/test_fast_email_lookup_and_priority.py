"""Tests and benchmarks for fast deterministic email lookup and ingestion-independent query latency."""

from __future__ import annotations

import asyncio
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

from app.api.deps import build_container
from app.config import Settings
from app.email.base import ConnectorEmailPayload, ConnectorThreadPayload
from app.integrations.live.agent import StrandsAgentService
from app.integrations.live.worker import _PriorityRpcGate


@pytest.mark.asyncio
async def test_fast_lookup_bypasses_ingestion_backlog_and_distinguishes_sender_vs_content(
    tmp_path: Path,
) -> None:
    settings = Settings(
        database_url=f"sqlite:///{(tmp_path / 'app.sqlite3').as_posix()}",
        agent_provider_mode="mock",
        memory_provider_mode="mock",
        object_storage_mode="mock",
    )
    container = build_container(settings)
    user = container.accounts.create_user(display_name="Bench User")
    acct_a = container.accounts.connect_account(
        user_id=user.user_id, display_label="Acct A", memory_provider="mock_cognee"
    )
    acct_b = container.accounts.connect_account(
        user_id=user.user_id, display_label="Acct B", memory_provider="mock_cognee"
    )

    connector = container.email_sync._connectors["mock_gmail"]
    threads_a = connector._get_threads(acct_a.account_id)  # type: ignore[attr-defined]
    now = datetime(2026, 12, 23, 12, 0, tzinfo=timezone.utc)
    # Seed 25 synthetic emails including 1 sender match and 1 subject/body match for Ollama
    for idx in range(1, 24):
        msg = ConnectorEmailPayload(
            external_message_id=f"msg_{idx}",
            external_thread_id=f"thr_{idx}",
            sender=f"colleague{idx}@example.com",
            recipients=["demo@example.com"],
            subject=f"Weekly Sync #{idx}",
            body_text=f"Routine update {idx}.",
            snippet=f"Routine update {idx}.",
            sent_at=now,
        )
        threads_a.append(
            ConnectorThreadPayload(
                external_thread_id=msg.external_thread_id,
                subject=msg.subject,
                snippet=msg.snippet,
                participants=[msg.sender],
                last_message_at=now,
                messages=[msg],
            )
        )
    sender_msg = ConnectorEmailPayload(
        external_message_id="msg_ollama_sender",
        external_thread_id="thr_ollama_sender",
        sender="Ollama <hello@ollama.com>",
        recipients=["demo@example.com"],
        subject="Local Model Release Notes",
        body_text="New GGUF weights available.",
        snippet="New GGUF weights available.",
        sent_at=now,
    )
    content_msg = ConnectorEmailPayload(
        external_message_id="msg_ollama_content",
        external_thread_id="thr_ollama_content",
        sender="infra@company.local",
        recipients=["demo@example.com"],
        subject="Ollama workstation setup",
        body_text="Please benchmark Ollama on the dev box.",
        snippet="Please benchmark Ollama on the dev box.",
        sent_at=now,
    )
    for m in (sender_msg, content_msg):
        threads_a.append(
            ConnectorThreadPayload(
                external_thread_id=m.external_thread_id,
                subject=m.subject,
                snippet=m.snippet,
                participants=[m.sender],
                last_message_at=now,
                messages=[m],
            )
        )

    await container.email_sync.sync_account(
        user_id=user.user_id, account_id=acct_a.account_id, batch_size=30
    )
    sess_a = container.sessions.create_session(
        user_id=user.user_id, account_id=acct_a.account_id, title="Lookup"
    )

    # Wrap memory lifecycle to assert zero memory/LLM calls and simulate active slow ingestion
    class _SpyMemory:
        def __init__(self, inner):
            self._inner = inner
            self.calls = 0

        def resolve_scope(self, **kw):
            return self._inner.resolve_scope(**kw)

        async def search_memories(self, **kw):
            self.calls += 1
            await asyncio.sleep(5.0)
            return []

        async def add_memory(self, **kw):
            self.calls += 1
            await asyncio.sleep(5.0)
            return None

    spy_mem = _SpyMemory(container.memory_lifecycle)
    agent_svc = StrandsAgentService(
        sessions=container.sessions,
        memory_lifecycle=spy_mem,
        email_sync=container.email_sync,
        agent_factory=lambda **_kw: pytest.fail("Bedrock LLM must not be called for deterministic lookup"),
    )

    # Simulate an active background ingestion task holding memory provider busy
    lease_a = container.workspace.mark_active_account(user_id=user.user_id, account_id=acct_a.account_id)
    bg_busy = asyncio.create_task(asyncio.sleep(2.0))
    try:
        t0 = time.perf_counter()
        events = [
            ev
            async for ev in agent_svc.stream_turn(
                user_id=user.user_id,
                account_id=acct_a.account_id,
                session_id=sess_a.session_id,
                user_input="Is there any mail from Ollama?",
                remember_input=True,
            )
        ]
        elapsed = time.perf_counter() - t0
    finally:
        bg_busy.cancel()
        with pytest.raises(asyncio.CancelledError):
            await bg_busy

    assert elapsed < 1.0, f"Deterministic lookup took {elapsed:.3f}s (target < 1.0s)"
    assert spy_mem.calls == 0
    done_evt = next(e for e in events if e.event == "done")
    print(
        f"\nBENCHMARK fast_lookup_elapsed_ms={elapsed * 1000.0:.2f} "
        f"ttft_ms={done_evt.data['ttft_ms']} total_ms={done_evt.data['total_ms']} "
        f"sources={len(done_evt.data['sources'])}"
    )
    text = done_evt.data["assistant_message"]["content"]
    assert "[Sender match]" in text
    assert "[Subject/Body match]" in text
    assert "Local Model Release Notes" in text
    assert "Ollama workstation setup" in text
    assert len(done_evt.data["sources"]) == 2

    # Account isolation: switching to Account B must NOT see Account A's Ollama emails
    container.accounts.switch_account(
        user_id=user.user_id, account_id=acct_b.account_id
    )
    sess_b = container.sessions.create_session(
        user_id=user.user_id, account_id=acct_b.account_id, title="Lookup B"
    )
    events_b = [
        ev
        async for ev in agent_svc.stream_turn(
            user_id=user.user_id,
            account_id=acct_b.account_id,
            session_id=sess_b.session_id,
            user_input="Is there any mail from Ollama?",
        )
    ]
    done_b = next(e for e in events_b if e.event == "done")
    assert "No matching emails" in done_b.data["assistant_message"]["content"]
    assert done_b.data["sources"] == []

    # Bounded memory timeout fallback for non-lookup queries when worker is busy
    container.accounts.switch_account(
        user_id=user.user_id, account_id=acct_a.account_id
    )

    class _FakeAgent:
        async def stream_async(self, prompt: str, **_kw):
            yield {"data": "Summary ready."}

    llm_svc = StrandsAgentService(
        sessions=container.sessions,
        memory_lifecycle=spy_mem,
        email_sync=container.email_sync,
        agent_factory=lambda **_kw: _FakeAgent(),
    )
    events_llm = [
        ev
        async for ev in llm_svc.stream_turn(
            user_id=user.user_id,
            account_id=acct_a.account_id,
            session_id=sess_a.session_id,
            user_input="Summarize the Ollama release notes",
            memory_timeout=0.05,
        )
    ]
    stages = [e.data.get("stage") for e in events_llm if e.event == "status"]
    assert any(s in stages for s in ("memory_retrieval_skipped_busy", "memory_retrieval_skipped_local_hits"))

    # Explicit knowledge graph / memory query MUST invoke search_memories even when local hits exist
    events_graph = [
        ev
        async for ev in llm_svc.stream_turn(
            user_id=user.user_id,
            account_id=acct_a.account_id,
            session_id=sess_a.session_id,
            user_input="What does my knowledge graph remember about Ollama?",
            memory_timeout=0.05,
        )
    ]
    graph_stages = [e.data.get("stage") for e in events_graph if e.event == "status"]
    assert "memory_retrieval_started" in graph_stages
    assert spy_mem.calls >= 1
    assert any(e.event == "done" for e in events_llm)

    # Cancellation latency check
    cancel_sig = threading.Event()

    class _SlowAgent:
        async def stream_async(self, prompt: str, **_kw):
            for i in range(20):
                await asyncio.sleep(0.05)
                yield {"data": f"tok{i}"}

    cancel_svc = StrandsAgentService(
        sessions=container.sessions,
        memory_lifecycle=container.memory_lifecycle,
        email_sync=container.email_sync,
        agent_factory=lambda **_kw: _SlowAgent(),
    )
    t_cancel0 = time.perf_counter()
    cancel_events = []
    async for ev in cancel_svc.stream_turn(
        user_id=user.user_id,
        account_id=acct_a.account_id,
        session_id=sess_a.session_id,
        user_input="Summarize the Ollama release notes",
        cancel_signal=cancel_sig,
    ):
        cancel_events.append(ev)
        if ev.event == "delta":
            cancel_sig.set()
    cancel_elapsed = time.perf_counter() - t_cancel0
    print(f"BENCHMARK cancel_elapsed_ms={cancel_elapsed * 1000.0:.2f}")
    assert cancel_elapsed < 1.0
    assert not any(e.event == "done" for e in cancel_events)
    assert any(e.event in ("cancelled", "error") for e in cancel_events)


@pytest.mark.asyncio
async def test_priority_rpc_gate_prioritizes_interactive_queries_over_ingestion() -> None:
    gate = _PriorityRpcGate()
    order: list[str] = []

    await gate.acquire(1)  # Initial ingestion batch holds gate

    async def bg_ingest() -> None:
        async with gate.prioritized(1):
            order.append("bg_ingest")

    async def interactive_query() -> None:
        async with gate.prioritized(0):
            order.append("interactive_query")

    bg_task = asyncio.create_task(bg_ingest())
    await asyncio.sleep(0)
    iq_task = asyncio.create_task(interactive_query())
    await asyncio.sleep(0)

    await gate.release()
    await asyncio.gather(bg_task, iq_task)
    assert order == ["interactive_query", "bg_ingest"]
