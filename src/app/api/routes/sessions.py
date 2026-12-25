"""Account- and user-scoped session and message endpoints."""

from __future__ import annotations

import asyncio
import json
import threading

from fastapi import APIRouter, Depends, Request, status
from fastapi.responses import StreamingResponse

from app.api.deps import AppContainer, get_container, read_account_scope, require_account_scope
from app.api.schemas import AddMessageRequest, AgentTurnRequest, CreateSessionRequest, RenameSessionRequest
from app.errors import AppError, ScopeIsolationError

router = APIRouter(prefix="/api/v1/sessions", tags=["sessions"])


async def _assert_account_active_now(container: AppContainer, user_id: str, account_id: str) -> None:
    """Validate durable workspace/account ownership without blocking on long background indexing."""
    lease = container.workspace.get_lease(user_id=user_id)
    if lease is not None:
        if lease.account_id != account_id:
            raise ScopeIsolationError("Active workspace lease does not match account")
        container.workspace._assert_lease_active(lease)
    else:
        account = container.accounts.get_account(user_id=user_id, account_id=account_id)
        if account.status.value != "active":
            raise ScopeIsolationError("Account workspace stopped being active before the write")


async def _fenced_session_write(container: AppContainer, user_id: str, account_id: str, write):
    lease = container.workspace.get_lease(user_id=user_id)
    if lease is not None and lease.account_id != account_id:
        raise ScopeIsolationError("Active workspace lease does not match account")
    if lease is not None:
        return await container.workspace.run_fenced_write(lease, write)
    # Synthetic/local accounts do not always allocate a durable Gmail lease.
    # Still hold the same coordinator gate and re-check account state so an
    # archive cannot race a request that passed the dependency just beforehand.
    async with container.workspace._gate:
        account = container.accounts.get_account(user_id=user_id, account_id=account_id)
        if account.status.value != "active":
            raise ScopeIsolationError("Account workspace stopped being active before the write")
        return await write()


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_session(
    payload: CreateSessionRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    await _assert_account_active_now(container, user_id, account_id)
    session = await asyncio.to_thread(
        container.sessions.create_session,
        user_id=user_id,
        account_id=account_id,
        title=payload.title,
        memory_provider=payload.memory_provider,
        metadata=payload.metadata,
    )
    return session.model_dump(mode="json")


@router.get("")
def list_sessions(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return read_account_scope(container, scope, lambda: [
        sess.model_dump(mode="json")
        for sess in container.sessions.list_sessions(user_id=user_id, account_id=account_id)
    ])


@router.get("/{session_id}")
def get_session(
    session_id: str,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    return container.sessions.get_session(
        user_id=user_id,
        account_id=account_id,
        session_id=session_id,
    ).model_dump(mode="json")


@router.put("/{session_id}")
async def rename_session(session_id: str, payload: RenameSessionRequest, scope: tuple[str, str] = Depends(require_account_scope), container: AppContainer = Depends(get_container)) -> dict[str, object]:
    user_id, account_id = scope
    await _assert_account_active_now(container, user_id, account_id)
    session = await asyncio.to_thread(container.sessions.rename_session, user_id=user_id, account_id=account_id, session_id=session_id, title=payload.title)
    return session.model_dump(mode="json")


@router.delete("/{session_id}")
async def delete_session(session_id: str, scope: tuple[str, str] = Depends(require_account_scope), container: AppContainer = Depends(get_container)) -> dict[str, bool]:
    user_id, account_id = scope
    await _assert_account_active_now(container, user_id, account_id)
    deleted = await asyncio.to_thread(container.sessions.delete_session, user_id=user_id, account_id=account_id, session_id=session_id)
    return {"deleted": deleted}


@router.post("/{session_id}/messages", status_code=status.HTTP_201_CREATED)
async def add_message(
    session_id: str,
    payload: AddMessageRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    await _assert_account_active_now(container, user_id, account_id)
    msg = await asyncio.to_thread(
        container.sessions.add_message,
        user_id=user_id,
        account_id=account_id,
        session_id=session_id,
        role=payload.role,
        content=payload.content,
        metadata=payload.metadata,
    )
    return msg.model_dump(mode="json")


@router.get("/{session_id}/messages")
def list_messages(
    session_id: str,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return [
        msg.model_dump(mode="json")
        for msg in container.sessions.list_messages(
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
        )
    ]


@router.post("/{session_id}/turns", status_code=status.HTTP_201_CREATED)
async def run_agent_turn(
    session_id: str,
    payload: AgentTurnRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    async def run_turn():
        return await container.orchestrator.handle_turn(
            user_id=user_id,
            account_id=account_id,
            session_id=session_id,
            user_input=payload.user_input,
            top_k=payload.top_k,
            remember_input=payload.remember_input,
        )

    result = await _fenced_session_write(container, user_id, account_id, run_turn)
    return {
        "user_message": result.user_message.model_dump(mode="json"),
        "assistant_message": result.assistant_message.model_dump(mode="json"),
        "recalled_memories": [m.model_dump(mode="json") for m in result.recalled_memories],
        "sources": [s.model_dump(mode="json") for s in result.sources],
        "matched_email_subjects": result.matched_email_subjects,
        "memory_provider": result.memory_provider,
        "namespace_key": result.namespace_key,
        "agent_provider": result.agent_provider,
        "agent_mode": result.agent_mode.value,
    }


@router.post("/{session_id}/turns/stream")
async def stream_agent_turn(
    session_id: str,
    payload: AgentTurnRequest,
    request: Request,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> StreamingResponse:
    user_id, account_id = scope
    cancel_signal = threading.Event()

    async def event_stream():
        try:
            def source():
                return container.orchestrator.stream_turn(
                    user_id=user_id,
                    account_id=account_id,
                    session_id=session_id,
                    user_input=payload.user_input,
                    top_k=payload.top_k,
                    remember_input=payload.remember_input,
                    cancel_signal=cancel_signal,
                )

            await _assert_account_active_now(container, user_id, account_id)

            async for evt in source():
                if await request.is_disconnected():
                    cancel_signal.set()
                    break
                yield f"event: {evt.event}\ndata: {json.dumps(evt.data)}\n\n"
        except asyncio.CancelledError:
            cancel_signal.set()
            raise
        except AppError as exc:
            err_payload = {"error": type(exc).__name__, "detail": str(exc)}
            yield f"event: error\ndata: {json.dumps(err_payload)}\n\n"

    return StreamingResponse(event_stream(), media_type="text/event-stream")
