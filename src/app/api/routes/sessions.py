"""Account- and user-scoped session and message endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, status

from app.api.deps import AppContainer, get_container, require_account_scope
from app.api.schemas import AddMessageRequest, AgentTurnRequest, CreateSessionRequest

router = APIRouter(prefix="/api/v1/sessions", tags=["sessions"])


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_session(
    payload: CreateSessionRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    session = container.sessions.create_session(
        user_id=user_id,
        account_id=account_id,
        title=payload.title,
        memory_provider=payload.memory_provider,
        metadata=payload.metadata,
    )
    return session.model_dump(mode="json")


@router.get("")
async def list_sessions(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return [
        sess.model_dump(mode="json")
        for sess in container.sessions.list_sessions(user_id=user_id, account_id=account_id)
    ]


@router.get("/{session_id}")
async def get_session(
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


@router.post("/{session_id}/messages", status_code=status.HTTP_201_CREATED)
async def add_message(
    session_id: str,
    payload: AddMessageRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    msg = container.sessions.add_message(
        user_id=user_id,
        account_id=account_id,
        session_id=session_id,
        role=payload.role,
        content=payload.content,
        metadata=payload.metadata,
    )
    return msg.model_dump(mode="json")


@router.get("/{session_id}/messages")
async def list_messages(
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
    result = await container.orchestrator.handle_turn(
        user_id=user_id,
        account_id=account_id,
        session_id=session_id,
        user_input=payload.user_input,
        top_k=payload.top_k,
        remember_input=payload.remember_input,
    )
    return {
        "user_message": result.user_message.model_dump(mode="json"),
        "assistant_message": result.assistant_message.model_dump(mode="json"),
        "recalled_memories": [m.model_dump(mode="json") for m in result.recalled_memories],
        "matched_email_subjects": result.matched_email_subjects,
        "memory_provider": result.memory_provider,
        "namespace_key": result.namespace_key,
    }
