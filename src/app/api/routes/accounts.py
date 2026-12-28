"""Local test identity and account isolation endpoints (Step 1)."""

from __future__ import annotations

import asyncio
from dataclasses import asdict

from fastapi import APIRouter, Depends, HTTPException, Query, status

from app.api.deps import AppContainer, get_container, require_user_id
from app.models.account import RetentionAction
from app.api.schemas import (
    BedrockConsentRequest,
    ConnectAccountRequest,
    CreateUserRequest,
    DeleteSnapshotRequest,
    ReconnectAccountRequest,
    RemoveAccountRequest,
)

router = APIRouter(prefix="/api/v1", tags=["accounts"])


@router.post("/users", status_code=status.HTTP_201_CREATED)
async def create_user(
    payload: CreateUserRequest,
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user = container.accounts.create_user(
        display_name=payload.display_name,
        email=payload.email,
        external_subject=payload.external_subject,
    )
    access_token = container.auth_sessions.issue_token(user.user_id)
    return {
        **user.model_dump(mode="json"),
        "access_token": access_token,
        "token_type": "bearer",
    }


@router.post("/auth/resume-demo")
def resume_demo_session(
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    """Renew a local session only after authenticating its existing identity."""
    user = container.accounts.get_user(user_id)
    return {
        **user.model_dump(mode="json"),
        "access_token": container.auth_sessions.issue_token(user_id),
        "token_type": "bearer",
    }


@router.get("/auth/me")
def auth_me(
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    return container.accounts.get_user(user_id).model_dump(mode="json")


@router.get("/auth/bedrock-consent")
def get_bedrock_consent(
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    return {
        "bedrock_gmail_authorized": container.workspace.is_bedrock_gmail_authorized(
            user_id=user_id
        ),
        "notice": (
            "Relevant email content will be processed by AWS Bedrock when the live AI "
            "assistant is enabled. Disabled by default."
        ),
    }


@router.post("/auth/bedrock-consent")
def set_bedrock_consent(
    payload: BedrockConsentRequest,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    authorized = container.workspace.set_bedrock_gmail_authorized(
        user_id=user_id, authorized=payload.authorized, account_id=payload.account_id
    )
    return {
        "bedrock_gmail_authorized": authorized,
        "notice": (
            "Relevant email content will be processed by AWS Bedrock when the live AI "
            "assistant is enabled."
        ),
    }


@router.post("/accounts", status_code=status.HTTP_201_CREATED)
async def connect_account(
    payload: ConnectAccountRequest,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    account = container.accounts.connect_account(
        user_id=user_id,
        display_label=payload.display_label,
        provider=payload.provider,
        external_account_id=payload.external_account_id,
        email=payload.email,
        retention_policy=payload.retention_policy,
        memory_provider=payload.memory_provider,
        set_active=payload.set_active,
    )
    return account.model_dump(mode="json")


@router.get("/accounts")
def list_accounts(
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    return [
        acct.model_dump(mode="json")
        for acct in container.accounts.list_accounts(user_id=user_id)
    ]


@router.post("/accounts/{account_id}/switch")
async def switch_account(
    account_id: str,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    ctx = container.accounts.switch_account(user_id=user_id, account_id=account_id)
    return asdict(ctx)


@router.post("/accounts/{account_id}/disconnect")
async def disconnect_account(
    account_id: str,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    await container.sync_scheduler.pause(user_id=user_id, account_id=account_id)
    account = container.accounts.disconnect_account(user_id=user_id, account_id=account_id)
    return account.model_dump(mode="json")


@router.post("/accounts/{account_id}/reconnect")
async def reconnect_account(
    account_id: str,
    payload: ReconnectAccountRequest,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    await container.sync_scheduler.pause(user_id=user_id, account_id=account_id, timeout_s=5.0)
    account, summary = await container.accounts.reconnect_account(
        user_id=user_id,
        account_id=account_id,
        retention_action=payload.retention_action,
        confirm_clear=payload.confirm_clear,
    )
    return {
        "account": account.model_dump(mode="json"),
        "clear_summary": asdict(summary) if summary is not None else None,
    }


@router.delete("/accounts/{account_id}")
async def remove_account(
    account_id: str,
    payload: RemoveAccountRequest | None = None,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    req = payload or RemoveAccountRequest()
    # Stop active sync and background indexing tasks BEFORE acquiring workspace gate
    # so removal never deadlocks behind an in-flight batch for this account.
    await container.sync_scheduler.pause(user_id=user_id, account_id=account_id, timeout_s=2.0)
    container.jobs.cancel_all_for_account(user_id=user_id, account_id=account_id)
    if req.force or req.retention_action == RetentionAction.CLEAR:
        # Force-terminate any busy Cognee worker process so cancelled/shielded RPCs
        # unblock immediately instead of holding _rpc_lock or workspace._gate.
        if "cognee" in container.memory_registry.list_names():
            cognee = container.memory_registry.get("cognee")
            force_restart = getattr(cognee, "force_restart", None)
            if force_restart is not None and (req.force or getattr(cognee, "_inflight", 0) > 0):
                await force_restart()
                await container.sync_scheduler.pause(
                    user_id=user_id, account_id=account_id, timeout_s=2.0
                )
    try:
        await asyncio.wait_for(container.workspace._gate.acquire(), timeout=15.0)
    except asyncio.TimeoutError as exc:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Workspace is still busy; retry removing the account.",
        ) from exc
    try:
        outcome, summary = await container.accounts.remove_account(
            user_id=user_id,
            account_id=account_id,
            retention_action=req.retention_action,
            confirm_clear=req.confirm_clear,
        )
    finally:
        container.workspace._gate.release()
    return {
        "account_id": account_id,
        "outcome": outcome,
        "clear_summary": asdict(summary) if summary is not None else None,
    }


@router.delete("/accounts/{account_id}/data")
async def clear_account_data(
    account_id: str,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    summary = await container.accounts.clear_account_data(
        user_id=user_id,
        account_id=account_id,
    )
    return asdict(summary)


@router.get("/accounts/workspace-status")
def get_workspace_status(
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    return container.workspace.get_workspace_status(user_id=user_id)


@router.get("/accounts/snapshots")
def list_workspace_snapshots(
    account_id: str | None = Query(default=None),
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    rows = (
        container.snapshots.list_account_snapshots(user_id=user_id, account_id=account_id)
        if account_id is not None
        else container.snapshots.list_snapshots(user_id=user_id)
    )
    return [asdict(item) for item in rows]


@router.get("/accounts/snapshots/{snapshot_id}")
async def inspect_workspace_snapshot(
    snapshot_id: str,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    return await container.snapshots.inspect_snapshot_metadata(user_id=user_id, snapshot_id=snapshot_id)


@router.post("/accounts/snapshots/{snapshot_id}/validate")
async def validate_workspace_snapshot(
    snapshot_id: str,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    manifest = await container.snapshots.validate_snapshot(user_id=user_id, snapshot_id=snapshot_id)
    return {"snapshot_id": snapshot_id, "valid": True, "completion_status": manifest["completion_status"]}


@router.post("/accounts/{account_id}/archive")
async def archive_workspace(
    account_id: str,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    snap = await container.snapshots.archive_workspace(
        user_id=user_id,
        account_id=account_id,
    )
    return asdict(snap)


@router.post("/accounts/snapshots/{snapshot_id}/restore")
async def restore_workspace_snapshot(
    snapshot_id: str,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    snap = await container.snapshots.restore_workspace(
        user_id=user_id,
        snapshot_id=snapshot_id,
    )
    account = container.accounts.get_account(user_id=user_id, account_id=snap.account_id)
    return {
        "snapshot": asdict(snap),
        "account": account.model_dump(mode="json"),
        "bedrock_gmail_authorized": container.workspace.is_bedrock_gmail_authorized(user_id=user_id),
    }


@router.delete("/accounts/snapshots/{snapshot_id}")
async def delete_workspace_snapshot(
    snapshot_id: str,
    payload: DeleteSnapshotRequest | None = None,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    req = payload or DeleteSnapshotRequest()
    return await container.snapshots.delete_snapshot(
        user_id=user_id,
        snapshot_id=snapshot_id,
        confirm_delete=req.confirm_delete,
    )
