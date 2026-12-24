"""Local test identity and account isolation endpoints (Step 1)."""

from __future__ import annotations

from dataclasses import asdict

from fastapi import APIRouter, Depends, Query, status

from app.api.deps import AppContainer, get_container, require_user_id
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
async def resume_demo_session(
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    """Resume the existing primary local demo user that owns the richest active Gmail account.

    Prevents new browser tabs / cleared sessionStorage from silently creating a
    blank duplicate user identity with 0 emails while keeping every user's data
    strictly isolated under its original ``user_id``.
    """
    from sqlalchemy import func, select
    from app.db.orm import ConnectedAccountORM, EmailMessageORM
    from app.errors import NotFoundError
    from app.models.account import AccountStatus

    with container.db.session() as db:
        best_row = db.execute(
            select(
                ConnectedAccountORM.user_id,
                func.count(EmailMessageORM.email_id).label("msg_count"),
            )
            .outerjoin(
                EmailMessageORM,
                (EmailMessageORM.user_id == ConnectedAccountORM.user_id)
                & (EmailMessageORM.account_id == ConnectedAccountORM.account_id),
            )
            .where(
                ConnectedAccountORM.provider == "gmail",
                ConnectedAccountORM.status == AccountStatus.ACTIVE.value,
            )
            .group_by(ConnectedAccountORM.user_id, ConnectedAccountORM.account_id)
            .order_by(func.count(EmailMessageORM.email_id).desc(), ConnectedAccountORM.created_at.asc())
            .limit(1)
        ).first()
        if best_row is None:
            raise NotFoundError("No existing active Gmail demo workspace found")
        target_user_id = str(best_row[0])

    user = container.accounts.get_user(target_user_id)
    access_token = container.auth_sessions.issue_token(user.user_id)
    return {
        **user.model_dump(mode="json"),
        "access_token": access_token,
        "token_type": "bearer",
        "resumed": True,
    }


@router.get("/auth/me")
async def auth_me(
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    return container.accounts.get_user(user_id).model_dump(mode="json")


@router.get("/auth/bedrock-consent")
async def get_bedrock_consent(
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
async def set_bedrock_consent(
    payload: BedrockConsentRequest,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    authorized = container.workspace.set_bedrock_gmail_authorized(
        user_id=user_id, authorized=payload.authorized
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
async def list_accounts(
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
    await container.sync_scheduler.pause(user_id=user_id, account_id=account_id)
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
    await container.sync_scheduler.pause(user_id=user_id, account_id=account_id)
    container.jobs.cancel_all_for_account(user_id=user_id, account_id=account_id)
    async with container.workspace._gate:
        outcome, summary = await container.accounts.remove_account(
            user_id=user_id,
            account_id=account_id,
            retention_action=req.retention_action,
            confirm_clear=req.confirm_clear,
        )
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
async def get_workspace_status(
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    return container.workspace.get_workspace_status(user_id=user_id)


@router.get("/accounts/snapshots")
async def list_workspace_snapshots(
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
