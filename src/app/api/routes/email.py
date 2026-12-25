"""Account-scoped inbox, thread, email, attachment, and sync endpoints."""

from __future__ import annotations

from dataclasses import asdict

from fastapi import APIRouter, Depends, Query

from app.api.deps import AppContainer, get_container, read_account_scope, require_account_scope, require_user_id
from app.api.schemas import (
    ConfirmGmailSwitchRequest,
    GmailAuthorizeRequest,
    GmailCallbackRequest,
    SyncWindowRequest,
)
from app.db.orm import PendingAccountSwitchORM
from app.errors import ConflictError, NotFoundError, ScopeIsolationError
from app.models.account import (
    AccountStatus,
    CurrentAccountSwitchAction,
    RetentionAction,
    TargetAccountSwitchAction,
    new_id,
    utc_now,
)

router = APIRouter(prefix="/api/v1/email", tags=["email"])


@router.get("/connector")
async def connector_capabilities(
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    return container.email_connector.capabilities.model_dump(mode="json")


@router.get("/connectors")
async def list_connectors(
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    return {
        "connectors": [
            container.email_connector.capabilities.model_dump(mode="json"),
            container.gmail_connector.capabilities.model_dump(mode="json"),
        ],
        "gmail_oauth_configured": container.gmail_connector.is_configured(),
    }


@router.post("/gmail/authorize")
async def gmail_authorize(
    payload: GmailAuthorizeRequest | None = None,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    req = payload or GmailAuthorizeRequest()
    if req.account_id is not None:
        container.accounts.get_account(user_id=user_id, account_id=req.account_id)
    return container.gmail_connector.initiate_authorization(
        user_id=user_id,
        account_id=req.account_id,
        redirect_uri=req.redirect_uri,
    )


@router.post("/gmail/callback")
async def gmail_callback(
    payload: GmailCallbackRequest,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    oauth_result = await container.gmail_connector.complete_oauth_callback(
        user_id=user_id,
        code=payload.code,
        state=payload.state,
    )
    email_address = str(oauth_result["email_address"]).strip().lower()
    target_account_id = oauth_result.get("target_account_id")
    if target_account_id is not None:
        target = container.accounts.get_account(user_id=user_id, account_id=target_account_id)
        if target.provider != "gmail" or (target.external_account_id or "").casefold() != email_address:
            raise ScopeIsolationError("Reconnect must use the same verified Gmail account.")
    gmail_accounts = [
        a for a in container.accounts.list_accounts(user_id=user_id) if a.provider == "gmail"
    ]
    same_account = next(
        (a for a in gmail_accounts if (a.external_account_id or "").casefold() == email_address),
        None,
    )
    other_existing = next(
        (
            a
            for a in gmail_accounts
            if (a.external_account_id or "").casefold() != email_address
            and a.status in (AccountStatus.ACTIVE, AccountStatus.DISCONNECTED, AccountStatus.CLEARING)
        ),
        None,
    )

    # Different Gmail account exists -> require explicit confirmation before clearing it
    if other_existing is not None:
        switch_id = new_id("sw")
        enc_access = container.token_cipher.encrypt(str(oauth_result["access_token"]))
        raw_refresh = oauth_result.get("refresh_token")
        enc_refresh = container.token_cipher.encrypt(str(raw_refresh)) if raw_refresh else None
        with container.db.session() as db:
            db.add(
                PendingAccountSwitchORM(
                    switch_id=switch_id,
                    user_id=user_id,
                    previous_account_id=other_existing.account_id,
                    new_email_address=email_address,
                    encrypted_access_token=enc_access,
                    encrypted_refresh_token=enc_refresh,
                    scope=str(oauth_result["scope"]),
                    expires_at=oauth_result.get("expires_at"),
                    created_at=utc_now(),
                )
            )
        target_snapshot = container.snapshots.get_latest_snapshot_for_email(
            user_id=user_id, email=email_address
        )
        return {
            "status": "confirmation_required",
            "pending_switch_id": switch_id,
            "previous_account": other_existing.model_dump(mode="json"),
            "verified_email": email_address,
            "target_snapshot": asdict(target_snapshot) if target_snapshot is not None else None,
        }

    if same_account is not None:
        if same_account.status == AccountStatus.ARCHIVED:
            target_snapshot = container.snapshots.get_latest_snapshot_for_email(
                user_id=user_id, email=email_address
            )
            if target_snapshot is not None:
                await container.snapshots.restore_workspace(
                    user_id=user_id, snapshot_id=target_snapshot.snapshot_id
                )
                account = container.accounts.get_account(
                    user_id=user_id, account_id=target_snapshot.account_id
                )
            else:
                account, _ = await container.accounts.reconnect_account(
                    user_id=user_id,
                    account_id=same_account.account_id,
                    retention_action=RetentionAction.RETAIN,
                )
        elif same_account.status != AccountStatus.ACTIVE:
            account, _ = await container.accounts.reconnect_account(
                user_id=user_id,
                account_id=same_account.account_id,
                retention_action=RetentionAction.RETAIN,
            )
        else:
            account = same_account
    else:
        account = container.accounts.connect_account(
            user_id=user_id,
            display_label=payload.display_label or f"Gmail ({email_address})",
            provider="gmail",
            external_account_id=email_address,
            email=email_address,
        )

    container.gmail_connector.save_account_tokens(
        user_id=user_id,
        account_id=account.account_id,
        external_account_id=email_address,
        access_token=str(oauth_result["access_token"]),
        refresh_token=oauth_result.get("refresh_token"),
        scope=str(oauth_result["scope"]),
        expires_at=oauth_result.get("expires_at"),
    )
    ai_authorized = container.workspace.is_bedrock_gmail_authorized(user_id=user_id)
    existing_chk = container.email_sync.get_sync_checkpoint(
        user_id=user_id, account_id=account.account_id
    )
    if existing_chk is None:
        from app.models.email import EmailSyncCheckpoint

        with container.db.session() as db:
            container.email_sync._repo.upsert_checkpoint(
                db,
                EmailSyncCheckpoint(
                    user_id=user_id,
                    account_id=account.account_id,
                    provider="gmail",
                    stage="latest_100",
                    status="awaiting_setup",
                    paused=True,
                    sync_window_days=10,
                    memory_window_days=10,
                    setup_completed=False,
                    coverage_label="Choose sync & Cognee day window to begin",
                ),
            )
    else:
        if existing_chk.status == "reauth_required" or (
            existing_chk.paused and existing_chk.setup_completed
        ):
            with container.db.session() as db:
                existing_chk.paused = False
                existing_chk.status = "resumed"
                existing_chk.consecutive_failures = 0
                existing_chk.next_retry_at = None
                existing_chk.error_summary = None
                container.email_sync._repo.upsert_checkpoint(db, existing_chk)
        if existing_chk.setup_completed:
            container.sync_scheduler.ensure_started(user_id=user_id, account_id=account.account_id)
    return {
        "status": "connected",
        "account": account.model_dump(mode="json"),
        "verified_email": email_address,
        "bedrock_gmail_authorized": ai_authorized,
        "authorization_status": container.gmail_connector.get_token_status(
            user_id=user_id, account_id=account.account_id
        ),
    }


@router.post("/gmail/confirm-switch")
async def confirm_gmail_switch(
    payload: ConfirmGmailSwitchRequest,
    user_id: str = Depends(require_user_id),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    current_action = payload.current_account_action
    if current_action is None and payload.confirm_clear:
        current_action = CurrentAccountSwitchAction.CLEAR
    if current_action is None:
        raise ConflictError(
            "Explicit decision for the current account ('archive' or 'clear') is required."
        )

    with container.db.session() as db:
        row = db.get(PendingAccountSwitchORM, payload.pending_switch_id)
        if row is None:
            raise NotFoundError("Pending Gmail account switch not found")
        if row.user_id != user_id:
            raise ScopeIsolationError("Pending switch does not belong to the authenticated user")
        prev_account_id = row.previous_account_id
        new_email = row.new_email_address
        access_token = container.token_cipher.decrypt(row.encrypted_access_token)
        refresh_token = (
            container.token_cipher.decrypt(row.encrypted_refresh_token)
            if row.encrypted_refresh_token
            else None
        )
        scope = row.scope
        expires_at = row.expires_at

    target_snapshot = container.snapshots.get_latest_snapshot_for_email(
        user_id=user_id, email=new_email
    )
    if target_snapshot is not None and payload.target_account_action is None:
        raise ConflictError(
            "Target account has an archived workspace snapshot; choose 'restore' or 'fresh'."
        )
    if (
        target_snapshot is not None
        and payload.target_account_action == TargetAccountSwitchAction.FRESH
        and not payload.confirm_fresh
    ):
        raise ConflictError(
            "Explicit confirmation (confirm_fresh=true) is required to start fresh when a snapshot exists."
        )

    archived_snapshot = None
    clear_summary = None

    if target_snapshot is not None and payload.target_account_action == TargetAccountSwitchAction.RESTORE:
        if current_action == CurrentAccountSwitchAction.ARCHIVE:
            archived_snapshot = await container.snapshots.archive_workspace(
                user_id=user_id, account_id=prev_account_id
            )
        else:
            _, clear_summary = await container.accounts.remove_account(
                user_id=user_id,
                account_id=prev_account_id,
                retention_action=RetentionAction.CLEAR,
                confirm_clear=True,
            )
        await container.snapshots.restore_workspace(
            user_id=user_id, snapshot_id=target_snapshot.snapshot_id
        )
        new_account = container.accounts.get_account(
            user_id=user_id, account_id=target_snapshot.account_id
        )
    elif current_action == CurrentAccountSwitchAction.ARCHIVE:
        archived_snapshot = await container.snapshots.archive_workspace(
            user_id=user_id, account_id=prev_account_id
        )
        if target_snapshot is not None and payload.target_account_action == TargetAccountSwitchAction.FRESH:
            await container.snapshots.delete_snapshot(
                user_id=user_id, snapshot_id=target_snapshot.snapshot_id, confirm_delete=True
            )
        new_account = container.accounts.connect_account(
            user_id=user_id,
            display_label=payload.display_label or f"Gmail ({new_email})",
            provider="gmail",
            external_account_id=new_email,
            email=new_email,
        )
    else:
        if target_snapshot is not None and payload.target_account_action == TargetAccountSwitchAction.FRESH:
            await container.snapshots.delete_snapshot(
                user_id=user_id, snapshot_id=target_snapshot.snapshot_id, confirm_delete=True
            )
        new_account, clear_summary = await container.accounts.replace_active_gmail_account(
            user_id=user_id,
            previous_account_id=prev_account_id,
            new_email_address=new_email,
            display_label=payload.display_label,
        )

    container.gmail_connector.save_account_tokens(
        user_id=user_id,
        account_id=new_account.account_id,
        external_account_id=new_email,
        access_token=access_token,
        refresh_token=refresh_token,
        scope=scope,
        expires_at=expires_at,
    )
    ai_authorized = container.workspace.is_bedrock_gmail_authorized(user_id=user_id)
    with container.db.session() as db:
        row = db.get(PendingAccountSwitchORM, payload.pending_switch_id)
        if row is not None:
            db.delete(row)

    container.sync_scheduler.ensure_started(user_id=user_id, account_id=new_account.account_id)
    return {
        "status": "connected",
        "account": new_account.model_dump(mode="json"),
        "verified_email": new_email,
        "archived_snapshot": asdict(archived_snapshot) if archived_snapshot is not None else None,
        "restored_from_snapshot": (
            target_snapshot.snapshot_id
            if target_snapshot is not None
            and payload.target_account_action == TargetAccountSwitchAction.RESTORE
            else None
        ),
        "previous_cleared": (
            {
                "emails_deleted": clear_summary.emails_deleted,
                "threads_deleted": clear_summary.threads_deleted,
                "jobs_deleted": clear_summary.jobs_deleted,
            }
            if clear_summary is not None
            else None
        ),
        "authorization_status": container.gmail_connector.get_token_status(
            user_id=user_id, account_id=new_account.account_id
        ),
    }


@router.get("/gmail/status")
def gmail_auth_status(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    return {
        "account_id": account_id,
        "gmail_oauth_configured": container.gmail_connector.is_configured(),
        "authorization_status": container.gmail_connector.get_token_status(
            user_id=user_id, account_id=account_id
        ),
    }


@router.post("/sync")
async def sync_account_emails(
    background: bool = Query(default=False),
    batch_size: int | None = Query(default=None, ge=1, le=500),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope

    if background:
        checkpoint = await container.sync_scheduler.trigger_now(user_id=user_id, account_id=account_id)
        return {
            "scheduler_started": container.sync_scheduler.is_running(user_id=user_id, account_id=account_id),
            "scheduler": container.sync_scheduler.get_scheduler_status(user_id=user_id, account_id=account_id),
            "checkpoint": checkpoint.model_dump(mode="json") if checkpoint else None,
        }

    async def _run() -> dict[str, object]:
        checkpoint = await container.email_sync.sync_account(
            user_id=user_id, account_id=account_id, batch_size=batch_size
        )
        return {
            "checkpoint_id": checkpoint.checkpoint_id,
            "emails_synced": checkpoint.emails_synced,
            "cursor": checkpoint.cursor,
        }

    job = await container.jobs.run_scoped_task(
        user_id=user_id,
        account_id=account_id,
        job_type="email_incremental_sync",
        task_fn=_run,
    )
    checkpoint = container.email_sync.get_sync_checkpoint(user_id=user_id, account_id=account_id)
    return {
        "job": job.model_dump(mode="json"),
        "scheduler_started": False,
        "scheduler": container.sync_scheduler.get_scheduler_status(user_id=user_id, account_id=account_id),
        "checkpoint": checkpoint.model_dump(mode="json") if checkpoint else None,
    }


@router.post("/sync/pause")
async def pause_account_sync(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    checkpoint = container.sync_scheduler.request_pause(user_id=user_id, account_id=account_id)
    return {
        "account_id": account_id,
        "checkpoint": checkpoint.model_dump(mode="json") if checkpoint else None,
        "scheduler": container.sync_scheduler.get_scheduler_status(user_id=user_id, account_id=account_id),
    }


@router.post("/sync/resume")
async def resume_account_sync(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    checkpoint = await container.sync_scheduler.resume(user_id=user_id, account_id=account_id)
    return {
        "account_id": account_id,
        "checkpoint": checkpoint.model_dump(mode="json") if checkpoint else None,
        "scheduler": container.sync_scheduler.get_scheduler_status(user_id=user_id, account_id=account_id),
    }


@router.post("/sync/retry")
async def retry_account_sync(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    checkpoint = await container.sync_scheduler.retry_failures(user_id=user_id, account_id=account_id)
    return {
        "account_id": account_id,
        "checkpoint": checkpoint.model_dump(mode="json") if checkpoint else None,
        "scheduler": container.sync_scheduler.get_scheduler_status(user_id=user_id, account_id=account_id),
    }


@router.put("/sync/window")
async def set_sync_window(
    payload: SyncWindowRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    update_mem = "memory_window_days" in payload.model_fields_set
    checkpoint = container.email_sync.set_sync_window(
        user_id=user_id,
        account_id=account_id,
        window_days=payload.window_days,
        memory_window_days=payload.memory_window_days,
        update_memory_window=update_mem,
        setup_completed=payload.setup_completed,
    )
    if checkpoint.stage != "completed" and not checkpoint.paused:
        container.sync_scheduler.ensure_started(user_id=user_id, account_id=account_id)
        await container.sync_scheduler.trigger_now(user_id=user_id, account_id=account_id)
    return {
        "account_id": account_id,
        "checkpoint": checkpoint.model_dump(mode="json"),
        "scheduler": container.sync_scheduler.get_scheduler_status(user_id=user_id, account_id=account_id),
    }


@router.get("/sync-status")
def get_sync_status(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    checkpoint = container.email_sync.get_sync_checkpoint(user_id=user_id, account_id=account_id)
    return {
        "account_id": account_id,
        "checkpoint": checkpoint.model_dump(mode="json") if checkpoint else None,
        "scheduler": container.sync_scheduler.get_scheduler_status(user_id=user_id, account_id=account_id),
    }


@router.get("/threads")
def list_threads(
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return read_account_scope(container, scope, lambda: [
        thread.model_dump(mode="json") for thread in container.email_sync.list_threads(
            user_id=user_id, account_id=account_id, limit=limit, offset=offset,
        )
    ])


@router.get("/threads/{thread_id}")
def get_thread_detail(
    thread_id: str,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    thread, messages, attachments_by_email = read_account_scope(
        container, scope, lambda: container.email_sync.get_thread_detail(
            user_id=user_id, account_id=account_id, thread_id=thread_id,
        ),
    )
    return {
        "thread": thread.model_dump(mode="json"),
        "messages": [
            {
                **msg.model_dump(mode="json"),
                "attachments": [
                    att.model_dump(mode="json")
                    for att in attachments_by_email.get(msg.email_id, [])
                ],
            }
            for msg in messages
        ],
    }


@router.get("/messages")
def list_messages(
    q: str | None = Query(default=None, max_length=500),
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    unread: bool = False,
    with_attachments: bool = False,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return read_account_scope(container, scope, lambda: [
        m.model_dump(mode="json", exclude={"body_html", "body_text"})
        for m in container.email_sync.list_messages(
            user_id=user_id, account_id=account_id, query=q, limit=limit, offset=offset,
            unread=unread, with_attachments=with_attachments, include_body=False,
        )
    ])


@router.get("/messages/{email_id}")
def get_message_detail(
    email_id: str,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    msg, attachments = read_account_scope(container, scope, lambda: container.email_sync.get_message_detail(
        user_id=user_id, account_id=account_id, email_id=email_id,
    ))
    return {
        "message": msg.model_dump(mode="json"),
        "attachments": [a.model_dump(mode="json") for a in attachments],
    }


@router.get("/attachments/{attachment_id}")
async def get_attachment(
    attachment_id: str,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    att, content_bytes = await container.email_sync.get_attachment_with_content(
        user_id=user_id, account_id=account_id, attachment_id=attachment_id
    )
    return {
        "attachment": att.model_dump(mode="json"),
        "preview_text": content_bytes.decode("utf-8", errors="replace"),
    }
