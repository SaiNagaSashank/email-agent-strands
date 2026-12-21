"""Account-scoped inbox, thread, email, attachment, and sync endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from app.api.deps import AppContainer, get_container, require_account_scope, require_user_id
from app.api.schemas import GmailAuthorizeRequest, GmailCallbackRequest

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
    email_address = str(oauth_result["email_address"])
    target_account_id = oauth_result.get("target_account_id")

    if target_account_id:
        account = container.accounts.get_account(
            user_id=user_id, account_id=str(target_account_id)
        )
    else:
        existing = [
            a
            for a in container.accounts.list_accounts(user_id=user_id)
            if a.provider == "gmail" and a.external_account_id == email_address
        ]
        if existing:
            account = existing[0]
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
    return {
        "account": account.model_dump(mode="json"),
        "verified_email": email_address,
        "authorization_status": container.gmail_connector.get_token_status(
            user_id=user_id, account_id=account.account_id
        ),
    }


@router.get("/gmail/status")
async def gmail_auth_status(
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
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope

    async def _run() -> dict[str, object]:
        checkpoint = await container.email_sync.sync_account(
            user_id=user_id, account_id=account_id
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
        "checkpoint": checkpoint.model_dump(mode="json") if checkpoint else None,
    }


@router.get("/sync-status")
async def get_sync_status(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    checkpoint = container.email_sync.get_sync_checkpoint(user_id=user_id, account_id=account_id)
    return {
        "account_id": account_id,
        "checkpoint": checkpoint.model_dump(mode="json") if checkpoint else None,
    }


@router.get("/threads")
async def list_threads(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return [
        t.model_dump(mode="json")
        for t in container.email_sync.list_threads(user_id=user_id, account_id=account_id)
    ]


@router.get("/threads/{thread_id}")
async def get_thread_detail(
    thread_id: str,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    thread, messages, attachments_by_email = container.email_sync.get_thread_detail(
        user_id=user_id, account_id=account_id, thread_id=thread_id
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
async def list_messages(
    q: str | None = Query(default=None),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return [
        m.model_dump(mode="json")
        for m in container.email_sync.list_messages(user_id=user_id, account_id=account_id, query=q)
    ]


@router.get("/messages/{email_id}")
async def get_message_detail(
    email_id: str,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    msg, attachments = container.email_sync.get_message_detail(
        user_id=user_id, account_id=account_id, email_id=email_id
    )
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
