"""Account-scoped background job endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from app.api.deps import AppContainer, get_container, require_account_scope

router = APIRouter(prefix="/api/v1/jobs", tags=["jobs"])


@router.get("")
async def list_jobs(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return [
        job.model_dump(mode="json")
        for job in container.jobs.list_jobs(user_id=user_id, account_id=account_id)
    ]


@router.get("/{job_id}")
async def get_job(
    job_id: str,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    return container.jobs.get_job(
        user_id=user_id, account_id=account_id, job_id=job_id
    ).model_dump(mode="json")


@router.post("/{job_id}/cancel")
async def cancel_job(
    job_id: str,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    return container.jobs.cancel_job(
        user_id=user_id, account_id=account_id, job_id=job_id
    ).model_dump(mode="json")
