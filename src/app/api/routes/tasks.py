"""Account-scoped task, deadline, calendar query, and extraction API routes."""

from __future__ import annotations

from datetime import datetime

from fastapi import APIRouter, Depends, Query, status

from app.api.deps import AppContainer, get_container, read_account_scope, require_account_scope
from app.errors import NotFoundError
from app.models.task import TaskCreateRequest, TaskPriority, TaskStatus, TaskUpdateRequest

router = APIRouter(prefix="/api/v1/tasks", tags=["tasks"])


@router.get("")
def list_tasks(
    task_status: TaskStatus | None = Query(default=None, alias="status"),
    priority: TaskPriority | None = Query(default=None),
    due_from: datetime | None = Query(default=None),
    due_to: datetime | None = Query(default=None),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    items = read_account_scope(container, scope, lambda: container.tasks.list_tasks(
        user_id=user_id,
        account_id=account_id,
        status=task_status,
        priority=priority,
        due_from=due_from,
        due_to=due_to,
    ))
    return [t.model_dump(mode="json") for t in items]


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_task(
    payload: TaskCreateRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    task = container.tasks.create_task(user_id=user_id, account_id=account_id, req=payload)
    return task.model_dump(mode="json")


@router.patch("/{task_id}")
async def update_task(
    task_id: str,
    payload: TaskUpdateRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    task = container.tasks.update_task(
        user_id=user_id, account_id=account_id, task_id=task_id, req=payload
    )
    return task.model_dump(mode="json")


@router.delete("/{task_id}")
async def delete_task(
    task_id: str,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    deleted = container.tasks.delete_task(user_id=user_id, account_id=account_id, task_id=task_id)
    if not deleted:
        raise NotFoundError("Task not found in account scope")
    return {"deleted": True, "task_id": task_id}


@router.get("/extraction-status")
def get_extraction_status(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    return container.tasks.get_extraction_status(
        user_id=user_id, account_id=account_id
    ).model_dump(mode="json")


@router.post("/extract")
async def trigger_task_extraction(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope

    async def _run(_job_id: str) -> dict[str, object]:
        ckpt = await container.tasks.extract_incremental(user_id=user_id, account_id=account_id)
        return ckpt.model_dump(mode="json")

    job = container.jobs.enqueue_scoped_task(
        user_id=user_id,
        account_id=account_id,
        job_type="task_extraction",
        task_fn=_run,
    )
    return {"job": job.model_dump(mode="json")}
