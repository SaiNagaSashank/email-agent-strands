"""Memory provider registry, switching, namespace, and scoped memory endpoints."""

from __future__ import annotations

import asyncio

from fastapi import APIRouter, Depends, HTTPException, Query, status

from app.api.deps import AppContainer, get_container, require_account_scope
from app.api.schemas import SearchMemoryRequest, SwitchProviderRequest
from app.errors import ProviderUnavailableError
from app.integrations.live.providers import RetryableMemoryProviderError
from app.models.memory import MemoryCreateRequest, MemoryUpdateRequest

router = APIRouter(prefix="/api/v1/memory", tags=["memory"])


@router.get("/providers")
async def list_providers(
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    return [cap.model_dump(mode="json") for cap in container.memory_registry.list_capabilities()]


@router.get("/providers/health")
async def provider_health(
    container: AppContainer = Depends(get_container),
) -> dict[str, dict[str, object]]:
    return container.provider_observations.payload()["memory"]


@router.post("/switch")
async def switch_provider(
    payload: SwitchProviderRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    namespace = container.memory_lifecycle.switch_account_provider(
        user_id=user_id,
        account_id=account_id,
        target_provider=payload.provider_name,
        session_id=payload.session_id,
    )
    return namespace.model_dump(mode="json")


@router.get("/namespaces")
def list_namespaces(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return [
        ns.model_dump(mode="json")
        for ns in container.memory_lifecycle.list_namespaces(
            user_id=user_id,
            account_id=account_id,
        )
    ]


@router.get("/sync-status")
def list_sync_statuses(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return [
        st.model_dump(mode="json")
        for st in container.sync_service.list_statuses(
            user_id=user_id,
            account_id=account_id,
        )
    ]


@router.get("/coverage")
async def get_ingestion_coverage(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    return await container.email_sync.get_ingestion_coverage(
        user_id=user_id, account_id=account_id
    )


@router.get("/metrics")
def get_ingestion_metrics(
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    _ = scope
    ingestor = container.email_sync._ingestor
    if ingestor is None:
        return {}
    return {
        name: ingestor.metrics.summarize(name).to_dict()
        for name in container.memory_registry.list_names()
        if "Stub only" not in container.memory_registry.get(name).capabilities.notes
    }


@router.post("/backfill")
async def backfill_memory_provider(
    provider_name: str | None = Query(default=None),
    background: bool = Query(default=False),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    if background:
        async def _bg_backfill(_job_id: str) -> dict[str, object]:
            return dict(
                await container.email_sync.backfill_provider(
                    user_id=user_id, account_id=account_id, provider_name=provider_name
                )
            )

        job = container.jobs.enqueue_scoped_task(
            user_id=user_id,
            account_id=account_id,
            job_type=f"memory_backfill:{provider_name or 'active'}",
            task_fn=_bg_backfill,
        )
        return {"queued": True, "job": job.model_dump(mode="json")}
    return dict(
        await container.email_sync.backfill_provider(
            user_id=user_id, account_id=account_id, provider_name=provider_name
        )
    )


@router.post("/items", status_code=status.HTTP_201_CREATED)
async def add_memory_item(
    payload: MemoryCreateRequest,
    provider_name: str | None = Query(default=None),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    record = await container.memory_lifecycle.add_memory(
        user_id=user_id,
        account_id=account_id,
        provider_name=provider_name,
        request=payload,
    )
    return record.model_dump(mode="json")


@router.put("/items/{memory_id}")
@router.patch("/items/{memory_id}")
async def update_memory_item(
    memory_id: str,
    payload: MemoryUpdateRequest,
    provider_name: str | None = Query(default=None),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    try:
        record = await container.memory_lifecycle.update_memory(
            user_id=user_id,
            account_id=account_id,
            memory_id=memory_id,
            request=payload,
            provider_name=provider_name,
        )
        return record.model_dump(mode="json")
    except NotImplementedError as exc:
        raise HTTPException(status_code=status.HTTP_501_NOT_IMPLEMENTED, detail=str(exc)) from exc


@router.delete("/items/{memory_id}")
async def delete_memory_item(
    memory_id: str,
    provider_name: str | None = Query(default=None),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    try:
        effective_provider = provider_name or container.accounts.get_account(
            user_id=user_id, account_id=account_id
        ).active_memory_provider
        source_id_to_tombstone = memory_id
        try:
            existing = await container.memory_lifecycle.list_memories(
                user_id=user_id, account_id=account_id, provider_name=effective_provider, limit=500
            )
            matched = next((item for item in existing if item.memory_id == memory_id), None)
            if matched is not None and matched.metadata.get("source_id"):
                source_id_to_tombstone = str(matched.metadata["source_id"])
        except Exception:
            pass
        deleted = await container.memory_lifecycle.delete_memory(
            user_id=user_id,
            account_id=account_id,
            memory_id=memory_id,
            provider_name=provider_name,
        )
        if deleted:
            container.snapshots.record_authoritative_tombstone(
                user_id=user_id,
                account_id=account_id,
                provider_name=effective_provider,
                source_id=source_id_to_tombstone,
            )
        return {"deleted": deleted, "memory_id": memory_id}
    except NotImplementedError as exc:
        raise HTTPException(status_code=status.HTTP_501_NOT_IMPLEMENTED, detail=str(exc)) from exc


@router.get("/items")
async def list_memory_items(
    provider_name: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    try:
        records = await asyncio.wait_for(
            container.memory_lifecycle.list_memories(
                user_id=user_id,
                account_id=account_id,
                provider_name=provider_name,
                limit=limit,
            ),
            timeout=8.0,
        )
    except (ProviderUnavailableError, RetryableMemoryProviderError, asyncio.TimeoutError) as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Memory provider is temporarily busy; retry shortly. ({type(exc).__name__})",
        ) from exc
    return [rec.model_dump(mode="json") for rec in records]


@router.post("/search")
async def search_memory_items(
    payload: SearchMemoryRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    try:
        hits = await asyncio.wait_for(
            container.memory_lifecycle.search_memories(
                user_id=user_id,
                account_id=account_id,
                provider_name=payload.provider_name,
                query=payload.query,
                top_k=payload.top_k,
            ),
            timeout=12.0,
        )
    except (ProviderUnavailableError, RetryableMemoryProviderError, asyncio.TimeoutError) as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Memory provider is temporarily busy; retry shortly. ({type(exc).__name__})",
        ) from exc
    return [hit.model_dump(mode="json") for hit in hits]
