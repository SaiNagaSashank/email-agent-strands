"""Memory provider registry, switching, namespace, and scoped memory endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query, status

from app.api.deps import AppContainer, get_container, require_account_scope
from app.api.schemas import SearchMemoryRequest, SwitchProviderRequest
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
    statuses = await container.memory_registry.health_checks()
    return {name: item.model_dump(mode="json") for name, item in statuses.items()}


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
async def list_namespaces(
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
async def list_sync_statuses(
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


@router.post("/backfill")
async def backfill_memory_provider(
    provider_name: str | None = Query(default=None),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, int]:
    user_id, account_id = scope
    return await container.email_sync.backfill_provider(
        user_id=user_id, account_id=account_id, provider_name=provider_name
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
async def update_memory_item(
    memory_id: str,
    payload: MemoryUpdateRequest,
    provider_name: str | None = Query(default=None),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    user_id, account_id = scope
    record = await container.memory_lifecycle.update_memory(
        user_id=user_id,
        account_id=account_id,
        memory_id=memory_id,
        request=payload,
        provider_name=provider_name,
    )
    return record.model_dump(mode="json")


@router.delete("/items/{memory_id}")
async def delete_memory_item(
    memory_id: str,
    provider_name: str | None = Query(default=None),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> dict[str, bool]:
    user_id, account_id = scope
    deleted = await container.memory_lifecycle.delete_memory(
        user_id=user_id,
        account_id=account_id,
        memory_id=memory_id,
        provider_name=provider_name,
    )
    return {"deleted": deleted}


@router.get("/items")
async def list_memory_items(
    provider_name: str | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=500),
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    records = await container.memory_lifecycle.list_memories(
        user_id=user_id,
        account_id=account_id,
        provider_name=provider_name,
        limit=limit,
    )
    return [rec.model_dump(mode="json") for rec in records]


@router.post("/search")
async def search_memory_items(
    payload: SearchMemoryRequest,
    scope: tuple[str, str] = Depends(require_account_scope),
    container: AppContainer = Depends(get_container),
) -> list[dict[str, object]]:
    user_id, account_id = scope
    hits = await container.memory_lifecycle.search_memories(
        user_id=user_id,
        account_id=account_id,
        provider_name=payload.provider_name,
        query=payload.query,
        top_k=payload.top_k,
    )
    return [hit.model_dump(mode="json") for hit in hits]
