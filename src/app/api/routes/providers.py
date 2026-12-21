"""Unified provider registration & readiness status endpoint."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from app.api.deps import AppContainer, get_container

router = APIRouter(prefix="/api/v1/providers", tags=["providers"])


@router.get("/status")
async def providers_status(
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    """Report independent readiness and mode for agent, memory, storage, and email providers."""
    agent_health = await container.orchestrator.health_check()
    memory_health = await container.memory_registry.health_checks()
    storage_health = await container.storage.health_check()

    return {
        "agent": agent_health.model_dump(mode="json"),
        "memory": {
            name: {
                **item.model_dump(mode="json"),
                "mode": "mock" if item.is_mock else ("live" if item.healthy else "unavailable"),
                "ready": item.healthy,
            }
            for name, item in memory_health.items()
        },
        "object_storage": {
            **storage_health,
            "mode": container.settings.object_storage_mode,
            "ready": bool(storage_health.get("healthy")),
        },
        "email": {
            "mock_gmail": {
                **container.email_connector.capabilities.model_dump(mode="json"),
                "mode": "mock",
                "ready": True,
            },
            "gmail": {
                **container.gmail_connector.capabilities.model_dump(mode="json"),
                "mode": "live" if container.gmail_connector.is_configured() else "unavailable",
                "ready": container.gmail_connector.is_configured(),
            },
        },
    }
