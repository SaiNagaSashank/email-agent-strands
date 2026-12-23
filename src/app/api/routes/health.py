"""Health and readiness endpoints."""

from __future__ import annotations

import subprocess
from pathlib import Path

from fastapi import APIRouter, Depends, Response, status

from app.api.deps import AppContainer, get_container

router = APIRouter(tags=["health"])


def _resolve_backend_sha() -> str:
    try:
        repo_root = Path(__file__).resolve().parents[4]
        out = subprocess.check_output(
            ["git", "rev-parse", "--short=12", "HEAD"],
            cwd=str(repo_root),
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=2.0,
        )
        return out.strip() or "unknown"
    except Exception:
        return "unknown"


_BACKEND_SHA = _resolve_backend_sha()


@router.get("/health")
async def liveness(container: AppContainer = Depends(get_container)) -> dict[str, object]:
    """Lightweight liveness endpoint with sanitized configuration metadata."""
    settings = container.settings
    return {
        "status": "ok",
        "service": settings.app_name,
        "version": settings.app_version,
        "commit_sha": _BACKEND_SHA,
        "environment": settings.app_env.value,
    }


@router.get("/health/ready")
async def readiness(
    response: Response,
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    """Readiness endpoint checking database, storage, and memory provider health."""
    db_ok = True
    db_error: str | None = None
    try:
        container.db.ping()
    except Exception:
        db_ok = False
        db_error = "database_unreachable"

    storage_health = await container.storage.health_check()
    provider_health = await container.memory_health_checks()

    default_provider_health = provider_health.get(container.settings.default_memory_provider)
    default_provider_ok = bool(default_provider_health and default_provider_health.healthy)

    ready = db_ok and default_provider_ok
    if not ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

    return {
        "status": "ready" if ready else "degraded",
        "version": container.settings.app_version,
        "commit_sha": _BACKEND_SHA,
        "database": {"healthy": db_ok, "error": db_error},
        "object_storage": storage_health,
        "memory_providers": {
            name: health.model_dump() for name, health in provider_health.items()
        },
        "config": container.settings.safe_summary(),
    }
