"""Health and readiness endpoints."""

from __future__ import annotations

import asyncio
import subprocess
import time
from pathlib import Path

from fastapi import APIRouter, Depends, Response, status

from app.api.deps import AppContainer, get_container

router = APIRouter(tags=["health"])

_READY_CACHE_TTL_S = 10.0
_ready_cache: dict[tuple[str, str, str], dict[str, object]] = {}


def _resolve_git_value(args: list[str]) -> str:
    try:
        repo_root = Path(__file__).resolve().parents[4]
        out = subprocess.check_output(
            ["git", *args],
            cwd=str(repo_root),
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=2.0,
        )
        return out.strip() or "unknown"
    except Exception:
        return "unknown"


_BACKEND_SHA = _resolve_git_value(["rev-parse", "--short=12", "HEAD"])
_BACKEND_BRANCH = _resolve_git_value(["rev-parse", "--abbrev-ref", "HEAD"])


@router.get("/health")
async def liveness(container: AppContainer = Depends(get_container)) -> dict[str, object]:
    """Lightweight liveness endpoint with sanitized configuration metadata."""
    settings = container.settings
    return {
        "status": "ok",
        "service": settings.app_name,
        "version": settings.app_version,
        "commit_sha": _BACKEND_SHA,
        "branch": _BACKEND_BRANCH,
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

    now_m = time.monotonic()
    ws_busy = False
    try:
        # Never serve cached readiness while workspace gate / maintenance is active.
        ws_busy = container.workspace._gate.locked()
    except Exception:
        ws_busy = False

    cache_key = (
        container.settings.database_url,
        container.settings.default_memory_provider,
        container.settings.object_storage_mode,
    )
    entry = _ready_cache.get(cache_key)
    cached_at = float(entry.get("at") or 0.0) if entry else 0.0
    use_cache = (
        db_ok
        and not ws_busy
        and entry is not None
        and entry.get("storage") is not None
        and entry.get("providers") is not None
        and (now_m - cached_at) < _READY_CACHE_TTL_S
    )

    if use_cache:
        assert entry is not None
        storage_health = entry["storage"]
        provider_health = entry["providers"]
    else:
        try:
            storage_health = await asyncio.wait_for(container.storage.health_check(), timeout=3.0)
        except asyncio.TimeoutError:
            storage_health = (entry.get("storage") if (entry and not ws_busy) else None) or {
                "provider": container.settings.object_storage_provider,
                "healthy": False,
                "status": "timeout",
            }
        try:
            provider_health = await asyncio.wait_for(container.memory_health_checks(), timeout=3.0)
        except asyncio.TimeoutError:
            provider_health = (entry.get("providers") if (entry and not ws_busy) else None) or {}
        if db_ok and not ws_busy and provider_health:
            _ready_cache[cache_key] = {
                "at": now_m,
                "storage": storage_health,
                "providers": provider_health,
            }

    default_provider_health = provider_health.get(container.settings.default_memory_provider)
    default_provider_ok = bool(default_provider_health and default_provider_health.healthy)

    ready = db_ok and default_provider_ok
    if not ready:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

    return {
        "status": "ready" if ready else "degraded",
        "version": container.settings.app_version,
        "commit_sha": _BACKEND_SHA,
        "branch": _BACKEND_BRANCH,
        "database": {"healthy": db_ok, "error": db_error},
        "object_storage": storage_health,
        "memory_providers": {
            name: health.model_dump() for name, health in provider_health.items()
        },
        "config": container.settings.safe_summary(),
    }
