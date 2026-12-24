"""Unified provider registration & readiness status endpoint."""

from __future__ import annotations

import asyncio
import time

from fastapi import APIRouter, Depends

from app.api.deps import AppContainer, get_container

router = APIRouter(prefix="/api/v1/providers", tags=["providers"])

_STATUS_CACHE_TTL_S = 15.0
_PROBE_TIMEOUT_S = 2.5
_status_cache: dict[tuple[str, str, str], dict[str, object]] = {}


@router.get("/status")
async def providers_status(
    container: AppContainer = Depends(get_container),
) -> dict[str, object]:
    """Report independent readiness and mode for agent, memory, storage, and email providers.

    Uses bounded probes and a short healthy-only cache invalidated whenever the
    workspace gate is locked or configuration changes, so active background
    ingestion never blocks the provider selector or UI.
    """
    now_m = time.monotonic()
    ws_busy = False
    try:
        ws_busy = container.workspace._gate.locked()
    except Exception:
        ws_busy = False

    cache_key = (
        container.settings.database_url,
        container.settings.default_memory_provider,
        container.settings.object_storage_mode,
    )
    entry = _status_cache.get(cache_key)
    cached_at = float(entry.get("at") or 0.0) if entry else 0.0
    use_cache = (
        not ws_busy
        and entry is not None
        and entry.get("payload") is not None
        and (now_m - cached_at) < _STATUS_CACHE_TTL_S
    )
    if use_cache:
        assert entry is not None
        return entry["payload"]  # type: ignore[return-value]

    cached_payload = (entry.get("payload") if entry else None) or {}

    # Run all three probes concurrently with strict bounded timeouts so
    # status responds well within 2.5s even during active ingestion.
    async def _probe_agent() -> dict[str, object]:
        try:
            h = await asyncio.wait_for(container.orchestrator.health_check(), timeout=_PROBE_TIMEOUT_S)
            return h.model_dump(mode="json")
        except asyncio.TimeoutError:
            prev = cached_payload.get("agent") if isinstance(cached_payload, dict) else None
            if isinstance(prev, dict) and prev.get("healthy"):
                return {**prev, "status": "busy", "details": {**(prev.get("details") or {}), "busy": True}}
            return {
                "provider_name": container.settings.agent_provider_mode,
                "healthy": False,
                "status": "checking",
                "mode": container.settings.agent_provider_mode,
                "details": {"reason": "probe_timeout"},
            }

    async def _probe_memory() -> dict[str, dict[str, object]]:
        try:
            memory_health = await asyncio.wait_for(container.memory_health_checks(), timeout=_PROBE_TIMEOUT_S)
            return {
                name: {
                    **item.model_dump(mode="json"),
                    "mode": "mock" if item.is_mock else ("live" if item.healthy else "unavailable"),
                    "ready": item.healthy,
                }
                for name, item in memory_health.items()
            }
        except asyncio.TimeoutError:
            prev = cached_payload.get("memory") if isinstance(cached_payload, dict) else None
            if isinstance(prev, dict) and prev:
                # If a live provider was previously ready and is now busy executing an ingestion batch,
                # report "busy" (ready=True) rather than falsely marking it Unavailable.
                return {
                    name: (
                        {
                            **val,
                            "status": "busy",
                            "ready": True,
                            "details": {**(val.get("details") or {}), "busy": True, "cached": True},
                        }
                        if isinstance(val, dict) and val.get("ready")
                        else val
                    )
                    for name, val in prev.items()
                }
            # Fallback to registry capability metadata so the UI can distinguish checking/unavailable.
            out: dict[str, dict[str, object]] = {}
            for name in container.memory_registry.list_names():
                prov = container.memory_registry.get(name)
                is_mock = prov.capabilities.is_mock
                worker_alive = bool(
                    getattr(prov, "confirm_handles_released", lambda: True)() is False
                )
                out[name] = {
                    "provider_name": name,
                    "healthy": worker_alive or is_mock,
                    "status": "busy" if worker_alive else ("ok" if is_mock else "checking"),
                    "is_mock": is_mock,
                    "mode": "mock" if is_mock else ("live" if worker_alive else "unavailable"),
                    "ready": worker_alive or is_mock,
                    "details": {"busy": worker_alive, "probe_timeout": True},
                }
            return out

    async def _probe_storage() -> dict[str, object]:
        try:
            storage_health = await asyncio.wait_for(container.storage.health_check(), timeout=_PROBE_TIMEOUT_S)
            return {
                **storage_health,
                "mode": container.settings.object_storage_mode,
                "ready": bool(storage_health.get("healthy")),
            }
        except asyncio.TimeoutError:
            prev = cached_payload.get("object_storage") if isinstance(cached_payload, dict) else None
            if isinstance(prev, dict) and prev.get("ready"):
                return {**prev, "status": "busy", "details": {"busy": True, "cached": True}}
            return {
                "provider": container.settings.object_storage_provider,
                "healthy": False,
                "status": "checking",
                "mode": container.settings.object_storage_mode,
                "ready": False,
            }

    agent_data, memory_data, storage_data = await asyncio.gather(
        _probe_agent(), _probe_memory(), _probe_storage()
    )

    payload: dict[str, object] = {
        "agent": agent_data,
        "memory": memory_data,
        "object_storage": storage_data,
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
    if not ws_busy:
        _status_cache[cache_key] = {"at": now_m, "payload": payload}
    return payload
