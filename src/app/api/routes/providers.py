"""Cached provider observations. HTTP requests never run provider probes."""

from __future__ import annotations

import asyncio
import time
from datetime import datetime, timezone

from fastapi import APIRouter, Depends

from app.api.deps import AppContainer, get_container
from app.db.base import finish_db_operation
from app.integrations.live.worker import CogneeSubprocessProvider

router = APIRouter(prefix="/api/v1/providers", tags=["providers"])


class ProviderObservations:
    def __init__(self, container: AppContainer) -> None:
        self.container = container
        self.samples: dict[str, tuple[float, str, dict[str, object]]] = {}
        self.epoch = -1
        self.recovery_required = False
        self.startup_error: str | None = None
        self.task: asyncio.Task[None] | None = None

    async def start(self) -> None:
        settings = self.container.settings
        if "live" not in (settings.memory_provider_mode, settings.agent_provider_mode, settings.object_storage_mode):
            await self.observe()
        self.task = asyncio.create_task(self.run())

    async def stop(self) -> None:
        if self.task is not None:
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)

    async def run(self) -> None:
        while True:
            await self.observe()
            await asyncio.sleep(5)

    async def sample(self, name, probe, *, epoch: int) -> None:
        try:
            result = await asyncio.wait_for(probe(), timeout=3)
            payload = result if isinstance(result, dict) else result.model_dump(mode="json")
        except Exception as exc:
            payload = {"healthy": False, "ready": False, "status": "degraded",
                       "details": {"error_type": type(exc).__name__}}
        if name in ("agent", "storage") or epoch == self.container.workspace.lifecycle_epoch:
            self.samples[name] = (time.monotonic(), datetime.now(timezone.utc).isoformat(), payload)

    async def observe(self) -> None:
        c = self.container
        epoch = c.workspace.lifecycle_epoch
        if self.epoch != epoch:
            self.samples = {k: v for k, v in self.samples.items() if k in ("agent", "storage")}
            self.epoch = epoch
        await asyncio.gather(
            self.sample("agent", c.orchestrator.health_check, epoch=epoch),
            self.sample("storage", c.storage.health_check, epoch=epoch),
            self.observe_memory(epoch),
        )

    async def observe_memory(self, epoch: int) -> None:
        c = self.container
        if c.workspace._gate.locked():
            return
        async with c.workspace._gate:
            try:
                # Lifespan shutdown disposes SQLite after this observer stops.
                # Cancelling to_thread alone can leave its query using the connection.
                self.recovery_required = await finish_db_operation(c.workspace.provider_recovery_required)
            except Exception:
                self.recovery_required = True
            if self.recovery_required:
                return
            await asyncio.gather(*(
                self.sample(name, c.memory_registry.get(name).health_check, epoch=epoch)
                for name in c.memory_registry.list_names()
                if not getattr(c.memory_registry.get(name), "rpc_busy", False)
            ))

    def get(self, name: str, defaults: dict[str, object], state: str | None = None) -> dict[str, object]:
        sample = self.samples.get(name)
        if name not in ("agent", "storage") and self.epoch != self.container.workspace.lifecycle_epoch:
            sample = None
        value = {**defaults, **(sample[2] if sample else {})}
        if state is None:
            if sample is None:
                state = "checking"
            elif (time.monotonic() - sample[0] > 20) and not self.container.workspace._gate.locked():
                state = "checking"
        if state is not None:
            value.update(status=state, ready=False, healthy=False)
        else:
            ready = bool(value.get("ready", value.get("healthy")))
            value["ready"] = ready
            if ready and value.get("mode") == "live":
                value["status"] = "ready"
            elif not ready and value.get("status") in ("error", "failed", "timeout"):
                value["status"] = "degraded"
        value["observed_at"] = sample[1] if sample else None
        return value

    def payload(self) -> dict[str, object]:
        c = self.container
        memory = {}
        for name in c.memory_registry.list_names():
            provider = c.memory_registry.get(name)
            is_mock = provider.capabilities.is_mock
            stub = "Stub only" in provider.capabilities.notes
            state = None
            if self.startup_error:
                state = "recovery_required"
            elif c.workspace.lifecycle_active:
                state = "busy"
            elif self.recovery_required:
                state = "recovery_required"
            elif isinstance(provider, CogneeSubprocessProvider):
                lifecycle = provider.lifecycle_state.value
                if lifecycle in {"new", "starting"}:
                    state = "checking"
                elif lifecycle == "failed":
                    state = "degraded"
                elif lifecycle != "ready" or provider.worker_pid is None:
                    state = "unavailable"
                elif provider.rpc_busy:
                    state = "busy"
                else:
                    sample = self.samples.get(name)
                    details = sample[2].get("details", {}) if sample else {}
                    if isinstance(details, dict) and details.get("worker_pid") != provider.worker_pid:
                        state = "checking"
            elif getattr(provider, "rpc_busy", False):
                state = "busy"
            memory[name] = self.get(name, {
                "provider_name": name, "is_mock": is_mock,
                "mode": "mock" if is_mock else ("unavailable" if stub else "live"),
            }, state)
            if self.startup_error:
                memory[name]["details"] = {"error_type": self.startup_error}
        return {
            "agent": self.get("agent", {"provider_name": c.settings.agent_provider_mode, "mode": c.settings.agent_provider_mode}),
            "memory": memory,
            "object_storage": self.get("storage", {"provider": c.settings.object_storage_provider, "mode": c.settings.object_storage_mode}),
            "email": {
                "mock_gmail": {**c.email_connector.capabilities.model_dump(mode="json"), "mode": "mock", "ready": True},
                "gmail": {
                    **c.gmail_connector.capabilities.model_dump(mode="json"),
                    "mode": "live" if c.gmail_connector.is_configured() else "unavailable",
                    "ready": c.gmail_connector.is_configured(),
                },
            },
        }


@router.get("/status")
async def providers_status(container: AppContainer = Depends(get_container)) -> dict[str, object]:
    return container.provider_observations.payload()
