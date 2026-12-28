"""FastAPI application factory with lifecycle hooks, logging, and error mapping."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from time import perf_counter
from uuid import uuid4

import structlog
from fastapi import FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api.deps import build_container
from app.api.routes import accounts, email, health, jobs, memory, providers, sessions, tasks
from app.config import Settings, get_settings
from app.errors import (
    AccountInactiveError,
    AppError,
    AuthenticationError,
    ConflictError,
    DuplicateProviderError,
    NotFoundError,
    ProviderUnavailableError,
    ScopeIsolationError,
    UnknownProviderError,
)
from app.logging import configure_logging, get_logger

logger = get_logger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build and configure the FastAPI application."""
    app_settings = settings or get_settings()
    configure_logging(log_level=app_settings.log_level, log_format=app_settings.log_format)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        container = build_container(app_settings)
        # A process may have died between individual provider-file moves. Restore
        # or finish committed tree transactions before opening Cognee/Qdrant files.
        await container.snapshots.recover_provider_install_transactions()
        container.provider_observations = providers.ProviderObservations(container)
        app.state.container = container
        app.state.startup_pending = True
        app.state.startup_recovery_complete = False

        async def initialize() -> None:
            # Reconcile durable archive/restore state before opening providers.
            # Once this barrier is complete, account and conversation metadata
            # can be used while provider startup continues in the background.
            await container.snapshots.recover_interrupted_operations()
            app.state.startup_recovery_complete = True
            await container.initialize_live_providers()
            await container.provider_observations.start()
            container.sync_scheduler.start()
            app.state.startup_pending = False

        async def initialize_live() -> None:
            try:
                await initialize()
            except Exception as exc:
                container.provider_observations.startup_error = type(exc).__name__
                logger.error("live_startup_blocked", error_type=type(exc).__name__)

        startup_task = None
        if app_settings.memory_provider_mode == "live":
            startup_task = asyncio.create_task(initialize_live())
        else:
            await initialize()
        logger.info(
            "application_started",
            app_name=app_settings.app_name,
            app_env=app_settings.app_env.value,
            default_memory_provider=app_settings.default_memory_provider,
            registered_providers=list(container.memory_registry.list_names()),
        )
        try:
            yield
        finally:
            if startup_task is not None:
                startup_task.cancel()
                await asyncio.gather(startup_task, return_exceptions=True)
            await container.provider_observations.stop()
            await container.aclose()
            logger.info("application_stopped", app_name=app_settings.app_name)

    app = FastAPI(
        title=app_settings.app_name,
        version=app_settings.app_version,
        description="Enterprise AI agent foundation (Step 1: architecture & isolation).",
        lifespan=lifespan,
    )

    @app.middleware("http")
    async def request_context_middleware(request: Request, call_next):
        request_id = request.headers.get("X-Request-Id") or f"req_{uuid4().hex}"
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(request_id=request_id)
        started = perf_counter()
        try:
            identity_write = request.url.path in {"/api/v1/users", "/api/v1/auth/resume-demo"}
            metadata_write = (
                request.method == "POST"
                and request.url.path in {"/api/v1/accounts", "/api/v1/sessions", "/api/v1/email/gmail/authorize"}
                and getattr(app.state, "startup_recovery_complete", False)
            )
            if (getattr(app.state, "startup_pending", False) and not identity_write
                    and not metadata_write
                    and request.method in {"POST", "PUT", "PATCH", "DELETE"}):
                response = JSONResponse(status_code=503, content={
                    "error": "WorkspaceStarting",
                    "detail": "Workspace recovery or provider initialization is still pending. Check Settings & Health.",
                })
            else:
                response = await call_next(request)
            response.headers["X-Request-Id"] = request_id
            return response
        finally:
            elapsed = perf_counter() - started
            if elapsed > 1:
                logger.warning("slow_api_request", method=request.method,
                               route=getattr(request.scope.get("route"), "path", "unmatched"),
                               elapsed_ms=round(elapsed * 1000))
            structlog.contextvars.clear_contextvars()

    app.add_middleware(
        CORSMiddleware,
        allow_origins=[
            "http://127.0.0.1:5173",
            "http://localhost:5173",
        ],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    _register_exception_handlers(app)

    app.include_router(health.router)
    app.include_router(accounts.router)
    app.include_router(sessions.router)
    app.include_router(memory.router)
    app.include_router(email.router)
    app.include_router(jobs.router)
    app.include_router(providers.router)
    app.include_router(tasks.router)

    return app


def _register_exception_handlers(app: FastAPI) -> None:
    status_map: dict[type[AppError], int] = {
        AuthenticationError: status.HTTP_401_UNAUTHORIZED,
        NotFoundError: status.HTTP_404_NOT_FOUND,
        UnknownProviderError: status.HTTP_404_NOT_FOUND,
        ConflictError: status.HTTP_409_CONFLICT,
        DuplicateProviderError: status.HTTP_409_CONFLICT,
        AccountInactiveError: status.HTTP_409_CONFLICT,
        ScopeIsolationError: status.HTTP_403_FORBIDDEN,
        ProviderUnavailableError: status.HTTP_503_SERVICE_UNAVAILABLE,
    }

    for exc_type, http_status in status_map.items():
        async def _handler(_: Request, exc: AppError, _status: int = http_status) -> JSONResponse:
            return JSONResponse(
                status_code=_status,
                content={"error": type(exc).__name__, "detail": str(exc)},
            )

        app.add_exception_handler(exc_type, _handler)

    async def _not_implemented_handler(_: Request, exc: NotImplementedError) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_501_NOT_IMPLEMENTED,
            content={"error": "NotImplementedError", "detail": str(exc)},
        )

    async def _lookup_handler(_: Request, exc: LookupError) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_404_NOT_FOUND,
            content={"error": type(exc).__name__, "detail": str(exc)},
        )

    async def _permission_handler(_: Request, exc: PermissionError) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_403_FORBIDDEN,
            content={"error": "PermissionError", "detail": str(exc)},
        )

    app.add_exception_handler(NotImplementedError, _not_implemented_handler)
    app.add_exception_handler(LookupError, _lookup_handler)
    app.add_exception_handler(PermissionError, _permission_handler)

    async def _unhandled_handler(_: Request, exc: Exception) -> JSONResponse:
        logger.error("unhandled_application_error", error_type=type(exc).__name__)
        return JSONResponse(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            content={
                "error": type(exc).__name__,
                "detail": f"Unexpected server error ({type(exc).__name__}). Check server logs for details.",
            },
        )

    app.add_exception_handler(Exception, _unhandled_handler)
