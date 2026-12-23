"""FastAPI application factory with lifecycle hooks, logging, and error mapping."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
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
        await container.initialize_live_providers()
        await container.snapshots.recover_interrupted_operations()
        container.sync_scheduler.start()
        app.state.container = container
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
        try:
            response = await call_next(request)
            response.headers["X-Request-Id"] = request_id
            return response
        finally:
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
