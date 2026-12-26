"""Application dependency container and FastAPI DI helpers."""

from __future__ import annotations

import asyncio
import os
from typing import Any
from dataclasses import dataclass

from fastapi import Depends, Header, Request
from sqlalchemy import select

from app.agents.base import AgentService, ProviderMode
from app.agents.mock import MockAgentService
from app.agents.orchestrator import AgentOrchestrator
from app.agents.strands_live import LiveStrandsAgentAdapter
from app.agents.strands_stub import StrandsAgentBoundaryService
from app.auth.security import AuthSessionService, TokenCipher
from app.auth.service import AccountService
from app.auth.snapshots import WorkspaceSnapshotService
from app.auth.workspace import WorkspaceCoordinator
from app.config import Settings
from app.db.base import DatabaseManager
from app.db.orm import WorkspaceLeaseORM
from app.email.base import EmailConnector
from app.email.gmail import GmailOAuthConnector
from app.email.mock import MockEmailConnector
from app.email.sync import EmailSyncService
from app.errors import AuthenticationError
from app.integrations.live.ingestion import EmailMemoryIngestor
from app.jobs.service import BackgroundJobService
from app.memory.adapters.cognee import CogneeMemoryAdapter
from app.memory.adapters.mem0 import Mem0MemoryAdapter
from app.memory.lifecycle import MemoryLifecycleService
from app.memory.mock import MockMemoryProvider
from app.memory.registry import MemoryProviderRegistry
from app.models.memory import MemoryHealthStatus
from app.memory.sync import ProviderSyncService
from app.sessions.service import SessionService
from app.storage.base import ObjectStorageProvider
from app.storage.mock import InMemoryObjectStorage
from app.storage.seaweedfs import SeaweedFSStorageStub


@dataclass
class AppContainer:
    """Wires together all modular services for one application instance."""

    settings: Settings
    db: DatabaseManager
    memory_registry: MemoryProviderRegistry
    memory_lifecycle: MemoryLifecycleService
    sync_service: ProviderSyncService
    storage: ObjectStorageProvider
    auth_sessions: AuthSessionService
    token_cipher: TokenCipher
    workspace: WorkspaceCoordinator
    accounts: AccountService
    snapshots: WorkspaceSnapshotService
    sessions: SessionService
    email_connector: EmailConnector
    gmail_connector: GmailOAuthConnector
    ingestor: EmailMemoryIngestor
    email_sync: EmailSyncService
    jobs: BackgroundJobService
    orchestrator: AgentOrchestrator
    tasks: Any
    sync_scheduler: Any
    provider_observations: Any = None
    bedrock_embedding_compatibility: dict[str, Any] | None = None

    async def memory_health_checks(self) -> dict[str, MemoryHealthStatus]:
        """Serialize provider probes behind workspace replacement and fail closed.

        Provider health checks can open local databases. They therefore share
        the workspace barrier and are suppressed while a restore/shutdown
        recovery state is unresolved.
        """
        blocked_stages = {
            "provider_shutdown_failed", "rollback_pending",
            "provider_readiness_failed", "restore_recovery_required", "recovery_completed",
        }
        async with self.workspace._gate:
            with self.db.session() as db:
                pending = db.execute(
                    select(WorkspaceLeaseORM.user_id).where(
                        (WorkspaceLeaseORM.workspace_state == "restoring")
                        | WorkspaceLeaseORM.operation_stage.in_(blocked_stages)
                    )
                ).first()
            if pending is not None:
                return {
                    name: MemoryHealthStatus(
                        provider_name=name,
                        healthy=False,
                        status="unavailable",
                        is_mock=provider.capabilities.is_mock,
                        details={"error_type": "WorkspaceRecoveryPending"},
                    )
                    for name in self.memory_registry.list_names()
                    for provider in (self.memory_registry.get(name),)
                }
            return await self.memory_registry.health_checks()

    async def initialize_live_providers(self) -> None:
        """Initialize live Cognee and Mem0 providers when MEMORY_PROVIDER_MODE=live."""
        with self.db.session() as db:
            pending_rollback = db.execute(
                select(WorkspaceLeaseORM.user_id).where(
                    WorkspaceLeaseORM.operation_stage == "rollback_pending"
                )
            ).first()
        if pending_rollback is not None:
            from app.errors import ConflictError

            raise ConflictError(
                "Provider initialization is blocked while workspace rollback_pending recovery is unresolved"
            )
        if self.settings.memory_provider_mode != "live":
            self.snapshots.mark_provider_recovery_ready()
            return
        if self.settings.bedrock_load_balancing_enabled:
            from app.integrations.live.bedrock_control import (
                BedrockEndpoint, verify_titan_region_compatibility,
            )
            compatibility = await asyncio.to_thread(
                verify_titan_region_compatibility,
                [BedrockEndpoint(item["model"], item["region"], item["api_key"],
                                 self.settings.bedrock_endpoint_max_inflight)
                 for item in self.settings.embedding_endpoint_configs()],
                dimensions=self.settings.embedding_dimensions,
            )
            self.bedrock_embedding_compatibility = compatibility
        os.environ.update({
            "BEDROCK_MODEL_ID": self.settings.bedrock_llm_model_id,
            "BEDROCK_REGION": self.settings.aws_default_region,
            "TITAN_EMBEDDING_MODEL": self.settings.bedrock_embedding_model_id,
            "TITAN_REGION": self.settings.bedrock_embedding_region,
            "MEM0_QDRANT_PATH": self.settings.mem0_qdrant_path,
            "MEM0_COLLECTION": self.settings.mem0_collection,
            "MEM0_DIR": os.path.join(self.settings.mem0_qdrant_path, ".mem0"),
            "MEM0_HISTORY_DB": os.path.join(self.settings.mem0_qdrant_path, "history.db"),
        })

        from app.integrations.live.cognee_parallel import CogneeParallelCoordinator
        from app.integrations.live.providers import Mem0MemoryProvider
        from app.integrations.live.worker import CogneeSubprocessProvider, CogneeWorkerConfig

        def _generation_for(user_id: str, _account_id: str) -> int | None:
            lease = self.workspace.get_lease(user_id=user_id)
            return lease.generation if lease is not None else None

        existing_cognee = (
            self.memory_registry.get("cognee")
            if "cognee" in self.memory_registry.list_names()
            else None
        )
        if isinstance(existing_cognee, (CogneeSubprocessProvider, CogneeParallelCoordinator)):
            await existing_cognee.reopen()
            cognee = existing_cognee
        else:
            from dataclasses import replace as dc_replace
            from app.integrations.live.cognee_parallel import BedrockPriorityHook

            worker_cfg = CogneeWorkerConfig(
                data_root=self.settings.cognee_data_root,
                llm_api_key=(
                    self.settings.aws_bearer_token_bedrock.get_secret_value()
                    if self.settings.aws_bearer_token_bedrock
                    else None
                ),
                embedding_api_key=(
                    self.settings.bedrock_embedding_api_key.get_secret_value()
                    if self.settings.bedrock_embedding_api_key
                    else None
                ),
                llm_model=self.settings.bedrock_llm_model_id,
                llm_region=self.settings.aws_default_region,
                embedding_model=self.settings.bedrock_embedding_model_id,
                embedding_region=self.settings.bedrock_embedding_region,
                extraction_api_key=(
                    self.settings.bedrock_extraction_api_key.get_secret_value()
                    if self.settings.bedrock_extraction_api_key
                    else None
                ),
                extraction_model=self.settings.bedrock_extraction_model,
                extraction_region=self.settings.bedrock_extraction_region,
                secondary_embedding_api_key=(
                    self.settings.bedrock_secondary_embedding_api_key.get_secret_value()
                    if self.settings.bedrock_secondary_embedding_api_key
                    else None
                ),
                secondary_embedding_model=self.settings.bedrock_secondary_embedding_model,
                secondary_embedding_region=self.settings.bedrock_secondary_embedding_region,
                load_balancing_enabled=self.settings.bedrock_load_balancing_enabled,
                controller_database=self.settings.bedrock_controller_database,
                endpoint_max_inflight=self.settings.bedrock_endpoint_max_inflight,
                additional_embedding_endpoints=tuple(
                    (item["model"], item["region"], item["api_key"])
                    for item in self.settings.embedding_endpoint_configs()[2:]
                ),
                timeout=180.0,
            )
            writer = CogneeSubprocessProvider(worker_cfg, generation_fn=_generation_for)
            if self.settings.cognee_parallel_processing_enabled:
                cognee = CogneeParallelCoordinator(
                    writer,
                    reader_factory=lambda read_root: CogneeSubprocessProvider(
                        dc_replace(worker_cfg, data_root=read_root),
                        generation_fn=_generation_for,
                    ),
                    parallel_enabled=True,
                    extraction_workers=self.settings.cognee_extraction_workers,
                    dedicated_retrieval_worker=self.settings.cognee_dedicated_retrieval_worker,
                    min_available_ram_mb=self.settings.cognee_min_available_ram_mb,
                    max_queue_size=self.settings.cognee_max_queue_size,
                    bedrock_hook=BedrockPriorityHook(),
                )
            else:
                cognee = writer
            # Record ownership before starting. A failed or cancelled startup
            # must still leave the managed process reachable for shutdown.
            self.memory_registry.replace(cognee)
            self.ingestor._providers["cognee"] = cognee
            await cognee.start()

        existing_mem0 = (
            self.memory_registry.get("mem0")
            if "mem0" in self.memory_registry.list_names()
            else None
        )
        if existing_mem0 is not None and not existing_mem0.capabilities.is_mock:
            close_mem0 = getattr(existing_mem0, "close", None)
            if close_mem0 is not None:
                await close_mem0()
        existing_mem0 = None
        import gc
        gc.collect()
        bedrock_routing = {
            "enabled": self.settings.bedrock_load_balancing_enabled,
            "extraction_api_key": (self.settings.bedrock_extraction_api_key.get_secret_value()
                                    if self.settings.bedrock_extraction_api_key else None),
            "extraction_model": self.settings.bedrock_extraction_model,
            "extraction_region": self.settings.bedrock_extraction_region,
            "embedding_api_key": (self.settings.bedrock_embedding_api_key.get_secret_value()
                                  if self.settings.bedrock_embedding_api_key else None),
            "embedding_model": self.settings.bedrock_embedding_model_id,
            "embedding_region": self.settings.bedrock_embedding_region,
            "secondary_embedding_api_key": (self.settings.bedrock_secondary_embedding_api_key.get_secret_value()
                                             if self.settings.bedrock_secondary_embedding_api_key else None),
            "secondary_embedding_model": self.settings.bedrock_secondary_embedding_model,
            "secondary_embedding_region": self.settings.bedrock_secondary_embedding_region,
            "additional_embedding_endpoints": self.settings.embedding_endpoint_configs()[2:],
            "fallback_api_key": (self.settings.aws_bearer_token_bedrock.get_secret_value()
                                 if self.settings.aws_bearer_token_bedrock else None),
            "fallback_model": self.settings.bedrock_llm_model_id,
            "fallback_region": self.settings.aws_default_region,
            "controller_database": self.settings.bedrock_controller_database,
            "endpoint_max_inflight": self.settings.bedrock_endpoint_max_inflight,
        }
        mem0_init = asyncio.create_task(asyncio.to_thread(
            Mem0MemoryProvider.from_env, bedrock_routing=bedrock_routing
        ))
        try:
            mem0 = await asyncio.shield(mem0_init)
        except asyncio.CancelledError:
            # Constructing embedded Qdrant can acquire database handles. If
            # shutdown races startup, close those handles before returning.
            mem0 = await mem0_init
            await mem0.close()
            raise
        self.memory_registry.replace(mem0)
        self.ingestor._providers["mem0"] = mem0
        self.snapshots._reinit_providers_fn = self.initialize_live_providers
        self.snapshots.mark_provider_recovery_ready()

    async def aclose(self) -> None:
        """Cleanly close live provider, storage, HTTP, and DB handles."""
        stop_scheduler = getattr(self.sync_scheduler, "stop", None)
        if stop_scheduler is not None:
            await stop_scheduler()
        for name in self.memory_registry.list_names():
            prov = self.memory_registry.get(name)
            close_fn = getattr(prov, "close", None)
            if close_fn is not None:
                await close_fn()
        storage_close = getattr(self.storage, "close", None)
        if storage_close is not None:
            await storage_close()
        agent_close = getattr(self.orchestrator.service, "close", None)
        if agent_close is not None:
            await agent_close()
        await self.gmail_connector.aclose()
        self.db.dispose()


def build_container(settings: Settings) -> AppContainer:
    """Construct the application container with Step 1 mock/stub providers."""
    db = DatabaseManager(settings.database_url)
    db.create_schema()

    registry = MemoryProviderRegistry()
    # Two independent mock providers validate switching and state isolation
    # without connecting to live Cognee or Mem0 backends.
    registry.register(
        MockMemoryProvider(
            "mock_cognee",
            supports_graph_store=True,
            notes="Independent mock provider simulating Cognee (vector + graph capabilities).",
        )
    )
    registry.register(
        MockMemoryProvider(
            "mock_mem0",
            supports_graph_store=False,
            notes="Independent mock provider simulating Mem0 (vector capabilities).",
        )
    )
    # Register live adapter stubs so capability metadata and health are visible.
    registry.register(CogneeMemoryAdapter())
    registry.register(Mem0MemoryAdapter())

    if settings.object_storage_mode == "live" or settings.object_storage_provider == "seaweedfs":
        from app.integrations.live.storage import SeaweedFSObjectStorage

        os.environ.setdefault("SEAWEEDFS_S3_ENDPOINT", settings.seaweedfs_s3_endpoint)
        os.environ.setdefault("SEAWEEDFS_BUCKET", settings.seaweedfs_s3_bucket)
        os.environ.setdefault("SEAWEEDFS_REGION", settings.seaweedfs_region)
        if settings.seaweedfs_access_key:
            os.environ.setdefault("SEAWEEDFS_ACCESS_KEY", settings.seaweedfs_access_key.get_secret_value())
        if settings.seaweedfs_secret_key:
            os.environ.setdefault("SEAWEEDFS_SECRET_KEY", settings.seaweedfs_secret_key.get_secret_value())
        storage: ObjectStorageProvider = SeaweedFSObjectStorage.from_env()
    else:
        storage = InMemoryObjectStorage(bucket=settings.seaweedfs_s3_bucket)

    workspace = WorkspaceCoordinator(db=db)
    memory_lifecycle = MemoryLifecycleService(
        db=db,
        registry=registry,
        workspace=workspace,
        allow_live_llm_for_gmail=settings.allow_live_llm_for_gmail,
    )
    sync_service = ProviderSyncService(db=db, registry=registry)
    ingestor = EmailMemoryIngestor(
        ledger_path=settings.ingestion_ledger_path,
        storage=storage,
        providers={name: registry.get(name) for name in registry.list_names()},
        timeout=240,
    )
    accounts = AccountService(
        db=db,
        memory_lifecycle=memory_lifecycle,
        storage=storage,
        default_memory_provider=settings.default_memory_provider,
        workspace=workspace,
        ingestor=ingestor,
    )
    secret = settings.app_secret_key.get_secret_value() if settings.app_secret_key else None
    token_cipher = TokenCipher(secret)
    snapshots = WorkspaceSnapshotService(
        db=db,
        workspace=workspace,
        storage=storage,
        memory_registry=registry,
        memory_lifecycle=memory_lifecycle,
        ingestor=ingestor,
        cognee_data_root=settings.cognee_data_root if settings.memory_provider_mode == "live" else None,
        mem0_qdrant_path=settings.mem0_qdrant_path if settings.memory_provider_mode == "live" else None,
        snapshot_cipher=token_cipher,
        model_config_ids={
            "llm_model_id": settings.bedrock_llm_model_id,
            "embedding_model_id": settings.bedrock_embedding_model_id,
        },
    )
    accounts.set_snapshot_cleanup(snapshots.invalidate_account_snapshots)
    auth_sessions = AuthSessionService(db=db)

    sessions = SessionService(db=db)
    email_connector = MockEmailConnector(provider_name="mock_gmail")
    gmail_secret = (
        settings.gmail_client_secret.get_secret_value() if settings.gmail_client_secret else None
    )
    gmail_connector = GmailOAuthConnector(
        db=db,
        cipher=token_cipher,
        client_id=settings.gmail_client_id,
        client_secret=gmail_secret,
        redirect_uri=settings.gmail_redirect_uri,
    )
    email_sync = EmailSyncService(
        db=db,
        connector=email_connector,
        connectors={
            email_connector.provider_name: email_connector,
            gmail_connector.provider_name: gmail_connector,
        },
        batch_size=settings.gmail_sync_batch_size,
        workspace=workspace,
        ingestor=ingestor,
        memory_registry=registry,
        allow_live_llm_for_gmail=settings.allow_live_llm_for_gmail,
    )
    jobs = BackgroundJobService(db=db)
    agent_service: AgentService
    if settings.agent_provider_mode == "mock":
        agent_service = MockAgentService(
            sessions=sessions,
            memory_lifecycle=memory_lifecycle,
            email_sync=email_sync,
        )
    elif settings.agent_provider_mode == "live":
        os.environ["BEDROCK_MODEL_ID"] = settings.bedrock_llm_model_id
        os.environ["BEDROCK_REGION"] = settings.aws_default_region
        os.environ["AWS_DEFAULT_REGION"] = settings.aws_default_region
        if settings.aws_bearer_token_bedrock:
            os.environ["AWS_BEARER_TOKEN_BEDROCK"] = settings.aws_bearer_token_bedrock.get_secret_value()
        from app.integrations.live.agent import StrandsAgentService

        inner = StrandsAgentService.from_bedrock(
            sessions=sessions,
            memory_lifecycle=memory_lifecycle,
            email_sync=email_sync,
            allow_live_llm_for_gmail=settings.allow_live_llm_for_gmail,
        )
        if settings.bedrock_load_balancing_enabled and inner._model is not None:
            model_client = getattr(inner._model, "client", None)
            if model_client is not None:
                from app.integrations.live.bedrock_control import (
                    BedrockEndpoint, BedrockRequestController, ControlledBotoClientProxy,
                )
                controller = BedrockRequestController(
                    settings.bedrock_controller_database, enabled=True,
                )
                endpoint = BedrockEndpoint(settings.bedrock_llm_model_id,
                                           settings.aws_default_region, "", 2)
                inner._model.client = ControlledBotoClientProxy(
                    model_client, controller, endpoint,
                )
            elif inner._factory is None:
                raise RuntimeError("Configured Bedrock model does not expose an SDK client for request control")
        agent_service = LiveStrandsAgentAdapter(
            inner=inner,
            workspace=workspace,
            allow_live_llm_for_gmail=settings.allow_live_llm_for_gmail,
        )
    else:
        agent_service = StrandsAgentBoundaryService(
            db=db,
            mode=ProviderMode(settings.agent_provider_mode),
            allow_live_llm_for_gmail=settings.allow_live_llm_for_gmail,
            workspace=workspace,
        )
    orchestrator = AgentOrchestrator(
        sessions=sessions,
        memory_lifecycle=memory_lifecycle,
        email_sync=email_sync,
        agent_service=agent_service,
    )

    from app.email.scheduler import SyncScheduler
    from app.tasks import TaskExtractionService

    tasks_svc = TaskExtractionService(db)
    sync_scheduler = SyncScheduler(
        db=db,
        email_sync=email_sync,
        ingestor=ingestor,
        memory_registry=registry,
        task_service=tasks_svc,
        workspace=workspace,
        allow_live_llm_for_gmail=settings.allow_live_llm_for_gmail,
        memory_batch_size=(settings.bedrock_memory_batch_size
                           if settings.bedrock_load_balancing_enabled else 3),
    )

    return AppContainer(
        settings=settings,
        db=db,
        memory_registry=registry,
        memory_lifecycle=memory_lifecycle,
        sync_service=sync_service,
        storage=storage,
        auth_sessions=auth_sessions,
        token_cipher=token_cipher,
        workspace=workspace,
        accounts=accounts,
        snapshots=snapshots,
        sessions=sessions,
        email_connector=email_connector,
        gmail_connector=gmail_connector,
        ingestor=ingestor,
        email_sync=email_sync,
        jobs=jobs,
        orchestrator=orchestrator,
        tasks=tasks_svc,
        sync_scheduler=sync_scheduler,
    )


async def get_container(request: Request) -> AppContainer:
    return request.app.state.container


def require_user_id(
    authorization: str | None = Header(default=None, alias="Authorization"),
    container: AppContainer = Depends(get_container),
) -> str:
    if not authorization or not authorization.lower().startswith("bearer "):
        raise AuthenticationError("Missing or invalid Authorization Bearer token")
    raw_token = authorization[7:].strip()
    user = container.auth_sessions.authenticate(raw_token)
    return user.user_id


def assert_account_scope(container: AppContainer, user_id: str, account_id: str) -> int:
    from app.errors import ScopeIsolationError
    from app.models.account import AccountStatus

    acct = container.accounts.get_account(user_id=user_id, account_id=account_id)
    workspace = container.workspace.get_workspace_status(user_id=user_id)
    if acct.status in (
        AccountStatus.ARCHIVED, AccountStatus.ARCHIVING, AccountStatus.RESTORING,
        AccountStatus.CLEARING, AccountStatus.FAILED,
    ) or (acct.provider == "gmail" and (
        workspace["workspace_state"] != "active"
        or workspace["pending_reset_account_id"] is not None
        or (workspace["active_account_id"] is not None and workspace["active_account_id"] != account_id)
    )):
        raise ScopeIsolationError("Account workspace is unavailable during maintenance")
    return int(workspace["generation"])


def read_account_scope(container: AppContainer, scope: tuple[str, str], read):
    from app.errors import ScopeIsolationError

    generation = assert_account_scope(container, *scope)
    value = read()
    if assert_account_scope(container, *scope) != generation:
        raise ScopeIsolationError("Account workspace changed during the request")
    return value


def require_account_scope(
    user_id: str = Depends(require_user_id),
    x_account_id: str = Header(..., alias="X-Account-Id", min_length=1),
    container: AppContainer = Depends(get_container),
) -> tuple[str, str]:
    account_id = x_account_id.strip()
    assert_account_scope(container, user_id, account_id)
    return (user_id, account_id)
