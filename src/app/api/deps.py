"""Application dependency container and FastAPI DI helpers."""

from __future__ import annotations

from dataclasses import dataclass

from fastapi import Depends, Header, Request

from app.agents.base import ProviderMode
from app.agents.mock import MockAgentService
from app.agents.orchestrator import AgentOrchestrator
from app.agents.strands_stub import StrandsAgentBoundaryService
from app.auth.security import AuthSessionService, TokenCipher
from app.auth.service import AccountService
from app.auth.workspace import WorkspaceCoordinator
from app.config import Settings
from app.db.base import DatabaseManager
from app.email.base import EmailConnector
from app.email.gmail import GmailOAuthConnector
from app.email.mock import MockEmailConnector
from app.email.sync import EmailSyncService
from app.errors import AuthenticationError
from app.jobs.service import BackgroundJobService
from app.memory.adapters.cognee import CogneeMemoryAdapter
from app.memory.adapters.mem0 import Mem0MemoryAdapter
from app.memory.lifecycle import MemoryLifecycleService
from app.memory.mock import MockMemoryProvider
from app.memory.registry import MemoryProviderRegistry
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
    sessions: SessionService
    email_connector: EmailConnector
    gmail_connector: GmailOAuthConnector
    email_sync: EmailSyncService
    jobs: BackgroundJobService
    orchestrator: AgentOrchestrator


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
        storage: ObjectStorageProvider = SeaweedFSStorageStub(
            endpoint=settings.seaweedfs_s3_endpoint,
            bucket=settings.seaweedfs_s3_bucket,
            region=settings.seaweedfs_region,
        )
    else:
        storage = InMemoryObjectStorage(bucket=settings.seaweedfs_s3_bucket)

    memory_lifecycle = MemoryLifecycleService(db=db, registry=registry)
    sync_service = ProviderSyncService(db=db, registry=registry)
    workspace = WorkspaceCoordinator(db=db)
    accounts = AccountService(
        db=db,
        memory_lifecycle=memory_lifecycle,
        storage=storage,
        default_memory_provider=settings.default_memory_provider,
        workspace=workspace,
    )
    secret = settings.app_secret_key.get_secret_value() if settings.app_secret_key else None
    token_cipher = TokenCipher(secret)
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
    )
    jobs = BackgroundJobService(db=db)
    if settings.agent_provider_mode == "mock":
        agent_service = MockAgentService(
            sessions=sessions,
            memory_lifecycle=memory_lifecycle,
            email_sync=email_sync,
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
        sessions=sessions,
        email_connector=email_connector,
        gmail_connector=gmail_connector,
        email_sync=email_sync,
        jobs=jobs,
        orchestrator=orchestrator,
    )


def get_container(request: Request) -> AppContainer:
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


def require_account_scope(
    user_id: str = Depends(require_user_id),
    x_account_id: str = Header(..., alias="X-Account-Id", min_length=1),
    container: AppContainer = Depends(get_container),
) -> tuple[str, str]:
    account_id = x_account_id.strip()
    # Never trust a frontend-supplied account_id without verifying ownership.
    container.accounts.get_account(user_id=user_id, account_id=account_id)
    return (user_id, account_id)
