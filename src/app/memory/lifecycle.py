"""Memory lifecycle management: namespaces, provider switching, and scoped clearing."""

from __future__ import annotations

from app.db.base import DatabaseManager
from app.db.repositories import (
    AccountRepository,
    MemoryNamespaceRepository,
    MemoryProviderConfigRepository,
    ProviderSyncStatusRepository,
    SessionRepository,
)
from app.errors import AccountInactiveError, NotFoundError, ProviderUnavailableError
from app.logging import get_logger
from app.memory.registry import MemoryProviderRegistry
from app.models.account import AccountStatus, ConnectedAccount
from app.models.memory import (
    MemoryCreateRequest,
    MemoryNamespace,
    MemoryProviderConfig,
    MemoryRecord,
    MemoryScope,
    MemorySearchResult,
    MemoryUpdateRequest,
    build_namespace_key,
)
from app.models.sync import ProviderSyncStatus, SyncState

logger = get_logger(__name__)


class MemoryLifecycleService:
    """Coordinates isolated memory namespaces and non-destructive provider switching."""

    def __init__(
        self,
        db: DatabaseManager,
        registry: MemoryProviderRegistry,
        *,
        workspace: object | None = None,
        allow_live_llm_for_gmail: bool = False,
    ) -> None:
        self._db = db
        self._registry = registry
        self._workspace = workspace
        self._allow_live_llm_for_gmail = allow_live_llm_for_gmail
        self._accounts = AccountRepository()
        self._sessions = SessionRepository()
        self._namespaces = MemoryNamespaceRepository()
        self._configs = MemoryProviderConfigRepository()
        self._sync_statuses = ProviderSyncStatusRepository()

    def _require_active_account(
        self, db_session: object, *, user_id: str, account_id: str
    ) -> ConnectedAccount:
        account = self._accounts.get_scoped(db_session, user_id=user_id, account_id=account_id)  # type: ignore[arg-type]
        if account is None:
            raise NotFoundError("Account not found for the supplied user scope")
        if account.status != AccountStatus.ACTIVE:
            raise AccountInactiveError("Account must be active to access memory operations")
        return account

    def ensure_namespace(
        self,
        *,
        user_id: str,
        account_id: str,
        provider_name: str,
    ) -> MemoryNamespace:
        """Ensure an isolated namespace record exists for ``(user_id, account_id, provider)``."""
        self._registry.get(provider_name)  # validate provider registration
        ns_key = build_namespace_key(user_id, account_id, provider_name)
        with self._db.session() as db:
            self._require_active_account(db, user_id=user_id, account_id=account_id)
            ns = self._namespaces.get_or_create(
                db,
                MemoryNamespace(
                    user_id=user_id,
                    account_id=account_id,
                    provider_name=provider_name,
                    namespace_key=ns_key,
                ),
            )
            self._namespaces.mark_active(
                db, user_id=user_id, account_id=account_id, provider_name=provider_name
            )
            return ns

    def resolve_scope(
        self,
        *,
        user_id: str,
        account_id: str,
        provider_name: str | None = None,
        session_id: str | None = None,
    ) -> MemoryScope:
        """Resolve an immutable ``MemoryScope`` for an active account."""
        with self._db.session() as db:
            account = self._require_active_account(db, user_id=user_id, account_id=account_id)
            chosen_provider = provider_name or account.active_memory_provider
            if session_id is not None:
                session = self._sessions.get_scoped(
                    db, user_id=user_id, account_id=account_id, session_id=session_id
                )
                if session is None:
                    raise NotFoundError("Session not found in the supplied account scope")
                if provider_name is None:
                    chosen_provider = session.active_memory_provider
        self._registry.get(chosen_provider)
        return MemoryScope.create(
            user_id=user_id,
            account_id=account_id,
            provider_name=chosen_provider,
            session_id=session_id,
        )

    def switch_account_provider(
        self,
        *,
        user_id: str,
        account_id: str,
        target_provider: str,
        session_id: str | None = None,
    ) -> MemoryNamespace:
        """Switch the active memory provider WITHOUT deleting, transferring, or merging memories.

        Records an ``OUT_OF_SYNC`` status entry between the previous and target
        provider so explicit synchronization can be run in later steps.
        """
        self._registry.get(target_provider)
        ns_key = build_namespace_key(user_id, account_id, target_provider)
        with self._db.session() as db:
            account = self._require_active_account(db, user_id=user_id, account_id=account_id)
            provider = self._registry.get(target_provider)
            if not provider.capabilities.is_mock:
                health = None
                # Stubs report status="disabled_stub"; live providers are allowed if enabled
                if "Stub only" in provider.capabilities.notes:
                    raise ProviderUnavailableError(
                        f"Unverified memory provider '{target_provider}' is disabled."
                    )
                if account.provider == "gmail" and self._workspace is not None:
                    self._workspace.assert_ai_processing_allowed(  # type: ignore[attr-defined]
                        user_id=user_id,
                        account_id=account_id,
                        operation=f"memory_provider:{target_provider}",
                        allow_live_llm_for_gmail=self._allow_live_llm_for_gmail,
                    )
            previous_provider = account.active_memory_provider

            ns = self._namespaces.get_or_create(
                db,
                MemoryNamespace(
                    user_id=user_id,
                    account_id=account_id,
                    provider_name=target_provider,
                    namespace_key=ns_key,
                ),
            )
            self._namespaces.mark_active(
                db, user_id=user_id, account_id=account_id, provider_name=target_provider
            )

            self._accounts.update_state(
                db,
                user_id=user_id,
                account_id=account_id,
                active_memory_provider=target_provider,
            )

            if session_id is not None:
                updated_session = self._sessions.update_provider(
                    db,
                    user_id=user_id,
                    account_id=account_id,
                    session_id=session_id,
                    active_memory_provider=target_provider,
                )
                if updated_session is None:
                    raise NotFoundError("Session not found in the supplied account scope")

            if previous_provider != target_provider:
                self._sync_statuses.upsert(
                    db,
                    ProviderSyncStatus(
                        user_id=user_id,
                        account_id=account_id,
                        source_provider=previous_provider,
                        target_provider=target_provider,
                        namespace_id=ns.namespace_id,
                        status=SyncState.OUT_OF_SYNC,
                    ),
                )

            logger.info(
                "memory_provider_switched",
                user_id=user_id,
                account_id=account_id,
                from_provider=previous_provider,
                to_provider=target_provider,
                namespace_key=ns.namespace_key,
            )
            return ns

    def upsert_provider_config(
        self,
        *,
        user_id: str,
        account_id: str,
        provider_name: str,
        enabled: bool = True,
        is_default: bool = False,
        settings: dict[str, object] | None = None,
    ) -> MemoryProviderConfig:
        provider = self._registry.get(provider_name)
        caps = provider.capabilities
        config = MemoryProviderConfig(
            user_id=user_id,
            account_id=account_id,
            provider_name=provider_name,
            enabled=enabled,
            backend_type="mock" if caps.is_mock else provider_name,
            vector_backend="qdrant" if caps.supports_qdrant else ("in_memory" if caps.is_mock else None),
            graph_backend="neo4j" if caps.supports_neo4j else None,
            settings=dict(settings or {}),
            is_default=is_default,
        )
        with self._db.session() as db:
            self._require_active_account(db, user_id=user_id, account_id=account_id)
            return self._configs.upsert(db, config)

    def list_namespaces(self, *, user_id: str, account_id: str) -> list[MemoryNamespace]:
        with self._db.session() as db:
            return self._namespaces.list_scoped(db, user_id=user_id, account_id=account_id)

    def list_provider_configs(self, *, user_id: str, account_id: str) -> list[MemoryProviderConfig]:
        with self._db.session() as db:
            return self._configs.list_scoped(db, user_id=user_id, account_id=account_id)

    async def _add_memory_unlocked(
        self,
        *,
        scope: MemoryScope,
        provider: Any,
        request: MemoryCreateRequest,
    ) -> MemoryRecord:
        return await provider.add_memory(scope, request)

    async def add_memory(
        self,
        *,
        user_id: str,
        account_id: str,
        request: MemoryCreateRequest,
        provider_name: str | None = None,
        session_id: str | None = None,
    ) -> MemoryRecord:
        scope = self.resolve_scope(
            user_id=user_id,
            account_id=account_id,
            provider_name=provider_name,
            session_id=session_id,
        )
        self.ensure_namespace(
            user_id=scope.user_id,
            account_id=scope.account_id,
            provider_name=scope.provider_name,
        )
        provider = self._registry.get(scope.provider_name)
        if not provider.capabilities.is_mock and self._workspace is not None:
            self._workspace.assert_ai_processing_allowed(  # type: ignore[attr-defined]
                user_id=scope.user_id,
                account_id=scope.account_id,
                operation=f"{scope.provider_name}:add_memory_and_embeddings",
                allow_live_llm_for_gmail=self._allow_live_llm_for_gmail,
            )
        if self._workspace is not None:
            lease = self._workspace.get_lease(user_id=scope.user_id)  # type: ignore[attr-defined]
            if lease is not None and lease.account_id == scope.account_id:
                return await self._workspace.run_fenced_write(  # type: ignore[attr-defined]
                    lease,
                    lambda: self._add_memory_unlocked(
                        scope=scope, provider=provider, request=request
                    ),
                )
        return await self._add_memory_unlocked(scope=scope, provider=provider, request=request)

    def is_provider_busy(self, provider_name: str) -> bool:
        try:
            provider = self._registry.get(provider_name)
        except Exception:
            return False
        return bool(getattr(provider, "rpc_busy", False))

    async def search_memories(
        self,
        *,
        user_id: str,
        account_id: str,
        query: str,
        top_k: int = 5,
        provider_name: str | None = None,
        session_id: str | None = None,
    ) -> list[MemorySearchResult]:
        scope = self.resolve_scope(
            user_id=user_id,
            account_id=account_id,
            provider_name=provider_name,
            session_id=session_id,
        )
        provider = self._registry.get(scope.provider_name)
        if not provider.capabilities.is_mock and self._workspace is not None:
            self._workspace.assert_ai_processing_allowed(  # type: ignore[attr-defined]
                user_id=scope.user_id,
                account_id=scope.account_id,
                operation=f"{scope.provider_name}:search_memories_and_embeddings",
                allow_live_llm_for_gmail=self._allow_live_llm_for_gmail,
            )
        return await provider.search_memories(scope, query, top_k=top_k)

    async def _update_memory_unlocked(
        self,
        *,
        scope: MemoryScope,
        provider: Any,
        memory_id: str,
        request: MemoryUpdateRequest,
    ) -> MemoryRecord:
        return await provider.update_memory(scope, memory_id, request)

    async def update_memory(
        self,
        *,
        user_id: str,
        account_id: str,
        memory_id: str,
        request: MemoryUpdateRequest,
        provider_name: str | None = None,
    ) -> MemoryRecord:
        scope = self.resolve_scope(
            user_id=user_id,
            account_id=account_id,
            provider_name=provider_name,
        )
        provider = self._registry.get(scope.provider_name)
        if not provider.capabilities.is_mock and self._workspace is not None:
            self._workspace.assert_ai_processing_allowed(  # type: ignore[attr-defined]
                user_id=scope.user_id,
                account_id=scope.account_id,
                operation=f"{scope.provider_name}:update_memory",
                allow_live_llm_for_gmail=self._allow_live_llm_for_gmail,
            )
        if self._workspace is not None:
            lease = self._workspace.get_lease(user_id=scope.user_id)  # type: ignore[attr-defined]
            if lease is not None and lease.account_id == scope.account_id:
                return await self._workspace.run_fenced_write(  # type: ignore[attr-defined]
                    lease,
                    lambda: self._update_memory_unlocked(
                        scope=scope, provider=provider, memory_id=memory_id, request=request
                    ),
                )
        return await self._update_memory_unlocked(
            scope=scope, provider=provider, memory_id=memory_id, request=request
        )

    async def _delete_memory_unlocked(
        self,
        *,
        scope: MemoryScope,
        provider: Any,
        memory_id: str,
    ) -> bool:
        return await provider.delete_memory(scope, memory_id)

    async def delete_memory(
        self,
        *,
        user_id: str,
        account_id: str,
        memory_id: str,
        provider_name: str | None = None,
    ) -> bool:
        scope = self.resolve_scope(
            user_id=user_id,
            account_id=account_id,
            provider_name=provider_name,
        )
        provider = self._registry.get(scope.provider_name)
        if not provider.capabilities.is_mock and self._workspace is not None:
            self._workspace.assert_ai_processing_allowed(  # type: ignore[attr-defined]
                user_id=scope.user_id,
                account_id=scope.account_id,
                operation=f"{scope.provider_name}:delete_memory",
                allow_live_llm_for_gmail=self._allow_live_llm_for_gmail,
            )
        if self._workspace is not None:
            lease = self._workspace.get_lease(user_id=scope.user_id)  # type: ignore[attr-defined]
            if lease is not None and lease.account_id == scope.account_id:
                return await self._workspace.run_fenced_write(  # type: ignore[attr-defined]
                    lease,
                    lambda: self._delete_memory_unlocked(
                        scope=scope, provider=provider, memory_id=memory_id
                    ),
                )
        return await self._delete_memory_unlocked(
            scope=scope, provider=provider, memory_id=memory_id
        )

    async def list_memories(
        self,
        *,
        user_id: str,
        account_id: str,
        provider_name: str | None = None,
        limit: int = 100,
    ) -> list[MemoryRecord]:
        scope = self.resolve_scope(
            user_id=user_id,
            account_id=account_id,
            provider_name=provider_name,
        )
        provider = self._registry.get(scope.provider_name)
        return await provider.list_memories(scope, limit=limit)

    async def clear_account_memories(
        self,
        *,
        user_id: str,
        account_id: str,
        provider_name: str | None = None,
    ) -> dict[str, int]:
        """Clear memory namespaces strictly belonging to ``(user_id, account_id)``."""
        with self._db.session() as db:
            namespaces = self._namespaces.list_scoped(db, user_id=user_id, account_id=account_id)
        if provider_name is not None:
            namespaces = [ns for ns in namespaces if ns.provider_name == provider_name]

        deleted_counts: dict[str, int] = {}
        # Clear ALL registered non-stub providers for this account (not only DB-recorded namespaces).
        target_names = (
            [provider_name]
            if provider_name is not None
            else list(self._registry.list_names())
        )
        for name in target_names:
            if not self._registry.has(name):
                continue
            provider = self._registry.get(name)
            if not provider.capabilities.supports_scoped_clear:
                continue
            if "Stub only" in provider.capabilities.notes:
                continue
            scope = MemoryScope.create(
                user_id=user_id,
                account_id=account_id,
                provider_name=name,
            )
            deleted_counts[name] = await provider.clear_namespace(scope)
            with self._db.session() as db:
                self._namespaces.mark_cleared(
                    db,
                    user_id=user_id,
                    account_id=account_id,
                    provider_name=name,
                )

        logger.info(
            "account_memories_cleared",
            user_id=user_id,
            account_id=account_id,
            providers=list(deleted_counts.keys()),
        )
        return deleted_counts
