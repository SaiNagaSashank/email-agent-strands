"""Provider synchronization and migration contracts (Step 1: status tracking only)."""

from __future__ import annotations

from app.db.base import DatabaseManager
from app.db.repositories import ProviderSyncStatusRepository
from app.errors import ProviderUnavailableError
from app.memory.registry import MemoryProviderRegistry
from app.models.sync import ProviderSyncStatus, SyncState


class ProviderSyncService:
    """Manages explicit cross-provider sync status records.

    Automatic migration on provider switch is intentionally forbidden. Explicit
    synchronization and conflict resolution will be implemented in a later step.
    """

    def __init__(self, db: DatabaseManager, registry: MemoryProviderRegistry) -> None:
        self._db = db
        self._registry = registry
        self._repo = ProviderSyncStatusRepository()

    def list_statuses(self, *, user_id: str, account_id: str) -> list[ProviderSyncStatus]:
        with self._db.session() as db:
            return self._repo.list_scoped(db, user_id=user_id, account_id=account_id)

    def record_status(
        self,
        *,
        user_id: str,
        account_id: str,
        source_provider: str,
        target_provider: str,
        status: SyncState,
        items_synced: int = 0,
        items_failed: int = 0,
        error_summary: str | None = None,
    ) -> ProviderSyncStatus:
        self._registry.get(source_provider)
        self._registry.get(target_provider)
        with self._db.session() as db:
            return self._repo.upsert(
                db,
                ProviderSyncStatus(
                    user_id=user_id,
                    account_id=account_id,
                    source_provider=source_provider,
                    target_provider=target_provider,
                    status=status,
                    items_synced=items_synced,
                    items_failed=items_failed,
                    error_summary=error_summary,
                ),
            )

    async def start_migration(
        self,
        *,
        user_id: str,
        account_id: str,
        source_provider: str,
        target_provider: str,
    ) -> ProviderSyncStatus:
        """Deferred to a later step; fails loudly rather than silently copying."""
        self._registry.get(source_provider)
        self._registry.get(target_provider)
        raise ProviderUnavailableError(
            "Explicit cross-provider migration is not enabled in Step 1 foundation."
        )
