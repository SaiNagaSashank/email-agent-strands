"""Account lifecycle service enforcing strict ``(user_id, account_id)`` isolation."""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import delete

from app.db.base import DatabaseManager
from app.db.orm import OAuthStateORM, OAuthTokenORM
from app.db.repositories import (
    AccountRepository,
    ArtifactMetadataRepository,
    BackgroundJobRepository,
    EmailRepository,
    MemoryProviderConfigRepository,
    MessageRepository,
    ProviderSyncStatusRepository,
    SessionRepository,
    UserRepository,
)
from app.errors import ConflictError, NotFoundError
from app.logging import get_logger
from app.memory.lifecycle import MemoryLifecycleService
from app.models.account import (
    AccountStatus,
    ConnectedAccount,
    RetentionAction,
    RetentionPolicy,
    User,
    utc_now,
)
from app.storage.base import ObjectStorageProvider

logger = get_logger(__name__)


@dataclass(frozen=True)
class AccountContext:
    """Explicit active request/runtime context."""

    user_id: str
    account_id: str
    active_memory_provider: str


@dataclass(frozen=True)
class AccountClearSummary:
    """Counts of resources removed exclusively within one account scope."""

    user_id: str
    account_id: str
    sessions_deleted: int
    messages_deleted: int
    artifact_metadata_deleted: int
    artifact_objects_deleted: int
    provider_configs_deleted: int
    sync_statuses_deleted: int
    emails_deleted: int
    threads_deleted: int
    attachments_deleted: int
    checkpoints_deleted: int
    jobs_deleted: int
    memories_deleted_by_provider: dict[str, int]


class AccountService:
    """Manages local users, connected accounts, switching, reconnect, and clearing.

    External OAuth/email verification is intentionally outside Step 1. Identity
    boundaries rely exclusively on stable internal ``user_id`` and ``account_id``.
    """

    def __init__(
        self,
        db: DatabaseManager,
        memory_lifecycle: MemoryLifecycleService,
        storage: ObjectStorageProvider,
        *,
        default_memory_provider: str,
    ) -> None:
        self._db = db
        self._memory_lifecycle = memory_lifecycle
        self._storage = storage
        self._default_memory_provider = default_memory_provider
        self._users = UserRepository()
        self._accounts = AccountRepository()
        self._sessions = SessionRepository()
        self._messages = MessageRepository()
        self._artifacts = ArtifactMetadataRepository()
        self._provider_configs = MemoryProviderConfigRepository()
        self._sync_statuses = ProviderSyncStatusRepository()
        self._emails = EmailRepository()
        self._jobs = BackgroundJobRepository()
        # Local active selection map: user_id -> account_id (for single-user/dev UX)
        self._active_account_by_user: dict[str, str] = {}

    def create_user(
        self,
        *,
        display_name: str,
        email: str | None = None,
        external_subject: str | None = None,
    ) -> User:
        user = User(
            display_name=display_name,
            email=email,
            external_subject=external_subject,
        )
        with self._db.session() as db:
            created = self._users.create(db, user)
        logger.info("user_created", user_id=created.user_id)
        return created

    def get_user(self, user_id: str) -> User:
        with self._db.session() as db:
            user = self._users.get_by_id(db, user_id)
        if user is None:
            raise NotFoundError("User not found")
        return user

    def connect_account(
        self,
        *,
        user_id: str,
        display_label: str,
        provider: str = "local",
        external_account_id: str | None = None,
        email: str | None = None,
        retention_policy: RetentionPolicy = RetentionPolicy.PROMPT_ON_RECONNECT,
        memory_provider: str | None = None,
        set_active: bool = True,
    ) -> ConnectedAccount:
        selected_provider = memory_provider or self._default_memory_provider
        with self._db.session() as db:
            if self._users.get_by_id(db, user_id) is None:
                raise NotFoundError("User not found")
            account = self._accounts.create(
                db,
                ConnectedAccount(
                    user_id=user_id,
                    provider=provider,
                    external_account_id=external_account_id,
                    display_label=display_label,
                    email=email,
                    status=AccountStatus.ACTIVE,
                    retention_policy=retention_policy,
                    active_memory_provider=selected_provider,
                ),
            )
        self._memory_lifecycle.ensure_namespace(
            user_id=user_id,
            account_id=account.account_id,
            provider_name=selected_provider,
        )
        if set_active:
            self._active_account_by_user[user_id] = account.account_id
        logger.info(
            "account_connected",
            user_id=user_id,
            account_id=account.account_id,
            provider=provider,
            memory_provider=selected_provider,
        )
        return account

    def get_account(self, *, user_id: str, account_id: str) -> ConnectedAccount:
        with self._db.session() as db:
            account = self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)
        if account is None:
            raise NotFoundError("Connected account not found in user scope")
        return account

    def list_accounts(self, *, user_id: str) -> list[ConnectedAccount]:
        with self._db.session() as db:
            return self._accounts.list_for_user(db, user_id=user_id)

    def switch_account(self, *, user_id: str, account_id: str) -> AccountContext:
        """Switch the user's active account context without touching retained data."""
        account = self.get_account(user_id=user_id, account_id=account_id)
        self._active_account_by_user[user_id] = account.account_id
        logger.info(
            "account_switched",
            user_id=user_id,
            account_id=account.account_id,
            memory_provider=account.active_memory_provider,
        )
        return AccountContext(
            user_id=account.user_id,
            account_id=account.account_id,
            active_memory_provider=account.active_memory_provider,
        )

    def get_active_account(self, *, user_id: str) -> ConnectedAccount | None:
        account_id = self._active_account_by_user.get(user_id)
        if account_id is None:
            return None
        with self._db.session() as db:
            return self._accounts.get_scoped(db, user_id=user_id, account_id=account_id)

    def disconnect_account(self, *, user_id: str, account_id: str) -> ConnectedAccount:
        with self._db.session() as db:
            account = self._accounts.update_state(
                db,
                user_id=user_id,
                account_id=account_id,
                status=AccountStatus.DISCONNECTED,
                disconnected_at=utc_now(),
            )
        if account is None:
            raise NotFoundError("Connected account not found in user scope")
        if self._active_account_by_user.get(user_id) == account_id:
            self._active_account_by_user.pop(user_id, None)
        logger.info("account_disconnected", user_id=user_id, account_id=account_id)
        return account

    async def reconnect_account(
        self,
        *,
        user_id: str,
        account_id: str,
        retention_action: RetentionAction = RetentionAction.RETAIN,
        confirm_clear: bool = False,
    ) -> tuple[ConnectedAccount, AccountClearSummary | None]:
        """Reconnect an account, explicitly retaining or clearing its prior data.

        Clearing requires ``confirm_clear=True`` and never deletes original
        emails from the external email provider.
        """
        self.get_account(user_id=user_id, account_id=account_id)
        clear_summary: AccountClearSummary | None = None
        if retention_action == RetentionAction.CLEAR:
            if not confirm_clear:
                raise ConflictError(
                    "Explicit confirmation (confirm_clear=true) is required before clearing account data"
                )
            clear_summary = await self.clear_account_data(user_id=user_id, account_id=account_id)

        with self._db.session() as db:
            account = self._accounts.update_state(
                db,
                user_id=user_id,
                account_id=account_id,
                status=AccountStatus.ACTIVE,
                last_connected_at=utc_now(),
                clear_disconnected_at=True,
            )
        if account is None:
            raise NotFoundError("Connected account not found in user scope")
        self._memory_lifecycle.ensure_namespace(
            user_id=user_id,
            account_id=account_id,
            provider_name=account.active_memory_provider,
        )
        self._active_account_by_user[user_id] = account_id
        logger.info(
            "account_reconnected",
            user_id=user_id,
            account_id=account_id,
            retention_action=retention_action.value,
        )
        return account, clear_summary

    async def clear_account_data(self, *, user_id: str, account_id: str) -> AccountClearSummary:
        """Delete all retained data belonging ONLY to ``(user_id, account_id)``."""
        self.get_account(user_id=user_id, account_id=account_id)
        memories_deleted = await self._memory_lifecycle.clear_account_memories(
            user_id=user_id,
            account_id=account_id,
        )
        objects_deleted = await self._storage.delete_account_prefix(
            user_id=user_id,
            account_id=account_id,
        )
        with self._db.session() as db:
            messages_deleted = self._messages.delete_all_for_account(
                db, user_id=user_id, account_id=account_id
            )
            sessions_deleted = self._sessions.delete_all_for_account(
                db, user_id=user_id, account_id=account_id
            )
            artifacts_deleted = self._artifacts.delete_all_for_account(
                db, user_id=user_id, account_id=account_id
            )
            configs_deleted = self._provider_configs.delete_all_for_account(
                db, user_id=user_id, account_id=account_id
            )
            syncs_deleted = self._sync_statuses.delete_all_for_account(
                db, user_id=user_id, account_id=account_id
            )
            email_counts = self._emails.delete_all_for_account(
                db, user_id=user_id, account_id=account_id
            )
            jobs_deleted = self._jobs.delete_all_for_account(
                db, user_id=user_id, account_id=account_id
            )
            db.execute(
                delete(OAuthTokenORM).where(
                    OAuthTokenORM.user_id == user_id,
                    OAuthTokenORM.account_id == account_id,
                )
            )
            db.execute(
                delete(OAuthStateORM).where(
                    OAuthStateORM.user_id == user_id,
                    OAuthStateORM.account_id == account_id,
                )
            )

        summary = AccountClearSummary(
            user_id=user_id,
            account_id=account_id,
            sessions_deleted=sessions_deleted,
            messages_deleted=messages_deleted,
            artifact_metadata_deleted=artifacts_deleted,
            artifact_objects_deleted=objects_deleted,
            provider_configs_deleted=configs_deleted,
            sync_statuses_deleted=syncs_deleted,
            emails_deleted=email_counts["emails"],
            threads_deleted=email_counts["threads"],
            attachments_deleted=email_counts["attachments"],
            checkpoints_deleted=email_counts["checkpoints"],
            jobs_deleted=jobs_deleted,
            memories_deleted_by_provider=memories_deleted,
        )
        logger.info(
            "account_data_cleared",
            user_id=user_id,
            account_id=account_id,
            sessions_deleted=sessions_deleted,
            messages_deleted=messages_deleted,
            artifact_objects_deleted=objects_deleted,
        )
        return summary
