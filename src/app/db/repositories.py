"""Explicitly user- and account-scoped data access repositories."""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import delete, or_, select, text
from sqlalchemy.orm import Session, defer

from app.db.orm import (
    AgentSessionORM,
    ArtifactMetadataORM,
    BackgroundJobORM,
    ConnectedAccountORM,
    EmailAttachmentORM,
    EmailMessageORM,
    EmailSyncCheckpointORM,
    EmailTaskORM,
    EmailThreadORM,
    TaskExtractionCheckpointORM,
    MemoryNamespaceORM,
    MemoryProviderConfigORM,
    MessageORM,
    ProviderSyncStatusORM,
    UserORM,
)
from app.models.account import AccountStatus, ConnectedAccount, RetentionPolicy, User, utc_now
from app.models.artifact import ArtifactMetadata
from app.models.email import (
    EmailAttachment,
    EmailMessage,
    EmailSyncCheckpoint,
    EmailThread,
)
from app.models.job import BackgroundJob, JobStatus
from app.models.memory import (
    MemoryNamespace,
    MemoryProviderConfig,
    NamespaceStatus,
)
from app.models.session import AgentSession, Message, MessageRole, SessionStatus
from app.models.sync import ProviderSyncStatus, SyncState


def _to_user(row: UserORM) -> User:
    return User.model_validate(row)


def _to_account(row: ConnectedAccountORM) -> ConnectedAccount:
    return ConnectedAccount(
        account_id=row.account_id,
        user_id=row.user_id,
        provider=row.provider,
        external_account_id=row.external_account_id,
        display_label=row.display_label,
        email=row.email,
        status=AccountStatus(row.status),
        retention_policy=RetentionPolicy(row.retention_policy),
        active_memory_provider=row.active_memory_provider,
        created_at=row.created_at,
        updated_at=row.updated_at,
        last_connected_at=row.last_connected_at,
        disconnected_at=row.disconnected_at,
    )


def _to_session(row: AgentSessionORM) -> AgentSession:
    return AgentSession(
        session_id=row.session_id,
        user_id=row.user_id,
        account_id=row.account_id,
        title=row.title,
        active_memory_provider=row.active_memory_provider,
        status=SessionStatus(row.status),
        metadata=dict(row.metadata_json or {}),
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _to_message(row: MessageORM) -> Message:
    return Message(
        message_id=row.message_id,
        session_id=row.session_id,
        user_id=row.user_id,
        account_id=row.account_id,
        role=MessageRole(row.role),
        content=row.content,
        memory_provider=row.memory_provider,
        metadata=dict(row.metadata_json or {}),
        created_at=row.created_at,
    )


def _to_provider_config(row: MemoryProviderConfigORM) -> MemoryProviderConfig:
    return MemoryProviderConfig(
        config_id=row.config_id,
        user_id=row.user_id,
        account_id=row.account_id,
        provider_name=row.provider_name,
        enabled=row.enabled,
        backend_type=row.backend_type,
        vector_backend=row.vector_backend,
        graph_backend=row.graph_backend,
        settings=dict(row.settings_json or {}),
        is_default=row.is_default,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _to_namespace(row: MemoryNamespaceORM) -> MemoryNamespace:
    return MemoryNamespace(
        namespace_id=row.namespace_id,
        user_id=row.user_id,
        account_id=row.account_id,
        provider_name=row.provider_name,
        namespace_key=row.namespace_key,
        status=NamespaceStatus(row.status),
        created_at=row.created_at,
        cleared_at=row.cleared_at,
    )


def _to_artifact(row: ArtifactMetadataORM) -> ArtifactMetadata:
    return ArtifactMetadata(
        artifact_id=row.artifact_id,
        user_id=row.user_id,
        account_id=row.account_id,
        session_id=row.session_id,
        storage_provider=row.storage_provider,
        bucket=row.bucket,
        object_key=row.object_key,
        content_type=row.content_type,
        size_bytes=row.size_bytes,
        checksum_sha256=row.checksum_sha256,
        metadata=dict(row.metadata_json or {}),
        created_at=row.created_at,
        deleted_at=row.deleted_at,
    )


def _to_sync_status(row: ProviderSyncStatusORM) -> ProviderSyncStatus:
    return ProviderSyncStatus(
        sync_id=row.sync_id,
        user_id=row.user_id,
        account_id=row.account_id,
        source_provider=row.source_provider,
        target_provider=row.target_provider,
        namespace_id=row.namespace_id,
        status=SyncState(row.status),
        items_synced=row.items_synced,
        items_failed=row.items_failed,
        last_synced_at=row.last_synced_at,
        error_summary=row.error_summary,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


class UserRepository:
    def create(self, db: Session, user: User) -> User:
        row = UserORM(
            user_id=user.user_id,
            display_name=user.display_name,
            external_subject=user.external_subject,
            email=user.email,
            is_active=user.is_active,
            created_at=user.created_at,
            updated_at=user.updated_at,
        )
        db.add(row)
        db.flush()
        return _to_user(row)

    def get_by_id(self, db: Session, user_id: str) -> User | None:
        row = db.get(UserORM, user_id)
        return _to_user(row) if row else None


class AccountRepository:
    def create(self, db: Session, account: ConnectedAccount) -> ConnectedAccount:
        row = ConnectedAccountORM(
            account_id=account.account_id,
            user_id=account.user_id,
            provider=account.provider,
            external_account_id=account.external_account_id,
            display_label=account.display_label,
            email=account.email,
            status=account.status.value,
            retention_policy=account.retention_policy.value,
            active_memory_provider=account.active_memory_provider,
            created_at=account.created_at,
            updated_at=account.updated_at,
            last_connected_at=account.last_connected_at,
            disconnected_at=account.disconnected_at,
        )
        db.add(row)
        db.flush()
        return _to_account(row)

    def get_scoped(self, db: Session, *, user_id: str, account_id: str) -> ConnectedAccount | None:
        stmt = select(ConnectedAccountORM).where(
            ConnectedAccountORM.user_id == user_id,
            ConnectedAccountORM.account_id == account_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        return _to_account(row) if row else None

    def list_for_user(self, db: Session, *, user_id: str) -> list[ConnectedAccount]:
        stmt = (
            select(ConnectedAccountORM)
            .where(ConnectedAccountORM.user_id == user_id)
            .order_by(ConnectedAccountORM.created_at.asc())
        )
        return [_to_account(row) for row in db.execute(stmt).scalars().all()]

    def update_state(
        self,
        db: Session,
        *,
        user_id: str,
        account_id: str,
        status: AccountStatus | None = None,
        active_memory_provider: str | None = None,
        retention_policy: RetentionPolicy | None = None,
        last_connected_at: datetime | None = None,
        disconnected_at: datetime | None = None,
        clear_disconnected_at: bool = False,
    ) -> ConnectedAccount | None:
        stmt = select(ConnectedAccountORM).where(
            ConnectedAccountORM.user_id == user_id,
            ConnectedAccountORM.account_id == account_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            return None
        if status is not None:
            row.status = status.value
        if active_memory_provider is not None:
            row.active_memory_provider = active_memory_provider
        if retention_policy is not None:
            row.retention_policy = retention_policy.value
        if last_connected_at is not None:
            row.last_connected_at = last_connected_at
        if clear_disconnected_at:
            row.disconnected_at = None
        elif disconnected_at is not None:
            row.disconnected_at = disconnected_at
        row.updated_at = utc_now()
        db.flush()
        return _to_account(row)


class SessionRepository:
    def create(self, db: Session, session: AgentSession) -> AgentSession:
        row = AgentSessionORM(
            session_id=session.session_id,
            user_id=session.user_id,
            account_id=session.account_id,
            title=session.title,
            active_memory_provider=session.active_memory_provider,
            status=session.status.value,
            metadata_json=session.metadata,
            created_at=session.created_at,
            updated_at=session.updated_at,
        )
        db.add(row)
        db.flush()
        return _to_session(row)

    def get_scoped(
        self, db: Session, *, user_id: str, account_id: str, session_id: str
    ) -> AgentSession | None:
        stmt = select(AgentSessionORM).where(
            AgentSessionORM.user_id == user_id,
            AgentSessionORM.account_id == account_id,
            AgentSessionORM.session_id == session_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        return _to_session(row) if row else None

    def list_scoped(self, db: Session, *, user_id: str, account_id: str) -> list[AgentSession]:
        stmt = (
            select(AgentSessionORM)
            .where(
                AgentSessionORM.user_id == user_id,
                AgentSessionORM.account_id == account_id,
            )
            .order_by(AgentSessionORM.created_at.asc())
        )
        return [_to_session(row) for row in db.execute(stmt).scalars().all()]

    def update_provider(
        self,
        db: Session,
        *,
        user_id: str,
        account_id: str,
        session_id: str,
        active_memory_provider: str,
    ) -> AgentSession | None:
        stmt = select(AgentSessionORM).where(
            AgentSessionORM.user_id == user_id,
            AgentSessionORM.account_id == account_id,
            AgentSessionORM.session_id == session_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            return None
        row.active_memory_provider = active_memory_provider
        row.updated_at = utc_now()
        db.flush()
        return _to_session(row)

    def update_title(self, db: Session, *, user_id: str, account_id: str, session_id: str, title: str) -> AgentSession | None:
        stmt = select(AgentSessionORM).where(AgentSessionORM.user_id == user_id, AgentSessionORM.account_id == account_id, AgentSessionORM.session_id == session_id)
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            return None
        row.title = title
        row.updated_at = utc_now()
        db.flush()
        return _to_session(row)

    def delete_scoped(
        self, db: Session, *, user_id: str, account_id: str, session_id: str
    ) -> bool:
        stmt = delete(AgentSessionORM).where(
            AgentSessionORM.user_id == user_id,
            AgentSessionORM.account_id == account_id,
            AgentSessionORM.session_id == session_id,
        )
        result = db.execute(stmt)
        return (result.rowcount or 0) > 0

    def delete_all_for_account(self, db: Session, *, user_id: str, account_id: str) -> int:
        stmt = delete(AgentSessionORM).where(
            AgentSessionORM.user_id == user_id,
            AgentSessionORM.account_id == account_id,
        )
        result = db.execute(stmt)
        return int(result.rowcount or 0)


class MessageRepository:
    def create(self, db: Session, message: Message) -> Message:
        row = MessageORM(
            message_id=message.message_id,
            session_id=message.session_id,
            user_id=message.user_id,
            account_id=message.account_id,
            role=message.role.value,
            content=message.content,
            memory_provider=message.memory_provider,
            metadata_json=message.metadata,
            created_at=message.created_at,
        )
        db.add(row)
        db.flush()
        return _to_message(row)

    def list_for_session(
        self, db: Session, *, user_id: str, account_id: str, session_id: str
    ) -> list[Message]:
        stmt = (
            select(MessageORM)
            .where(
                MessageORM.user_id == user_id,
                MessageORM.account_id == account_id,
                MessageORM.session_id == session_id,
            )
            .order_by(MessageORM.created_at.asc())
        )
        return [_to_message(row) for row in db.execute(stmt).scalars().all()]

    def delete_all_for_account(self, db: Session, *, user_id: str, account_id: str) -> int:
        stmt = delete(MessageORM).where(
            MessageORM.user_id == user_id,
            MessageORM.account_id == account_id,
        )
        result = db.execute(stmt)
        return int(result.rowcount or 0)


class MemoryProviderConfigRepository:
    def upsert(self, db: Session, config: MemoryProviderConfig) -> MemoryProviderConfig:
        stmt = select(MemoryProviderConfigORM).where(
            MemoryProviderConfigORM.user_id == config.user_id,
            MemoryProviderConfigORM.account_id == config.account_id,
            MemoryProviderConfigORM.provider_name == config.provider_name,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            row = MemoryProviderConfigORM(
                config_id=config.config_id,
                user_id=config.user_id,
                account_id=config.account_id,
                provider_name=config.provider_name,
                enabled=config.enabled,
                backend_type=config.backend_type,
                vector_backend=config.vector_backend,
                graph_backend=config.graph_backend,
                settings_json=config.settings,
                is_default=config.is_default,
                created_at=config.created_at,
                updated_at=config.updated_at,
            )
            db.add(row)
        else:
            row.enabled = config.enabled
            row.backend_type = config.backend_type
            row.vector_backend = config.vector_backend
            row.graph_backend = config.graph_backend
            row.settings_json = config.settings
            row.is_default = config.is_default
            row.updated_at = utc_now()
        db.flush()
        return _to_provider_config(row)

    def list_scoped(
        self, db: Session, *, user_id: str, account_id: str
    ) -> list[MemoryProviderConfig]:
        stmt = (
            select(MemoryProviderConfigORM)
            .where(
                MemoryProviderConfigORM.user_id == user_id,
                MemoryProviderConfigORM.account_id == account_id,
            )
            .order_by(MemoryProviderConfigORM.provider_name.asc())
        )
        return [_to_provider_config(row) for row in db.execute(stmt).scalars().all()]

    def delete_all_for_account(self, db: Session, *, user_id: str, account_id: str) -> int:
        stmt = delete(MemoryProviderConfigORM).where(
            MemoryProviderConfigORM.user_id == user_id,
            MemoryProviderConfigORM.account_id == account_id,
        )
        result = db.execute(stmt)
        return int(result.rowcount or 0)


class MemoryNamespaceRepository:
    def get_scoped(
        self, db: Session, *, user_id: str, account_id: str, provider_name: str
    ) -> MemoryNamespace | None:
        stmt = select(MemoryNamespaceORM).where(
            MemoryNamespaceORM.user_id == user_id,
            MemoryNamespaceORM.account_id == account_id,
            MemoryNamespaceORM.provider_name == provider_name,
        )
        row = db.execute(stmt).scalar_one_or_none()
        return _to_namespace(row) if row else None

    def get_or_create(self, db: Session, namespace: MemoryNamespace) -> MemoryNamespace:
        existing = self.get_scoped(
            db,
            user_id=namespace.user_id,
            account_id=namespace.account_id,
            provider_name=namespace.provider_name,
        )
        if existing is not None:
            return existing
        row = MemoryNamespaceORM(
            namespace_id=namespace.namespace_id,
            user_id=namespace.user_id,
            account_id=namespace.account_id,
            provider_name=namespace.provider_name,
            namespace_key=namespace.namespace_key,
            status=namespace.status.value,
            created_at=namespace.created_at,
            cleared_at=namespace.cleared_at,
        )
        db.add(row)
        db.flush()
        return _to_namespace(row)

    def list_scoped(self, db: Session, *, user_id: str, account_id: str) -> list[MemoryNamespace]:
        stmt = (
            select(MemoryNamespaceORM)
            .where(
                MemoryNamespaceORM.user_id == user_id,
                MemoryNamespaceORM.account_id == account_id,
            )
            .order_by(MemoryNamespaceORM.provider_name.asc())
        )
        return [_to_namespace(row) for row in db.execute(stmt).scalars().all()]

    def mark_cleared(
        self, db: Session, *, user_id: str, account_id: str, provider_name: str
    ) -> MemoryNamespace | None:
        stmt = select(MemoryNamespaceORM).where(
            MemoryNamespaceORM.user_id == user_id,
            MemoryNamespaceORM.account_id == account_id,
            MemoryNamespaceORM.provider_name == provider_name,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            return None
        row.status = NamespaceStatus.CLEARED.value
        row.cleared_at = utc_now()
        db.flush()
        return _to_namespace(row)

    def mark_active(
        self, db: Session, *, user_id: str, account_id: str, provider_name: str
    ) -> MemoryNamespace | None:
        stmt = select(MemoryNamespaceORM).where(
            MemoryNamespaceORM.user_id == user_id,
            MemoryNamespaceORM.account_id == account_id,
            MemoryNamespaceORM.provider_name == provider_name,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            return None
        row.status = NamespaceStatus.ACTIVE.value
        row.cleared_at = None
        db.flush()
        return _to_namespace(row)


class ArtifactMetadataRepository:
    def create(self, db: Session, artifact: ArtifactMetadata) -> ArtifactMetadata:
        row = ArtifactMetadataORM(
            artifact_id=artifact.artifact_id,
            user_id=artifact.user_id,
            account_id=artifact.account_id,
            session_id=artifact.session_id,
            storage_provider=artifact.storage_provider,
            bucket=artifact.bucket,
            object_key=artifact.object_key,
            content_type=artifact.content_type,
            size_bytes=artifact.size_bytes,
            checksum_sha256=artifact.checksum_sha256,
            metadata_json=artifact.metadata,
            created_at=artifact.created_at,
            deleted_at=artifact.deleted_at,
        )
        db.add(row)
        db.flush()
        return _to_artifact(row)

    def list_scoped(self, db: Session, *, user_id: str, account_id: str) -> list[ArtifactMetadata]:
        stmt = (
            select(ArtifactMetadataORM)
            .where(
                ArtifactMetadataORM.user_id == user_id,
                ArtifactMetadataORM.account_id == account_id,
                ArtifactMetadataORM.deleted_at.is_(None),
            )
            .order_by(ArtifactMetadataORM.created_at.asc())
        )
        return [_to_artifact(row) for row in db.execute(stmt).scalars().all()]

    def delete_all_for_account(self, db: Session, *, user_id: str, account_id: str) -> int:
        stmt = delete(ArtifactMetadataORM).where(
            ArtifactMetadataORM.user_id == user_id,
            ArtifactMetadataORM.account_id == account_id,
        )
        result = db.execute(stmt)
        return int(result.rowcount or 0)


class ProviderSyncStatusRepository:
    def upsert(self, db: Session, status: ProviderSyncStatus) -> ProviderSyncStatus:
        stmt = select(ProviderSyncStatusORM).where(
            ProviderSyncStatusORM.user_id == status.user_id,
            ProviderSyncStatusORM.account_id == status.account_id,
            ProviderSyncStatusORM.source_provider == status.source_provider,
            ProviderSyncStatusORM.target_provider == status.target_provider,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            row = ProviderSyncStatusORM(
                sync_id=status.sync_id,
                user_id=status.user_id,
                account_id=status.account_id,
                source_provider=status.source_provider,
                target_provider=status.target_provider,
                namespace_id=status.namespace_id,
                status=status.status.value,
                items_synced=status.items_synced,
                items_failed=status.items_failed,
                last_synced_at=status.last_synced_at,
                error_summary=status.error_summary,
                created_at=status.created_at,
                updated_at=status.updated_at,
            )
            db.add(row)
        else:
            row.namespace_id = status.namespace_id
            row.status = status.status.value
            row.items_synced = status.items_synced
            row.items_failed = status.items_failed
            row.last_synced_at = status.last_synced_at
            row.error_summary = status.error_summary
            row.updated_at = utc_now()
        db.flush()
        return _to_sync_status(row)

    def list_scoped(
        self, db: Session, *, user_id: str, account_id: str
    ) -> list[ProviderSyncStatus]:
        stmt = (
            select(ProviderSyncStatusORM)
            .where(
                ProviderSyncStatusORM.user_id == user_id,
                ProviderSyncStatusORM.account_id == account_id,
            )
            .order_by(ProviderSyncStatusORM.updated_at.desc())
        )
        return [_to_sync_status(row) for row in db.execute(stmt).scalars().all()]

    def delete_all_for_account(self, db: Session, *, user_id: str, account_id: str) -> int:
        stmt = delete(ProviderSyncStatusORM).where(
            ProviderSyncStatusORM.user_id == user_id,
            ProviderSyncStatusORM.account_id == account_id,
        )
        result = db.execute(stmt)
        return int(result.rowcount or 0)


def _to_email_thread(row: EmailThreadORM) -> EmailThread:
    return EmailThread(
        thread_id=row.thread_id,
        user_id=row.user_id,
        account_id=row.account_id,
        provider=row.provider,
        external_thread_id=row.external_thread_id,
        subject=row.subject,
        snippet=row.snippet,
        participants=list(row.participants_json or []),
        message_count=row.message_count,
        last_message_at=row.last_message_at,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _to_email_message(
    row: EmailMessageORM, *, include_html: bool = True, include_body: bool = True,
) -> EmailMessage:
    return EmailMessage(
        email_id=row.email_id,
        thread_id=row.thread_id,
        user_id=row.user_id,
        account_id=row.account_id,
        provider=row.provider,
        external_message_id=row.external_message_id,
        sender=row.sender,
        recipients=list(row.recipients_json or []),
        subject=row.subject,
        body_text=row.body_text if include_body else "",
        body_html=row.body_html if include_html else None,
        snippet=row.snippet,
        labels=list(row.labels_json or []),
        is_unread=row.is_unread,
        has_attachments=row.has_attachments,
        sent_at=row.sent_at,
        created_at=row.created_at,
    )


def _to_email_attachment(row: EmailAttachmentORM) -> EmailAttachment:
    return EmailAttachment(
        attachment_id=row.attachment_id,
        email_id=row.email_id,
        user_id=row.user_id,
        account_id=row.account_id,
        external_attachment_id=row.external_attachment_id,
        filename=row.filename,
        content_type=row.content_type,
        size_bytes=row.size_bytes,
        storage_artifact_id=row.storage_artifact_id,
        metadata=dict(row.metadata_json or {}),
        created_at=row.created_at,
    )


def _to_checkpoint(row: EmailSyncCheckpointORM) -> EmailSyncCheckpoint:
    return EmailSyncCheckpoint(
        checkpoint_id=row.checkpoint_id,
        user_id=row.user_id,
        account_id=row.account_id,
        provider=row.provider,
        cursor=row.cursor,
        stage=row.stage,
        page_token=row.page_token,
        progress_percent=row.progress_percent,
        pending_emails=row.pending_emails,
        failed_count=row.failed_count,
        coverage_label=row.coverage_label,
        status=row.status,
        paused=row.paused,
        consecutive_failures=row.consecutive_failures,
        next_retry_at=row.next_retry_at,
        emails_synced=row.emails_synced,
        sync_window_days=row.sync_window_days,
        synced_window_days=row.synced_window_days,
        memory_window_days=row.memory_window_days,
        setup_completed=row.setup_completed,
        last_synced_at=row.last_synced_at,
        error_summary=row.error_summary,
        updated_at=row.updated_at,
    )


def _to_job(row: BackgroundJobORM) -> BackgroundJob:
    return BackgroundJob(
        job_id=row.job_id,
        user_id=row.user_id,
        account_id=row.account_id,
        job_type=row.job_type,
        status=JobStatus(row.status),
        progress=row.progress,
        result_summary=dict(row.result_summary_json or {}),
        error_summary=row.error_summary,
        created_at=row.created_at,
        updated_at=row.updated_at,
        completed_at=row.completed_at,
    )


class EmailRepository:
    def upsert_thread(self, db: Session, thread: EmailThread) -> EmailThread:
        stmt = select(EmailThreadORM).where(
            EmailThreadORM.user_id == thread.user_id,
            EmailThreadORM.account_id == thread.account_id,
            EmailThreadORM.external_thread_id == thread.external_thread_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            row = EmailThreadORM(
                thread_id=thread.thread_id,
                user_id=thread.user_id,
                account_id=thread.account_id,
                provider=thread.provider,
                external_thread_id=thread.external_thread_id,
                subject=thread.subject,
                snippet=thread.snippet,
                participants_json=thread.participants,
                message_count=thread.message_count,
                last_message_at=thread.last_message_at,
                created_at=thread.created_at,
                updated_at=thread.updated_at,
            )
            db.add(row)
        else:
            row.subject = thread.subject
            row.snippet = thread.snippet
            row.participants_json = thread.participants
            row.message_count = thread.message_count
            row.last_message_at = thread.last_message_at
            row.updated_at = utc_now()
        db.flush()
        return _to_email_thread(row)

    def list_threads_scoped(
        self,
        db: Session,
        *,
        user_id: str,
        account_id: str,
        limit: int | None = 200,
        offset: int = 0,
    ) -> list[EmailThread]:
        stmt = (
            select(EmailThreadORM)
            .where(
                EmailThreadORM.user_id == user_id,
                EmailThreadORM.account_id == account_id,
            )
            .order_by(EmailThreadORM.last_message_at.desc(), EmailThreadORM.thread_id.desc())
        )
        if offset > 0:
            stmt = stmt.offset(offset)
        if limit is not None:
            stmt = stmt.limit(limit)
        return [_to_email_thread(row) for row in db.execute(stmt).scalars().all()]

    def get_thread_scoped(
        self, db: Session, *, user_id: str, account_id: str, thread_id: str
    ) -> EmailThread | None:
        stmt = select(EmailThreadORM).where(
            EmailThreadORM.user_id == user_id,
            EmailThreadORM.account_id == account_id,
            EmailThreadORM.thread_id == thread_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        return _to_email_thread(row) if row else None

    def upsert_message(self, db: Session, msg: EmailMessage) -> EmailMessage:
        stmt = select(EmailMessageORM).where(
            EmailMessageORM.user_id == msg.user_id,
            EmailMessageORM.account_id == msg.account_id,
            EmailMessageORM.external_message_id == msg.external_message_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            row = EmailMessageORM(
                email_id=msg.email_id,
                thread_id=msg.thread_id,
                user_id=msg.user_id,
                account_id=msg.account_id,
                provider=msg.provider,
                external_message_id=msg.external_message_id,
                sender=msg.sender,
                recipients_json=msg.recipients,
                subject=msg.subject,
                body_text=msg.body_text,
                body_html=msg.body_html,
                snippet=msg.snippet,
                labels_json=msg.labels,
                is_unread=msg.is_unread,
                has_attachments=msg.has_attachments,
                sent_at=msg.sent_at,
                created_at=msg.created_at,
            )
            db.add(row)
        else:
            row.thread_id = msg.thread_id
            row.subject = msg.subject
            row.body_text = msg.body_text
            if msg.body_html is not None:
                row.body_html = msg.body_html
            row.snippet = msg.snippet
            row.labels_json = msg.labels
            row.is_unread = msg.is_unread
            row.has_attachments = msg.has_attachments
        db.flush()
        return _to_email_message(row)

    def list_messages_scoped(
        self,
        db: Session,
        *,
        user_id: str,
        account_id: str,
        thread_id: str | None = None,
        query: str | None = None,
        include_html: bool = True,
        include_body: bool = True,
        limit: int | None = None,
        offset: int = 0,
        unread: bool = False,
        with_attachments: bool = False,
        email_ids: list[str] | None = None,
    ) -> list[EmailMessage]:
        stmt = select(EmailMessageORM).where(
            EmailMessageORM.user_id == user_id,
            EmailMessageORM.account_id == account_id,
        )
        if thread_id is not None:
            stmt = stmt.where(EmailMessageORM.thread_id == thread_id)
        if email_ids is not None:
            stmt = stmt.where(EmailMessageORM.email_id.in_(email_ids))
        if query and query.strip():
            q = query.strip()
            used_fts = False
            bind = db.get_bind()
            if bind.dialect.name == "sqlite" and len(q) >= 3:
                has_fts = (
                    db.execute(
                        text(
                            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='email_messages_fts'"
                        )
                    ).fetchone()
                    is not None
                )
                if has_fts:
                    # Quote phrase for trigram MATCH so punctuation/operators match literally.
                    fts_query = '"' + q.replace('"', '""') + '"'
                    stmt = stmt.where(
                        text(
                            "email_messages.rowid IN ("
                            "SELECT rowid FROM email_messages_fts WHERE email_messages_fts MATCH :fts_q"
                            ")"
                        ).bindparams(fts_q=fts_query)
                    )
                    used_fts = True
            if not used_fts:
                stmt = stmt.where(or_(
                    EmailMessageORM.subject.icontains(q, autoescape=True),
                    EmailMessageORM.sender.icontains(q, autoescape=True),
                    EmailMessageORM.body_text.icontains(q, autoescape=True),
                ))
        if unread:
            stmt = stmt.where(EmailMessageORM.is_unread.is_(True))
        if with_attachments:
            stmt = stmt.where(EmailMessageORM.has_attachments.is_(True))
        stmt = stmt.order_by(EmailMessageORM.sent_at.desc(), EmailMessageORM.email_id.desc())
        if limit is not None:
            stmt = stmt.limit(limit).offset(offset)
        if not include_html:
            stmt = stmt.options(defer(EmailMessageORM.body_html, raiseload=True))
        if not include_body:
            stmt = stmt.options(defer(EmailMessageORM.body_text, raiseload=True))
        return [_to_email_message(row, include_html=include_html, include_body=include_body)
                for row in db.scalars(stmt)]

    def get_message_scoped(
        self, db: Session, *, user_id: str, account_id: str, email_id: str
    ) -> EmailMessage | None:
        stmt = select(EmailMessageORM).where(
            EmailMessageORM.user_id == user_id,
            EmailMessageORM.account_id == account_id,
            EmailMessageORM.email_id == email_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        return _to_email_message(row) if row else None

    def upsert_attachment(self, db: Session, att: EmailAttachment) -> EmailAttachment:
        stmt = select(EmailAttachmentORM).where(
            EmailAttachmentORM.user_id == att.user_id,
            EmailAttachmentORM.account_id == att.account_id,
            EmailAttachmentORM.external_attachment_id == att.external_attachment_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            row = EmailAttachmentORM(
                attachment_id=att.attachment_id,
                email_id=att.email_id,
                user_id=att.user_id,
                account_id=att.account_id,
                external_attachment_id=att.external_attachment_id,
                filename=att.filename,
                content_type=att.content_type,
                size_bytes=att.size_bytes,
                storage_artifact_id=att.storage_artifact_id,
                metadata_json=att.metadata,
                created_at=att.created_at,
            )
            db.add(row)
            db.flush()
        return _to_email_attachment(row)

    def list_attachments_for_email(
        self, db: Session, *, user_id: str, account_id: str, email_id: str
    ) -> list[EmailAttachment]:
        stmt = select(EmailAttachmentORM).where(
            EmailAttachmentORM.user_id == user_id,
            EmailAttachmentORM.account_id == account_id,
            EmailAttachmentORM.email_id == email_id,
        )
        return [_to_email_attachment(row) for row in db.execute(stmt).scalars().all()]

    def get_attachment_scoped(
        self, db: Session, *, user_id: str, account_id: str, attachment_id: str
    ) -> EmailAttachment | None:
        stmt = select(EmailAttachmentORM).where(
            EmailAttachmentORM.user_id == user_id,
            EmailAttachmentORM.account_id == account_id,
            EmailAttachmentORM.attachment_id == attachment_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        return _to_email_attachment(row) if row else None

    def upsert_checkpoint(
        self, db: Session, checkpoint: EmailSyncCheckpoint, *, preserve_pause: bool = False,
    ) -> EmailSyncCheckpoint:
        stmt = select(EmailSyncCheckpointORM).where(
            EmailSyncCheckpointORM.user_id == checkpoint.user_id,
            EmailSyncCheckpointORM.account_id == checkpoint.account_id,
            EmailSyncCheckpointORM.provider == checkpoint.provider,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            row = EmailSyncCheckpointORM(
                checkpoint_id=checkpoint.checkpoint_id,
                user_id=checkpoint.user_id,
                account_id=checkpoint.account_id,
                provider=checkpoint.provider,
                cursor=checkpoint.cursor,
                stage=checkpoint.stage,
                page_token=checkpoint.page_token,
                progress_percent=checkpoint.progress_percent,
                pending_emails=checkpoint.pending_emails,
                failed_count=checkpoint.failed_count,
                coverage_label=checkpoint.coverage_label,
                status=checkpoint.status,
                paused=checkpoint.paused,
                consecutive_failures=checkpoint.consecutive_failures,
                next_retry_at=checkpoint.next_retry_at,
                emails_synced=checkpoint.emails_synced,
                sync_window_days=checkpoint.sync_window_days,
                synced_window_days=checkpoint.synced_window_days,
                memory_window_days=checkpoint.memory_window_days,
                setup_completed=checkpoint.setup_completed,
                last_synced_at=checkpoint.last_synced_at,
                error_summary=checkpoint.error_summary,
                updated_at=checkpoint.updated_at,
            )
            db.add(row)
        else:
            row.cursor = checkpoint.cursor
            row.stage = checkpoint.stage
            row.page_token = checkpoint.page_token
            row.progress_percent = checkpoint.progress_percent
            row.pending_emails = checkpoint.pending_emails
            row.failed_count = checkpoint.failed_count
            row.coverage_label = checkpoint.coverage_label
            if not preserve_pause or not row.paused:
                row.status = checkpoint.status
            if not preserve_pause:
                row.paused = checkpoint.paused
            row.consecutive_failures = checkpoint.consecutive_failures
            row.next_retry_at = checkpoint.next_retry_at
            row.emails_synced = checkpoint.emails_synced
            row.sync_window_days = checkpoint.sync_window_days
            row.synced_window_days = checkpoint.synced_window_days
            row.memory_window_days = checkpoint.memory_window_days
            row.setup_completed = checkpoint.setup_completed
            row.last_synced_at = checkpoint.last_synced_at
            row.error_summary = checkpoint.error_summary
            row.updated_at = utc_now()
        db.flush()
        if preserve_pause:
            db.refresh(row)
        return _to_checkpoint(row)

    def get_checkpoint_scoped(
        self, db: Session, *, user_id: str, account_id: str, provider: str
    ) -> EmailSyncCheckpoint | None:
        stmt = select(EmailSyncCheckpointORM).where(
            EmailSyncCheckpointORM.user_id == user_id,
            EmailSyncCheckpointORM.account_id == account_id,
            EmailSyncCheckpointORM.provider == provider,
        )
        row = db.execute(stmt).scalar_one_or_none()
        return _to_checkpoint(row) if row else None

    def delete_all_for_account(
        self, db: Session, *, user_id: str, account_id: str
    ) -> dict[str, int]:
        att = db.execute(
            delete(EmailAttachmentORM).where(
                EmailAttachmentORM.user_id == user_id,
                EmailAttachmentORM.account_id == account_id,
            )
        )
        msg = db.execute(
            delete(EmailMessageORM).where(
                EmailMessageORM.user_id == user_id,
                EmailMessageORM.account_id == account_id,
            )
        )
        thr = db.execute(
            delete(EmailThreadORM).where(
                EmailThreadORM.user_id == user_id,
                EmailThreadORM.account_id == account_id,
            )
        )
        chk = db.execute(
            delete(EmailSyncCheckpointORM).where(
                EmailSyncCheckpointORM.user_id == user_id,
                EmailSyncCheckpointORM.account_id == account_id,
            )
        )
        tsk = db.execute(
            delete(EmailTaskORM).where(
                EmailTaskORM.user_id == user_id,
                EmailTaskORM.account_id == account_id,
            )
        )
        tchk = db.execute(
            delete(TaskExtractionCheckpointORM).where(
                TaskExtractionCheckpointORM.user_id == user_id,
                TaskExtractionCheckpointORM.account_id == account_id,
            )
        )
        return {
            "attachments": int(att.rowcount or 0),
            "emails": int(msg.rowcount or 0),
            "threads": int(thr.rowcount or 0),
            "checkpoints": int(chk.rowcount or 0),
            "tasks": int(tsk.rowcount or 0),
            "task_checkpoints": int(tchk.rowcount or 0),
        }


class BackgroundJobRepository:
    def create(self, db: Session, job: BackgroundJob) -> BackgroundJob:
        row = BackgroundJobORM(
            job_id=job.job_id,
            user_id=job.user_id,
            account_id=job.account_id,
            job_type=job.job_type,
            status=job.status.value,
            progress=job.progress,
            result_summary_json=job.result_summary,
            error_summary=job.error_summary,
            created_at=job.created_at,
            updated_at=job.updated_at,
            completed_at=job.completed_at,
        )
        db.add(row)
        db.flush()
        return _to_job(row)

    def update(
        self,
        db: Session,
        *,
        user_id: str,
        account_id: str,
        job_id: str,
        status: JobStatus,
        progress: int,
        result_summary: dict[str, object] | None = None,
        error_summary: str | None = None,
        completed_at: datetime | None = None,
    ) -> BackgroundJob | None:
        stmt = select(BackgroundJobORM).where(
            BackgroundJobORM.user_id == user_id,
            BackgroundJobORM.account_id == account_id,
            BackgroundJobORM.job_id == job_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        if row is None:
            return None
        row.status = status.value
        row.progress = progress
        if result_summary is not None:
            row.result_summary_json = dict(result_summary)
        row.error_summary = error_summary
        row.completed_at = completed_at
        row.updated_at = utc_now()
        db.flush()
        return _to_job(row)

    def get_scoped(
        self, db: Session, *, user_id: str, account_id: str, job_id: str
    ) -> BackgroundJob | None:
        stmt = select(BackgroundJobORM).where(
            BackgroundJobORM.user_id == user_id,
            BackgroundJobORM.account_id == account_id,
            BackgroundJobORM.job_id == job_id,
        )
        row = db.execute(stmt).scalar_one_or_none()
        return _to_job(row) if row else None

    def list_scoped(
        self, db: Session, *, user_id: str, account_id: str
    ) -> list[BackgroundJob]:
        stmt = (
            select(BackgroundJobORM)
            .where(
                BackgroundJobORM.user_id == user_id,
                BackgroundJobORM.account_id == account_id,
            )
            .order_by(BackgroundJobORM.created_at.desc())
        )
        return [_to_job(row) for row in db.execute(stmt).scalars().all()]

    def delete_all_for_account(self, db: Session, *, user_id: str, account_id: str) -> int:
        stmt = delete(BackgroundJobORM).where(
            BackgroundJobORM.user_id == user_id,
            BackgroundJobORM.account_id == account_id,
        )
        result = db.execute(stmt)
        return int(result.rowcount or 0)
