"""Initial baseline schema (Step 1A + Step 1B).

Revision ID: 0001_initial_schema
Revises:
Create Date: 2026-12-21
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0001_initial_schema"
down_revision: str | None = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing = set(inspector.get_table_names())

    if "users" not in existing:
        op.create_table(
            "users",
            sa.Column("user_id", sa.String(64), primary_key=True),
            sa.Column("display_name", sa.String(200), nullable=False),
            sa.Column("external_subject", sa.String(255), nullable=True, unique=True),
            sa.Column("email", sa.String(320), nullable=True),
            sa.Column("is_active", sa.Boolean(), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "connected_accounts" not in existing:
        op.create_table(
            "connected_accounts",
            sa.Column("account_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("provider", sa.String(64), nullable=False),
            sa.Column("external_account_id", sa.String(255), nullable=True),
            sa.Column("display_label", sa.String(200), nullable=False),
            sa.Column("email", sa.String(320), nullable=True),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("retention_policy", sa.String(32), nullable=False),
            sa.Column("active_memory_provider", sa.String(64), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("last_connected_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("disconnected_at", sa.DateTime(timezone=True), nullable=True),
        )
    if "auth_sessions" not in existing:
        op.create_table(
            "auth_sessions",
            sa.Column("token_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("token_hash", sa.String(64), nullable=False, unique=True),
            sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "oauth_states" not in existing:
        op.create_table(
            "oauth_states",
            sa.Column("state_token", sa.String(128), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), nullable=True),
            sa.Column("provider", sa.String(64), nullable=False),
            sa.Column("redirect_uri", sa.String(500), nullable=False),
            sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("used_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "oauth_tokens" not in existing:
        op.create_table(
            "oauth_tokens",
            sa.Column("token_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("provider", sa.String(64), nullable=False),
            sa.Column("external_account_id", sa.String(255), nullable=False),
            sa.Column("encrypted_access_token", sa.Text(), nullable=False),
            sa.Column("encrypted_refresh_token", sa.Text(), nullable=True),
            sa.Column("token_type", sa.String(32), nullable=False),
            sa.Column("scope", sa.String(500), nullable=False),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "agent_sessions" not in existing:
        op.create_table(
            "agent_sessions",
            sa.Column("session_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("title", sa.String(240), nullable=False),
            sa.Column("active_memory_provider", sa.String(64), nullable=False),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("metadata", sa.JSON(), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "messages" not in existing:
        op.create_table(
            "messages",
            sa.Column("message_id", sa.String(64), primary_key=True),
            sa.Column("session_id", sa.String(64), sa.ForeignKey("agent_sessions.session_id", ondelete="CASCADE"), nullable=False),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("role", sa.String(32), nullable=False),
            sa.Column("content", sa.Text(), nullable=False),
            sa.Column("memory_provider", sa.String(64), nullable=True),
            sa.Column("metadata", sa.JSON(), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "memory_provider_configs" not in existing:
        op.create_table(
            "memory_provider_configs",
            sa.Column("config_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("provider_name", sa.String(64), nullable=False),
            sa.Column("enabled", sa.Boolean(), nullable=False),
            sa.Column("backend_type", sa.String(64), nullable=False),
            sa.Column("vector_backend", sa.String(64), nullable=True),
            sa.Column("graph_backend", sa.String(64), nullable=True),
            sa.Column("settings", sa.JSON(), nullable=False),
            sa.Column("is_default", sa.Boolean(), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "memory_namespaces" not in existing:
        op.create_table(
            "memory_namespaces",
            sa.Column("namespace_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("provider_name", sa.String(64), nullable=False),
            sa.Column("namespace_key", sa.String(255), nullable=False, unique=True),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("cleared_at", sa.DateTime(timezone=True), nullable=True),
        )
    if "artifact_metadata" not in existing:
        op.create_table(
            "artifact_metadata",
            sa.Column("artifact_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("session_id", sa.String(64), sa.ForeignKey("agent_sessions.session_id", ondelete="SET NULL"), nullable=True),
            sa.Column("storage_provider", sa.String(64), nullable=False),
            sa.Column("bucket", sa.String(255), nullable=False),
            sa.Column("object_key", sa.String(1024), nullable=False),
            sa.Column("content_type", sa.String(128), nullable=False),
            sa.Column("size_bytes", sa.Integer(), nullable=False),
            sa.Column("checksum_sha256", sa.String(64), nullable=True),
            sa.Column("metadata", sa.JSON(), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=True),
        )
    if "provider_sync_status" not in existing:
        op.create_table(
            "provider_sync_status",
            sa.Column("sync_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("source_provider", sa.String(64), nullable=False),
            sa.Column("target_provider", sa.String(64), nullable=False),
            sa.Column("namespace_id", sa.String(64), sa.ForeignKey("memory_namespaces.namespace_id", ondelete="SET NULL"), nullable=True),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("items_synced", sa.Integer(), nullable=False),
            sa.Column("items_failed", sa.Integer(), nullable=False),
            sa.Column("last_synced_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("error_summary", sa.String(500), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "email_threads" not in existing:
        op.create_table(
            "email_threads",
            sa.Column("thread_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("provider", sa.String(64), nullable=False),
            sa.Column("external_thread_id", sa.String(255), nullable=False),
            sa.Column("subject", sa.String(500), nullable=False),
            sa.Column("snippet", sa.String(1000), nullable=False),
            sa.Column("participants", sa.JSON(), nullable=False),
            sa.Column("message_count", sa.Integer(), nullable=False),
            sa.Column("last_message_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "email_messages" not in existing:
        op.create_table(
            "email_messages",
            sa.Column("email_id", sa.String(64), primary_key=True),
            sa.Column("thread_id", sa.String(64), sa.ForeignKey("email_threads.thread_id", ondelete="CASCADE"), nullable=False),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("provider", sa.String(64), nullable=False),
            sa.Column("external_message_id", sa.String(255), nullable=False),
            sa.Column("sender", sa.String(320), nullable=False),
            sa.Column("recipients", sa.JSON(), nullable=False),
            sa.Column("subject", sa.String(500), nullable=False),
            sa.Column("body_text", sa.Text(), nullable=False),
            sa.Column("snippet", sa.String(1000), nullable=False),
            sa.Column("labels", sa.JSON(), nullable=False),
            sa.Column("is_unread", sa.Boolean(), nullable=False),
            sa.Column("has_attachments", sa.Boolean(), nullable=False),
            sa.Column("sent_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "email_attachments" not in existing:
        op.create_table(
            "email_attachments",
            sa.Column("attachment_id", sa.String(64), primary_key=True),
            sa.Column("email_id", sa.String(64), sa.ForeignKey("email_messages.email_id", ondelete="CASCADE"), nullable=False),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("external_attachment_id", sa.String(255), nullable=False),
            sa.Column("filename", sa.String(255), nullable=False),
            sa.Column("content_type", sa.String(128), nullable=False),
            sa.Column("size_bytes", sa.Integer(), nullable=False),
            sa.Column("storage_artifact_id", sa.String(64), nullable=True),
            sa.Column("metadata", sa.JSON(), nullable=False),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "email_sync_checkpoints" not in existing:
        op.create_table(
            "email_sync_checkpoints",
            sa.Column("checkpoint_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("provider", sa.String(64), nullable=False),
            sa.Column("cursor", sa.String(255), nullable=True),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("emails_synced", sa.Integer(), nullable=False),
            sa.Column("last_synced_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("error_summary", sa.String(500), nullable=True),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        )
    if "background_jobs" not in existing:
        op.create_table(
            "background_jobs",
            sa.Column("job_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("job_type", sa.String(64), nullable=False),
            sa.Column("status", sa.String(32), nullable=False),
            sa.Column("progress", sa.Integer(), nullable=False),
            sa.Column("result_summary", sa.JSON(), nullable=False),
            sa.Column("error_summary", sa.String(500), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        )


def downgrade() -> None:
    for tbl in (
        "background_jobs",
        "email_sync_checkpoints",
        "email_attachments",
        "email_messages",
        "email_threads",
        "provider_sync_status",
        "artifact_metadata",
        "memory_namespaces",
        "memory_provider_configs",
        "messages",
        "agent_sessions",
        "oauth_tokens",
        "oauth_states",
        "auth_sessions",
        "connected_accounts",
        "users",
    ):
        op.drop_table(tbl)
