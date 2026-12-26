"""Add sync scheduler fields, email body_html, and task extraction tables.

Revision ID: 0005_sync_scheduler_mime_and_tasks
Revises: 0004_authoritative_memory_deletions
Create Date: 2026-12-23
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa

revision = "0005_sync_scheduler_mime_and_tasks"
down_revision = "0004_authoritative_memory_deletions"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("email_messages", sa.Column("body_html", sa.Text(), nullable=True))
    op.add_column(
        "email_sync_checkpoints",
        sa.Column("paused", sa.Boolean(), nullable=False, server_default=sa.false()),
    )
    op.add_column(
        "email_sync_checkpoints",
        sa.Column("consecutive_failures", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "email_sync_checkpoints",
        sa.Column("next_retry_at", sa.DateTime(timezone=True), nullable=True),
    )

    op.create_table(
        "email_tasks",
        sa.Column("task_id", sa.String(length=64), nullable=False),
        sa.Column("user_id", sa.String(length=64), nullable=False),
        sa.Column("account_id", sa.String(length=64), nullable=False),
        sa.Column("title", sa.String(length=500), nullable=False),
        sa.Column("description", sa.Text(), nullable=False, server_default=""),
        sa.Column("due_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("due_timezone", sa.String(length=64), nullable=True),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="open"),
        sa.Column("priority", sa.String(length=32), nullable=False, server_default="medium"),
        sa.Column("source_email_id", sa.String(length=64), nullable=True),
        sa.Column("source_thread_id", sa.String(length=64), nullable=True),
        sa.Column("source_evidence", sa.Text(), nullable=False, server_default=""),
        sa.Column("confidence", sa.Float(), nullable=False, server_default="0.8"),
        sa.Column("uncertainty_reason", sa.String(length=500), nullable=True),
        sa.Column("dedupe_key", sa.String(length=255), nullable=False, server_default=""),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["account_id"], ["connected_accounts.account_id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["user_id"], ["users.user_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("task_id"),
    )
    op.create_index("ix_email_tasks_scope_status", "email_tasks", ["user_id", "account_id", "status"])
    op.create_index("ix_email_tasks_scope_dedupe", "email_tasks", ["user_id", "account_id", "dedupe_key"])

    op.create_table(
        "task_extraction_checkpoints",
        sa.Column("checkpoint_id", sa.String(length=64), nullable=False),
        sa.Column("user_id", sa.String(length=64), nullable=False),
        sa.Column("account_id", sa.String(length=64), nullable=False),
        sa.Column("last_processed_email_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_email_id", sa.String(length=64), nullable=True),
        sa.Column("processed_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("extracted_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("skipped_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("failed_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("status", sa.String(length=32), nullable=False, server_default="idle"),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.ForeignKeyConstraint(["account_id"], ["connected_accounts.account_id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["user_id"], ["users.user_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("checkpoint_id"),
        sa.UniqueConstraint("user_id", "account_id", name="uq_task_extract_ckpt_scope"),
    )


def downgrade() -> None:
    op.drop_table("task_extraction_checkpoints")
    op.drop_index("ix_email_tasks_scope_dedupe", table_name="email_tasks")
    op.drop_index("ix_email_tasks_scope_status", table_name="email_tasks")
    op.drop_table("email_tasks")
    op.drop_column("email_sync_checkpoints", "next_retry_at")
    op.drop_column("email_sync_checkpoints", "consecutive_failures")
    op.drop_column("email_sync_checkpoints", "paused")
    op.drop_column("email_messages", "body_html")
