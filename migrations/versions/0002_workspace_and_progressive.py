"""Add pending_account_switches, workspace_leases, and progressive sync columns.

Revision ID: 0002_workspace_and_progressive
Revises: 0001_initial_schema
Create Date: 2026-12-21
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0002_workspace_and_progressive"
down_revision: str | None = "0001_initial_schema"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing_tables = set(inspector.get_table_names())

    if "pending_account_switches" not in existing_tables:
        op.create_table(
            "pending_account_switches",
            sa.Column("switch_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("previous_account_id", sa.String(64), nullable=False),
            sa.Column("new_email_address", sa.String(320), nullable=False),
            sa.Column("encrypted_access_token", sa.Text(), nullable=False),
            sa.Column("encrypted_refresh_token", sa.Text(), nullable=True),
            sa.Column("scope", sa.String(500), nullable=False),
            sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        )

    if "workspace_leases" not in existing_tables:
        op.create_table(
            "workspace_leases",
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), primary_key=True),
            sa.Column("active_account_id", sa.String(64), nullable=True),
            sa.Column("pending_reset_account_id", sa.String(64), nullable=True),
            sa.Column("generation", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("bedrock_gmail_authorized", sa.Boolean(), nullable=False, server_default="0"),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        )

    chk_cols = {c["name"] for c in inspector.get_columns("email_sync_checkpoints")}
    with op.batch_alter_table("email_sync_checkpoints") as batch_op:
        if "stage" not in chk_cols:
            batch_op.add_column(sa.Column("stage", sa.String(32), nullable=False, server_default="idle"))
        if "page_token" not in chk_cols:
            batch_op.add_column(sa.Column("page_token", sa.String(512), nullable=True))
        if "progress_percent" not in chk_cols:
            batch_op.add_column(sa.Column("progress_percent", sa.Integer(), nullable=False, server_default="0"))
        if "pending_emails" not in chk_cols:
            batch_op.add_column(sa.Column("pending_emails", sa.Integer(), nullable=False, server_default="0"))
        if "failed_count" not in chk_cols:
            batch_op.add_column(sa.Column("failed_count", sa.Integer(), nullable=False, server_default="0"))
        if "coverage_label" not in chk_cols:
            batch_op.add_column(
                sa.Column("coverage_label", sa.String(255), nullable=False, server_default="Not synced yet")
            )


def downgrade() -> None:
    with op.batch_alter_table("email_sync_checkpoints") as batch_op:
        for col in (
            "coverage_label",
            "failed_count",
            "pending_emails",
            "progress_percent",
            "page_token",
            "stage",
        ):
            batch_op.drop_column(col)
    op.drop_table("workspace_leases")
    op.drop_table("pending_account_switches")
