"""Add workspace_snapshots table and workspace lifecycle state columns.

Revision ID: 0003_workspace_archive_and_lifecycle
Revises: 0002_workspace_and_progressive
Create Date: 2026-12-22
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0003_workspace_archive_and_lifecycle"
down_revision: str | None = "0002_workspace_and_progressive"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    existing_tables = set(inspector.get_table_names())

    if "workspace_leases" in existing_tables:
        cols = {c["name"] for c in inspector.get_columns("workspace_leases")}
        with op.batch_alter_table("workspace_leases") as batch:
            if "workspace_state" not in cols:
                batch.add_column(
                    sa.Column("workspace_state", sa.String(32), nullable=False, server_default="active")
                )
            if "operation_stage" not in cols:
                batch.add_column(sa.Column("operation_stage", sa.String(64), nullable=True))
            if "operation_error" not in cols:
                batch.add_column(sa.Column("operation_error", sa.Text(), nullable=True))

    if "workspace_snapshots" not in existing_tables:
        op.create_table(
            "workspace_snapshots",
            sa.Column("snapshot_id", sa.String(64), primary_key=True),
            sa.Column(
                "user_id",
                sa.String(64),
                sa.ForeignKey("users.user_id", ondelete="CASCADE"),
                nullable=False,
            ),
            sa.Column("account_id", sa.String(64), nullable=False),
            sa.Column("email", sa.String(320), nullable=True),
            sa.Column("provider", sa.String(64), nullable=False, server_default="gmail"),
            sa.Column("display_label", sa.String(200), nullable=False),
            sa.Column("generation", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("bucket", sa.String(128), nullable=False),
            sa.Column("object_key", sa.String(500), nullable=False),
            sa.Column("manifest_key", sa.String(500), nullable=False),
            sa.Column("manifest_sha256", sa.String(64), nullable=False),
            sa.Column("size_bytes", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("file_count", sa.Integer(), nullable=False, server_default="0"),
            sa.Column("last_sync_at", sa.DateTime(timezone=True), nullable=True),
            sa.Column("memory_coverage", sa.JSON(), nullable=False),
            sa.Column("status", sa.String(32), nullable=False, server_default="archiving"),
            sa.Column("progress_stage", sa.String(64), nullable=True),
            sa.Column("error_message", sa.Text(), nullable=True),
            sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
            sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False),
        )
        op.create_index(
            "ix_workspace_snapshots_user_account",
            "workspace_snapshots",
            ["user_id", "account_id"],
        )
        op.create_index(
            "ix_workspace_snapshots_user_email",
            "workspace_snapshots",
            ["user_id", "email"],
        )


def downgrade() -> None:
    op.drop_index("ix_workspace_snapshots_user_email", table_name="workspace_snapshots")
    op.drop_index("ix_workspace_snapshots_user_account", table_name="workspace_snapshots")
    op.drop_table("workspace_snapshots")
