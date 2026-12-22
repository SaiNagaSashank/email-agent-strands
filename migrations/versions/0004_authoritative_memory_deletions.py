"""Persist authoritative deletion markers across process restarts and archives.

Revision ID: 0004_authoritative_memory_deletions
Revises: 0003_workspace_archive_and_lifecycle
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision: str = "0004_authoritative_memory_deletions"
down_revision: str | None = "0003_workspace_archive_and_lifecycle"
branch_labels = None
depends_on = None


def upgrade() -> None:
    inspector = sa.inspect(op.get_bind())
    if "authoritative_memory_deletions" not in set(inspector.get_table_names()):
        op.create_table(
            "authoritative_memory_deletions",
            sa.Column("marker_id", sa.String(64), primary_key=True),
            sa.Column("user_id", sa.String(64), sa.ForeignKey("users.user_id", ondelete="CASCADE"), nullable=False),
            sa.Column("account_id", sa.String(64), sa.ForeignKey("connected_accounts.account_id", ondelete="CASCADE"), nullable=False),
            sa.Column("provider_name", sa.String(64), nullable=False),
            sa.Column("source_id", sa.Text(), nullable=False),
            sa.Column("deleted_at", sa.DateTime(timezone=True), nullable=False),
            sa.UniqueConstraint(
                "user_id", "account_id", "provider_name", "source_id",
                name="uq_authoritative_memory_deletion_source",
            ),
        )
        op.create_index(
            "ix_authoritative_memory_deletions_account",
            "authoritative_memory_deletions",
            ["user_id", "account_id"],
        )


def downgrade() -> None:
    op.drop_index("ix_authoritative_memory_deletions_account", table_name="authoritative_memory_deletions")
    op.drop_table("authoritative_memory_deletions")
