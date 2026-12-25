"""Add memory_window_days and setup_completed to email_sync_checkpoints."""

from alembic import op
import sqlalchemy as sa

revision = "0009_memory_window_days"
down_revision = "0008_sync_window_days"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    cols = {c["name"] for c in inspector.get_columns("email_sync_checkpoints")}
    if "memory_window_days" not in cols:
        op.add_column(
            "email_sync_checkpoints",
            sa.Column("memory_window_days", sa.Integer(), nullable=True),
        )
    if "setup_completed" not in cols:
        op.add_column(
            "email_sync_checkpoints",
            sa.Column("setup_completed", sa.Boolean(), nullable=False, server_default=sa.true()),
        )


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    cols = {c["name"] for c in inspector.get_columns("email_sync_checkpoints")}
    if "setup_completed" in cols:
        op.drop_column("email_sync_checkpoints", "setup_completed")
    if "memory_window_days" in cols:
        op.drop_column("email_sync_checkpoints", "memory_window_days")
