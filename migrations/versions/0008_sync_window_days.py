"""Add sync_window_days and synced_window_days columns to email_sync_checkpoints."""

from alembic import op
import sqlalchemy as sa

revision = "0008_sync_window_days"
down_revision = "0007_email_fts5_index"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    cols = {c["name"] for c in inspector.get_columns("email_sync_checkpoints")}
    if "sync_window_days" not in cols:
        op.add_column(
            "email_sync_checkpoints",
            sa.Column("sync_window_days", sa.Integer(), nullable=True),
        )
    if "synced_window_days" not in cols:
        op.add_column(
            "email_sync_checkpoints",
            sa.Column("synced_window_days", sa.Integer(), nullable=True),
        )


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    cols = {c["name"] for c in inspector.get_columns("email_sync_checkpoints")}
    if "synced_window_days" in cols:
        op.drop_column("email_sync_checkpoints", "synced_window_days")
    if "sync_window_days" in cols:
        op.drop_column("email_sync_checkpoints", "sync_window_days")
