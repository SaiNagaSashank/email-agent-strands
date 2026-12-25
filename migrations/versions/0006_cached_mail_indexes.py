"""Persist the scoped activity indexes used by cached mail queries."""

from alembic import op

revision = "0006_cached_mail_indexes"
down_revision = "0005_sync_scheduler_mime_and_tasks"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index("ix_email_threads_scope_last_msg", "email_threads",
                    ["user_id", "account_id", "last_message_at"], if_not_exists=True)
    op.create_index("ix_email_messages_scope_sent_at", "email_messages",
                    ["user_id", "account_id", "sent_at"], if_not_exists=True)


def downgrade() -> None:
    op.drop_index("ix_email_messages_scope_sent_at", table_name="email_messages")
    op.drop_index("ix_email_threads_scope_last_msg", table_name="email_threads")
