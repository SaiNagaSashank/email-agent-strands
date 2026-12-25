"""Add SQLite FTS5 trigram index and sync triggers for email search."""

from alembic import op

revision = "0007_email_fts5_index"
down_revision = "0006_cached_mail_indexes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name != "sqlite":
        return

    op.execute(
        """
        CREATE VIRTUAL TABLE IF NOT EXISTS email_messages_fts USING fts5(
            sender,
            subject,
            body_text,
            content='email_messages',
            content_rowid='rowid',
            tokenize='trigram'
        )
        """
    )
    op.execute(
        """
        CREATE TRIGGER IF NOT EXISTS email_messages_ai AFTER INSERT ON email_messages BEGIN
            INSERT INTO email_messages_fts(rowid, sender, subject, body_text)
            VALUES (new.rowid, new.sender, new.subject, new.body_text);
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER IF NOT EXISTS email_messages_ad AFTER DELETE ON email_messages BEGIN
            INSERT INTO email_messages_fts(email_messages_fts, rowid, sender, subject, body_text)
            VALUES ('delete', old.rowid, old.sender, old.subject, old.body_text);
        END
        """
    )
    op.execute(
        """
        CREATE TRIGGER IF NOT EXISTS email_messages_au AFTER UPDATE ON email_messages BEGIN
            INSERT INTO email_messages_fts(email_messages_fts, rowid, sender, subject, body_text)
            VALUES ('delete', old.rowid, old.sender, old.subject, old.body_text);
            INSERT INTO email_messages_fts(rowid, sender, subject, body_text)
            VALUES (new.rowid, new.sender, new.subject, new.body_text);
        END
        """
    )
    # Safely index existing email rows without deleting or modifying application data.
    op.execute("INSERT INTO email_messages_fts(email_messages_fts) VALUES('rebuild')")


def downgrade() -> None:
    bind = op.get_bind()
    if bind.dialect.name != "sqlite":
        return
    op.execute("DROP TRIGGER IF EXISTS email_messages_au")
    op.execute("DROP TRIGGER IF EXISTS email_messages_ad")
    op.execute("DROP TRIGGER IF EXISTS email_messages_ai")
    op.execute("DROP TABLE IF EXISTS email_messages_fts")
