"""Regression tests for SQLite FTS5 trigram email search and isolation."""

from __future__ import annotations

from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from app.db.repositories import EmailRepository
from app.models.account import utc_now
from app.models.email import EmailMessage, EmailThread


def test_fts5_migration_partial_match_triggers_and_account_isolation(
    tmp_path: Path, monkeypatch
) -> None:
    db_file = tmp_path / "fts_test.sqlite3"
    db_url = f"sqlite:///{db_file}"
    monkeypatch.setenv("DATABASE_URL", db_url)
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", db_url)
    command.upgrade(cfg, "head")

    engine = create_engine(db_url, future=True)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    repo = EmailRepository()

    with Session() as db:
        db.execute(text("PRAGMA foreign_keys=ON"))
        # Seed two isolated users/accounts
        for uid, aid, email_addr, subj, body in [
            ("usr_a", "acct_a", "a@example.com", "Ollama Release Notes", "New model available"),
            ("usr_b", "acct_b", "b@example.com", "Ollama Secret Memo", "Private account B body"),
        ]:
            db.execute(
                text(
                    "INSERT INTO users (user_id, email, display_name, is_active, created_at, updated_at) "
                    "VALUES (:u, :e, 'User', 1, :ts, :ts)"
                ),
                {"u": uid, "e": email_addr, "ts": utc_now()},
            )
            db.execute(
                text(
                    "INSERT INTO connected_accounts "
                    "(account_id, user_id, provider, display_label, email, status, retention_policy, active_memory_provider, created_at, updated_at, last_connected_at) "
                    "VALUES (:a, :u, 'gmail', 'Gmail', :e, 'active', 'prompt_on_reconnect', 'cognee', :ts, :ts, :ts)"
                ),
                {"a": aid, "u": uid, "e": email_addr, "ts": utc_now()},
            )
            thr = repo.upsert_thread(
                db,
                EmailThread(
                    user_id=uid,
                    account_id=aid,
                    provider="gmail",
                    external_thread_id=f"ext_{aid}",
                    subject=subj,
                    snippet=body,
                    participants=[email_addr],
                    message_count=1,
                    last_message_at=utc_now(),
                ),
            )
            repo.upsert_message(
                db,
                EmailMessage(
                    thread_id=thr.thread_id,
                    user_id=uid,
                    account_id=aid,
                    provider="gmail",
                    external_message_id=f"msg_{aid}",
                    sender=email_addr,
                    recipients=[email_addr],
                    subject=subj,
                    body_text=body,
                    snippet=body,
                    labels=["INBOX"],
                    is_unread=True,
                    has_attachments=False,
                    sent_at=utc_now(),
                ),
            )
        db.commit()

        # Partial substring match via FTS5 trigram ("olla") isolated to acct_a
        hits_a = repo.list_messages_scoped(db, user_id="usr_a", account_id="acct_a", query="olla")
        assert len(hits_a) == 1
        assert hits_a[0].account_id == "acct_a"
        assert "Release Notes" in hits_a[0].subject

        # Non-matching query returns empty
        assert repo.list_messages_scoped(db, user_id="usr_a", account_id="acct_a", query="zzzznonexistent") == []

        # Short query (<3 chars) falls back cleanly to icontains
        hits_short = repo.list_messages_scoped(db, user_id="usr_a", account_id="acct_a", query="ol")
        assert len(hits_short) == 1

        # Update trigger keeps FTS5 index in sync
        db.execute(
            text("UPDATE email_messages SET subject='Renamed Topic' WHERE user_id='usr_a' AND account_id='acct_a'")
        )
        db.commit()
        assert repo.list_messages_scoped(db, user_id="usr_a", account_id="acct_a", query="olla") == []
        assert len(repo.list_messages_scoped(db, user_id="usr_a", account_id="acct_a", query="renamed")) == 1

        # Delete trigger removes row cleanly
        db.execute(text("DELETE FROM email_messages WHERE user_id='usr_a' AND account_id='acct_a'"))
        db.commit()
        assert repo.list_messages_scoped(db, user_id="usr_a", account_id="acct_a", query="renamed") == []
        # Account B remains completely unaffected
        assert len(repo.list_messages_scoped(db, user_id="usr_b", account_id="acct_b", query="olla")) == 1
    engine.dispose()
