from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pytest

from app.auth import snapshots
from app.api.main import create_app
from app.config import Settings
from fastapi.testclient import TestClient


def _restore_test_client(tmp_path: Path):
    settings = Settings(
        database_url=f"sqlite:///{(tmp_path / 'app.sqlite3').as_posix()}",
        ingestion_ledger_path=str(tmp_path / "ledger.sqlite3"),
        agent_provider_mode="mock",
        memory_provider_mode="mock",
        object_storage_mode="mock",
        default_memory_provider="mock_cognee",
        allow_live_llm_for_gmail=False,
        app_secret_key="synthetic-restore-transaction-test-key",
        cognee_data_root=str(tmp_path / "cognee"),
        mem0_qdrant_path=str(tmp_path / "mem0"),
    )
    client = TestClient(create_app(settings))
    client.__enter__()
    return client, client.app.state.container


async def _archive_provider_trees(client, container, tmp_path: Path):
    user = client.post(
        "/api/v1/users", json={"display_name": "Restore Test", "email": "restore@example.test"}
    ).json()
    account = container.accounts.connect_account(
        user_id=user["user_id"], display_label="synthetic", provider="gmail",
        external_account_id="restore@example.test", email="restore@example.test",
        memory_provider="mock_cognee",
    )
    cognee, mem0 = tmp_path / "cognee", tmp_path / "mem0"
    container.snapshots._cognee_data_root = str(cognee)
    container.snapshots._mem0_qdrant_path = str(mem0)
    # These tests exercise the snapshot coordinator with real temporary trees,
    # while the memory registry remains explicitly mock-only and offline.
    container.memory_registry._providers.pop("cognee", None)
    container.memory_registry._providers.pop("mem0", None)
    _write(cognee / "graph.db", b"snapshot cognee state")
    _write(mem0 / "qdrant.db", b"snapshot mem0 state")
    response = client.post(
        f"/api/v1/accounts/{account.account_id}/archive",
        headers={"Authorization": f"Bearer {user['access_token']}"},
    )
    assert response.status_code == 200, response.text
    manifest = await container.snapshots.validate_snapshot(
        user_id=user["user_id"], snapshot_id=response.json()["snapshot_id"]
    )
    assert any(item["path"].startswith("providers/cognee/") for item in manifest["files"])
    assert any(item["path"].startswith("providers/mem0/") for item in manifest["files"])
    # Simulate a distinct currently installed tree to prove rollback restores
    # the pre-restore bytes rather than leaving the snapshot's staged bytes.
    cognee_hash = _write(cognee / "graph.db", b"current cognee state")
    mem0_hash = _write(mem0 / "qdrant.db", b"current mem0 state")
    return user, account, response.json(), {"cognee": cognee_hash, "mem0": mem0_hash}


def _write(path: Path, content: bytes) -> str:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return hashlib.sha256(content).hexdigest()


def test_windows_fallback_install_failure_restores_original_tree(tmp_path: Path, monkeypatch) -> None:
    """Reproduce the candidate's lost-current-tree failure with real files."""
    source = tmp_path / "snapshot-provider"
    active = tmp_path / "active-provider"
    source.mkdir()
    active.mkdir()
    original_sha = _write(active / "old.db", b"authoritative original provider data")
    _write(source / "a-new.db", b"first staged snapshot file")
    _write(source / "b-new.db", b"second staged snapshot file")

    real_replace = os.replace
    denied_root_renames = 0

    def fail_after_old_tree_was_moved(src: str | os.PathLike[str], dst: str | os.PathLike[str]) -> None:
        nonlocal denied_root_renames
        source_path, target_path = Path(src), Path(dst)
        if source_path == active and target_path.name.endswith("restore-displaced"):
            denied_root_renames += 1
            raise PermissionError("simulated Windows provider directory handle")
        if source_path.name.endswith("restore-tmp") and target_path == active / "b-new.db":
            raise OSError("simulated failure after the first staged file was installed")
        real_replace(src, dst)

    monkeypatch.setattr(snapshots.os, "replace", fail_after_old_tree_was_moved)

    with pytest.raises(OSError, match="first staged file was installed"):
        snapshots._install_provider_trees(
            {"cognee": source}, {"cognee": active}, operation_id="fault-reproduction"
        )

    assert denied_root_renames == 1
    assert (active / "old.db").is_file()
    assert hashlib.sha256((active / "old.db").read_bytes()).hexdigest() == original_sha
    assert not (active / "a-new.db").exists()
    assert not (active / "b-new.db").exists()


def test_windows_fallback_success_keeps_backup_until_commit(tmp_path: Path, monkeypatch) -> None:
    source, active = tmp_path / "stage", tmp_path / "active"
    source.mkdir()
    active.mkdir()
    _write(source / "new.db", b"new provider")
    _write(active / "old.db", b"old provider")
    real_replace = os.replace

    def deny_directory_rename(src, dst):
        if Path(src) == active:
            raise PermissionError("locked provider root")
        return real_replace(src, dst)

    monkeypatch.setattr(snapshots.os, "replace", deny_directory_rename)
    transactions = snapshots._install_provider_trees(
        {"cognee": source}, {"cognee": active}, operation_id="fallback-ok"
    )
    assert snapshots._provider_tree_inventory(active) == snapshots._provider_tree_inventory(source)
    assert transactions[0].backup and transactions[0].backup.is_dir()
    monkeypatch.setattr(snapshots.os, "replace", real_replace)
    snapshots._commit_provider_trees(transactions)
    assert not transactions[0].backup.exists()


def test_failure_during_backup_copy_preserves_original_checksum(tmp_path: Path, monkeypatch) -> None:
    source, active = tmp_path / "stage", tmp_path / "active"
    source.mkdir()
    active.mkdir()
    old_hash = _write(active / "old.db", b"only valid original")
    _write(source / "new.db", b"new")
    calls = 0
    real_copytree = snapshots.shutil.copytree

    def fail_backup_copy(src, dst, *args, **kwargs):
        nonlocal calls
        if Path(src) == active and Path(dst).name.endswith("restore-backup"):
            calls += 1
            Path(dst).mkdir()
            _write(Path(dst) / "partial.db", b"partial backup")
            raise OSError("injected partial backup movement")
        return real_copytree(src, dst, *args, **kwargs)

    monkeypatch.setattr(snapshots.shutil, "copytree", fail_backup_copy)
    with pytest.raises(OSError, match="partial backup movement"):
        snapshots._install_provider_trees(
            {"cognee": source}, {"cognee": active}, operation_id="backup-fault"
        )
    assert calls == 1
    assert hashlib.sha256((active / "old.db").read_bytes()).hexdigest() == old_hash


def test_failure_installing_second_provider_rolls_back_both_trees(tmp_path: Path, monkeypatch) -> None:
    sources, actives = {}, {}
    original_hashes = {}
    for provider in ("cognee", "mem0"):
        sources[provider] = tmp_path / f"stage-{provider}"
        actives[provider] = tmp_path / f"active-{provider}"
        sources[provider].mkdir()
        actives[provider].mkdir()
        _write(sources[provider] / "new.db", f"new-{provider}".encode())
        original_hashes[provider] = _write(actives[provider] / "old.db", f"old-{provider}".encode())
    real_replace = os.replace

    def fail_mem0_install(src, dst):
        if Path(src) == actives["cognee"] or Path(src) == actives["mem0"]:
            raise PermissionError("simulate Windows directory lock")
        if Path(dst) == actives["mem0"] / "new.db" and Path(src).name.endswith("restore-tmp"):
            raise OSError("second provider installation failed")
        return real_replace(src, dst)

    monkeypatch.setattr(snapshots.os, "replace", fail_mem0_install)
    with pytest.raises(OSError, match="second provider installation failed"):
        snapshots._install_provider_trees(sources, actives, operation_id="second-provider-fault")
    for provider, active in actives.items():
        assert set(p.name for p in active.iterdir()) == {"old.db"}
        assert hashlib.sha256((active / "old.db").read_bytes()).hexdigest() == original_hashes[provider]


def test_interrupted_rollback_is_repeatable_after_restart(tmp_path: Path, monkeypatch) -> None:
    source, active = tmp_path / "stage", tmp_path / "active"
    source.mkdir()
    active.mkdir()
    old_hash = _write(active / "old.db", b"persistent old state")
    _write(source / "new.db", b"new state")
    real_replace = os.replace

    def process_termination(src, dst):
        if Path(src) == active and Path(dst).name.endswith("restore-displaced"):
            raise PermissionError("Windows locked directory")
        if Path(dst) == active / "new.db" and Path(src).name.endswith("restore-tmp"):
            raise SystemExit("simulated process termination")
        return real_replace(src, dst)

    monkeypatch.setattr(snapshots.os, "replace", process_termination)
    with pytest.raises(SystemExit):
        snapshots._install_provider_trees(
            {"cognee": source}, {"cognee": active}, operation_id="restart-fault"
        )
    journal = next(tmp_path.glob(".active.*.restore-journal.json"))
    transaction = snapshots._read_provider_transaction_journal(journal, expected_destination=active)

    # Simulate an interruption during rollback itself. Its durable journal and
    # backup must remain so a subsequent process can safely repeat recovery.
    def interrupted_rollback(src, dst):
        if Path(dst) == active / "old.db":
            raise OSError("rollback interrupted")
        return real_replace(src, dst)

    monkeypatch.setattr(snapshots.os, "replace", interrupted_rollback)
    with pytest.raises(OSError, match="rollback interrupted"):
        snapshots._recover_provider_tree_transaction(
            journal, expected_destination=active, committed=False
        )
    assert journal.exists() and transaction.backup and transaction.backup.exists()

    monkeypatch.setattr(snapshots.os, "replace", real_replace)
    assert snapshots._recover_provider_tree_transaction(
        journal, expected_destination=active, committed=False
    ) == "rolled_back"
    assert hashlib.sha256((active / "old.db").read_bytes()).hexdigest() == old_hash
    assert not journal.exists()
    # A repeat after journal cleanup is an idempotent no-op at service startup.
    assert snapshots._provider_tree_inventory(active) == transaction.original_inventory


def test_process_restart_during_second_provider_install_recovers_both(tmp_path: Path, monkeypatch) -> None:
    sources, actives, old_hashes = {}, {}, {}
    for provider in ("cognee", "mem0"):
        sources[provider] = tmp_path / f"stage-{provider}"
        actives[provider] = tmp_path / f"active-{provider}"
        sources[provider].mkdir()
        actives[provider].mkdir()
        _write(sources[provider] / "new.db", f"new-{provider}".encode())
        old_hashes[provider] = _write(actives[provider] / "old.db", f"old-{provider}".encode())
    real_replace = os.replace

    def terminate_during_mem0(src, dst):
        source_path, target_path = Path(src), Path(dst)
        if any(source_path == active and target_path.name.endswith("restore-displaced")
               for active in actives.values()):
            raise PermissionError("simulated Windows lock")
        if source_path.name.endswith("restore-tmp") and target_path == actives["mem0"] / "new.db":
            raise SystemExit("process stopped during second provider install")
        return real_replace(src, dst)

    monkeypatch.setattr(snapshots.os, "replace", terminate_during_mem0)
    with pytest.raises(SystemExit):
        snapshots._install_provider_trees(sources, actives, operation_id="second-restart")
    monkeypatch.setattr(snapshots.os, "replace", real_replace)
    journals = list(tmp_path.glob(".active-*.restore-journal.json"))
    assert len(journals) == 2
    for provider, active in actives.items():
        journal = next(item for item in journals if item.name.startswith(f".{active.name}."))
        assert snapshots._recover_provider_tree_transaction(
            journal, expected_destination=active, committed=False
        ) == "rolled_back"
        assert hashlib.sha256((active / "old.db").read_bytes()).hexdigest() == old_hashes[provider]


@pytest.mark.asyncio
async def test_provider_reopen_failure_rolls_back_before_reopening(tmp_path: Path) -> None:
    client, container = _restore_test_client(tmp_path)
    try:
        user, account, archived, hashes = await _archive_provider_trees(client, container, tmp_path)
        reinit_calls = 0

        async def fail_first_reopen():
            nonlocal reinit_calls
            reinit_calls += 1
            if reinit_calls == 1:
                raise OSError("provider reopen failed")

        container.snapshots._reinit_providers_fn = fail_first_reopen
        with pytest.raises(Exception, match="Workspace restore failed"):
            await container.snapshots.restore_workspace(
                user_id=user["user_id"], snapshot_id=archived["snapshot_id"]
            )
        assert reinit_calls == 2
        for provider, path in (("cognee", tmp_path / "cognee" / "graph.db"),
                               ("mem0", tmp_path / "mem0" / "qdrant.db")):
            assert hashlib.sha256(path.read_bytes()).hexdigest() == hashes[provider]
        status = container.workspace.get_workspace_status(user_id=user["user_id"])
        assert status["active_account_id"] is None
        assert status["workspace_state"] == "failed"
    finally:
        client.__exit__(None, None, None)


@pytest.mark.asyncio
async def test_sqlite_restore_failure_rolls_back_provider_trees(tmp_path: Path) -> None:
    client, container = _restore_test_client(tmp_path)
    try:
        user, _account, archived, hashes = await _archive_provider_trees(client, container, tmp_path)

        async def reopen_ok():
            return None

        container.snapshots._reinit_providers_fn = reopen_ok

        def fail_sql_restore(**_kwargs):
            raise OSError("injected SQLite restoration failure")

        container.snapshots._restore_account_sql = fail_sql_restore
        with pytest.raises(Exception, match="Workspace restore failed"):
            await container.snapshots.restore_workspace(
                user_id=user["user_id"], snapshot_id=archived["snapshot_id"]
            )
        for provider, path in (("cognee", tmp_path / "cognee" / "graph.db"),
                               ("mem0", tmp_path / "mem0" / "qdrant.db")):
            assert hashlib.sha256(path.read_bytes()).hexdigest() == hashes[provider]
        assert container.workspace.get_workspace_status(user_id=user["user_id"])["active_account_id"] is None
    finally:
        client.__exit__(None, None, None)

