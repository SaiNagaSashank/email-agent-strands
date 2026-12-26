"""Live end-to-end acceptance & performance verification for Phase 5 workspace snapshots.

Exercises real Cognee 1.6.14, Mem0 2.2.1, SeaweedFS S3, Bedrock Nemotron, and
Titan V2 using synthetic accounts in an isolated workspace directory and bucket.
Does NOT modify snapshot engine internals; wraps storage/lifecycle hooks in-test
to record stage-level timings.

Usage:
  python experiments/native_infrastructure/run_live_snapshot_hardening.py exercise --run-id Accept1 --email-count 3 --endpoint http://127.0.0.1:18333 --s3-config data/native/seaweedfs-s3.json
  python experiments/native_infrastructure/run_live_snapshot_hardening.py verify --run-id Accept1 --endpoint http://127.0.0.1:18333 --s3-config data/native/seaweedfs-s3.json
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import shutil
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
from botocore.config import Config
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[2]


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _ensure_bucket(endpoint: str, s3_config: Path, bucket: str, region: str) -> None:
    s3_data = json.loads(s3_config.read_text(encoding="utf-8"))
    cred = s3_data["identities"][0]["credentials"][0]
    client = boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=region,
        aws_access_key_id=cred["accessKey"],
        aws_secret_access_key=cred["secretKey"],
        config=Config(s3={"addressing_style": "path"}, connect_timeout=4, read_timeout=30),
    )
    existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
    if bucket not in existing:
        client.create_bucket(Bucket=bucket)


def _configure_env(
    *,
    run_root: Path,
    endpoint: str,
    s3_config: Path,
    run_id: str,
    bucket: str,
) -> dict[str, str]:
    from app.config import Settings

    env_path = ROOT / ".env"
    if not env_path.exists() and (ROOT.parents[1] / ".env").exists():
        env_path = ROOT.parents[1] / ".env"
    env_settings = Settings(_env_file=env_path)
    s3_data = json.loads(s3_config.read_text(encoding="utf-8"))
    cred = s3_data["identities"][0]["credentials"][0]
    _ensure_bucket(endpoint, s3_config, bucket, env_settings.seaweedfs_region)

    app_db = run_root / "app.sqlite3"
    ledger_db = run_root / "ingestion_ledger.sqlite3"
    cognee_root = run_root / "cognee"
    mem0_root = run_root / "mem0"
    cognee_root.mkdir(parents=True, exist_ok=True)
    mem0_root.mkdir(parents=True, exist_ok=True)

    env_updates = {
        "APP_ENV": "development",
        "APP_SECRET_KEY": env_settings.app_secret_key.get_secret_value()
        if env_settings.app_secret_key
        else "live-snapshot-hardening-test-key-32bytes",
        "DATABASE_URL": f"sqlite:///{app_db.as_posix()}",
        "INGESTION_LEDGER_PATH": str(ledger_db),
        "COGNEE_DATA_ROOT": str(cognee_root),
        "MEM0_QDRANT_PATH": str(mem0_root),
        "MEM0_COLLECTION": f"mem0_{run_id.lower()}",
        "MEM0_DIR": str(mem0_root / ".mem0"),
        "MEM0_HISTORY_DB": str(mem0_root / "history.db"),
        "AGENT_PROVIDER_MODE": "live",
        "MEMORY_PROVIDER_MODE": "live",
        "OBJECT_STORAGE_MODE": "live",
        "OBJECT_STORAGE_PROVIDER": "seaweedfs",
        "DEFAULT_MEMORY_PROVIDER": "cognee",
        "ALLOW_LIVE_LLM_FOR_GMAIL": "false",
        "SEAWEEDFS_S3_ENDPOINT": endpoint,
        "SEAWEEDFS_S3_BUCKET": bucket,
        "SEAWEEDFS_BUCKET": bucket,
        "SEAWEEDFS_REGION": env_settings.seaweedfs_region,
        "SEAWEEDFS_ACCESS_KEY": cred["accessKey"],
        "SEAWEEDFS_SECRET_KEY": cred["secretKey"],
        "AWS_DEFAULT_REGION": env_settings.aws_default_region,
        "BEDROCK_LLM_MODEL_ID": env_settings.bedrock_llm_model_id,
        "BEDROCK_EMBEDDING_MODEL_ID": env_settings.bedrock_embedding_model_id,
        "BEDROCK_EMBEDDING_REGION": env_settings.bedrock_embedding_region,
    }
    if env_settings.aws_bearer_token_bedrock:
        env_updates["AWS_BEARER_TOKEN_BEDROCK"] = env_settings.aws_bearer_token_bedrock.get_secret_value()
    if env_settings.bedrock_embedding_api_key:
        env_updates["BEDROCK_EMBEDDING_API_KEY"] = env_settings.bedrock_embedding_api_key.get_secret_value()
    os.environ.update(env_updates)
    return env_updates


def _seed_extra_emails(
    connector: object,
    account_id: str,
    account_email: str,
    total_count: int,
    run_id: str,
) -> None:
    from app.email.base import ConnectorAttachmentPayload, ConnectorEmailPayload, ConnectorThreadPayload

    threads = connector._get_threads(account_id)  # type: ignore[attr-defined]
    existing_msgs = sum(len(t.messages) for t in threads)
    for idx in range(existing_msgs + 1, total_count + 1):
        msg = ConnectorEmailPayload(
            external_message_id=f"{account_id}_extra_{idx}_{run_id}",
            external_thread_id=f"{account_id}_thr_extra_{idx}_{run_id}",
            sender=f"team-{idx}@synthetic.local",
            recipients=[account_email],
            subject=f"Synthetic Benchmark Brief #{idx} ({run_id})",
            body_text=(
                f"Benchmark item {idx} for {run_id}: Nemotron 120B and Titan V2 "
                f"validated with synthetic milestone BENCH-{idx:03d}."
            ),
            snippet=f"Benchmark item {idx} milestone BENCH-{idx:03d}.",
            sent_at=datetime(2026, 12, 21, 10, 0, tzinfo=timezone.utc) + timedelta(minutes=idx),
            labels=["INBOX"],
            is_unread=True,
            attachments=[
                ConnectorAttachmentPayload(
                    external_attachment_id=f"{account_id}_extra_att_{idx}",
                    filename=f"benchmark-{idx}.txt",
                    content_type="text/plain",
                    size_bytes=len(f"BENCH-{idx:03d} payload for {run_id}".encode("utf-8")),
                    content_bytes=f"BENCH-{idx:03d} payload for {run_id}".encode("utf-8"),
                )
            ],
        )
        threads.append(
            ConnectorThreadPayload(
                external_thread_id=msg.external_thread_id,
                subject=msg.subject,
                snippet=msg.snippet,
                participants=[msg.sender, account_email],
                last_message_at=msg.sent_at,
                messages=[msg],
            )
        )


async def _exercise(args: argparse.Namespace) -> dict[str, object]:
    base_root = ROOT.parents[1] if ROOT.parent.name == ".worktrees" else ROOT
    run_root = (base_root / "data" / "native" / "live-accept" / args.run_id).resolve()
    if run_root.exists():
        shutil.rmtree(run_root, ignore_errors=True)
    run_root.mkdir(parents=True, exist_ok=True)
    _configure_env(
        run_root=run_root,
        endpoint=args.endpoint,
        s3_config=Path(args.s3_config).resolve(),
        run_id=args.run_id,
        bucket=args.bucket,
    )

    import app.auth.snapshots as snapshots_mod
    from app.api.main import create_app
    from app.config import Settings
    from app.email.base import ConnectorEmailPayload, ConnectorThreadPayload

    timings: dict[str, float] = {
        "snapshot_upload_seconds": 0.0,
        "snapshot_download_seconds": 0.0,
        "integrity_verification_and_decryption_seconds": 0.0,
        "provider_installation_seconds": 0.0,
        "provider_reopening_seconds": 0.0,
    }

    settings = Settings(_env_file=None)
    app = create_app(settings)
    with TestClient(app) as client:
        container = app.state.container

        # Instrument storage/restore sub-phases in-test without modifying snapshots.py
        orig_put_snap = container.storage.put_snapshot_object
        orig_get_snap = container.storage.get_snapshot_object
        orig_validate = container.snapshots.validate_snapshot
        orig_reinit = container.snapshots._reinit_providers_fn
        orig_install = snapshots_mod._install_provider_trees
        active_phase = {"name": "none"}

        async def timed_put_snap(*a, **kw):
            t0 = time.perf_counter()
            try:
                return await orig_put_snap(*a, **kw)
            finally:
                if active_phase["name"] == "archive_a":
                    timings["snapshot_upload_seconds"] += time.perf_counter() - t0

        async def timed_get_snap(*a, **kw):
            t0 = time.perf_counter()
            try:
                return await orig_get_snap(*a, **kw)
            finally:
                if active_phase["name"] == "restore_a":
                    timings["snapshot_download_seconds"] += time.perf_counter() - t0

        async def timed_validate(*a, **kw):
            t0 = time.perf_counter()
            try:
                return await orig_validate(*a, **kw)
            finally:
                if active_phase["name"] == "restore_a":
                    timings["integrity_verification_and_decryption_seconds"] += time.perf_counter() - t0

        async def timed_reinit(*a, **kw):
            t0 = time.perf_counter()
            try:
                return await orig_reinit(*a, **kw)
            finally:
                if active_phase["name"] == "restore_a":
                    timings["provider_reopening_seconds"] += time.perf_counter() - t0

        def timed_install(*a, **kw):
            t0 = time.perf_counter()
            try:
                return orig_install(*a, **kw)
            except Exception:
                import traceback
                traceback.print_exc()
                raise
            finally:
                if active_phase["name"] == "restore_a":
                    timings["provider_installation_seconds"] += time.perf_counter() - t0

        container.storage.put_snapshot_object = timed_put_snap  # type: ignore[method-assign]
        container.storage.get_snapshot_object = timed_get_snap  # type: ignore[method-assign]
        container.snapshots.validate_snapshot = timed_validate  # type: ignore[method-assign]
        container.snapshots._reinit_providers_fn = timed_reinit
        snapshots_mod._install_provider_trees = timed_install

        try:
            acct_a_email = f"alpha.{args.run_id.lower()}@synthetic.local"
            acct_b_email = f"bravo.{args.run_id.lower()}@synthetic.local"
            acct_c_email = f"charlie.{args.run_id.lower()}@synthetic.local"

            # Unrelated user + SeaweedFS object that must remain untouched
            unrelated_user = client.post(
                "/api/v1/users",
                json={"display_name": "Unrelated User", "email": f"unrelated.{args.run_id.lower()}@synthetic.local"},
            ).json()
            unrelated_acct = client.post(
                "/api/v1/accounts",
                headers={"Authorization": f"Bearer {unrelated_user['access_token']}"},
                json={
                    "display_label": "Unrelated Account",
                    "provider": "mock_gmail",
                    "external_account_id": f"unrelated.{args.run_id.lower()}@synthetic.local",
                    "email": f"unrelated.{args.run_id.lower()}@synthetic.local",
                    "memory_provider": "cognee",
                },
            ).json()
            unrelated_bytes = f"UNRELATED-PRESERVED-{args.run_id}".encode("utf-8")
            unrelated_artifact = await container.storage.put_object(
                user_id=unrelated_user["user_id"],
                account_id=unrelated_acct["account_id"],
                relative_path="keep/unrelated.txt",
                data=unrelated_bytes,
                content_type="text/plain",
            )

            # Primary test user
            user = client.post(
                "/api/v1/users",
                json={"display_name": "Acceptance Tester", "email": acct_a_email},
            ).json()
            token = user["access_token"]
            user_id = user["user_id"]
            headers_u = {"Authorization": f"Bearer {token}"}

            # 1. Connect Account A and seed dataset
            acct_a = client.post(
                "/api/v1/accounts",
                headers=headers_u,
                json={
                    "display_label": "Account A Synthetic",
                    "provider": "mock_gmail",
                    "external_account_id": acct_a_email,
                    "email": acct_a_email,
                    "memory_provider": "cognee",
                },
            ).json()
            acct_a_id = acct_a["account_id"]
            headers_a = {**headers_u, "X-Account-Id": acct_a_id}
            connector = container.email_sync._connectors["mock_gmail"]
            connector.register_mock_account_label(acct_a_id, "Account A Synthetic")
            if args.email_count > 3:
                _seed_extra_emails(connector, acct_a_id, acct_a_email, args.email_count, args.run_id)

            # Measure equivalent full rebuild time (sync + Cognee + Mem0 backfill)
            t_rebuild = time.perf_counter()
            sync_a = client.post("/api/v1/email/sync", headers=headers_a)
            assert sync_a.status_code == 200, sync_a.text
            bf_a = client.post("/api/v1/memory/backfill?provider_name=mem0", headers=headers_a)
            assert bf_a.status_code == 200, bf_a.text
            rebuild_seconds = round(time.perf_counter() - t_rebuild, 3)

            # 2. Conversation, manual memory update, and memory deletion
            sess_a = client.post(
                "/api/v1/sessions",
                headers=headers_a,
                json={"title": "Acceptance Planning"},
            ).json()
            client.post(
                f"/api/v1/sessions/{sess_a['session_id']}/messages",
                headers=headers_a,
                json={"role": "user", "content": "Confirm Nemotron 120B and Titan V2 readiness."},
            )
            mem_items_a = client.get("/api/v1/memory/items", headers=headers_a).json()
            assert len(mem_items_a) >= 2, f"Expected >=2 memories, got {len(mem_items_a)}"

            # Manually update first memory
            upd_target = mem_items_a[0]
            updated_source_id = str(
                upd_target.get("metadata", {}).get("source_id") or upd_target["memory_id"]
            )
            updated_text = f"MANUALLY-UPDATED-{args.run_id}: Nemotron 120B us-east-1 verified."
            upd_res = client.put(
                f"/api/v1/memory/items/{upd_target['memory_id']}",
                headers=headers_a,
                json={"content": updated_text},
            )
            assert upd_res.status_code == 200, upd_res.text

            # Delete last memory (tombstone check)
            del_target = mem_items_a[-1]
            deleted_source_id = str(
                del_target.get("metadata", {}).get("source_id") or del_target["memory_id"]
            )
            del_res = client.delete(
                f"/api/v1/memory/items/{del_target['memory_id']}",
                headers=headers_a,
            )
            assert del_res.status_code == 200 and del_res.json()["deleted"] is True

            # Record SHA-256 of every Account A SeaweedFS object before archive
            acct_a_objects = await container.storage.list_account_objects(
                user_id=user_id, account_id=acct_a_id
            )
            assert len(acct_a_objects) >= 1
            expected_artifact_hashes: dict[str, str] = {}
            for obj in acct_a_objects:
                key = str(obj["object_key"])
                raw = await container.storage.get_object(
                    user_id=user_id, account_id=acct_a_id, object_key=key
                )
                expected_artifact_hashes[key] = _sha256(raw)

            threads_before = client.get("/api/v1/email/threads", headers=headers_a).json()

            # 3. Archive Account A
            t_switch_start = time.perf_counter()
            active_phase["name"] = "archive_a"
            t_arch_a = time.perf_counter()
            arch_a_res = client.post(f"/api/v1/accounts/{acct_a_id}/archive", headers=headers_u)
            assert arch_a_res.status_code == 200, arch_a_res.text
            archive_a_total = round(time.perf_counter() - t_arch_a, 3)
            active_phase["name"] = "none"
            snap_a = arch_a_res.json()

            # 4. Activate Account B, sync + backfill, then archive Account B
            acct_b = client.post(
                "/api/v1/accounts",
                headers=headers_u,
                json={
                    "display_label": "Account B Synthetic",
                    "provider": "mock_gmail",
                    "external_account_id": acct_b_email,
                    "email": acct_b_email,
                    "memory_provider": "cognee",
                },
            ).json()
            acct_b_id = acct_b["account_id"]
            headers_b = {**headers_u, "X-Account-Id": acct_b_id}
            assert client.post("/api/v1/email/sync", headers=headers_b).status_code == 200
            assert client.post("/api/v1/memory/backfill?provider_name=mem0", headers=headers_b).status_code == 200
            arch_b_res = client.post(f"/api/v1/accounts/{acct_b_id}/archive", headers=headers_u)
            assert arch_b_res.status_code == 200, arch_b_res.text
            snap_b = arch_b_res.json()

            # 5. Restore Account A
            active_phase["name"] = "restore_a"
            t_rest_a = time.perf_counter()
            rest_a_res = client.post(
                f"/api/v1/accounts/snapshots/{snap_a['snapshot_id']}/restore",
                headers=headers_u,
            )
            assert rest_a_res.status_code == 200, rest_a_res.text
            restore_a_total = round(time.perf_counter() - t_rest_a, 3)
            active_phase["name"] = "none"

            # 6. First query + Cognee -> Mem0 -> Cognee provider switching
            t_query = time.perf_counter()
            cognee_hits_1 = client.post(
                "/api/v1/memory/search",
                headers=headers_a,
                json={"query": "Nemotron 120B Titan V2", "top_k": 5, "provider_name": "cognee"},
            ).json()
            assert len(cognee_hits_1) > 0
            first_query_seconds = round(time.perf_counter() - t_query, 3)
            complete_switch_seconds = round(time.perf_counter() - t_switch_start, 3)

            assert (
                client.post(
                    "/api/v1/memory/switch",
                    headers=headers_a,
                    json={"provider_name": "mem0"},
                ).status_code
                == 200
            )
            mem0_hits = client.post(
                "/api/v1/memory/search",
                headers=headers_a,
                json={"query": "Nemotron 120B Titan V2", "top_k": 5, "provider_name": "mem0"},
            ).json()
            assert len(mem0_hits) > 0

            assert (
                client.post(
                    "/api/v1/memory/switch",
                    headers=headers_a,
                    json={"provider_name": "cognee"},
                ).status_code
                == 200
            )
            cognee_hits_2 = client.post(
                "/api/v1/memory/search",
                headers=headers_a,
                json={"query": updated_text[:32], "top_k": 5, "provider_name": "cognee"},
            ).json()
            assert len(cognee_hits_2) > 0
            assert any(updated_text in h["record"]["content"] for h in cognee_hits_2)

            # 7. Verify restored emails, conversations, updated memory, deleted memory, and SHA-256 of ALL artifacts
            threads_after = client.get("/api/v1/email/threads", headers=headers_a).json()
            assert len(threads_after) == len(threads_before)
            msgs_a = client.get(
                f"/api/v1/sessions/{sess_a['session_id']}/messages", headers=headers_a
            ).json()
            assert any("Confirm Nemotron 120B" in m["content"] for m in msgs_a)

            restored_items_a = client.get("/api/v1/memory/items", headers=headers_a).json()
            assert any(
                m.get("metadata", {}).get("source_id") == updated_source_id
                and int(m.get("metadata", {}).get("memory_version", 1)) >= 2
                for m in restored_items_a
            )
            assert not any(
                deleted_source_id == str(m.get("metadata", {}).get("source_id", ""))
                for m in restored_items_a
            )

            for key, expected_sha in expected_artifact_hashes.items():
                restored_bytes = await container.storage.get_object(
                    user_id=user_id, account_id=acct_a_id, object_key=key
                )
                assert _sha256(restored_bytes) == expected_sha, f"SHA-256 mismatch for {key}"

            # Verify Account B is inaccessible
            assert client.get("/api/v1/sessions", headers=headers_b).status_code == 403

            # 8. Duplicate ingestion replay after restoration (no new emails)
            replay_res = client.post("/api/v1/email/sync", headers=headers_a)
            assert replay_res.status_code == 200, replay_res.text
            threads_after_replay = client.get("/api/v1/email/threads", headers=headers_a).json()
            assert len(threads_after_replay) == len(threads_before)

            # 9. Incremental sync processing only 1 new email
            inc_msg = ConnectorEmailPayload(
                external_message_id=f"{acct_a_id}_msg_inc_{args.run_id}",
                external_thread_id=f"{acct_a_id}_thr_inc_{args.run_id}",
                sender="ops@synthetic.local",
                recipients=[acct_a_email],
                subject=f"Incremental Sync Update {args.run_id}",
                body_text=f"Incremental sync message INC-{args.run_id} arrived after restore.",
                snippet=f"Incremental update INC-{args.run_id}",
                sent_at=datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc),
                labels=["INBOX"],
                is_unread=True,
            )
            connector._get_threads(acct_a_id).append(
                ConnectorThreadPayload(
                    external_thread_id=inc_msg.external_thread_id,
                    subject=inc_msg.subject,
                    snippet=inc_msg.snippet,
                    participants=[inc_msg.sender, acct_a_email],
                    last_message_at=inc_msg.sent_at,
                    messages=[inc_msg],
                )
            )
            inc_res = client.post("/api/v1/email/sync", headers=headers_a)
            assert inc_res.status_code == 200, inc_res.text
            threads_after_inc = client.get("/api/v1/email/threads", headers=headers_a).json()
            assert len(threads_after_inc) == len(threads_before) + 1
            emails_after_inc = len(threads_after_inc)

            # 10. Permanent snapshot deletion (snap_b)
            del_snap_b = client.request(
                "DELETE",
                f"/api/v1/accounts/snapshots/{snap_b['snapshot_id']}",
                headers=headers_u,
                json={"confirm_delete": True},
            )
            assert del_snap_b.status_code == 200 and del_snap_b.json()["deleted"] is True
            assert (
                client.post(
                    f"/api/v1/accounts/snapshots/{snap_b['snapshot_id']}/restore",
                    headers=headers_u,
                ).status_code
                == 404
            )

            # 11. Permanent account-level deletion including archived snapshots (Account C)
            # Temporarily archive A -> create & archive C -> permanently delete C -> restore A back
            arch_a2 = client.post(f"/api/v1/accounts/{acct_a_id}/archive", headers=headers_u)
            assert arch_a2.status_code == 200, arch_a2.text
            snap_a2 = arch_a2.json()

            acct_c = client.post(
                "/api/v1/accounts",
                headers=headers_u,
                json={
                    "display_label": "Account C Disposable",
                    "provider": "mock_gmail",
                    "external_account_id": acct_c_email,
                    "email": acct_c_email,
                    "memory_provider": "cognee",
                },
            ).json()
            acct_c_id = acct_c["account_id"]
            assert client.post(
                "/api/v1/sessions",
                headers={**headers_u, "X-Account-Id": acct_c_id},
                json={"title": "C Session"},
            ).status_code == 201
            arch_c = client.post(f"/api/v1/accounts/{acct_c_id}/archive", headers=headers_u)
            assert arch_c.status_code == 200, arch_c.text
            snap_c = arch_c.json()

            # Without confirm_clear=True must fail
            assert (
                client.request(
                    "DELETE",
                    f"/api/v1/accounts/{acct_c_id}",
                    headers=headers_u,
                    json={"retention_action": "clear", "confirm_clear": False},
                ).status_code
                == 409
            )
            # With confirm_clear=True deletes Account C AND its archived snapshot
            del_c = client.request(
                "DELETE",
                f"/api/v1/accounts/{acct_c_id}",
                headers=headers_u,
                json={"retention_action": "clear", "confirm_clear": True},
            )
            assert del_c.status_code == 200, del_c.text
            assert (
                client.post(
                    f"/api/v1/accounts/snapshots/{snap_c['snapshot_id']}/restore",
                    headers=headers_u,
                ).status_code
                == 404
            )

            # Restore Account A (snap_a2) for fresh-process verify phase
            assert (
                client.post(
                    f"/api/v1/accounts/snapshots/{snap_a2['snapshot_id']}/restore",
                    headers=headers_u,
                ).status_code
                == 200
            )

            # 12. Verify unrelated account object preserved
            unrelated_check = await container.storage.get_object(
                user_id=unrelated_user["user_id"],
                account_id=unrelated_acct["account_id"],
                object_key=unrelated_artifact.object_key,
            )
            assert unrelated_check == unrelated_bytes

            snapshot_creation_seconds = max(
                0.0, round(archive_a_total - timings["snapshot_upload_seconds"], 3)
            )
            state_file = run_root / "restart-state.json"
            state_file.write_text(
                json.dumps(
                    {
                        "user_id": user_id,
                        "access_token": token,
                        "account_a_id": acct_a_id,
                        "account_b_id": acct_b_id,
                        "account_c_id": acct_c_id,
                        "snapshot_b_id": snap_b["snapshot_id"],
                        "snapshot_c_id": snap_c["snapshot_id"],
                        "session_a_id": sess_a["session_id"],
                        "updated_text": updated_text,
                        "updated_source_id": updated_source_id,
                        "deleted_source_id": deleted_source_id,
                        "expected_artifact_hashes": expected_artifact_hashes,
                        "unrelated_user_id": unrelated_user["user_id"],
                        "unrelated_account_id": unrelated_acct["account_id"],
                        "unrelated_object_key": unrelated_artifact.object_key,
                        "unrelated_sha256": _sha256(unrelated_bytes),
                        "bucket": args.bucket,
                    },
                    indent=2,
                ),
                encoding="utf-8",
            )
            return {
                "phase": "exercise",
                "status": "LIVE VERIFIED",
                "email_count": args.email_count,
                "snapshot_a_size_bytes": snap_a["size_bytes"],
                "snapshot_a_file_count": snap_a["file_count"],
                "verified_artifact_count": len(expected_artifact_hashes),
                "metrics_seconds": {
                    "full_workspace_rebuild_seconds": rebuild_seconds,
                    "snapshot_creation_seconds": snapshot_creation_seconds,
                    "snapshot_upload_seconds": round(timings["snapshot_upload_seconds"], 3),
                    "snapshot_download_seconds": round(timings["snapshot_download_seconds"], 3),
                    "integrity_verification_and_decryption_seconds": round(
                        timings["integrity_verification_and_decryption_seconds"], 3
                    ),
                    "provider_installation_seconds": round(
                        timings["provider_installation_seconds"], 3
                    ),
                    "provider_reopening_seconds": round(timings["provider_reopening_seconds"], 3),
                    "archive_total_seconds": archive_a_total,
                    "restore_total_seconds": restore_a_total,
                    "time_to_first_query_seconds": first_query_seconds,
                    "complete_account_switching_duration_seconds": complete_switch_seconds,
                },
                "cognee_hits_after_restore": len(cognee_hits_1),
                "mem0_hits_after_restore": len(mem0_hits),
                "provider_switch_roundtrip": "cognee->mem0->cognee",
                "manually_updated_memory_preserved": True,
                "deleted_memory_excluded": True,
                "incremental_emails_after_sync": emails_after_inc,
                "unrelated_object_preserved": True,
                "restart_state": str(state_file),
            }
        finally:
            snapshots_mod._install_provider_trees = orig_install


async def _verify(args: argparse.Namespace) -> dict[str, object]:
    base_root = ROOT.parents[1] if ROOT.parent.name == ".worktrees" else ROOT
    run_root = (base_root / "data" / "native" / "live-accept" / args.run_id).resolve()
    state = json.loads((run_root / "restart-state.json").read_text(encoding="utf-8"))
    _configure_env(
        run_root=run_root,
        endpoint=args.endpoint,
        s3_config=Path(args.s3_config).resolve(),
        run_id=args.run_id,
        bucket=state["bucket"],
    )

    from app.api.main import create_app
    from app.config import Settings

    app = create_app(Settings(_env_file=None))
    with TestClient(app) as client:
        container = app.state.container
        headers_u = {"Authorization": f"Bearer {state['access_token']}"}
        headers_a = {**headers_u, "X-Account-Id": state["account_a_id"]}
        headers_b = {**headers_u, "X-Account-Id": state["account_b_id"]}

        cognee_search = client.post(
            "/api/v1/memory/search",
            headers=headers_a,
            json={"query": "Nemotron 120B Titan V2", "top_k": 5, "provider_name": "cognee"},
        )
        assert cognee_search.status_code == 200 and len(cognee_search.json()) > 0
        mem0_search = client.post(
            "/api/v1/memory/search",
            headers=headers_a,
            json={"query": "Nemotron 120B Titan V2", "top_k": 5, "provider_name": "mem0"},
        )
        assert mem0_search.status_code == 200 and len(mem0_search.json()) > 0

        upd_search = client.post(
            "/api/v1/memory/search",
            headers=headers_a,
            json={"query": state["updated_text"][:32], "top_k": 5, "provider_name": "cognee"},
        ).json()
        assert any(state["updated_text"] in h["record"]["content"] for h in upd_search)

        items_a = client.get("/api/v1/memory/items", headers=headers_a).json()
        assert any(
            m.get("metadata", {}).get("source_id") == state["updated_source_id"]
            and int(m.get("metadata", {}).get("memory_version", 1)) >= 2
            for m in items_a
        )
        assert not any(
            state["deleted_source_id"] == str(m.get("metadata", {}).get("source_id", ""))
            for m in items_a
        )

        msgs_a = client.get(
            f"/api/v1/sessions/{state['session_a_id']}/messages",
            headers=headers_a,
        ).json()
        assert any("Confirm Nemotron 120B" in m["content"] for m in msgs_a)

        for key, expected_sha in state["expected_artifact_hashes"].items():
            raw = await container.storage.get_object(
                user_id=state["user_id"],
                account_id=state["account_a_id"],
                object_key=key,
            )
            assert _sha256(raw) == expected_sha

        unrelated_raw = await container.storage.get_object(
            user_id=state["unrelated_user_id"],
            account_id=state["unrelated_account_id"],
            object_key=state["unrelated_object_key"],
        )
        assert _sha256(unrelated_raw) == state["unrelated_sha256"]

        assert client.get("/api/v1/sessions", headers=headers_b).status_code == 403
        assert (
            client.post(
                f"/api/v1/accounts/snapshots/{state['snapshot_b_id']}/restore",
                headers=headers_u,
            ).status_code
            == 404
        )
        assert (
            client.post(
                f"/api/v1/accounts/snapshots/{state['snapshot_c_id']}/restore",
                headers=headers_u,
            ).status_code
            == 404
        )
        return {
            "phase": "verify",
            "status": "LIVE VERIFIED",
            "restart_cognee_hits": len(cognee_search.json()),
            "restart_mem0_hits": len(mem0_search.json()),
            "restart_artifacts_verified": len(state["expected_artifact_hashes"]),
            "restart_updated_memory_persisted": True,
            "restart_deleted_memory_excluded": True,
            "account_b_still_blocked": True,
            "deleted_snapshots_still_404": True,
            "unrelated_object_preserved": True,
        }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=["exercise", "verify"])
    parser.add_argument("--run-id", default="Accept1")
    parser.add_argument("--email-count", type=int, default=3)
    parser.add_argument("--bucket", default="strands-snapshot-acceptance")
    parser.add_argument("--endpoint", default="http://127.0.0.1:18333")
    parser.add_argument("--s3-config", default="data/native/seaweedfs-s3.json")
    args = parser.parse_args()
    result = asyncio.run(_exercise(args) if args.phase == "exercise" else _verify(args))
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
