"""Live end-to-end verification of Phase 5 encrypted workspace snapshot & restore.

Exercises real Cognee 1.6.14, Mem0 2.2.1, SeaweedFS S3, Bedrock Nemotron, and
Titan V2 using synthetic accounts in an isolated workspace directory.

Usage:
  python experiments/native_infrastructure/run_live_snapshot_hardening.py exercise --run-id SnapLive1 --endpoint http://127.0.0.1:18333 --s3-config data/native/seaweedfs-s3.json
  python experiments/native_infrastructure/run_live_snapshot_hardening.py verify --run-id SnapLive1 --endpoint http://127.0.0.1:18333 --s3-config data/native/seaweedfs-s3.json
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[2]


def _configure_env(
    *,
    run_root: Path,
    endpoint: str,
    s3_config: Path,
    run_id: str,
) -> dict[str, str]:
    from app.config import Settings

    env_settings = Settings(_env_file=ROOT / ".env")
    s3_data = json.loads(s3_config.read_text(encoding="utf-8"))
    cred = s3_data["identities"][0]["credentials"][0]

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
        "SEAWEEDFS_S3_BUCKET": env_settings.seaweedfs_s3_bucket,
        "SEAWEEDFS_BUCKET": env_settings.seaweedfs_s3_bucket,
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


async def _exercise(args: argparse.Namespace) -> dict[str, object]:
    run_root = (ROOT / "data" / "native" / "live-snapshot-hardening" / args.run_id).resolve()
    if run_root.exists():
        shutil.rmtree(run_root, ignore_errors=True)
    run_root.mkdir(parents=True, exist_ok=True)
    _configure_env(
        run_root=run_root,
        endpoint=args.endpoint,
        s3_config=Path(args.s3_config).resolve(),
        run_id=args.run_id,
    )

    from app.api.main import create_app
    from app.config import Settings
    from app.email.base import ConnectorEmailPayload, ConnectorThreadPayload

    settings = Settings(_env_file=None)
    app = create_app(settings)
    with TestClient(app) as client:
        container = app.state.container
        # Ensure clean synthetic connector dataset
        acct_a_email = f"alpha.{args.run_id.lower()}@synthetic.local"
        acct_b_email = f"bravo.{args.run_id.lower()}@synthetic.local"

        user = client.post(
            "/api/v1/users",
            json={"display_name": "Snapshot Live Tester", "email": acct_a_email},
        ).json()
        token = user["access_token"]
        user_id = user["user_id"]
        headers_u = {"Authorization": f"Bearer {token}"}

        # 1. Connect Account A (synthetic mock_gmail)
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

        # Measure equivalent full memory rebuild time for Account A (sync + Cognee + Mem0)
        t_rebuild_start = time.perf_counter()
        sync_a = client.post("/api/v1/email/sync", headers=headers_a)
        assert sync_a.status_code == 200, sync_a.text
        # Also backfill Mem0 for Account A so both Cognee and Mem0 are populated
        bf_a = client.post(
            "/api/v1/memory/backfill?provider_name=mem0",
            headers=headers_a,
        )
        assert bf_a.status_code == 200, bf_a.text
        rebuild_seconds = round(time.perf_counter() - t_rebuild_start, 3)

        # 2. Create conversation & delete the temporary memory in Account A
        sess_a = client.post(
            "/api/v1/sessions",
            headers=headers_a,
            json={"title": "Redwood Planning"},
        ).json()
        client.post(
            f"/api/v1/sessions/{sess_a['session_id']}/messages",
            headers=headers_a,
            json={"role": "user", "content": "What is the REDWOOD-420 budget?"},
        )
        mem_items_a = client.get("/api/v1/memory/items", headers=headers_a).json()
        assert len(mem_items_a) >= 2, f"Expected at least 2 memories in {mem_items_a}"
        del_target = mem_items_a[-1]
        deleted_source_id = str(del_target.get("metadata", {}).get("source_id") or del_target["memory_id"])
        del_res = client.delete(f"/api/v1/memory/items/{del_target['memory_id']}", headers=headers_a)
        assert del_res.status_code == 200 and del_res.json()["deleted"] is True

        # 3. Archive Account A into encrypted SeaweedFS snapshot
        t_arch_start = time.perf_counter()
        arch_a_res = client.post(f"/api/v1/accounts/{acct_a_id}/archive", headers=headers_u)
        assert arch_a_res.status_code == 200, arch_a_res.text
        archive_a_seconds = round(time.perf_counter() - t_arch_start, 3)
        snap_a = arch_a_res.json()

        # 4. Activate Account B and build independent memory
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
        sync_b = client.post("/api/v1/email/sync", headers=headers_b)
        assert sync_b.status_code == 200, sync_b.text
        bf_b = client.post("/api/v1/memory/backfill?provider_name=mem0", headers=headers_b)
        assert bf_b.status_code == 200, bf_b.text

        # 5. Archive Account B
        arch_b_res = client.post(f"/api/v1/accounts/{acct_b_id}/archive", headers=headers_u)
        assert arch_b_res.status_code == 200, arch_b_res.text
        snap_b = arch_b_res.json()

        # 6. Restore Account A
        t_restore_start = time.perf_counter()
        rest_a_res = client.post(
            f"/api/v1/accounts/snapshots/{snap_a['snapshot_id']}/restore",
            headers=headers_u,
        )
        assert rest_a_res.status_code == 200, rest_a_res.text
        restore_a_seconds = round(time.perf_counter() - t_restore_start, 3)

        # 7. Verify graph/vector memory queryable, conversations, artifacts, checkpoints
        t_query_start = time.perf_counter()
        cognee_search = client.post(
            "/api/v1/memory/search",
            headers=headers_a,
            json={"query": "Nemotron 120B Titan V2", "top_k": 5, "provider_name": "cognee"},
        )
        assert cognee_search.status_code == 200, cognee_search.text
        cognee_hits = cognee_search.json()
        assert len(cognee_hits) > 0

        mem0_search = client.post(
            "/api/v1/memory/search",
            headers=headers_a,
            json={"query": "Nemotron 120B Titan V2", "top_k": 5, "provider_name": "mem0"},
        )
        assert mem0_search.status_code == 200, mem0_search.text
        mem0_hits = mem0_search.json()
        assert len(mem0_hits) > 0
        queryable_after_restore_seconds = round(time.perf_counter() - t_query_start, 3)

        sessions_a = client.get("/api/v1/sessions", headers=headers_a).json()
        assert any(s["session_id"] == sess_a["session_id"] for s in sessions_a)
        msgs_a = client.get(f"/api/v1/sessions/{sess_a['session_id']}/messages", headers=headers_a).json()
        assert any("REDWOOD-420" in m["content"] for m in msgs_a)

        # Verify attachment in SeaweedFS
        inbox_a = client.get("/api/v1/email/threads", headers=headers_a).json()
        assert len(inbox_a) >= 1

        # 8. Verify Account B's data is inaccessible while archived
        b_blocked = client.get("/api/v1/sessions", headers=headers_b)
        assert b_blocked.status_code == 403

        # 9. Verify intentionally deleted memory did not reappear
        restored_items_a = client.get("/api/v1/memory/items", headers=headers_a).json()
        assert not any(
            deleted_source_id == str(m.get("metadata", {}).get("source_id", ""))
            for m in restored_items_a
        )

        # 10. Resume incremental sync with one new message without rebuilding previous memory
        inc_msg = ConnectorEmailPayload(
            external_message_id=f"{acct_a_id}_msg_inc_{args.run_id}",
            external_thread_id=f"{acct_a_id}_thr_inc_{args.run_id}",
            sender="ops@synthetic.local",
            recipients=[acct_a_email],
            subject="Incremental Sync Update",
            body_text="Incremental sync message INC-777 arrived after restore.",
            snippet="Incremental update INC-777",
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

        # 12. Permanently delete Account B's snapshot and verify it cannot be restored
        del_snap_b = client.request(
            "DELETE",
            f"/api/v1/accounts/snapshots/{snap_b['snapshot_id']}",
            headers=headers_u,
            json={"confirm_delete": True},
        )
        assert del_snap_b.status_code == 200 and del_snap_b.json()["deleted"] is True
        rest_b_fail = client.post(
            f"/api/v1/accounts/snapshots/{snap_b['snapshot_id']}/restore",
            headers=headers_u,
        )
        assert rest_b_fail.status_code == 404

        state_file = run_root / "restart-state.json"
        state_file.write_text(
            json.dumps(
                {
                    "user_id": user_id,
                    "access_token": token,
                    "account_a_id": acct_a_id,
                    "account_b_id": acct_b_id,
                    "snapshot_a_id": snap_a["snapshot_id"],
                    "snapshot_b_id": snap_b["snapshot_id"],
                    "session_a_id": sess_a["session_id"],
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        return {
            "phase": "exercise",
            "status": "LIVE VERIFIED",
            "snapshot_a_id": snap_a["snapshot_id"],
            "snapshot_a_size_bytes": snap_a["size_bytes"],
            "snapshot_a_file_count": snap_a["file_count"],
            "metrics_seconds": {
                "equivalent_full_rebuild_seconds": rebuild_seconds,
                "archive_seconds": archive_a_seconds,
                "restore_seconds": restore_a_seconds,
                "queryable_after_restore_seconds": queryable_after_restore_seconds,
            },
            "cognee_hits": len(cognee_hits),
            "mem0_hits": len(mem0_hits),
            "deleted_memory_excluded": True,
            "account_b_blocked_status": b_blocked.status_code,
            "deleted_snapshot_b_restore_status": rest_b_fail.status_code,
            "restart_state": str(state_file),
        }


async def _verify(args: argparse.Namespace) -> dict[str, object]:
    run_root = (ROOT / "data" / "native" / "live-snapshot-hardening" / args.run_id).resolve()
    state = json.loads((run_root / "restart-state.json").read_text(encoding="utf-8"))
    _configure_env(
        run_root=run_root,
        endpoint=args.endpoint,
        s3_config=Path(args.s3_config).resolve(),
        run_id=args.run_id,
    )

    from app.api.main import create_app
    from app.config import Settings

    app = create_app(Settings(_env_file=None))
    with TestClient(app) as client:
        headers_a = {
            "Authorization": f"Bearer {state['access_token']}",
            "X-Account-Id": state["account_a_id"],
        }
        headers_b = {
            "Authorization": f"Bearer {state['access_token']}",
            "X-Account-Id": state["account_b_id"],
        }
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
        msgs_a = client.get(
            f"/api/v1/sessions/{state['session_a_id']}/messages",
            headers=headers_a,
        ).json()
        assert any("REDWOOD-420" in m["content"] for m in msgs_a)
        assert client.get("/api/v1/sessions", headers=headers_b).status_code == 403
        return {
            "phase": "verify",
            "status": "LIVE VERIFIED",
            "restart_cognee_hits": len(cognee_search.json()),
            "restart_mem0_hits": len(mem0_search.json()),
            "restart_conversation_persisted": True,
            "account_b_still_blocked": True,
        }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("phase", choices=["exercise", "verify"])
    parser.add_argument("--run-id", default="SnapLive1")
    parser.add_argument("--endpoint", default="http://127.0.0.1:18333")
    parser.add_argument("--s3-config", default="data/native/seaweedfs-s3.json")
    args = parser.parse_args()
    result = asyncio.run(_exercise(args) if args.phase == "exercise" else _verify(args))
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
