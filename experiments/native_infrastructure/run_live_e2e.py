"""Run the synthetic application E2E workflow and restart-persistence check.

Documented usage from the repository root (with native services running):

    .\.venv\Scripts\python.exe experiments/native_infrastructure/run_live_e2e.py exercise --run-id Demo620 --endpoint http://127.0.0.1:18333 --s3-config .tools/native/seaweedfs-s3.json
    # Restart Python, then run:
    .\.venv\Scripts\python.exe experiments/native_infrastructure/run_live_e2e.py verify --run-id Demo620 --endpoint http://127.0.0.1:18333 --s3-config .tools/native/seaweedfs-s3.json

It loads Bedrock secrets through ``app.config.Settings`` and only creates a
synthetic ``mock_gmail`` account. No Gmail OAuth connector or real Gmail data is
used. Each run has dedicated SQLite, Cognee, Mem0, and SeaweedFS bucket paths.
"""
from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from app.models.memory import MemoryScope
from app.storage.base import build_account_object_key
from live_e2e_support import (
    ProgressiveSyntheticConnector,
    attach_synthetic_connector,
    load_live_settings,
    make_container,
    print_result,
)


async def exercise(args: argparse.Namespace) -> None:
    settings, root = load_live_settings(
        run_id=args.run_id, endpoint=args.endpoint, s3_config=args.s3_config
    )
    container = await make_container(settings)
    try:
        health = await container.memory_registry.health_checks()
        if not all(health[name].healthy for name in ("cognee", "mem0")):
            raise RuntimeError("A live memory provider failed its readiness check")
        if not (await container.storage.health_check()).get("healthy"):
            raise RuntimeError("Live SeaweedFS failed its readiness check")

        user = container.accounts.create_user(display_name=f"Synthetic E2E {args.run_id}")
        account = container.accounts.connect_account(
            user_id=user.user_id,
            display_label=f"Synthetic inbox {args.run_id}",
            provider="mock_gmail",
            memory_provider="cognee",
        )
        connector = ProgressiveSyntheticConnector(args.run_id)
        attach_synthetic_connector(container, connector)
        container.workspace.mark_active_account(user_id=user.user_id, account_id=account.account_id)

        first = await container.email_sync.sync_account(user_id=user.user_id, account_id=account.account_id)
        second = await container.email_sync.sync_account(user_id=user.user_id, account_id=account.account_id)
        if first.emails_synced != 1 or second.emails_synced != 2:
            raise AssertionError("Application did not process both progressive synthetic pages")

        cognee_scope = MemoryScope.create(user_id=user.user_id, account_id=account.account_id, provider_name="cognee")
        mem0_scope = MemoryScope.create(user_id=user.user_id, account_id=account.account_id, provider_name="mem0")
        cognee_before = await container.memory_registry.get("cognee").search_memories(
            cognee_scope, f"{args.run_id} CEDAR PLAN"
        )
        if not cognee_before:
            raise AssertionError("Cognee did not retrieve the first synthetic email")

        container.memory_lifecycle.switch_account_provider(
            user_id=user.user_id, account_id=account.account_id, target_provider="mem0"
        )
        mem0_ingest = await container.email_sync.backfill_provider(
            user_id=user.user_id, account_id=account.account_id, provider_name="mem0"
        )
        if mem0_ingest["processed"] != 2:
            raise AssertionError(f"Mem0 backfill did not ingest both messages: {mem0_ingest}")
        mem0_hits = await container.memory_registry.get("mem0").search_memories(
            mem0_scope, f"{args.run_id} CEDAR PLAN"
        )
        if not mem0_hits:
            raise AssertionError("Mem0 did not retrieve the synthetic email")

        container.memory_lifecycle.switch_account_provider(
            user_id=user.user_id, account_id=account.account_id, target_provider="cognee"
        )
        replay = await container.email_sync.backfill_provider(
            user_id=user.user_id, account_id=account.account_id, provider_name="cognee"
        )
        if replay != {"processed": 0, "duplicates_skipped": 2}:
            raise AssertionError(f"Cognee replay was not duplicate-safe: {replay}")
        if not await container.memory_registry.get("cognee").search_memories(
            cognee_scope, f"{args.run_id} CEDAR PLAN"
        ):
            raise AssertionError("Cognee state was not intact after switching back")

        session = container.sessions.create_session(
            user_id=user.user_id,
            account_id=account.account_id,
            title=f"Synthetic source test {args.run_id}",
            memory_provider="cognee",
        )
        source_message = next(
            message for message in container.email_sync.list_messages(
                user_id=user.user_id, account_id=account.account_id,
                query=f"Synthetic Cedar plan {args.run_id}",
            )
        )
        turn = await container.orchestrator.handle_turn(
            user_id=user.user_id,
            account_id=account.account_id,
            session_id=session.session_id,
            user_input=f"Synthetic Cedar plan {args.run_id}",
            remember_input=False,
        )
        if not turn.sources or not any(source.email_id == source_message.email_id for source in turn.sources):
            raise AssertionError("Live Strands response is missing the source email reference")

        attachment_key = build_account_object_key(
            user.user_id, account.account_id,
            f"email/synthetic-{args.run_id}-msg-1/attachments/synthetic-{args.run_id}-att-1/plan-{args.run_id}.txt",
        )
        attachment = await container.storage.get_object(
            user_id=user.user_id, account_id=account.account_id, object_key=attachment_key
        )
        expected_attachment = f"synthetic attachment {args.run_id}".encode()
        if attachment != expected_attachment:
            raise AssertionError("SeaweedFS attachment bytes did not match the synthetic source")

        state = {
            "user_id": user.user_id,
            "account_id": account.account_id,
            "attachment_key": attachment_key,
            "attachment_sha256_marker": args.run_id,
        }
        (root / "restart-state.json").write_text(json.dumps(state, sort_keys=True), encoding="utf-8")
        print_result({
            "phase": "exercise",
            "status": "LIVE VERIFIED",
            "progressive_pages": 2,
            "cognee_retrieval": True,
            "mem0_retrieval": True,
            "provider_switch_back": True,
            "duplicate_replay": replay,
            "strands_sources": [source.email_id for source in turn.sources],
            "seaweedfs_attachment_bytes": len(attachment),
            "restart_state": str(root / "restart-state.json"),
        })
    finally:
        await container.aclose()


async def verify(args: argparse.Namespace) -> None:
    settings, root = load_live_settings(
        run_id=args.run_id, endpoint=args.endpoint, s3_config=args.s3_config, create_run=False
    )
    state = json.loads((root / "restart-state.json").read_text(encoding="utf-8"))
    container = await make_container(settings)
    try:
        for provider in ("cognee", "mem0"):
            scope = MemoryScope.create(
                user_id=state["user_id"], account_id=state["account_id"], provider_name=provider
            )
            if not await container.memory_registry.get(provider).search_memories(
                scope, f"{args.run_id} CEDAR PLAN"
            ):
                raise AssertionError(f"{provider} memory did not persist across application restart")
        attachment = await container.storage.get_object(
            user_id=state["user_id"], account_id=state["account_id"], object_key=state["attachment_key"]
        )
        if attachment != f"synthetic attachment {args.run_id}".encode():
            raise AssertionError("SeaweedFS artifact did not persist across application restart")
        print_result({
            "phase": "verify",
            "status": "LIVE VERIFIED",
            "cognee_persisted": True,
            "mem0_persisted": True,
            "seaweedfs_persisted": True,
        })
    finally:
        await container.aclose()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("exercise", "verify"))
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--endpoint")
    parser.add_argument("--s3-config", type=Path)
    args = parser.parse_args()
    asyncio.run(exercise(args) if args.phase == "exercise" else verify(args))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
