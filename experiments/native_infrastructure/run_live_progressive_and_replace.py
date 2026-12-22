"""Verify live progressive sync, duplicate prevention, and account replacement.

Example (from repository root, using an isolated SeaweedFS S3 identity):

    .\.venv\Scripts\python.exe experiments/native_infrastructure/run_live_progressive_and_replace.py --run-id Replace620 --endpoint http://127.0.0.1:18333 --s3-config .tools/native/seaweedfs-s3.json

Bedrock credentials are loaded by ``app.config.Settings``. The connector is a
two-page in-process synthetic connector. It does not call Gmail or use Gmail
credentials. The final synthetic replacement account is never synchronized or
sent to an external AI provider; its privacy gate is asserted closed.
"""
from __future__ import annotations

import argparse
import asyncio
from dataclasses import asdict
from pathlib import Path

from app.errors import ScopeIsolationError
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
    settings, _ = load_live_settings(
        run_id=args.run_id, endpoint=args.endpoint, s3_config=args.s3_config
    )
    container = await make_container(settings)
    try:
        user = container.accounts.create_user(display_name=f"Synthetic replacement {args.run_id}")
        account = container.accounts.connect_account(
            user_id=user.user_id,
            display_label=f"Synthetic inbox {args.run_id}",
            provider="mock_gmail",
            memory_provider="cognee",
        )
        attach_synthetic_connector(container, ProgressiveSyntheticConnector(args.run_id))
        lease_a = container.workspace.mark_active_account(user_id=user.user_id, account_id=account.account_id)

        first = await container.email_sync.sync_account(user_id=user.user_id, account_id=account.account_id)
        second = await container.email_sync.sync_account(user_id=user.user_id, account_id=account.account_id)
        if (first.emails_synced, second.emails_synced) != (1, 2):
            raise AssertionError("Progressive synthetic pages were not checkpointed in order")

        scope_cognee = MemoryScope.create(user_id=user.user_id, account_id=account.account_id, provider_name="cognee")
        container.memory_lifecycle.switch_account_provider(
            user_id=user.user_id, account_id=account.account_id, target_provider="mem0"
        )
        first_mem0 = await container.email_sync.backfill_provider(
            user_id=user.user_id, account_id=account.account_id, provider_name="mem0"
        )
        duplicate_mem0 = await container.email_sync.backfill_provider(
            user_id=user.user_id, account_id=account.account_id, provider_name="mem0"
        )
        if first_mem0 != {"processed": 2, "duplicates_skipped": 0}:
            raise AssertionError(f"Mem0 did not ingest both progressive messages: {first_mem0}")
        if duplicate_mem0 != {"processed": 0, "duplicates_skipped": 2}:
            raise AssertionError(f"Mem0 replay was not duplicate-safe: {duplicate_mem0}")
        scope_mem0 = MemoryScope.create(user_id=user.user_id, account_id=account.account_id, provider_name="mem0")
        if not await container.memory_registry.get("mem0").search_memories(
            scope_mem0, f"{args.run_id} CEDAR PLAN"
        ):
            raise AssertionError("Mem0 did not retrieve its synthetic backfill")

        preserve_account = f"synthetic-preserve-{args.run_id}"
        preserve_obj = await container.storage.put_object(
            user_id=user.user_id,
            account_id=preserve_account,
            relative_path="keep.json",
            data=f"preserve-{args.run_id}".encode(),
            content_type="application/json",
        )
        attachment_key = build_account_object_key(
            user.user_id, account.account_id,
            f"email/synthetic-{args.run_id}-msg-1/attachments/synthetic-{args.run_id}-att-1/plan-{args.run_id}.txt",
        )
        if await container.storage.get_object(
            user_id=user.user_id, account_id=account.account_id, object_key=attachment_key
        ) != f"synthetic attachment {args.run_id}".encode():
            raise AssertionError("The application did not persist the synthetic attachment")

        write_started = asyncio.Event()
        release_write = asyncio.Event()
        order: list[str] = []

        async def inflight_write() -> None:
            write_started.set()
            await release_write.wait()
            order.append("write-completed")

        write_task = asyncio.create_task(container.workspace.run_fenced_write(lease_a, inflight_write))
        await asyncio.wait_for(write_started.wait(), timeout=5)
        replacement_task = asyncio.create_task(container.accounts.replace_active_gmail_account(
            user_id=user.user_id,
            previous_account_id=account.account_id,
            new_email_address=f"synthetic-new-{args.run_id}@example.invalid",
            display_label=f"Synthetic replacement {args.run_id}",
        ))
        await asyncio.sleep(0)
        if replacement_task.done():
            raise AssertionError("Account reset passed an in-flight fenced write")
        release_write.set()
        await write_task
        replacement, clear_summary = await replacement_task
        order.append("reset-completed")
        if order != ["write-completed", "reset-completed"]:
            raise AssertionError(f"Workspace reset ordering was unsafe: {order}")

        try:
            await container.workspace.run_fenced_write(lease_a, lambda: asyncio.sleep(0))
        except ScopeIsolationError:
            stale_rejected = True
        else:
            stale_rejected = False
        if not stale_rejected:
            raise AssertionError("The old workspace generation was accepted after account replacement")

        for provider, scope in (("cognee", scope_cognee), ("mem0", scope_mem0)):
            results = await container.memory_registry.get(provider).search_memories(
                scope, f"{args.run_id} CEDAR PLAN"
            )
            if results:
                raise AssertionError(f"{provider} returned old account memory after reset")
        try:
            await container.storage.get_object(
                user_id=user.user_id, account_id=account.account_id, object_key=attachment_key
            )
        except Exception:
            attachment_absent = True
        else:
            attachment_absent = False
        if not attachment_absent:
            raise AssertionError("Account replacement left its SeaweedFS attachment behind")
        if await container.storage.get_object(
            user_id=user.user_id, account_id=preserve_account, object_key=preserve_obj.object_key
        ) != f"preserve-{args.run_id}".encode():
            raise AssertionError("Account reset modified an unrelated synthetic account object")
        coverage = await container.ingestor.coverage(
            user_id=user.user_id,
            account_id=account.account_id,
            provider_name="mem0",
            available=2,
        )
        if coverage.processed != 0 or coverage.next_cursor is not None:
            raise AssertionError("Account reset left Mem0 ingestion ledger or cursor state")

        try:
            container.workspace.assert_ai_processing_allowed(
                user_id=user.user_id,
                account_id=replacement.account_id,
                operation="synthetic privacy check",
                allow_live_llm_for_gmail=False,
            )
        except ScopeIsolationError:
            privacy_gate_closed = True
        else:
            privacy_gate_closed = False
        if not privacy_gate_closed:
            raise AssertionError("Live AI privacy gate was open for the synthetic Gmail replacement account")

        print_result({
            "status": "LIVE VERIFIED",
            "progressive_pages": 2,
            "mem0_retrieval": True,
            "duplicate_replay": duplicate_mem0,
            "inflight_write_completed_before_reset": True,
            "account_replaced": True,
            "old_generation_rejected": stale_rejected,
            "old_cognee_and_mem0_memories_absent": True,
            "old_attachment_absent": attachment_absent,
            "unrelated_object_preserved": True,
            "ingestion_ledger_cleared": True,
            "new_gmail_ai_privacy_gate_closed": privacy_gate_closed,
            "replacement_clear_summary": asdict(clear_summary),
        })
    finally:
        await container.aclose()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--endpoint")
    parser.add_argument("--s3-config", type=Path)
    asyncio.run(exercise(parser.parse_args()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
