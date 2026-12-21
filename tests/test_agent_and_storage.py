"""Provider-neutral agent orchestrator and object storage isolation tests."""

from __future__ import annotations

import pytest

from app.api.deps import AppContainer
from app.errors import ProviderUnavailableError, ScopeIsolationError
from app.storage.seaweedfs import SeaweedFSStorageStub


async def test_agent_orchestrator_works_across_switched_providers(
    container: AppContainer,
) -> None:
    user = container.accounts.create_user(display_name="Eve")
    acct = container.accounts.connect_account(
        user_id=user.user_id,
        display_label="Dev",
        memory_provider="mock_cognee",
    )
    session = container.sessions.create_session(
        user_id=user.user_id,
        account_id=acct.account_id,
        title="Orchestration check",
    )

    turn_1 = await container.orchestrator.handle_turn(
        user_id=user.user_id,
        account_id=acct.account_id,
        session_id=session.session_id,
        user_input="Remember my release target is Friday",
    )
    assert turn_1.memory_provider == "mock_cognee"
    assert turn_1.recalled_memories == []

    turn_2 = await container.orchestrator.handle_turn(
        user_id=user.user_id,
        account_id=acct.account_id,
        session_id=session.session_id,
        user_input="release target",
        remember_input=False,
    )
    assert len(turn_2.recalled_memories) == 1

    # Switch session provider to mock_mem0 — recall should now be empty
    container.memory_lifecycle.switch_account_provider(
        user_id=user.user_id,
        account_id=acct.account_id,
        target_provider="mock_mem0",
        session_id=session.session_id,
    )
    turn_3 = await container.orchestrator.handle_turn(
        user_id=user.user_id,
        account_id=acct.account_id,
        session_id=session.session_id,
        user_input="release target",
        remember_input=False,
    )
    assert turn_3.memory_provider == "mock_mem0"
    assert turn_3.recalled_memories == []


async def test_object_storage_enforces_account_prefix_and_blocks_traversal(
    container: AppContainer,
) -> None:
    art_a = await container.storage.put_object(
        user_id="usr_1",
        account_id="acct_a",
        relative_path="reports/q1.json",
        data=b'{"ok": true}',
        content_type="application/json",
    )
    assert art_a.object_key == "users/usr_1/accounts/acct_a/reports/q1.json"

    with pytest.raises(ScopeIsolationError):
        await container.storage.get_object(
            user_id="usr_1",
            account_id="acct_b",
            object_key=art_a.object_key,
        )

    with pytest.raises(ScopeIsolationError):
        await container.storage.put_object(
            user_id="usr_1",
            account_id="acct_a",
            relative_path="../acct_b/stolen.txt",
            data=b"nope",
        )

    stub = SeaweedFSStorageStub(endpoint="http://127.0.0.1:18333", bucket="test")
    health = await stub.health_check()
    assert health["status"] == "disabled_stub"
    with pytest.raises(ProviderUnavailableError):
        await stub.put_object(
            user_id="usr_1",
            account_id="acct_a",
            relative_path="x.txt",
            data=b"x",
        )
