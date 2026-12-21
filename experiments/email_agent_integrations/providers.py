"""Isolated provider adapters and per-turn provider routing.

Mem0 methods follow the installed `mem0ai==2.2.1` SDK signatures. Cognee methods
follow the installed `cognee==1.6.14` public API. Live provider operations are
not run by importing this module; callers must explicitly supply/initialize SDKs.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
from dataclasses import dataclass
from typing import Any, Protocol
from uuid import NAMESPACE_URL, UUID, uuid5

from app.models.memory import MemoryScope


class MemoryBackend(Protocol):
    provider_name: str

    async def add(self, scope: MemoryScope, content: str, metadata: dict[str, Any]) -> str: ...
    async def search(self, scope: MemoryScope, query: str, top_k: int = 5) -> list[dict[str, Any]]: ...
    async def list(self, scope: MemoryScope, limit: int = 100) -> list[dict[str, Any]]: ...
    async def update(self, scope: MemoryScope, memory_id: str, content: str) -> bool: ...
    async def delete(self, scope: MemoryScope, memory_id: str) -> bool: ...
    async def delete_account(self, user_id: str, account_id: str) -> int: ...
    async def health(self) -> dict[str, Any]: ...


async def _sync_call(function: Any, *args: Any, timeout: float = 20,
                     retries: int = 0, **kwargs: Any) -> Any:
    """Run blocking SDK calls with a deadline and explicit retry budget."""
    for attempt in range(retries + 1):
        try:
            return await asyncio.wait_for(asyncio.to_thread(function, *args, **kwargs), timeout=timeout)
        except Exception:
            if attempt >= retries:
                raise
            await asyncio.sleep(min(0.2 * (2 ** attempt), 1.0))


async def _async_call(function: Any, *args: Any, timeout: float = 60,
                      **kwargs: Any) -> Any:
    return await asyncio.wait_for(function(*args, **kwargs), timeout=timeout)


def _scope_metadata(scope: MemoryScope) -> dict[str, str]:
    return {
        "user_id": scope.user_id,
        "account_id": scope.account_id,
        "provider_name": scope.provider_name,
        "namespace_key": scope.namespace_key,
        "session_id": scope.session_id or "",
    }


def _check_scope(scope: MemoryScope, provider: str) -> None:
    if scope.provider_name != provider:
        raise PermissionError("Memory scope provider does not match adapter")
    if not scope.user_id or not scope.account_id or not scope.namespace_key:
        raise PermissionError("Complete user, account and namespace scope is required")


class Mem0Adapter:
    """Mem0 OSS wrapper with account metadata enforced in every operation."""

    provider_name = "mem0"

    def __init__(self, memory: Any) -> None:
        self._memory = memory

    async def add(self, scope: MemoryScope, content: str, metadata: dict[str, Any]) -> str:
        _check_scope(scope, self.provider_name)
        source_id = str(metadata.get("source_id") or hashlib.sha256(content.encode()).hexdigest())
        existing = await self.list(scope, limit=10000)
        duplicate = next((row for row in existing
                          if (row.get("metadata") or {}).get("source_id") == source_id), None)
        if duplicate is not None:
            return str(duplicate["id"])
        result = await _sync_call(
            self._memory.add,
            [{"role": "user", "content": content}],
            user_id=scope.user_id,
            agent_id="email-assistant",
            run_id=scope.session_id,
            metadata={**metadata, "source_id": source_id, **_scope_metadata(scope)},
        )
        rows = result.get("results", []) if isinstance(result, dict) else []
        if not rows or not rows[0].get("id"):
            raise RuntimeError("Mem0 did not confirm a stored memory ID")
        return str(rows[0]["id"])

    async def search(self, scope: MemoryScope, query: str, top_k: int = 5) -> list[dict[str, Any]]:
        _check_scope(scope, self.provider_name)
        result = await _sync_call(
            self._memory.search, query, top_k=top_k,
            filters={"user_id": scope.user_id, "agent_id": "email-assistant",
                     "account_id": scope.account_id, "provider_name": self.provider_name,
                     "namespace_key": scope.namespace_key}, retries=2,
        )
        rows = result.get("results", []) if isinstance(result, dict) else result
        return [row for row in rows if _matches_scope(row, scope)]

    async def list(self, scope: MemoryScope, limit: int = 100) -> list[dict[str, Any]]:
        _check_scope(scope, self.provider_name)
        result = await _sync_call(
            self._memory.get_all,
            filters={"user_id": scope.user_id, "agent_id": "email-assistant",
                     "account_id": scope.account_id, "provider_name": self.provider_name,
                     "namespace_key": scope.namespace_key},
            top_k=limit, retries=2,
        )
        rows = result.get("results", []) if isinstance(result, dict) else result
        return [row for row in rows if _matches_scope(row, scope)][:limit]

    async def update(self, scope: MemoryScope, memory_id: str, content: str) -> bool:
        row = await self._get_scoped(scope, memory_id)
        if row is None:
            return False
        await _sync_call(self._memory.update, memory_id, text=content,
                         metadata={**(row.get("metadata") or {}), **_scope_metadata(scope)})
        return True

    async def delete(self, scope: MemoryScope, memory_id: str) -> bool:
        if await self._get_scoped(scope, memory_id) is None:
            return False
        await _sync_call(self._memory.delete, memory_id)
        return True

    async def delete_account(self, user_id: str, account_id: str) -> int:
        # Enumerate with a mandatory user+account filter; never call global delete_all.
        scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name=self.provider_name)
        rows = await self.list(scope, limit=10000)
        if len(rows) == 10000:
            raise RuntimeError("Account deletion exceeded the safe Mem0 enumeration cap; no rows were deleted")
        deleted = 0
        for row in rows:
            memory_id = str(row.get("id", ""))
            if memory_id and await self.delete(scope, memory_id):
                deleted += 1
        return deleted

    async def clear_account(self, user_id: str, account_id: str) -> int:
        """Workspace reset hook; deletion remains scoped to exact user/account metadata."""
        return await self.delete_account(user_id, account_id)

    async def _get_scoped(self, scope: MemoryScope, memory_id: str) -> dict[str, Any] | None:
        _check_scope(scope, self.provider_name)
        row = await _sync_call(self._memory.get, memory_id, retries=2)
        if not isinstance(row, dict) or not _matches_scope(row, scope):
            return None
        return row

    async def health(self) -> dict[str, Any]:
        try:
            await _sync_call(self._memory.get_all, top_k=1, timeout=5, retries=1)
            return {"provider": self.provider_name, "healthy": True, "status": "ok"}
        except Exception as exc:
            return {"provider": self.provider_name, "healthy": False,
                    "status": "unavailable", "error_type": type(exc).__name__}


def _matches_scope(row: dict[str, Any], scope: MemoryScope) -> bool:
    metadata = row.get("metadata") or {}
    return (row.get("user_id") == scope.user_id
            and metadata.get("account_id") == scope.account_id
            and metadata.get("provider_name") == scope.provider_name
            and metadata.get("namespace_key") == scope.namespace_key)


@dataclass(frozen=True)
class CogneeItem:
    memory_id: str
    dataset_id: str
    content: str


class CogneeAdapter:
    """Cognee graph adapter for add/search/list/update/delete by dataset.

    Dataset names are deterministic opaque account+provider scopes. Cognee's
    default local user is not an authorization boundary; production must use
    Cognee backend ACLs or separately credentialed tenant stores.
    """

    provider_name = "cognee"

    def __init__(self, sdk: Any, item_factory: Any | None = None) -> None:
        self._sdk = sdk
        self._item_factory = item_factory

    @staticmethod
    def dataset_name(scope: MemoryScope) -> str:
        _check_scope(scope, "cognee")
        digest = hashlib.sha256(
            f"{scope.user_id}\0{scope.account_id}\0{scope.namespace_key}".encode()
        ).hexdigest()[:32]
        return f"email_{digest}"

    async def add(self, scope: MemoryScope, content: str, metadata: dict[str, Any]) -> str:
        dataset = self.dataset_name(scope)
        source_id = str(metadata.get("source_id") or hashlib.sha256(content.encode()).hexdigest())
        stable_id = uuid5(NAMESPACE_URL, f"{dataset}\0{source_id}")
        envelope = json.dumps({"source": "email", "scope": _scope_metadata(scope),
                               "metadata": metadata, "content": content}, ensure_ascii=False)
        factory = self._item_factory
        if factory is None:
            from cognee.tasks.ingestion.data_item import DataItem
            factory = DataItem
        item = factory(
            data=envelope,
            data_id=stable_id,
            literal_text=True,
            external_metadata={**metadata, **_scope_metadata(scope), "source_id": source_id},
        )
        result = await _async_call(self._sdk.add, item, dataset_name=dataset)
        await _async_call(self._sdk.cognify, datasets=[dataset], run_in_background=False)
        result_ids = getattr(result, "data_ids", None)
        if isinstance(result, dict):
            result_ids = result.get("data_ids")
        if result_ids is not None and str(stable_id) not in {str(item_id) for item_id in result_ids}:
            raise RuntimeError("Cognee did not confirm the requested stable source ID")
        return str(stable_id)

    async def search(self, scope: MemoryScope, query: str, top_k: int = 5) -> list[dict[str, Any]]:
        dataset = self.dataset_name(scope)
        results = await _async_call(self._sdk.search,
            query_text=query, query_type=self._sdk.SearchType.GRAPH_COMPLETION,
            datasets=[dataset], top_k=top_k, only_context=True, include_references=True,
        )
        return [{"content": str(item), "source": "cognee_graph", "dataset": dataset}
                for item in results]

    async def list(self, scope: MemoryScope, limit: int = 100) -> list[dict[str, Any]]:
        dataset = await self._dataset(scope)
        rows = await _async_call(self._sdk.datasets.list_data, dataset.id)
        return [{"id": str(row.id), "content_hash": str(row.content_hash)} for row in rows[:limit]]

    async def update(self, scope: MemoryScope, memory_id: str, content: str) -> bool:
        dataset = await self._dataset(scope)
        row = await self._find_item(dataset.id, memory_id)
        if row is None:
            return False
        factory = self._item_factory
        if factory is None:
            from cognee.tasks.ingestion.data_item import DataItem
            factory = DataItem
        existing_metadata = getattr(row, "external_metadata", None) or {}
        envelope = json.dumps({"source": "email", "scope": _scope_metadata(scope),
                               "metadata": existing_metadata, "content": content}, ensure_ascii=False)
        item = factory(data=envelope, data_id=row.id, literal_text=True,
                       external_metadata={**existing_metadata, **_scope_metadata(scope)})
        await _async_call(self._sdk.update, data_id=row.id, data=item, dataset_id=dataset.id)
        return True

    async def delete(self, scope: MemoryScope, memory_id: str) -> bool:
        dataset = await self._dataset(scope)
        row = await self._find_item(dataset.id, memory_id)
        if row is None:
            return False
        receipt = await _async_call(self._sdk.datasets.delete_data, dataset_id=dataset.id, data_id=row.id)
        return isinstance(receipt, dict) and receipt.get("status") == "success"

    async def delete_account(self, user_id: str, account_id: str) -> int:
        scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name=self.provider_name)
        return await self.clear_account(user_id, account_id)

    async def clear_account(self, user_id: str, account_id: str) -> int:
        """Delete the account's whole Cognee dataset and its derived graph/vector memory."""
        scope = MemoryScope.create(user_id=user_id, account_id=account_id, provider_name=self.provider_name)
        dataset_name = self.dataset_name(scope)
        rows = await _async_call(self._sdk.datasets.list_datasets)
        dataset = next((row for row in rows if row.name == dataset_name), None)
        if dataset is None:
            return 0
        data = await _async_call(self._sdk.datasets.list_data, dataset.id)
        forget = getattr(self._sdk, "forget", None)
        if forget is None:
            raise RuntimeError("Installed Cognee does not expose dataset forget; refusing partial reset")
        await _async_call(forget, dataset=dataset_name, clean_history=True)
        remaining = await _async_call(self._sdk.datasets.list_datasets)
        if any(row.name == dataset_name for row in remaining):
            raise RuntimeError("Cognee did not confirm account dataset deletion")
        return len(data)

    async def _dataset(self, scope: MemoryScope) -> Any:
        wanted = self.dataset_name(scope)
        rows = await _async_call(self._sdk.datasets.list_datasets)
        for row in rows:
            if row.name == wanted:
                return row
        raise LookupError("Account-scoped Cognee dataset is not initialized")

    async def _find_item(self, dataset_id: Any, memory_id: str) -> Any | None:
        for row in await _async_call(self._sdk.datasets.list_data, dataset_id):
            if str(row.id) == memory_id:
                return row
        return None

    async def health(self) -> dict[str, Any]:
        try:
            await _async_call(self._sdk.datasets.list_datasets, timeout=5)
            return {"provider": self.provider_name, "healthy": True, "status": "ok"}
        except Exception as exc:
            return {"provider": self.provider_name, "healthy": False,
                    "status": "unavailable", "error_type": type(exc).__name__}


class ProviderRouter:
    """Routes one account/session to one provider with no shared recall cache."""

    def __init__(self, providers: dict[str, MemoryBackend]) -> None:
        self._providers = dict(providers)

    def selected(self, name: str) -> MemoryBackend:
        try:
            return self._providers[name]
        except KeyError:
            raise LookupError(f"Memory provider is unavailable: {name}") from None

    async def retrieve(self, name: str, scope: MemoryScope, query: str) -> list[dict[str, Any]]:
        if scope.provider_name != name:
            raise PermissionError("Selected provider and scoped namespace differ")
        return await self.selected(name).search(scope, query)

    async def capture(self, name: str, scope: MemoryScope, content: str,
                      metadata: dict[str, Any]) -> str:
        if scope.provider_name != name:
            raise PermissionError("Selected provider and scoped namespace differ")
        return await self.selected(name).add(scope, content, metadata)
