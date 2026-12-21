# Agent Service Contract

**Owner module:** `src/app/agents/orchestrator.py` (`AgentOrchestrator`)
**Future integration:** Strands Agents SDK (`BedrockModel` with `nvidia.nemotron-super-3-120b` in `us-east-1`)

## Responsibilities

- Receive an authenticated, server-verified `(user_id, account_id, session_id)` scope and `user_input`.
- Retrieve bounded context from `MemoryLifecycleService` and `EmailSyncService` strictly within `(user_id, account_id)`.
- Record `MessageRole.USER` and `MessageRole.ASSISTANT` turns via `SessionService`.
- Remain completely decoupled from memory provider specifics (no Cognee/Mem0 imports).

## Interface Signature

```python
async def handle_turn(
    *,
    user_id: str,
    account_id: str,
    session_id: str,
    user_input: str,
    top_k: int = 5,
    remember_input: bool = True,
) -> AgentTurnResult
```

## Step 2 Integration Rules

- Construct `BedrockModel` using `AWS_BEARER_TOKEN_BEDROCK` and `AWS_DEFAULT_REGION` (`us-east-1`).
- Never pass caller-supplied scope strings inside LLM tool arguments without server-side re-binding.
- Never log raw `user_input`, `content`, or credentials.
