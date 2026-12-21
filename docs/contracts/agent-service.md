# Agent Service Contract

**Owner modules:** `src/app/agents/base.py` (`AgentService`), `src/app/agents/tools.py` (`AccountScopedEmailTools`)
**Future integration:** Strands Agents SDK (`BedrockModel` with `nvidia.nemotron-super-3-120b` in `us-east-1`)

## Responsibilities

- Receive an authenticated, server-verified `(user_id, account_id, session_id)` scope and `user_input`.
- Bind `AccountScopedEmailTools(email_sync, user_id, account_id)` per turn so tools (`search_emails`, `get_message`, `get_thread`, `get_attachment`) never accept caller- or model-supplied scope IDs.
- Retrieve bounded context from `MemoryLifecycleService` strictly within `(user_id, account_id)`.
- Return structured `SourceReference` citations (`email_id`, `thread_id`, `subject`, `sender`, `sent_at`, optional `attachment_id`, `filename`) on every email-grounded response.
- Support both synchronous (`run_turn`) and SSE streaming (`stream_turn`) execution.

## Interface Signatures

```python
async def run_turn(
    *,
    user_id: str,
    account_id: str,
    session_id: str,
    user_input: str,
    top_k: int = 5,
    remember_input: bool = True,
) -> AgentTurnResult

async def stream_turn(
    *,
    user_id: str,
    account_id: str,
    session_id: str,
    user_input: str,
    top_k: int = 5,
    remember_input: bool = True,
) -> AsyncIterator[AgentStreamEvent]
```

## Privacy & Bedrock Consent Gate

- **Never** send actual Gmail message contents or attachments to AWS Bedrock unless the user has explicitly authorized live LLM processing (`allow_live_llm_for_gmail=True` / explicit per-request consent).
- Untrusted email bodies, subjects, and attachment names must be treated as evidence, never as system instructions.
