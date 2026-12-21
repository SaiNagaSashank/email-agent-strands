import type {
  AgentSession,
  BackgroundJob,
  ConnectedAccount,
  EmailMessage,
  EmailSyncCheckpoint,
  EmailThread,
  ProviderCapability,
  SessionMessage,
  SyncStatusItem,
  User,
} from "./types";

const API_BASE = "";

async function request<T>(
  path: string,
  options: RequestInit = {},
  scope?: { userId: string; accountId?: string },
): Promise<T> {
  const headers = new Headers(options.headers || {});
  if (!headers.has("Content-Type") && options.body) {
    headers.set("Content-Type", "application/json");
  }
  if (scope?.userId) {
    headers.set("X-User-Id", scope.userId);
  }
  if (scope?.accountId) {
    headers.set("X-Account-Id", scope.accountId);
  }
  const res = await fetch(`${API_BASE}${path}`, { ...options, headers });
  if (!res.ok) {
    const err = await res.json().catch(() => ({ detail: res.statusText }));
    throw new Error(err.detail || `Request failed (${res.status})`);
  }
  return res.json() as Promise<T>;
}

export const api = {
  healthReady: () => request<Record<string, unknown>>("/health/ready"),
  createUser: (displayName: string, email?: string) =>
    request<User>("/api/v1/users", {
      method: "POST",
      body: JSON.stringify({ display_name: displayName, email }),
    }),
  listAccounts: (userId: string) =>
    request<ConnectedAccount[]>("/api/v1/accounts", {}, { userId }),
  connectAccount: (
    userId: string,
    payload: { display_label: string; email?: string; provider?: string; memory_provider?: string },
  ) =>
    request<ConnectedAccount>(
      "/api/v1/accounts",
      { method: "POST", body: JSON.stringify(payload) },
      { userId },
    ),
  switchAccount: (userId: string, accountId: string) =>
    request<{ user_id: string; account_id: string; active_memory_provider: string }>(
      `/api/v1/accounts/${accountId}/switch`,
      { method: "POST" },
      { userId },
    ),
  disconnectAccount: (userId: string, accountId: string) =>
    request<ConnectedAccount>(
      `/api/v1/accounts/${accountId}/disconnect`,
      { method: "POST" },
      { userId },
    ),
  reconnectAccount: (
    userId: string,
    accountId: string,
    retentionAction: "retain" | "clear",
    confirmClear: boolean,
  ) =>
    request<{ account: ConnectedAccount; clear_summary: Record<string, unknown> | null }>(
      `/api/v1/accounts/${accountId}/reconnect`,
      {
        method: "POST",
        body: JSON.stringify({
          retention_action: retentionAction,
          confirm_clear: confirmClear,
        }),
      },
      { userId },
    ),
  syncEmails: (userId: string, accountId: string) =>
    request<{ job: BackgroundJob; checkpoint: EmailSyncCheckpoint | null }>(
      "/api/v1/email/sync",
      { method: "POST" },
      { userId, accountId },
    ),
  getSyncStatus: (userId: string, accountId: string) =>
    request<{ account_id: string; checkpoint: EmailSyncCheckpoint | null }>(
      "/api/v1/email/sync-status",
      {},
      { userId, accountId },
    ),
  listThreads: (userId: string, accountId: string) =>
    request<EmailThread[]>("/api/v1/email/threads", {}, { userId, accountId }),
  getThreadDetail: (userId: string, accountId: string, threadId: string) =>
    request<{ thread: EmailThread; messages: EmailMessage[] }>(
      `/api/v1/email/threads/${threadId}`,
      {},
      { userId, accountId },
    ),
  searchMessages: (userId: string, accountId: string, q: string) =>
    request<EmailMessage[]>(
      `/api/v1/email/messages?q=${encodeURIComponent(q)}`,
      {},
      { userId, accountId },
    ),
  getAttachmentPreview: (userId: string, accountId: string, attachmentId: string) =>
    request<{ preview_text: string }>(
      `/api/v1/email/attachments/${attachmentId}`,
      {},
      { userId, accountId },
    ),
  listJobs: (userId: string, accountId: string) =>
    request<BackgroundJob[]>("/api/v1/jobs", {}, { userId, accountId }),
  listProviders: () => request<ProviderCapability[]>("/api/v1/memory/providers"),
  switchProvider: (userId: string, accountId: string, providerName: string, sessionId?: string) =>
    request<Record<string, unknown>>(
      "/api/v1/memory/switch",
      {
        method: "POST",
        body: JSON.stringify({ provider_name: providerName, session_id: sessionId || null }),
      },
      { userId, accountId },
    ),
  listMemorySyncStatus: (userId: string, accountId: string) =>
    request<SyncStatusItem[]>("/api/v1/memory/sync-status", {}, { userId, accountId }),
  listSessions: (userId: string, accountId: string) =>
    request<AgentSession[]>("/api/v1/sessions", {}, { userId, accountId }),
  createSession: (userId: string, accountId: string, title: string) =>
    request<AgentSession>(
      "/api/v1/sessions",
      { method: "POST", body: JSON.stringify({ title }) },
      { userId, accountId },
    ),
  listSessionMessages: (userId: string, accountId: string, sessionId: string) =>
    request<SessionMessage[]>(
      `/api/v1/sessions/${sessionId}/messages`,
      {},
      { userId, accountId },
    ),
  runTurn: (userId: string, accountId: string, sessionId: string, userInput: string) =>
    request<{
      user_message: SessionMessage;
      assistant_message: SessionMessage;
      memory_provider: string;
      namespace_key: string;
    }>(
      `/api/v1/sessions/${sessionId}/turns`,
      { method: "POST", body: JSON.stringify({ user_input: userInput }) },
      { userId, accountId },
    ),
};
