import type {
  AgentSession,
  BackgroundJob,
  ConnectedAccount,
  EmailMessage,
  EmailSyncCheckpoint,
  EmailThread,
  GmailAuthorizeResponse,
  ProviderCapability,
  SessionMessage,
  SyncStatusItem,
  User,
} from "./types";

const API_BASE = "";

async function request<T>(
  path: string,
  options: RequestInit = {},
  scope?: { accessToken?: string; accountId?: string },
): Promise<T> {
  const headers = new Headers(options.headers || {});
  if (!headers.has("Content-Type") && options.body) {
    headers.set("Content-Type", "application/json");
  }
  if (scope?.accessToken) {
    headers.set("Authorization", `Bearer ${scope.accessToken}`);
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
  listAccounts: (accessToken: string) =>
    request<ConnectedAccount[]>("/api/v1/accounts", {}, { accessToken }),
  connectAccount: (
    accessToken: string,
    payload: { display_label: string; email?: string; provider?: string; memory_provider?: string },
  ) =>
    request<ConnectedAccount>(
      "/api/v1/accounts",
      { method: "POST", body: JSON.stringify(payload) },
      { accessToken },
    ),
  switchAccount: (accessToken: string, accountId: string) =>
    request<{ user_id: string; account_id: string; active_memory_provider: string }>(
      `/api/v1/accounts/${accountId}/switch`,
      { method: "POST" },
      { accessToken },
    ),
  disconnectAccount: (accessToken: string, accountId: string) =>
    request<ConnectedAccount>(
      `/api/v1/accounts/${accountId}/disconnect`,
      { method: "POST" },
      { accessToken },
    ),
  reconnectAccount: (
    accessToken: string,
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
      { accessToken },
    ),
  listConnectors: () =>
    request<{ connectors: Record<string, unknown>[]; gmail_oauth_configured: boolean }>(
      "/api/v1/email/connectors",
    ),
  authorizeGmail: (accessToken: string, accountId?: string) =>
    request<GmailAuthorizeResponse>(
      "/api/v1/email/gmail/authorize",
      { method: "POST", body: JSON.stringify({ account_id: accountId || null }) },
      { accessToken },
    ),
  completeGmailCallback: (accessToken: string, code: string, state: string) =>
    request<{ account: ConnectedAccount; verified_email: string; authorization_status: string }>(
      "/api/v1/email/gmail/callback",
      { method: "POST", body: JSON.stringify({ code, state }) },
      { accessToken },
    ),
  getGmailStatus: (accessToken: string, accountId: string) =>
    request<{ account_id: string; gmail_oauth_configured: boolean; authorization_status: string }>(
      "/api/v1/email/gmail/status",
      {},
      { accessToken, accountId },
    ),
  syncEmails: (accessToken: string, accountId: string) =>
    request<{ job: BackgroundJob; checkpoint: EmailSyncCheckpoint | null }>(
      "/api/v1/email/sync",
      { method: "POST" },
      { accessToken, accountId },
    ),
  getSyncStatus: (accessToken: string, accountId: string) =>
    request<{ account_id: string; checkpoint: EmailSyncCheckpoint | null }>(
      "/api/v1/email/sync-status",
      {},
      { accessToken, accountId },
    ),
  listThreads: (accessToken: string, accountId: string) =>
    request<EmailThread[]>("/api/v1/email/threads", {}, { accessToken, accountId }),
  getThreadDetail: (accessToken: string, accountId: string, threadId: string) =>
    request<{ thread: EmailThread; messages: EmailMessage[] }>(
      `/api/v1/email/threads/${threadId}`,
      {},
      { accessToken, accountId },
    ),
  searchMessages: (accessToken: string, accountId: string, q: string) =>
    request<EmailMessage[]>(
      `/api/v1/email/messages?q=${encodeURIComponent(q)}`,
      {},
      { accessToken, accountId },
    ),
  getAttachmentPreview: (accessToken: string, accountId: string, attachmentId: string) =>
    request<{ preview_text: string }>(
      `/api/v1/email/attachments/${attachmentId}`,
      {},
      { accessToken, accountId },
    ),
  listJobs: (accessToken: string, accountId: string) =>
    request<BackgroundJob[]>("/api/v1/jobs", {}, { accessToken, accountId }),
  listProviders: () => request<ProviderCapability[]>("/api/v1/memory/providers"),
  switchProvider: (
    accessToken: string,
    accountId: string,
    providerName: string,
    sessionId?: string,
  ) =>
    request<Record<string, unknown>>(
      "/api/v1/memory/switch",
      {
        method: "POST",
        body: JSON.stringify({ provider_name: providerName, session_id: sessionId || null }),
      },
      { accessToken, accountId },
    ),
  listMemorySyncStatus: (accessToken: string, accountId: string) =>
    request<SyncStatusItem[]>("/api/v1/memory/sync-status", {}, { accessToken, accountId }),
  listSessions: (accessToken: string, accountId: string) =>
    request<AgentSession[]>("/api/v1/sessions", {}, { accessToken, accountId }),
  createSession: (accessToken: string, accountId: string, title: string) =>
    request<AgentSession>(
      "/api/v1/sessions",
      { method: "POST", body: JSON.stringify({ title }) },
      { accessToken, accountId },
    ),
  listSessionMessages: (accessToken: string, accountId: string, sessionId: string) =>
    request<SessionMessage[]>(
      `/api/v1/sessions/${sessionId}/messages`,
      {},
      { accessToken, accountId },
    ),
  runTurn: (accessToken: string, accountId: string, sessionId: string, userInput: string) =>
    request<{
      user_message: SessionMessage;
      assistant_message: SessionMessage;
      memory_provider: string;
      namespace_key: string;
    }>(
      `/api/v1/sessions/${sessionId}/turns`,
      { method: "POST", body: JSON.stringify({ user_input: userInput }) },
      { accessToken, accountId },
    ),
};
