import type {
  AgentSession,
  BackgroundJob,
  ConnectedAccount,
  EmailMessage,
  EmailSyncCheckpoint,
  EmailThread,
  GmailAuthorizeResponse,
  IngestionCoverageItem,
  ProviderCapability,
  ProvidersStatusReport,
  SessionMessage,
  SourceReference,
  SyncStatusItem,
  SyncSchedulerStatus,
  User,
  WorkspaceSnapshot,
  WorkspaceStatus,
} from "./types";

const API_BASE = "";
const DEFAULT_REQUEST_TIMEOUT_MS = 15_000;

export class ApiError extends Error {
  constructor(message: string, readonly status: number) {
    super(message);
    this.name = "ApiError";
  }
}

async function request<T>(
  path: string,
  options: RequestInit = {},
  scope?: { accessToken?: string; accountId?: string },
  timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS,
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
  const controller = new AbortController();
  const callerSignal = options.signal;
  const abortFromCaller = () => controller.abort(callerSignal?.reason);
  if (callerSignal?.aborted) abortFromCaller();
  else callerSignal?.addEventListener("abort", abortFromCaller, { once: true });
  const timer = window.setTimeout(
    () => controller.abort(new DOMException(`Request timed out after ${timeoutMs} ms: ${path}`, "TimeoutError")),
    timeoutMs,
  );
  let res: Response;
  try {
    res = await fetch(`${API_BASE}${path}`, { ...options, headers, signal: controller.signal });
  } catch (error) {
    if (controller.signal.reason instanceof DOMException && controller.signal.reason.name === "TimeoutError") {
      throw new Error(controller.signal.reason.message);
    }
    throw error;
  } finally {
    window.clearTimeout(timer);
    callerSignal?.removeEventListener("abort", abortFromCaller);
  }
  if (!res.ok) {
    let detail = res.statusText || `Request failed (${res.status})`;
    try {
      const err = (await res.json()) as { detail?: string; error?: string };
      detail = err.detail || err.error || detail;
    } catch {
      const text = await res.text().catch(() => "");
      if (text) detail = text.slice(0, 300);
    }
    throw new ApiError(detail, res.status);
  }
  return res.json() as Promise<T>;
}

export const api = {
  health: () => request<Record<string, unknown>>("/health"),
  healthReady: () => request<Record<string, unknown>>("/health/ready"),
  createUser: (displayName: string, email?: string) =>
    request<User>("/api/v1/users", {
      method: "POST",
      body: JSON.stringify({ display_name: displayName, email }),
    }),
  resumeDemoSession: (accessToken: string) =>
    request<User>("/api/v1/auth/resume-demo", { method: "POST" }, { accessToken }),
  listTasks: (accessToken: string, accountId: string) =>
    request<
      Array<{
        task_id: string;
        title: string;
        description?: string | null;
        due_at?: string | null;
        status: string;
        priority: string;
      }>
    >("/api/v1/tasks", {}, { accessToken, accountId }),
  extractTasks: (accessToken: string, accountId: string) =>
    request<{ job_id?: string; status?: string }>(
      "/api/v1/tasks/extract",
      { method: "POST" },
      { accessToken, accountId },
      30_000,
    ),
  getBedrockConsent: (accessToken: string) =>
    request<{ bedrock_gmail_authorized: boolean; notice: string }>(
      "/api/v1/auth/bedrock-consent",
      {},
      { accessToken },
    ),
  setBedrockConsent: (accessToken: string, accountId: string, authorized: boolean) =>
    request<{ bedrock_gmail_authorized: boolean; notice: string }>(
      "/api/v1/auth/bedrock-consent",
      { method: "POST", body: JSON.stringify({ account_id: accountId, authorized }) },
      { accessToken },
    ),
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
      300_000,
    ),
  removeAccount: (
    accessToken: string,
    accountId: string,
    retentionAction: "retain" | "clear",
    confirmClear: boolean,
    force = false,
  ) =>
    request<{ account_id: string; outcome: string; clear_summary: Record<string, unknown> | null }>(
      `/api/v1/accounts/${accountId}`,
      {
        method: "DELETE",
        body: JSON.stringify({
          retention_action: retentionAction,
          confirm_clear: confirmClear,
          force,
        }),
      },
      { accessToken },
      300_000,
    ),
  getWorkspaceStatus: (accessToken: string) =>
    request<WorkspaceStatus>("/api/v1/accounts/workspace-status", {}, { accessToken }),
  listSnapshots: (accessToken: string) =>
    request<WorkspaceSnapshot[]>("/api/v1/accounts/snapshots", {}, { accessToken }),
  archiveWorkspace: (accessToken: string, accountId: string) =>
    request<WorkspaceSnapshot>(
      `/api/v1/accounts/${accountId}/archive`,
      { method: "POST" },
      { accessToken },
      300_000,
    ),
  restoreSnapshot: (accessToken: string, snapshotId: string) =>
    request<{ snapshot: WorkspaceSnapshot; account: ConnectedAccount; bedrock_gmail_authorized: boolean }>(
      `/api/v1/accounts/snapshots/${snapshotId}/restore`,
      { method: "POST" },
      { accessToken },
      600_000,
    ),
  deleteSnapshot: (accessToken: string, snapshotId: string, confirmDelete: boolean) =>
    request<{ snapshot_id: string; deleted: boolean }>(
      `/api/v1/accounts/snapshots/${snapshotId}`,
      { method: "DELETE", body: JSON.stringify({ confirm_delete: confirmDelete }) },
      { accessToken },
      30_000,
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
    request<{
      status: "connected" | "confirmation_required";
      account?: ConnectedAccount;
      pending_switch_id?: string;
      previous_account?: ConnectedAccount;
      verified_email: string;
      target_snapshot?: WorkspaceSnapshot | null;
      authorization_status?: string;
    }>(
      "/api/v1/email/gmail/callback",
      { method: "POST", body: JSON.stringify({ code, state }) },
      { accessToken },
      300_000,
    ),
  confirmGmailSwitch: (
    accessToken: string,
    pendingSwitchId: string,
    options: {
      confirmClear?: boolean;
      currentAccountAction?: "archive" | "clear";
      targetAccountAction?: "restore" | "fresh";
      confirmFresh?: boolean;
    },
  ) =>
    request<{ status: string; account: ConnectedAccount; verified_email: string }>(
      "/api/v1/email/gmail/confirm-switch",
      {
        method: "POST",
        body: JSON.stringify({
          pending_switch_id: pendingSwitchId,
          confirm_clear: Boolean(options.confirmClear),
          current_account_action: options.currentAccountAction ?? null,
          target_account_action: options.targetAccountAction ?? null,
          confirm_fresh: Boolean(options.confirmFresh),
        }),
      },
      { accessToken },
      300_000,
    ),
  getGmailStatus: (accessToken: string, accountId: string) =>
    request<{ account_id: string; gmail_oauth_configured: boolean; authorization_status: string }>(
      "/api/v1/email/gmail/status",
      {},
      { accessToken, accountId },
    ),
  syncEmails: (accessToken: string, accountId: string, background = false) =>
    request<{ job: BackgroundJob; background_job?: BackgroundJob | null; scheduler?: SyncSchedulerStatus; checkpoint: EmailSyncCheckpoint | null }>(
      `/api/v1/email/sync${background ? "?background=true" : ""}`,
      { method: "POST" },
      { accessToken, accountId },
    ),
  cancelJob: (accessToken: string, accountId: string, jobId: string) =>
    request<BackgroundJob>(
      `/api/v1/jobs/${encodeURIComponent(jobId)}/cancel`,
      { method: "POST" },
      { accessToken, accountId },
    ),
  getSyncStatus: (accessToken: string, accountId: string) =>
    request<{ account_id: string; checkpoint: EmailSyncCheckpoint | null; scheduler?: SyncSchedulerStatus }>(
      "/api/v1/email/sync-status",
      {},
      { accessToken, accountId },
    ),
  pauseSync: (accessToken: string, accountId: string) => request<{ checkpoint: EmailSyncCheckpoint | null; scheduler: SyncSchedulerStatus }>("/api/v1/email/sync/pause", { method: "POST" }, { accessToken, accountId }),
  resumeSync: (accessToken: string, accountId: string) => request<{ checkpoint: EmailSyncCheckpoint | null; scheduler: SyncSchedulerStatus }>("/api/v1/email/sync/resume", { method: "POST" }, { accessToken, accountId }),
  retrySync: (accessToken: string, accountId: string) => request<{ checkpoint: EmailSyncCheckpoint | null; scheduler: SyncSchedulerStatus }>("/api/v1/email/sync/retry", { method: "POST" }, { accessToken, accountId }),
  setSyncWindow: (
    accessToken: string,
    accountId: string,
    windowDays: number | null,
    memoryWindowDays?: number | null,
    setupCompleted?: boolean,
  ) =>
    request<{ checkpoint: EmailSyncCheckpoint | null; scheduler: SyncSchedulerStatus }>(
      "/api/v1/email/sync/window",
      {
        method: "PUT",
        body: JSON.stringify({
          window_days: windowDays,
          ...(memoryWindowDays !== undefined ? { memory_window_days: memoryWindowDays } : {}),
          ...(setupCompleted !== undefined ? { setup_completed: setupCompleted } : {}),
        }),
      },
      { accessToken, accountId },
    ),
  listThreads: (accessToken: string, accountId: string, offset = 0) =>
    request<EmailThread[]>(`/api/v1/email/threads?limit=200&offset=${offset}`, {}, { accessToken, accountId }),
  getThreadDetail: (accessToken: string, accountId: string, threadId: string) =>
    request<{ thread: EmailThread; messages: EmailMessage[] }>(
      `/api/v1/email/threads/${threadId}`,
      {},
      { accessToken, accountId },
    ),
  searchMessages: (accessToken: string, accountId: string, q: string, filter: string, offset = 0) =>
    request<EmailMessage[]>(
      `/api/v1/email/messages?q=${encodeURIComponent(q)}&unread=${filter === "Unread"}&with_attachments=${filter === "Attachments"}&offset=${offset}`,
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
  getProvidersStatus: () => request<ProvidersStatusReport>("/api/v1/providers/status"),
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
  getMemoryCoverage: (accessToken: string, accountId: string) =>
    request<IngestionCoverageItem[]>("/api/v1/memory/coverage", {}, { accessToken, accountId }),
  listMemoryItems: (accessToken: string, accountId: string, providerName?: string, signal?:AbortSignal) =>
    request<import("./types").MemoryItem[]>(
      `/api/v1/memory/items${providerName ? `?provider_name=${encodeURIComponent(providerName)}` : ""}`,
      {signal},
      { accessToken, accountId },
      25_000,
    ),
  searchMemoryItems: (accessToken: string, accountId: string, query: string, providerName?: string) =>
    request<Array<{ record: import("./types").MemoryItem; score: number; rank: number }>>(
      "/api/v1/memory/search",
      {
        method: "POST",
        body: JSON.stringify({ query, provider_name: providerName || null, top_k: 20 }),
      },
      { accessToken, accountId },
      25_000,
    ),
  updateMemoryItem: (
    accessToken: string,
    accountId: string,
    memoryId: string,
    content: string,
    providerName?: string,
  ) =>
    request<import("./types").MemoryItem>(
      `/api/v1/memory/items/${encodeURIComponent(memoryId)}${providerName ? `?provider_name=${encodeURIComponent(providerName)}` : ""}`,
      { method: "PATCH", body: JSON.stringify({ content }) },
      { accessToken, accountId },
    ),
  deleteMemoryItem: (accessToken: string, accountId: string, memoryId: string, providerName?: string) =>
    request<{ deleted: boolean; memory_id: string }>(
      `/api/v1/memory/items/${encodeURIComponent(memoryId)}${providerName ? `?provider_name=${encodeURIComponent(providerName)}` : ""}`,
      { method: "DELETE" },
      { accessToken, accountId },
    ),
  backfillMemory: (accessToken: string, accountId: string, providerName?: string, background = false) => {
    const params = new URLSearchParams();
    if (providerName) params.set("provider_name", providerName);
    if (background) params.set("background", "true");
    const qs = params.toString();
    return request<{ processed?: number; duplicates_skipped?: number; queued?: boolean; job?: BackgroundJob }>(
      `/api/v1/memory/backfill${qs ? `?${qs}` : ""}`,
      { method: "POST" },
      { accessToken, accountId },
    );
  },
  listSessions: (accessToken: string, accountId: string) =>
    request<AgentSession[]>("/api/v1/sessions", {}, { accessToken, accountId }),
  createSession: (accessToken: string, accountId: string, title: string) =>
    request<AgentSession>(
      "/api/v1/sessions",
      { method: "POST", body: JSON.stringify({ title }) },
      { accessToken, accountId },
    ),
  renameSession: (accessToken: string, accountId: string, sessionId: string, title: string) =>
    request<AgentSession>(`/api/v1/sessions/${sessionId}`, { method: "PUT", body: JSON.stringify({ title }) }, { accessToken, accountId }),
  deleteSession: (accessToken: string, accountId: string, sessionId: string) =>
    request<{ deleted: boolean }>(`/api/v1/sessions/${sessionId}`, { method: "DELETE" }, { accessToken, accountId }),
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
      sources: SourceReference[];
      memory_provider: string;
      namespace_key: string;
    }>(
      `/api/v1/sessions/${sessionId}/turns`,
      { method: "POST", body: JSON.stringify({ user_input: userInput }) },
      { accessToken, accountId },
    ),
  streamTurn: async (
    accessToken: string,
    accountId: string,
    sessionId: string,
    userInput: string,
    handlers: {
      onAccepted?: () => void;
      onStatus?: (stage: string) => void;
      onToolExecution?: (toolName: string) => void;
      onDelta: (chunk: string) => void;
      onSources: (sources: SourceReference[]) => void;
      onDone: (payload: {
        user_message: SessionMessage;
        assistant_message: SessionMessage;
        ttft_ms?: number;
        total_ms?: number;
        delta_count?: number;
      }) => void;
      onRecoverableError?: (detail: string) => void;
    },
    signal?: AbortSignal,
  ) => {
    const res = await fetch(`/api/v1/sessions/${sessionId}/turns/stream`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${accessToken}`,
        "X-Account-Id": accountId,
      },
      body: JSON.stringify({ user_input: userInput }),
      signal,
    });
    if (!res.ok || !res.body) {
      const text = await res.text().catch(() => res.statusText);
      throw new Error(text || `Stream failed (${res.status})`);
    }
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const frames = buffer.split("\n\n");
      buffer = frames.pop() || "";
      for (const frame of frames) {
        let eventName = "message";
        let dataStr = "";
        for (const line of frame.split("\n")) {
          if (line.startsWith("event:")) eventName = line.slice(6).trim();
          else if (line.startsWith("data:")) dataStr += line.slice(5).trim();
        }
        if (!dataStr) continue;
        const parsed = JSON.parse(dataStr);
        if (eventName === "accepted") handlers.onAccepted?.();
        else if (eventName === "status") handlers.onStatus?.(String(parsed.stage || ""));
        else if (eventName === "tool_execution") handlers.onToolExecution?.(String(parsed.tool_name || "tool"));
        else if (eventName === "delta") handlers.onDelta(String(parsed.text || ""));
        else if (eventName === "sources") handlers.onSources(parsed.sources || []);
        else if (eventName === "done") handlers.onDone(parsed);
        else if (eventName === "recoverable_error") handlers.onRecoverableError?.(String(parsed.detail || "Recoverable stream warning"));
        else if (eventName === "error") throw new Error(parsed.detail || "Streaming error");
      }
    }
  },
};
