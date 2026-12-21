import React, { useCallback, useEffect, useState } from "react";
import { api } from "./api";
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

export function App() {
  const [user, setUser] = useState<User | null>(null);
  const [accessToken, setAccessToken] = useState<string>("");
  const [accounts, setAccounts] = useState<ConnectedAccount[]>([]);
  const [activeAccountId, setActiveAccountId] = useState<string | null>(null);
  const [view, setView] = useState<"inbox" | "settings">("inbox");

  const [gmailConfigured, setGmailConfigured] = useState(false);
  const [gmailAuthStatus, setGmailAuthStatus] = useState<string>("unknown");
  const [syncInProgress, setSyncInProgress] = useState(false);

  const [threads, setThreads] = useState<EmailThread[]>([]);
  const [selectedThreadId, setSelectedThreadId] = useState<string | null>(null);
  const [threadMessages, setThreadMessages] = useState<EmailMessage[]>([]);
  const [searchQuery, setSearchQuery] = useState("");
  const [attachmentPreview, setAttachmentPreview] = useState<string | null>(null);

  const [checkpoint, setCheckpoint] = useState<EmailSyncCheckpoint | null>(null);
  const [jobs, setJobs] = useState<BackgroundJob[]>([]);
  const [providers, setProviders] = useState<ProviderCapability[]>([]);
  const [memorySync, setMemorySync] = useState<SyncStatusItem[]>([]);

  const [sessions, setSessions] = useState<AgentSession[]>([]);
  const [activeSessionId, setActiveSessionId] = useState<string | null>(null);
  const [chatMessages, setChatMessages] = useState<SessionMessage[]>([]);
  const [chatInput, setChatInput] = useState("");

  const [newLabel, setNewLabel] = useState("");
  const [newEmail, setNewEmail] = useState("");
  const [reconnectTarget, setReconnectTarget] = useState<ConnectedAccount | null>(null);
  const [reconnectAction, setReconnectAction] = useState<"retain" | "clear">("retain");
  const [confirmClear, setConfirmClear] = useState(false);

  const [healthInfo, setHealthInfo] = useState<Record<string, unknown> | null>(null);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  const activeAccount = accounts.find((a) => a.account_id === activeAccountId) || null;

  const loadAccountScope = useCallback(async (token: string, account: ConnectedAccount) => {
    const accountId = account.account_id;
    setThreads([]);
    setSelectedThreadId(null);
    setThreadMessages([]);
    setAttachmentPreview(null);
    setSessions([]);
    setActiveSessionId(null);
    setChatMessages([]);
    setCheckpoint(null);
    setJobs([]);
    setMemorySync([]);

    const [thrList, syncRes, jobList, sessList, memSyncList] = await Promise.all([
      api.listThreads(token, accountId),
      api.getSyncStatus(token, accountId),
      api.listJobs(token, accountId),
      api.listSessions(token, accountId),
      api.listMemorySyncStatus(token, accountId),
    ]);
    setThreads(thrList);
    setCheckpoint(syncRes.checkpoint);
    setJobs(jobList);
    setSessions(sessList);
    setMemorySync(memSyncList);

    if (account.provider === "gmail") {
      const gStatus = await api.getGmailStatus(token, accountId);
      setGmailAuthStatus(gStatus.authorization_status);
    } else {
      setGmailAuthStatus("simulated");
    }

    if (thrList.length > 0) {
      setSelectedThreadId(thrList[0].thread_id);
      const detail = await api.getThreadDetail(token, accountId, thrList[0].thread_id);
      setThreadMessages(detail.messages);
    }
    if (sessList.length > 0) {
      setActiveSessionId(sessList[0].session_id);
      setChatMessages(await api.listSessionMessages(token, accountId, sessList[0].session_id));
    }
  }, []);

  useEffect(() => {
    let cancelled = false;
    async function bootstrap() {
      try {
        const [provList, ready, connInfo] = await Promise.all([
          api.listProviders(),
          api.healthReady(),
          api.listConnectors(),
        ]);
        if (cancelled) return;
        setProviders(provList);
        setHealthInfo(ready);
        setGmailConfigured(connInfo.gmail_oauth_configured);

        const createdUser = await api.createUser("Enterprise Demo User", "demo@enterprise.local");
        const token = createdUser.access_token || "";
        const acctA = await api.connectAccount(token, {
          display_label: "Work Gmail (Simulated)",
          email: "work@enterprise.example",
          provider: "mock_gmail",
          memory_provider: "mock_cognee",
        });
        await api.syncEmails(token, acctA.account_id);
        await api.createSession(token, acctA.account_id, "Inbox Assistant");

        if (cancelled) return;
        setUser(createdUser);
        setAccessToken(token);
        const allAccounts = await api.listAccounts(token);
        setAccounts(allAccounts);
        setActiveAccountId(acctA.account_id);
        await loadAccountScope(token, acctA);

        // Handle OAuth callback params if returning from Google OAuth consent
        const params = new URLSearchParams(window.location.search);
        const oauthCode = params.get("code");
        const oauthState = params.get("state");
        if (oauthCode && oauthState && token) {
          const cb = await api.completeGmailCallback(token, oauthCode, oauthState);
          window.history.replaceState({}, "", window.location.pathname);
          const refreshed = await api.listAccounts(token);
          setAccounts(refreshed);
          setActiveAccountId(cb.account.account_id);
          await loadAccountScope(token, cb.account);
        }
      } catch (err) {
        if (!cancelled) setErrorMsg(err instanceof Error ? err.message : "Bootstrap failed");
      }
    }
    void bootstrap();
    return () => {
      cancelled = true;
    };
  }, [loadAccountScope]);

  const handleSelectAccount = async (acct: ConnectedAccount) => {
    if (!accessToken || acct.status !== "active") return;
    setErrorMsg(null);
    await api.switchAccount(accessToken, acct.account_id);
    setActiveAccountId(acct.account_id);
    await loadAccountScope(accessToken, acct);
  };

  const handleConnectMockAccount = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!accessToken || !newLabel.trim()) return;
    setErrorMsg(null);
    const created = await api.connectAccount(accessToken, {
      display_label: newLabel.trim(),
      email: newEmail.trim() || undefined,
      provider: "mock_gmail",
      memory_provider: "mock_cognee",
    });
    await api.syncEmails(accessToken, created.account_id);
    await api.createSession(accessToken, created.account_id, "Inbox Assistant");
    setNewLabel("");
    setNewEmail("");
    setAccounts(await api.listAccounts(accessToken));
    setActiveAccountId(created.account_id);
    await loadAccountScope(accessToken, created);
  };

  const handleConnectGmail = async () => {
    if (!accessToken) return;
    setErrorMsg(null);
    try {
      const auth = await api.authorizeGmail(accessToken);
      window.location.href = auth.authorization_url;
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Gmail OAuth initiation failed");
    }
  };

  const handleSyncNow = async () => {
    if (!accessToken || !activeAccount) return;
    setErrorMsg(null);
    setSyncInProgress(true);
    try {
      await api.syncEmails(accessToken, activeAccount.account_id);
      await loadAccountScope(accessToken, activeAccount);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Email sync failed");
    } finally {
      setSyncInProgress(false);
    }
  };

  const handleSearch = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!accessToken || !activeAccountId) return;
    if (!searchQuery.trim()) {
      setThreads(await api.listThreads(accessToken, activeAccountId));
      return;
    }
    const hits = await api.searchMessages(accessToken, activeAccountId, searchQuery.trim());
    setThreadMessages(hits);
    setSelectedThreadId(null);
  };

  const handleSelectThread = async (threadId: string) => {
    if (!accessToken || !activeAccountId) return;
    setSelectedThreadId(threadId);
    setAttachmentPreview(null);
    const detail = await api.getThreadDetail(accessToken, activeAccountId, threadId);
    setThreadMessages(detail.messages);
  };

  const handleSwitchProvider = async (providerName: string) => {
    if (!accessToken || !activeAccountId) return;
    setErrorMsg(null);
    await api.switchProvider(accessToken, activeAccountId, providerName, activeSessionId || undefined);
    setAccounts(await api.listAccounts(accessToken));
    setMemorySync(await api.listMemorySyncStatus(accessToken, activeAccountId));
  };

  const handleSendChat = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!accessToken || !activeAccountId || !activeSessionId || !chatInput.trim()) return;
    const text = chatInput.trim();
    setChatInput("");
    const res = await api.runTurn(accessToken, activeAccountId, activeSessionId, text);
    setChatMessages((prev) => [...prev, res.user_message, res.assistant_message]);
  };

  const handleDisconnect = async (acct: ConnectedAccount) => {
    if (!accessToken) return;
    await api.disconnectAccount(accessToken, acct.account_id);
    const updated = await api.listAccounts(accessToken);
    setAccounts(updated);
    if (activeAccountId === acct.account_id) {
      const next = updated.find((a) => a.status === "active") || null;
      setActiveAccountId(next ? next.account_id : null);
      if (next) await loadAccountScope(accessToken, next);
    }
  };

  const handleConfirmReconnect = async () => {
    if (!accessToken || !reconnectTarget) return;
    setErrorMsg(null);
    try {
      const res = await api.reconnectAccount(
        accessToken,
        reconnectTarget.account_id,
        reconnectAction,
        reconnectAction === "clear" ? confirmClear : false,
      );
      setReconnectTarget(null);
      setConfirmClear(false);
      const updated = await api.listAccounts(accessToken);
      setAccounts(updated);
      setActiveAccountId(res.account.account_id);
      await loadAccountScope(accessToken, res.account);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Reconnect failed");
    }
  };

  const latestJob = jobs[0] || null;
  const isSimulatedAccount = activeAccount?.provider !== "gmail";

  return (
    <div className="app-shell">
      <header className="topbar">
        <div style={{ display: "flex", alignItems: "center", gap: 10 }}>
          <strong>Enterprise AI Email Assistant</strong>
          <span className="badge-sim">
            {isSimulatedAccount ? "SIMULATED ACCOUNT DATA" : "LIVE GMAIL READ-ONLY"}
          </span>
        </div>
        <div style={{ display: "flex", alignItems: "center", gap: 10, fontSize: 13 }}>
          <span>
            Authenticated: {user ? `${user.display_name} (${user.user_id.slice(0, 10)})` : "Loading..."}
          </span>
          <button className="btn" onClick={() => setView(view === "inbox" ? "settings" : "inbox")}>
            {view === "inbox" ? "Settings & Health" : "Back to Inbox"}
          </button>
        </div>
      </header>

      {errorMsg && (
        <div style={{ background: "#fee2e2", color: "#991b1b", padding: "8px 16px", fontSize: 13 }}>
          <strong>Connection / Action Error:</strong> {errorMsg}
        </div>
      )}

      {view === "settings" ? (
        <div style={{ padding: 24, overflowY: "auto", flex: 1 }}>
          <h2>Settings, OAuth Status & System Health</h2>
          <p style={{ color: "#475569", fontSize: 13 }}>
            Gmail OAuth configured: <strong>{String(gmailConfigured)}</strong> · Active account auth status:{" "}
            <strong>{gmailAuthStatus}</strong>. Live Strands, Cognee, Mem0, and SeaweedFS are deferred to Step 2.
          </p>
          <pre style={{ background: "#0f172a", color: "#e2e8f0", padding: 16, borderRadius: 8, fontSize: 12 }}>
            {JSON.stringify({ activeAccount, providers, healthInfo }, null, 2)}
          </pre>
        </div>
      ) : (
        <div className="workspace">
          {/* Column 1: Accounts, Gmail OAuth, Memory Provider, Sync Progress */}
          <aside className="panel panel-muted">
            <div className="section">
              <h3>Connected Accounts</h3>
              <button
                className="btn btn-primary"
                style={{ width: "100%", marginBottom: 10 }}
                onClick={() => void handleConnectGmail()}
              >
                Connect Gmail (Read-Only OAuth)
              </button>
              <div style={{ fontSize: 11, color: "#64748b", marginBottom: 10 }}>
                Gmail OAuth status: {gmailConfigured ? "Configured" : "Not configured (Mock mode active)"}
              </div>
              {accounts.map((acct) => (
                <div
                  key={acct.account_id}
                  className={`account-card ${acct.account_id === activeAccountId ? "active" : ""}`}
                  onClick={() => void handleSelectAccount(acct)}
                >
                  <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                    <span style={{ fontWeight: 600, fontSize: 13 }}>{acct.display_label}</span>
                    <span style={{ fontSize: 10, color: acct.provider === "gmail" ? "#15803d" : "#b45309" }}>
                      {acct.provider === "gmail" ? "GMAIL" : "SIMULATED"}
                    </span>
                  </div>
                  <div style={{ fontSize: 11, color: "#64748b" }}>
                    {acct.email || acct.account_id} · {acct.status.toUpperCase()}
                  </div>
                  <div style={{ display: "flex", gap: 6, marginTop: 6 }}>
                    {acct.status === "active" ? (
                      <button
                        className="btn"
                        onClick={(e) => {
                          e.stopPropagation();
                          void handleDisconnect(acct);
                        }}
                      >
                        Disconnect
                      </button>
                    ) : (
                      <button
                        className="btn btn-primary"
                        onClick={(e) => {
                          e.stopPropagation();
                          setReconnectTarget(acct);
                          setReconnectAction("retain");
                          setConfirmClear(false);
                        }}
                      >
                        Reconnect
                      </button>
                    )}
                  </div>
                </div>
              ))}
              <form onSubmit={handleConnectMockAccount} style={{ display: "grid", gap: 6, marginTop: 8 }}>
                <input
                  className="input"
                  placeholder="Mock account label"
                  value={newLabel}
                  onChange={(e) => setNewLabel(e.target.value)}
                />
                <input
                  className="input"
                  placeholder="Email metadata (optional)"
                  value={newEmail}
                  onChange={(e) => setNewEmail(e.target.value)}
                />
                <button className="btn" type="submit">
                  + Connect Mock Account
                </button>
              </form>
            </div>

            <div className="section">
              <h3>Memory Provider</h3>
              <select
                value={activeAccount?.active_memory_provider || "mock_cognee"}
                disabled={!activeAccount}
                onChange={(e) => void handleSwitchProvider(e.target.value)}
              >
                {providers
                  .filter((p) => p.is_mock)
                  .map((p) => (
                    <option key={p.provider_name} value={p.provider_name}>
                      {p.provider_name} {p.supports_graph_store ? "(vector+graph mock)" : "(vector mock)"}
                    </option>
                  ))}
              </select>
              <div style={{ fontSize: 11, color: "#64748b", marginTop: 6 }}>
                Switching never deletes or merges memories. Sync rows: {memorySync.length}
              </div>
            </div>

            <div className="section">
              <h3>Authorization & Sync Progress</h3>
              <div style={{ fontSize: 11, color: "#475569", marginBottom: 6 }}>
                Auth state: <strong>{gmailAuthStatus}</strong>
              </div>
              <button
                className="btn"
                onClick={() => void handleSyncNow()}
                disabled={!activeAccount || syncInProgress}
              >
                {syncInProgress ? "Syncing..." : "Sync Inbox Now"}
              </button>
              <div style={{ fontSize: 11, color: "#475569", marginTop: 8 }}>
                Status: {checkpoint?.status || "not synced"} · Emails: {checkpoint?.emails_synced ?? 0}
              </div>
              <div style={{ fontSize: 11, color: "#64748b", marginTop: 4 }}>
                Job progress: {syncInProgress ? "50%" : latestJob ? `${latestJob.progress}% (${latestJob.status})` : "idle"}
              </div>
            </div>
          </aside>

          {/* Column 2: Inbox / Thread List */}
          <section className="panel">
            <div className="section">
              <h3>Inbox ({threads.length})</h3>
              <form onSubmit={handleSearch} style={{ display: "flex", gap: 6 }}>
                <input
                  className="input"
                  placeholder="Search scoped emails..."
                  value={searchQuery}
                  onChange={(e) => setSearchQuery(e.target.value)}
                />
                <button className="btn" type="submit">Go</button>
              </form>
            </div>
            <div>
              {threads.map((thr) => (
                <div
                  key={thr.thread_id}
                  className={`thread-item ${thr.thread_id === selectedThreadId ? "active" : ""}`}
                  onClick={() => void handleSelectThread(thr.thread_id)}
                >
                  <div style={{ fontWeight: 600, fontSize: 13 }}>{thr.subject}</div>
                  <div style={{ fontSize: 12, color: "#64748b", marginTop: 3 }}>{thr.snippet}</div>
                  <div style={{ fontSize: 11, color: "#94a3b8", marginTop: 4 }}>
                    {thr.message_count} msgs
                  </div>
                </div>
              ))}
            </div>
          </section>

          {/* Column 3: Email Detail Panel */}
          <main className="panel">
            <div className="section">
              <h3>Email Detail</h3>
            </div>
            <div style={{ padding: 16 }}>
              {threadMessages.length === 0 ? (
                <p style={{ color: "#64748b", fontSize: 13 }}>Select a thread or sync this account.</p>
              ) : (
                threadMessages.map((msg) => (
                  <div
                    key={msg.email_id}
                    style={{
                      border: "1px solid #e2e8f0",
                      borderRadius: 8,
                      padding: 14,
                      marginBottom: 12,
                    }}
                  >
                    <div style={{ fontWeight: 600, fontSize: 14 }}>{msg.subject}</div>
                    <div style={{ fontSize: 12, color: "#475569", margin: "4px 0 10px" }}>
                      From: {msg.sender} → {msg.recipients.join(", ")}
                    </div>
                    <pre style={{ whiteSpace: "pre-wrap", fontFamily: "inherit", fontSize: 13, margin: 0 }}>
                      {msg.body_text}
                    </pre>
                    {msg.attachments && msg.attachments.length > 0 && (
                      <div style={{ marginTop: 10, display: "flex", gap: 6, flexWrap: "wrap" }}>
                        {msg.attachments.map((att) => (
                          <button
                            key={att.attachment_id}
                            className="btn"
                            onClick={async () => {
                              if (!accessToken || !activeAccountId) return;
                              const res = await api.getAttachmentPreview(
                                accessToken,
                                activeAccountId,
                                att.attachment_id,
                              );
                              setAttachmentPreview(`${att.filename}:\n${res.preview_text}`);
                            }}
                          >
                            📎 {att.filename} ({att.size_bytes} B)
                          </button>
                        ))}
                      </div>
                    )}
                  </div>
                ))
              )}
              {attachmentPreview && (
                <pre style={{ background: "#f1f5f9", padding: 12, borderRadius: 8, fontSize: 12 }}>
                  {attachmentPreview}
                </pre>
              )}
            </div>
          </main>

          {/* Column 4: Simulated AI Assistant Conversation Panel */}
          <aside className="panel panel-muted" style={{ borderRight: "none" }}>
            <div className="section">
              <h3>AI Assistant (Simulated)</h3>
              <div style={{ fontSize: 11, color: "#64748b" }}>
                Provider: <strong>{activeAccount?.active_memory_provider || "-"}</strong> · Sessions:{" "}
                {sessions.length}
              </div>
            </div>
            <div className="chat-log">
              {chatMessages.map((m) => (
                <div key={m.message_id} className={`bubble ${m.role === "user" ? "user" : "assistant"}`}>
                  {m.content}
                </div>
              ))}
            </div>
            <form onSubmit={handleSendChat} className="section" style={{ display: "flex", gap: 6 }}>
              <input
                className="input"
                placeholder="Ask about this account's emails..."
                value={chatInput}
                onChange={(e) => setChatInput(e.target.value)}
                disabled={!activeSessionId}
              />
              <button className="btn btn-primary" type="submit" disabled={!activeSessionId}>
                Send
              </button>
            </form>
          </aside>
        </div>
      )}

      {reconnectTarget && (
        <div className="modal-backdrop">
          <div className="modal-card">
            <h3 style={{ marginTop: 0 }}>Reconnect {reconnectTarget.display_label}</h3>
            <p style={{ fontSize: 13, color: "#475569" }}>
              Choose whether to retain or clear local cached emails, conversations, memory namespaces,
              and checkpoints. Original emails on the provider are never deleted.
            </p>
            <label style={{ display: "block", marginBottom: 8, fontSize: 13 }}>
              <input
                type="radio"
                checked={reconnectAction === "retain"}
                onChange={() => {
                  setReconnectAction("retain");
                  setConfirmClear(false);
                }}
              />{" "}
              Retain existing application data
            </label>
            <label style={{ display: "block", marginBottom: 10, fontSize: 13 }}>
              <input
                type="radio"
                checked={reconnectAction === "clear"}
                onChange={() => setReconnectAction("clear")}
              />{" "}
              Clear local application data and start fresh
            </label>
            {reconnectAction === "clear" && (
              <label style={{ display: "block", marginBottom: 12, fontSize: 12, color: "#b91c1c" }}>
                <input
                  type="checkbox"
                  checked={confirmClear}
                  onChange={(e) => setConfirmClear(e.target.checked)}
                />{" "}
                I confirm I want to permanently clear local application data for this account.
              </label>
            )}
            <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
              <button className="btn" onClick={() => setReconnectTarget(null)}>Cancel</button>
              <button
                className={reconnectAction === "clear" ? "btn btn-danger" : "btn btn-primary"}
                disabled={reconnectAction === "clear" && !confirmClear}
                onClick={() => void handleConfirmReconnect()}
              >
                Confirm Reconnect
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
