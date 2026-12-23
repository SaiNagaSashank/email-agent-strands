import React, { useCallback, useEffect, useRef, useState } from "react";
import { api } from "./api";
import type {
  AgentSession,
  BackgroundJob,
  ConnectedAccount,
  EmailMessage,
  EmailSyncCheckpoint,
  EmailThread,
  IngestionCoverageItem,
  MemoryItem,
  ProviderCapability,
  ProvidersStatusReport,
  SessionMessage,
  SourceReference,
  SyncStatusItem,
  User,
  WorkspaceSnapshot,
  WorkspaceStatus,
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
  const [providersStatus, setProvidersStatus] = useState<ProvidersStatusReport | null>(null);
  const [memorySync, setMemorySync] = useState<SyncStatusItem[]>([]);
  const [ingestionCoverage, setIngestionCoverage] = useState<IngestionCoverageItem[]>([]);
  const [detailTab, setDetailTab] = useState<"email" | "memory">("email");
  const [memoryItems, setMemoryItems] = useState<MemoryItem[]>([]);
  const [memoryQuery, setMemoryQuery] = useState("");
  const [selectedMemory, setSelectedMemory] = useState<MemoryItem | null>(null);
  const [memoryEditText, setMemoryEditText] = useState("");
  const [memoryOpStatus, setMemoryOpStatus] = useState<string | null>(null);
  const [confirmDeleteMemId, setConfirmDeleteMemId] = useState<string | null>(null);

  const [sessions, setSessions] = useState<AgentSession[]>([]);
  const [activeSessionId, setActiveSessionId] = useState<string | null>(null);
  const [chatMessages, setChatMessages] = useState<SessionMessage[]>([]);
  const [streamingText, setStreamingText] = useState<string | null>(null);
  const [streamingStage, setStreamingStage] = useState<string | null>(null);
  const [streamingSources, setStreamingSources] = useState<SourceReference[]>([]);
  const [streamAbort, setStreamAbort] = useState<AbortController | null>(null);
  const chatSubmittingRef = useRef(false);
  const [bedrockConsent, setBedrockConsent] = useState<{
    authorized: boolean;
    notice: string;
  }>({
    authorized: false,
    notice: "Relevant email content will be processed by AWS Bedrock when the live AI assistant is enabled.",
  });
  const [chatInput, setChatInput] = useState("");

  const [newLabel, setNewLabel] = useState("");
  const [newEmail, setNewEmail] = useState("");
  const [accountModal, setAccountModal] = useState<{
    mode: "reconnect" | "remove";
    account: ConnectedAccount;
  } | null>(null);
  const [pendingGmailSwitch, setPendingGmailSwitch] = useState<{
    pendingSwitchId: string;
    previousAccount: ConnectedAccount;
    newEmail: string;
    targetSnapshot: WorkspaceSnapshot | null;
  } | null>(null);
  const [currentSwitchAction, setCurrentSwitchAction] = useState<"archive" | "clear">("archive");
  const [targetSwitchAction, setTargetSwitchAction] = useState<"restore" | "fresh">("restore");
  const [confirmFresh, setConfirmFresh] = useState(false);
  const [retentionAction, setRetentionAction] = useState<"retain" | "clear">("retain");
  const [confirmClear, setConfirmClear] = useState(false);
  const [snapshots, setSnapshots] = useState<WorkspaceSnapshot[]>([]);
  const [workspaceStatus, setWorkspaceStatus] = useState<WorkspaceStatus | null>(null);
  const [archiveBusy, setArchiveBusy] = useState<string | null>(null);
  const [deleteSnapshotModal, setDeleteSnapshotModal] = useState<WorkspaceSnapshot | null>(null);
  const [confirmDeleteSnapshot, setConfirmDeleteSnapshot] = useState(false);

  const [healthInfo, setHealthInfo] = useState<Record<string, unknown> | null>(null);
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  const activeAccount = accounts.find((a) => a.account_id === activeAccountId) || null;

  const loadAccountScope = useCallback(async (token: string, account: ConnectedAccount) => {
    const accountId = account.account_id;
    setSearchQuery("");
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

    const [thrList, syncRes, jobList, sessList, memSyncList, covList] = await Promise.all([
      api.listThreads(token, accountId),
      api.getSyncStatus(token, accountId),
      api.listJobs(token, accountId),
      api.listSessions(token, accountId),
      api.listMemorySyncStatus(token, accountId),
      api.getMemoryCoverage(token, accountId),
    ]);
    setThreads(thrList);
    setCheckpoint(syncRes.checkpoint);
    setJobs(jobList);
    setSessions(sessList);
    setMemorySync(memSyncList);
    setIngestionCoverage(covList);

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
        const [provList, ready, connInfo, pStatus] = await Promise.all([
          api.listProviders(),
          api.healthReady(),
          api.listConnectors(),
          api.getProvidersStatus(),
        ]);
        if (cancelled) return;
        setProviders(provList);
        setHealthInfo(ready);
        setGmailConfigured(connInfo.gmail_oauth_configured);
        setProvidersStatus(pStatus);

        let activeUser: User | null = null;
        let token = "";
        let allAccounts: ConnectedAccount[] = [];

        const savedRaw = window.sessionStorage.getItem("strands_auth_session");
        if (savedRaw) {
          try {
            const saved = JSON.parse(savedRaw) as { user: User; accessToken: string };
            if (saved.accessToken && saved.user) {
              allAccounts = await api.listAccounts(saved.accessToken);
              activeUser = saved.user;
              token = saved.accessToken;
            }
          } catch {
            window.sessionStorage.removeItem("strands_auth_session");
          }
        }

        if (!activeUser || !token) {
          const createdUser = await api.createUser("Enterprise Demo User", "demo@enterprise.local");
          token = createdUser.access_token || "";
          activeUser = createdUser;
          window.sessionStorage.setItem(
            "strands_auth_session",
            JSON.stringify({ user: activeUser, accessToken: token }),
          );
          const acctA = await api.connectAccount(token, {
            display_label: "Work Gmail (Simulated)",
            email: "work@enterprise.example",
            provider: "mock_gmail",
            memory_provider: "mock_cognee",
          });
          await api.syncEmails(token, acctA.account_id);
          await api.createSession(token, acctA.account_id, "Inbox Assistant");
          allAccounts = await api.listAccounts(token);
        }

        if (cancelled) return;
        setUser(activeUser);
        setAccessToken(token);
        setAccounts(allAccounts);
        api
          .getBedrockConsent(token)
          .then((c) => {
            if (!cancelled) setBedrockConsent({ authorized: c.bedrock_gmail_authorized, notice: c.notice });
          })
          .catch(() => {});
        Promise.all([api.listSnapshots(token), api.getWorkspaceStatus(token)])
          .then(([snaps, ws]) => {
            if (!cancelled) {
              setSnapshots(snaps);
              setWorkspaceStatus(ws);
            }
          })
          .catch(() => {});

        // Handle OAuth callback params if returning from Google OAuth consent
        const params = new URLSearchParams(window.location.search);
        const oauthCode = params.get("code");
        const oauthState = params.get("state");
        if (oauthCode && oauthState && token) {
          const cb = await api.completeGmailCallback(token, oauthCode, oauthState);
          window.history.replaceState({}, "", window.location.pathname);
          if (cb.status === "confirmation_required" && cb.pending_switch_id && cb.previous_account) {
            setPendingGmailSwitch({
              pendingSwitchId: cb.pending_switch_id,
              previousAccount: cb.previous_account,
              newEmail: cb.verified_email,
              targetSnapshot: cb.target_snapshot ?? null,
            });
            setCurrentSwitchAction("archive");
            setTargetSwitchAction(cb.target_snapshot ? "restore" : "fresh");
            setConfirmClear(false);
            setConfirmFresh(false);
          } else if (cb.account) {
            const existingSessions = await api.listSessions(token, cb.account.account_id);
            if (existingSessions.length === 0) {
              await api.createSession(token, cb.account.account_id, "Gmail Assistant");
            }
            const refreshed = await api.listAccounts(token);
            setAccounts(refreshed);
            setActiveAccountId(cb.account.account_id);
            await loadAccountScope(token, cb.account);
            return;
          }
        }

        const firstActive = allAccounts.find((a) => a.status === "active") || allAccounts[0];
        if (firstActive) {
          setActiveAccountId(firstActive.account_id);
          await loadAccountScope(token, firstActive);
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
    try {
      await api.switchProvider(accessToken, activeAccountId, providerName, activeSessionId || undefined);
      setAccounts(await api.listAccounts(accessToken));
      setMemorySync(await api.listMemorySyncStatus(accessToken, activeAccountId));
      setIngestionCoverage(await api.getMemoryCoverage(accessToken, activeAccountId));
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Failed to switch memory provider");
    }
  };

  const handleBackfillProvider = async () => {
    if (!accessToken || !activeAccountId) return;
    setErrorMsg(null);
    try {
      await api.backfillMemory(
        accessToken,
        activeAccountId,
        activeAccount?.active_memory_provider,
      );
      setIngestionCoverage(await api.getMemoryCoverage(accessToken, activeAccountId));
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Backfill failed");
    }
  };

  const handleSendChat = async (e: React.FormEvent) => {
    e.preventDefault();
    if (chatSubmittingRef.current || streamAbort !== null) return;
    if (!accessToken || !activeAccountId || !activeSessionId || !chatInput.trim()) return;
    chatSubmittingRef.current = true;
    const text = chatInput.trim();
    setChatInput("");
    setErrorMsg(null);
    const tempUserMsg: SessionMessage = {
      message_id: `temp_${Date.now()}`,
      role: "user",
      content: text,
      memory_provider: activeAccount?.active_memory_provider || null,
      created_at: new Date().toISOString(),
    };
    setChatMessages((prev) => [...prev, tempUserMsg]);
    setStreamingText("");
    setStreamingStage("request_accepted");
    setStreamingSources([]);
    const controller = new AbortController();
    setStreamAbort(controller);
    try {
      await api.streamTurn(
        accessToken,
        activeAccountId,
        activeSessionId,
        text,
        {
          onAccepted: () => setStreamingStage("accepted"),
          onStatus: (stage) => setStreamingStage(stage),
          onToolExecution: (toolName) => setStreamingStage(`tool_execution:${toolName}`),
          onDelta: (chunk) => {
            setStreamingStage("streaming_response");
            setStreamingText((prev) => (prev ?? "") + chunk);
          },
          onSources: (sources) => setStreamingSources(sources),
          onRecoverableError: (detail) => setErrorMsg(detail),
          onDone: (payload) => {
            chatSubmittingRef.current = false;
            setStreamingText(null);
            setStreamingStage(null);
            setStreamingSources([]);
            setStreamAbort(null);
            setChatMessages((prev) => [
              ...prev.filter((m) => m.message_id !== tempUserMsg.message_id),
              payload.user_message,
              payload.assistant_message,
            ]);
          },
        },
        controller.signal,
      );
    } catch (err) {
      const wasAborted = err instanceof DOMException && err.name === "AbortError";
      chatSubmittingRef.current = false;
      setStreamingStage(null);
      setStreamAbort(null);
      if (wasAborted) {
        setStreamingText((prev) => (prev ? `${prev}\n\n[Generation stopped before completion]` : null));
        setErrorMsg("Generation stopped by user; incomplete response was not saved as completed.");
      } else {
        setStreamingText(null);
        setErrorMsg(err instanceof Error ? err.message : "Assistant turn failed");
      }
    } finally {
      chatSubmittingRef.current = false;
    }
  };

  const refreshWorkspaceLists = useCallback(async (token: string) => {
    const [updatedAccounts, updatedSnaps, updatedWs, consent] = await Promise.all([
      api.listAccounts(token),
      api.listSnapshots(token),
      api.getWorkspaceStatus(token),
      api.getBedrockConsent(token),
    ]);
    setAccounts(updatedAccounts);
    setSnapshots(updatedSnaps);
    setWorkspaceStatus(updatedWs);
    setBedrockConsent({ authorized: consent.bedrock_gmail_authorized, notice: consent.notice });
    return updatedAccounts;
  }, []);

  const handleArchiveAccount = async (acct: ConnectedAccount) => {
    if (!accessToken) return;
    setErrorMsg(null);
    setArchiveBusy(`Archiving ${acct.display_label}...`);
    try {
      await api.archiveWorkspace(accessToken, acct.account_id);
      const updated = await refreshWorkspaceLists(accessToken);
      if (activeAccountId === acct.account_id) {
        const next = updated.find((a) => a.status === "active") || null;
        setActiveAccountId(next ? next.account_id : null);
        if (next) {
          await loadAccountScope(accessToken, next);
        } else {
          setThreads([]);
          setThreadMessages([]);
          setSessions([]);
          setChatMessages([]);
          setCheckpoint(null);
        }
      }
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Workspace archive failed");
    } finally {
      setArchiveBusy(null);
    }
  };

  const handleRestoreSnapshot = async (snap: WorkspaceSnapshot) => {
    if (!accessToken) return;
    setErrorMsg(null);
    setArchiveBusy(`Restoring ${snap.display_label}...`);
    try {
      const res = await api.restoreSnapshot(accessToken, snap.snapshot_id);
      await refreshWorkspaceLists(accessToken);
      setActiveAccountId(res.account.account_id);
      await loadAccountScope(accessToken, res.account);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Workspace restore failed");
      await refreshWorkspaceLists(accessToken).catch(() => {});
    } finally {
      setArchiveBusy(null);
    }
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

  const handleConfirmAccountModal = async () => {
    if (!accessToken || !accountModal) return;
    setErrorMsg(null);
    try {
      const target = accountModal.account;
      if (accountModal.mode === "reconnect") {
        const res = await api.reconnectAccount(
          accessToken,
          target.account_id,
          retentionAction,
          retentionAction === "clear" ? confirmClear : false,
        );
        const updated = await api.listAccounts(accessToken);
        setAccounts(updated);
        setActiveAccountId(res.account.account_id);
        await loadAccountScope(accessToken, res.account);
      } else {
        await api.removeAccount(
          accessToken,
          target.account_id,
          retentionAction,
          retentionAction === "clear" ? confirmClear : false,
        );
        const updated = await api.listAccounts(accessToken);
        setAccounts(updated);
        if (activeAccountId === target.account_id) {
          const next = updated.find((a) => a.status === "active") || null;
          setActiveAccountId(next ? next.account_id : null);
          if (next) {
            await loadAccountScope(accessToken, next);
          } else {
            setThreads([]);
            setThreadMessages([]);
            setSessions([]);
            setChatMessages([]);
            setCheckpoint(null);
          }
        }
      }
      setAccountModal(null);
      setConfirmClear(false);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Account action failed");
    }
  };

  const activeAccounts = accounts.filter((a) => a.status === "active");
  const disconnectedAccounts = accounts.filter((a) => a.status === "disconnected");
  const hasGmailAccount = accounts.some((a) => a.provider === "gmail" && a.status !== "archived");
  const latestJob = jobs[0] || null;
  const isSimulatedAccount = activeAccount?.provider !== "gmail";
  const agentMode = providersStatus?.agent.mode || "unavailable";
  const assistantLabel = agentMode === "live"
    ? bedrockConsent.authorized
      ? "AI Assistant · Live"
      : "AI Assistant · Live provider (Gmail AI not authorized)"
    : agentMode === "mock"
      ? "AI Assistant · Simulated"
      : "AI Assistant · Unavailable";

  const openSourceEmail = async (source: SourceReference) => {
    if (!accessToken || !activeAccountId) return;
    if (source.thread_id) {
      await handleSelectThread(source.thread_id);
      return;
    }
    const hits = await api.searchMessages(accessToken, activeAccountId, source.email_id);
    setThreadMessages(hits);
    setSelectedThreadId(null);
  };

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
              <h3>Connected Accounts ({activeAccounts.length})</h3>
              <button
                className="btn btn-primary"
                style={{ width: "100%", marginBottom: 10 }}
                onClick={() => void handleConnectGmail()}
              >
                {hasGmailAccount ? "Connect another Gmail account" : "Connect Gmail (Read-Only OAuth)"}
              </button>
              <div style={{ fontSize: 11, color: "#64748b", marginBottom: 10 }}>
                Gmail OAuth status: {gmailConfigured ? "Configured" : "Not configured (Mock mode active)"}
              </div>
              {activeAccounts.map((acct) => (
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
                    {acct.email || acct.account_id} · ACTIVE
                  </div>
                  <div style={{ display: "flex", gap: 6, marginTop: 6, flexWrap: "wrap" }}>
                    <button
                      className="btn"
                      disabled={Boolean(archiveBusy)}
                      onClick={(e) => {
                        e.stopPropagation();
                        void handleArchiveAccount(acct);
                      }}
                    >
                      Archive
                    </button>
                    <button
                      className="btn"
                      onClick={(e) => {
                        e.stopPropagation();
                        void handleDisconnect(acct);
                      }}
                    >
                      Disconnect
                    </button>
                    <button
                      className="btn"
                      onClick={(e) => {
                        e.stopPropagation();
                        setAccountModal({ mode: "remove", account: acct });
                        setRetentionAction("retain");
                        setConfirmClear(false);
                      }}
                    >
                      Remove Account
                    </button>
                  </div>
                </div>
              ))}
              {(workspaceStatus || archiveBusy || snapshots.filter((s) => s.status !== "deleted").length > 0) && (
                <div style={{ marginTop: 12 }}>
                  <h3 style={{ marginBottom: 6 }}>
                    Archived Workspaces ({snapshots.filter((s) => s.status === "archived").length})
                  </h3>
                  {workspaceStatus && (
                    <div style={{ fontSize: 11, color: "#475569", marginBottom: 6 }}>
                      State: <strong>{workspaceStatus.workspace_state.toUpperCase()}</strong>
                      {workspaceStatus.operation_stage ? ` · Stage: ${workspaceStatus.operation_stage}` : ""}
                      {archiveBusy ? ` · ${archiveBusy}` : ""}
                    </div>
                  )}
                  {workspaceStatus?.operation_error && (
                    <div role="alert" style={{ fontSize: 11, color: "#991b1b", marginBottom: 8 }}>
                      Recovery status: {workspaceStatus.operation_error}
                    </div>
                  )}
                  {snapshots
                    .filter((s) => s.status !== "deleted")
                    .map((snap) => (
                      <div key={snap.snapshot_id} className="account-card" style={{ cursor: "default" }}>
                        <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                          <span style={{ fontWeight: 600, fontSize: 12 }}>{snap.display_label}</span>
                          <span style={{ fontSize: 10, color: snap.status === "archived" ? "#2563eb" : "#b91c1c" }}>
                            {snap.status.toUpperCase()}
                          </span>
                        </div>
                        <div style={{ fontSize: 11, color: "#64748b", marginTop: 2 }}>
                          {snap.email || snap.account_id}
                        </div>
                        <div style={{ fontSize: 11, color: "#64748b", marginTop: 2 }}>
                          Snapshot: {new Date(snap.created_at).toLocaleString()} · {(snap.size_bytes / 1024).toFixed(1)} KB
                        </div>
                        <div style={{ fontSize: 11, color: "#64748b" }}>
                          Last Sync: {snap.last_sync_at ? new Date(snap.last_sync_at).toLocaleString() : "Never"}
                        </div>
                        <div style={{ fontSize: 11, color: "#64748b" }}>
                          Memory Coverage:{" "}
                          {Object.keys(snap.memory_coverage).length > 0
                            ? Object.entries(snap.memory_coverage)
                                .map(([k, v]) => `${k}: ${v}`)
                                .join(", ")
                            : "None"}
                        </div>
                        {snap.progress_stage && (
                          <div style={{ fontSize: 10, color: "#475569" }}>Stage: {snap.progress_stage}</div>
                        )}
                        <div style={{ display: "flex", gap: 6, marginTop: 6 }}>
                          {snap.status === "archived" && (
                            <button
                              className="btn btn-primary"
                              disabled={Boolean(archiveBusy) || activeAccounts.length > 0}
                              title={
                                activeAccounts.length > 0
                                  ? "Archive or remove the active account before restoring"
                                  : "Restore workspace snapshot"
                              }
                              onClick={() => void handleRestoreSnapshot(snap)}
                            >
                              Restore
                            </button>
                          )}
                          <button
                            className="btn btn-danger"
                            disabled={Boolean(archiveBusy)}
                            onClick={() => {
                              setDeleteSnapshotModal(snap);
                              setConfirmDeleteSnapshot(false);
                            }}
                          >
                            Delete Permanently
                          </button>
                        </div>
                      </div>
                    ))}
                </div>
              )}
              {disconnectedAccounts.length > 0 && (
                <div style={{ marginTop: 12 }}>
                  <h3 style={{ marginBottom: 8 }}>Disconnected Accounts ({disconnectedAccounts.length})</h3>
                  {disconnectedAccounts.map((acct) => (
                    <div
                      key={acct.account_id}
                      className="account-card"
                      style={{ opacity: 0.85, cursor: "default" }}
                    >
                      <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                        <span style={{ fontWeight: 600, fontSize: 13 }}>{acct.display_label}</span>
                        <span style={{ fontSize: 10, color: "#64748b" }}>DISCONNECTED</span>
                      </div>
                      <div style={{ fontSize: 11, color: "#64748b" }}>
                        {acct.email || acct.account_id}
                      </div>
                      <div style={{ display: "flex", gap: 6, marginTop: 6 }}>
                        <button
                          className="btn btn-primary"
                          onClick={() => {
                            setAccountModal({ mode: "reconnect", account: acct });
                            setRetentionAction("retain");
                            setConfirmClear(false);
                          }}
                        >
                          Reconnect
                        </button>
                        <button
                          className="btn"
                          onClick={() => {
                            setAccountModal({ mode: "remove", account: acct });
                            setRetentionAction("retain");
                            setConfirmClear(false);
                          }}
                        >
                          Remove Account
                        </button>
                      </div>
                    </div>
                  ))}
                </div>
              )}
              <form onSubmit={handleConnectMockAccount} style={{ display: "grid", gap: 6, marginTop: 10 }}>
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
                {providers.map((p) => {
                  const st = providersStatus?.memory[p.provider_name];
                  const modeLabel = st ? st.mode : p.is_mock ? "mock" : "unavailable";
                  return (
                    <option key={p.provider_name} value={p.provider_name}>
                      {p.provider_name} ({modeLabel}
                      {p.supports_graph_store ? ", vector+graph" : ", vector"})
                    </option>
                  );
                })}
              </select>
              <div style={{ fontSize: 11, color: "#64748b", marginTop: 6 }}>
                Selected: <strong>{activeAccount?.active_memory_provider || "-"}</strong> · Synced
                emails: {checkpoint?.emails_synced ?? 0} · Pending batches:{" "}
                {checkpoint?.pending_emails ?? 0}
              </div>
              <div style={{ fontSize: 11, color: "#64748b", marginTop: 2 }}>
                Provider sync rows: {memorySync.length} (independent per provider)
              </div>
              {ingestionCoverage.map((cov) => (
                <div key={cov.provider_name} style={{ fontSize: 11, color: "#475569", marginTop: 3 }}>
                  <strong>{cov.provider_name}</strong>: {cov.processed}/{cov.available} processed · pending:{" "}
                  {cov.pending} · failed: {cov.failed_count ?? 0} · retried: {cov.retried_count ?? 0}
                </div>
              ))}
              <div style={{ fontSize: 11, color: "#475569", marginTop: 4 }}>
                Raw artifacts stored (SeaweedFS):{" "}
                <strong>{ingestionCoverage[0]?.artifacts_stored ?? 0}</strong>
              </div>
              <div style={{ display: "flex", gap: 6, marginTop: 6 }}>
                <button
                  className="btn"
                  disabled={!activeAccount}
                  onClick={() => void handleBackfillProvider()}
                >
                  Backfill / Retry Ingestion
                </button>
              </div>
              {providersStatus && (
                <div style={{ marginTop: 8, fontSize: 11, color: "#334155" }}>
                  <div>
                    Agent: <strong>{providersStatus.agent.provider_name}</strong> ({providersStatus.agent.mode})
                  </div>
                  <div>
                    Storage: <strong>{providersStatus.object_storage.provider}</strong> ({providersStatus.object_storage.mode})
                  </div>
                  <div>
                    Cognee/Mem0:{" "}
                    <span style={{ color: "#b45309" }}>
                      {providersStatus.memory.cognee?.mode || "unavailable"} /{" "}
                      {providersStatus.memory.mem0?.mode || "unavailable"}
                    </span>
                  </div>
                </div>
              )}
              <div style={{ marginTop: 10, paddingTop: 8, borderTop: "1px solid #e2e8f0" }}>
                <label style={{ display: "flex", alignItems: "flex-start", gap: 6, fontSize: 11, color: "#334155", cursor: "pointer" }}>
                  <input
                    type="checkbox"
                    checked={bedrockConsent.authorized}
                    onChange={async (e) => {
                      if (!accessToken) return;
                      const res = await api.setBedrockConsent(accessToken, e.target.checked);
                      setBedrockConsent({
                        authorized: res.bedrock_gmail_authorized,
                        notice: res.notice,
                      });
                    }}
                  />
                  <span>
                    <strong>Bedrock Gmail Authorization:</strong> {bedrockConsent.notice}
                  </span>
                </label>
              </div>
            </div>

            <div className="section">
              <h3>Authorization & Sync Coverage</h3>
              <div style={{ fontSize: 11, color: "#475569", marginBottom: 6 }}>
                Auth state: <strong>{gmailAuthStatus}</strong>
              </div>
              <button
                className="btn"
                onClick={() => void handleSyncNow()}
                disabled={!activeAccount || syncInProgress}
              >
                {syncInProgress
                  ? "Syncing batch..."
                  : checkpoint?.stage && checkpoint.stage !== "completed" && checkpoint.stage !== "idle"
                    ? "Sync Next Batch"
                    : "Sync Inbox Now"}
              </button>
              <div style={{ fontSize: 11, color: "#334155", marginTop: 8 }}>
                Coverage: <strong>{checkpoint?.coverage_label || "Not synced yet"}</strong>
              </div>
              <div style={{ fontSize: 11, color: "#475569", marginTop: 4 }}>
                Stage: {checkpoint?.stage || "idle"} ({checkpoint?.progress_percent ?? 0}%) · Synced:{" "}
                {checkpoint?.emails_synced ?? 0}
              </div>
              <div style={{ fontSize: 11, color: "#64748b", marginTop: 3 }}>
                Pending: {checkpoint?.pending_emails ?? 0} · Failures: {checkpoint?.failed_count ?? 0}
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

          {/* Column 3: Email Detail & Memory Explorer Panel */}
          <main className="panel">
            <div className="section" style={{ display: "flex", gap: 8, alignItems: "center" }}>
              <button
                className={`btn ${detailTab === "email" ? "btn-primary" : ""}`}
                onClick={() => setDetailTab("email")}
              >
                Email Detail
              </button>
              <button
                className={`btn ${detailTab === "memory" ? "btn-primary" : ""}`}
                onClick={async () => {
                  setDetailTab("memory");
                  if (accessToken && activeAccountId) {
                    setMemoryOpStatus("Loading memories...");
                    try {
                      const items = await api.listMemoryItems(
                        accessToken,
                        activeAccountId,
                        activeAccount?.active_memory_provider,
                      );
                      setMemoryItems(items);
                      setMemoryOpStatus(null);
                    } catch (err) {
                      setMemoryOpStatus(err instanceof Error ? err.message : "Failed to load memories");
                    }
                  }
                }}
              >
                Memory Explorer
              </button>
            </div>
            {detailTab === "memory" ? (
              <div style={{ padding: 16 }}>
                {(() => {
                  const activeCap = providers.find(
                    (p) => p.provider_name === activeAccount?.active_memory_provider,
                  );
                  const canUpdate = Boolean(activeCap?.supports_update);
                  const canDelete = Boolean(activeCap?.supports_delete);
                  return (
                    <>
                      <div style={{ fontSize: 12, color: "#475569", marginBottom: 8 }}>
                        Provider: <strong>{activeAccount?.active_memory_provider || "-"}</strong> · Update:{" "}
                        <strong>{canUpdate ? "Supported" : "Unsupported"}</strong> · Delete:{" "}
                        <strong>{canDelete ? "Supported" : "Unsupported"}</strong>
                        {activeCap?.notes ? ` — ${activeCap.notes}` : ""}
                      </div>
                      <form
                        style={{ display: "flex", gap: 6, marginBottom: 10 }}
                        onSubmit={async (e) => {
                          e.preventDefault();
                          if (!accessToken || !activeAccountId) return;
                          setMemoryOpStatus("Searching memories...");
                          try {
                            if (memoryQuery.trim()) {
                              const hits = await api.searchMemoryItems(
                                accessToken,
                                activeAccountId,
                                memoryQuery.trim(),
                                activeAccount?.active_memory_provider,
                              );
                              setMemoryItems(hits.map((h) => h.record));
                            } else {
                              setMemoryItems(
                                await api.listMemoryItems(
                                  accessToken,
                                  activeAccountId,
                                  activeAccount?.active_memory_provider,
                                ),
                              );
                            }
                            setMemoryOpStatus(null);
                          } catch (err) {
                            setMemoryOpStatus(err instanceof Error ? err.message : "Memory search failed");
                          }
                        }}
                      >
                        <input
                          className="input"
                          placeholder="Search memories..."
                          value={memoryQuery}
                          onChange={(e) => setMemoryQuery(e.target.value)}
                        />
                        <button className="btn" type="submit">
                          Search
                        </button>
                      </form>
                      {memoryOpStatus && (
                        <div style={{ fontSize: 12, color: "#b45309", marginBottom: 8 }}>{memoryOpStatus}</div>
                      )}
                      {memoryItems.length === 0 ? (
                        <p style={{ color: "#64748b", fontSize: 13 }}>No memories found for this provider.</p>
                      ) : (
                        memoryItems.map((mem) => (
                          <div
                            key={mem.memory_id}
                            style={{
                              border: "1px solid #e2e8f0",
                              borderRadius: 8,
                              padding: 10,
                              marginBottom: 8,
                              background: selectedMemory?.memory_id === mem.memory_id ? "#f8fafc" : "#fff",
                            }}
                          >
                            <div style={{ display: "flex", justifyContent: "space-between", fontSize: 11, color: "#64748b" }}>
                              <span>
                                <strong>{mem.provider_name}</strong> · {mem.memory_id}
                              </span>
                              <span>{new Date(mem.updated_at).toLocaleString()}</span>
                            </div>
                            <div style={{ fontSize: 13, marginTop: 4, whiteSpace: "pre-wrap" }}>{mem.content}</div>
                            {Boolean(mem.metadata?.source_id || mem.metadata?.subject) && (
                              <div style={{ fontSize: 11, color: "#475569", marginTop: 4 }}>
                                Source Email: {String(mem.metadata?.subject || mem.metadata?.source_id)}{" "}
                                {Boolean(mem.metadata?.sender) ? `(${String(mem.metadata.sender)})` : ""}
                              </div>
                            )}
                            <div style={{ display: "flex", gap: 6, marginTop: 8 }}>
                              <button
                                className="btn"
                                disabled={!canUpdate}
                                title={canUpdate ? "Edit memory" : "Update unsupported by this provider"}
                                onClick={() => {
                                  setSelectedMemory(mem);
                                  setMemoryEditText(mem.content);
                                }}
                              >
                                Edit
                              </button>
                              <button
                                className="btn btn-danger"
                                disabled={!canDelete}
                                title={canDelete ? "Delete memory" : "Delete unsupported by this provider"}
                                onClick={() => setConfirmDeleteMemId(mem.memory_id)}
                              >
                                Delete
                              </button>
                            </div>
                          </div>
                        ))
                      )}
                      {selectedMemory && canUpdate && (
                        <div style={{ borderTop: "1px solid #e2e8f0", paddingTop: 10, marginTop: 10 }}>
                          <div style={{ fontSize: 12, fontWeight: 600, marginBottom: 4 }}>
                            Update Memory ({selectedMemory.memory_id})
                          </div>
                          <textarea
                            className="input"
                            rows={3}
                            style={{ width: "100%", marginBottom: 6 }}
                            value={memoryEditText}
                            onChange={(e) => setMemoryEditText(e.target.value)}
                          />
                          <div style={{ display: "flex", gap: 6 }}>
                            <button
                              className="btn btn-primary"
                              onClick={async () => {
                                if (!accessToken || !activeAccountId) return;
                                setMemoryOpStatus("Updating memory...");
                                try {
                                  const updated = await api.updateMemoryItem(
                                    accessToken,
                                    activeAccountId,
                                    selectedMemory.memory_id,
                                    memoryEditText,
                                    selectedMemory.provider_name,
                                  );
                                  setMemoryItems((prev) =>
                                    prev.map((m) => (m.memory_id === updated.memory_id ? updated : m)),
                                  );
                                  setSelectedMemory(null);
                                  setMemoryOpStatus("Memory updated.");
                                } catch (err) {
                                  const msg = err instanceof Error ? err.message : "Update failed";
                                  setMemoryOpStatus(`Update outcome uncertain or failed (${msg}) — refreshing memory state.`);
                                }
                              }}
                            >
                              Save Update
                            </button>
                            <button className="btn" onClick={() => setSelectedMemory(null)}>
                              Cancel
                            </button>
                          </div>
                        </div>
                      )}
                      {confirmDeleteMemId && canDelete && (
                        <div style={{ border: "1px solid #fca5a5", background: "#fef2f2", padding: 10, borderRadius: 8, marginTop: 10 }}>
                          <div style={{ fontSize: 12, fontWeight: 600, color: "#991b1b" }}>
                            Confirm permanent deletion of memory {confirmDeleteMemId}?
                          </div>
                          <div style={{ display: "flex", gap: 6, marginTop: 8 }}>
                            <button
                              className="btn btn-danger"
                              onClick={async () => {
                                if (!accessToken || !activeAccountId) return;
                                setMemoryOpStatus("Deleting memory...");
                                try {
                                  await api.deleteMemoryItem(
                                    accessToken,
                                    activeAccountId,
                                    confirmDeleteMemId,
                                    activeAccount?.active_memory_provider,
                                  );
                                  setMemoryItems((prev) =>
                                    prev.filter((m) => m.memory_id !== confirmDeleteMemId),
                                  );
                                  setConfirmDeleteMemId(null);
                                  setMemoryOpStatus("Memory deleted.");
                                } catch (err) {
                                  const msg = err instanceof Error ? err.message : "Delete failed";
                                  setMemoryOpStatus(`Delete outcome uncertain or failed (${msg}) — verify memory state.`);
                                }
                              }}
                            >
                              Confirm Delete
                            </button>
                            <button className="btn" onClick={() => setConfirmDeleteMemId(null)}>
                              Cancel
                            </button>
                          </div>
                        </div>
                      )}
                    </>
                  );
                })()}
              </div>
            ) : (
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
                    {msg.body_html ? (
                      <iframe
                        title={`email-html-${msg.email_id}`}
                        sandbox=""
                        srcDoc={msg.body_html}
                        style={{
                          width: "100%",
                          minHeight: 220,
                          border: "1px solid #f1f5f9",
                          borderRadius: 6,
                          background: "#ffffff",
                        }}
                      />
                    ) : (
                      <pre style={{ whiteSpace: "pre-wrap", fontFamily: "inherit", fontSize: 13, margin: 0 }}>
                        {msg.body_text}
                      </pre>
                    )}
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
            )}
          </main>

          {/* Column 4: Simulated AI Assistant Conversation Panel */}
          <aside className="panel panel-muted" style={{ borderRight: "none" }}>
            <div className="section">
              <h3>{assistantLabel}</h3>
              <div style={{ fontSize: 11, color: "#64748b" }}>
                Provider: <strong>{activeAccount?.active_memory_provider || "-"}</strong> · Sessions:{" "}
                {sessions.length}
              </div>
            </div>
            <div className="chat-log">
              {chatMessages.map((m) => (
                <div key={m.message_id} className={`bubble ${m.role === "user" ? "user" : "assistant"}`}>
                  <div>{m.content}</div>
                  {m.metadata?.sources && m.metadata.sources.length > 0 && (
                    <div style={{ marginTop: 6, fontSize: 11, color: "#475569", borderTop: "1px solid #cbd5e1", paddingTop: 4 }}>
                      Sources:{" "}
                      {m.metadata.sources.map((s, index) => (
                        <React.Fragment key={`${s.email_id}-${index}`}>
                          {index > 0 ? " · " : ""}
                          <button
                            type="button"
                            className="source-link"
                            onClick={() => void openSourceEmail(s)}
                            title={`Open source email from ${s.sender}`}
                          >
                            {s.subject || s.email_id}
                          </button>
                        </React.Fragment>
                      ))}
                    </div>
                  )}
                </div>
              ))}
              {streamingText !== null && (
                <div className="bubble assistant">
                  {streamingStage && (
                    <div style={{ fontSize: 10, color: "#64748b", marginBottom: 4 }}>
                      [
                      {streamingStage === "local_email_search_started"
                        ? "Local email search..."
                        : streamingStage === "memory_retrieval_started"
                          ? "Memory retrieval..."
                          : streamingStage === "memory_retrieval_skipped_busy"
                            ? "Memory busy with ingestion; continuing with local search..."
                            : streamingStage === "llm_inference_started"
                              ? "Bedrock LLM inference..."
                              : streamingStage === "streaming_response"
                                ? "Streaming response..."
                                : streamingStage}
                      ]
                    </div>
                  )}
                  <div>{streamingText || "..."}</div>
                  {streamingSources.length > 0 && (
                    <div style={{ marginTop: 6, fontSize: 11, color: "#475569" }}>
                      Sources:{" "}
                      {streamingSources.map((s, index) => (
                        <React.Fragment key={`${s.email_id}-${index}`}>
                          {index > 0 ? " · " : ""}
                          <button
                            type="button"
                            className="source-link"
                            onClick={() => void openSourceEmail(s)}
                            title={`Open source email from ${s.sender}`}
                          >
                            {s.subject || s.email_id}
                          </button>
                        </React.Fragment>
                      ))}
                    </div>
                  )}
                </div>
              )}
            </div>
            <form onSubmit={handleSendChat} className="section" style={{ display: "flex", gap: 6 }}>
              <input
                className="input"
                placeholder="Ask about this account's emails..."
                value={chatInput}
                onChange={(e) => setChatInput(e.target.value)}
                disabled={!activeSessionId}
              />
              <button className="btn btn-primary" type="submit" disabled={!activeSessionId || streamAbort !== null}>
                Send
              </button>
              {streamAbort && (
                <button
                  className="btn btn-danger"
                  type="button"
                  onClick={() => streamAbort.abort()}
                >
                  Stop
                </button>
              )}
            </form>
          </aside>
        </div>
      )}

      {pendingGmailSwitch && (
        <div className="modal-backdrop">
          <div className="modal-card">
            <h3 style={{ marginTop: 0 }}>Switch Active Gmail Account</h3>
            <p style={{ fontSize: 13, color: "#475569" }}>
              Verified target account: <strong>{pendingGmailSwitch.newEmail}</strong>. Original Gmail
              emails are never modified or deleted.
            </p>
            <div style={{ marginBottom: 12, padding: 10, background: "#f8fafc", borderRadius: 6 }}>
              <div style={{ fontWeight: 600, fontSize: 12, marginBottom: 6 }}>
                1. Current Account ({pendingGmailSwitch.previousAccount.display_label})
              </div>
              <label style={{ display: "block", marginBottom: 6, fontSize: 13 }}>
                <input
                  type="radio"
                  checked={currentSwitchAction === "archive"}
                  onChange={() => {
                    setCurrentSwitchAction("archive");
                    setConfirmClear(false);
                  }}
                />{" "}
                Keep and archive application data (SeaweedFS snapshot)
              </label>
              <label style={{ display: "block", marginBottom: 6, fontSize: 13 }}>
                <input
                  type="radio"
                  checked={currentSwitchAction === "clear"}
                  onChange={() => setCurrentSwitchAction("clear")}
                />{" "}
                Permanently clear application data
              </label>
              {currentSwitchAction === "clear" && (
                <label style={{ display: "block", marginTop: 4, fontSize: 12, color: "#b91c1c" }}>
                  <input
                    type="checkbox"
                    checked={confirmClear}
                    onChange={(e) => setConfirmClear(e.target.checked)}
                  />{" "}
                  I confirm permanently clearing {pendingGmailSwitch.previousAccount.display_label}.
                </label>
              )}
            </div>

            {pendingGmailSwitch.targetSnapshot && (
              <div style={{ marginBottom: 12, padding: 10, background: "#f8fafc", borderRadius: 6 }}>
                <div style={{ fontWeight: 600, fontSize: 12, marginBottom: 6 }}>
                  2. Target Account ({pendingGmailSwitch.newEmail}) — Archived Snapshot Found
                </div>
                <div style={{ fontSize: 11, color: "#64748b", marginBottom: 6 }}>
                  Created {new Date(pendingGmailSwitch.targetSnapshot.created_at).toLocaleString()} ·{" "}
                  {(pendingGmailSwitch.targetSnapshot.size_bytes / 1024).toFixed(1)} KB
                </div>
                <label style={{ display: "block", marginBottom: 6, fontSize: 13 }}>
                  <input
                    type="radio"
                    checked={targetSwitchAction === "restore"}
                    onChange={() => {
                      setTargetSwitchAction("restore");
                      setConfirmFresh(false);
                    }}
                  />{" "}
                  Restore its existing workspace
                </label>
                <label style={{ display: "block", marginBottom: 6, fontSize: 13 }}>
                  <input
                    type="radio"
                    checked={targetSwitchAction === "fresh"}
                    onChange={() => setTargetSwitchAction("fresh")}
                  />{" "}
                  Start fresh and delete the archived snapshot
                </label>
                {targetSwitchAction === "fresh" && (
                  <label style={{ display: "block", marginTop: 4, fontSize: 12, color: "#b91c1c" }}>
                    <input
                      type="checkbox"
                      checked={confirmFresh}
                      onChange={(e) => setConfirmFresh(e.target.checked)}
                    />{" "}
                    I confirm permanently deleting the archived snapshot and starting fresh.
                  </label>
                )}
              </div>
            )}

            <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
              <button className="btn" onClick={() => setPendingGmailSwitch(null)}>Cancel</button>
              <button
                className="btn btn-primary"
                disabled={
                  (currentSwitchAction === "clear" && !confirmClear) ||
                  (Boolean(pendingGmailSwitch.targetSnapshot) &&
                    targetSwitchAction === "fresh" &&
                    !confirmFresh)
                }
                onClick={async () => {
                  if (!accessToken) return;
                  setErrorMsg(null);
                  try {
                    const res = await api.confirmGmailSwitch(
                      accessToken,
                      pendingGmailSwitch.pendingSwitchId,
                      {
                        confirmClear,
                        currentAccountAction: currentSwitchAction,
                        targetAccountAction: pendingGmailSwitch.targetSnapshot
                          ? targetSwitchAction
                          : undefined,
                        confirmFresh,
                      },
                    );
                    const existingSessions = await api.listSessions(accessToken, res.account.account_id);
                    if (existingSessions.length === 0) {
                      await api.createSession(accessToken, res.account.account_id, "Gmail Assistant");
                    }
                    setPendingGmailSwitch(null);
                    setConfirmClear(false);
                    setConfirmFresh(false);
                    await refreshWorkspaceLists(accessToken);
                    setActiveAccountId(res.account.account_id);
                    await loadAccountScope(accessToken, res.account);
                  } catch (err) {
                    setErrorMsg(err instanceof Error ? err.message : "Account switch failed");
                  }
                }}
              >
                Confirm Switch
              </button>
            </div>
          </div>
        </div>
      )}

      {deleteSnapshotModal && (
        <div className="modal-backdrop">
          <div className="modal-card">
            <h3 style={{ marginTop: 0 }}>Permanently Delete Archived Snapshot</h3>
            <p style={{ fontSize: 13, color: "#475569" }}>
              This will permanently delete the archived workspace snapshot for{" "}
              <strong>{deleteSnapshotModal.display_label}</strong> ({deleteSnapshotModal.email || deleteSnapshotModal.account_id})
              from object storage. Original Gmail emails are never affected.
            </p>
            <label style={{ display: "block", marginBottom: 12, fontSize: 12, color: "#b91c1c" }}>
              <input
                type="checkbox"
                checked={confirmDeleteSnapshot}
                onChange={(e) => setConfirmDeleteSnapshot(e.target.checked)}
              />{" "}
              I confirm permanently deleting this workspace snapshot.
            </label>
            <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
              <button className="btn" onClick={() => setDeleteSnapshotModal(null)}>Cancel</button>
              <button
                className="btn btn-danger"
                disabled={!confirmDeleteSnapshot}
                onClick={async () => {
                  if (!accessToken) return;
                  setErrorMsg(null);
                  try {
                    await api.deleteSnapshot(
                      accessToken,
                      deleteSnapshotModal.snapshot_id,
                      confirmDeleteSnapshot,
                    );
                    setDeleteSnapshotModal(null);
                    setConfirmDeleteSnapshot(false);
                    await refreshWorkspaceLists(accessToken);
                  } catch (err) {
                    setErrorMsg(err instanceof Error ? err.message : "Snapshot deletion failed");
                  }
                }}
              >
                Delete Permanently
              </button>
            </div>
          </div>
        </div>
      )}

      {accountModal && (
        <div className="modal-backdrop">
          <div className="modal-card">
            <h3 style={{ marginTop: 0 }}>
              {accountModal.mode === "reconnect" ? "Reconnect" : "Remove"}{" "}
              {accountModal.account.display_label}
            </h3>
            <p style={{ fontSize: 13, color: "#475569" }}>
              Choose whether to keep or clear local cached emails, conversations, memory namespaces,
              and checkpoints. Original emails on Gmail are never modified or deleted.
            </p>
            <label style={{ display: "block", marginBottom: 8, fontSize: 13 }}>
              <input
                type="radio"
                checked={retentionAction === "retain"}
                onChange={() => {
                  setRetentionAction("retain");
                  setConfirmClear(false);
                }}
              />{" "}
              Keep existing application data
            </label>
            <label style={{ display: "block", marginBottom: 10, fontSize: 13 }}>
              <input
                type="radio"
                checked={retentionAction === "clear"}
                onChange={() => setRetentionAction("clear")}
              />{" "}
              Clear existing application data and start fresh
            </label>
            {retentionAction === "clear" && (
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
              <button className="btn" onClick={() => setAccountModal(null)}>Cancel</button>
              <button
                className={retentionAction === "clear" ? "btn btn-danger" : "btn btn-primary"}
                disabled={retentionAction === "clear" && !confirmClear}
                onClick={() => void handleConfirmAccountModal()}
              >
                {accountModal.mode === "reconnect" ? "Confirm Reconnect" : "Confirm Remove"}
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
