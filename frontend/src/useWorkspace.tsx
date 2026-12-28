import React, { useRef, useCallback, useEffect, useState } from "react";
import { api, ApiError } from "./api";
import type {
  AgentSession,
  BackgroundJob,
  ConnectedAccount,
  EmailMessage,
  EmailSyncCheckpoint,
  EmailThread,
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

type StartupIdentity = { user: User; token: string; accounts: ConnectedAccount[] };
let startupIdentityRequest: Promise<StartupIdentity> | null = null;

function resolveStartupIdentity(): Promise<StartupIdentity> {
  if (startupIdentityRequest) return startupIdentityRequest;
  const request = (async () => {
    const storageKey = "strands_auth_session";
    const savedRaw = window.localStorage.getItem(storageKey) || window.sessionStorage.getItem(storageKey);
    const saved = savedRaw ? JSON.parse(savedRaw) as { user: User; accessToken: string; renewedAt?: number } : null;
    let user = saved?.user;
    let token = saved?.accessToken;
    let renewedAt = saved?.renewedAt ?? 0;
    if (!user || !token) {
      user = await api.createUser("Enterprise Demo User", "demo@enterprise.local");
      token = user.access_token;
      renewedAt = Date.now();
    }
    if (!token) throw new Error("The backend did not issue a local session.");
    const persist = (identity: User, session: string, issuedAt: number) => {
      const value = JSON.stringify({ user: identity, accessToken: session, renewedAt: issuedAt });
      window.localStorage.setItem(storageKey, value);
      window.sessionStorage.setItem(storageKey, value);
    };
    persist(user, token, renewedAt);
    try {
      const accounts = await api.listAccounts(token);
      if (Date.now() - renewedAt > 8 * 60 * 60 * 1000) {
        void api.resumeDemoSession(token).then((renewed) => {
          if (renewed.access_token) persist(renewed, renewed.access_token, Date.now());
        }).catch(() => {});
      }
      return { user, token, accounts };
    } catch (error) {
      if (error instanceof ApiError && error.status === 401) {
        window.localStorage.removeItem(storageKey);
        window.sessionStorage.removeItem(storageKey);
        const freshUser = await api.createUser("Enterprise Demo User", "demo@enterprise.local");
        const freshToken = freshUser.access_token;
        if (!freshToken) throw new Error("The backend did not issue a local session.");
        persist(freshUser, freshToken, Date.now());
        return { user: freshUser, token: freshToken, accounts: [] };
      }
      throw error;
    }
  })();
  startupIdentityRequest = request;
  void request.catch(() => {
    if (startupIdentityRequest === request) startupIdentityRequest = null;
  });
  return request;
}

export function useWorkspace(page: string) {
  const [user, setUser] = useState<User | null>(null);
  const [accessToken, setAccessToken] = useState<string>("");
  const [accounts, setAccounts] = useState<ConnectedAccount[]>([]);
  const [activeAccountId, setActiveAccountId] = useState<string | null>(null);

  const [gmailConfigured, setGmailConfigured] = useState<boolean | null>(null);
  const [gmailAuthStatus, setGmailAuthStatus] = useState<string>("unknown");
  const [syncInProgress, setSyncInProgress] = useState(false);

  const [threads, setThreads] = useState<EmailThread[]>([]);
  const [selectedThreadId, setSelectedThreadId] = useState<string | null>(null);
  const [threadMessages, setThreadMessages] = useState<EmailMessage[]>([]);

  const [checkpoint, setCheckpoint] = useState<EmailSyncCheckpoint | null>(
    null,
  );
  const [schedulerStatus, setSchedulerStatus] = useState<SyncSchedulerStatus | null>(null);
  const [jobs, setJobs] = useState<BackgroundJob[]>([]);
  const [providers, setProviders] = useState<ProviderCapability[]>([]);
  const [providersStatus, setProvidersStatus] =
    useState<ProvidersStatusReport | null>(null);
  const [memorySync, setMemorySync] = useState<SyncStatusItem[]>([]);
  const [ingestionCoverage, setIngestionCoverage] = useState<
    IngestionCoverageItem[]
  >([]);
  const [sessions, setSessions] = useState<AgentSession[]>([]);
  const [activeSessionId, setActiveSessionId] = useState<string | null>(null);
  const [chatMessages, setChatMessages] = useState<SessionMessage[]>([]);
  const [streamingText, setStreamingText] = useState<string | null>(null);
  const [streamingStage, setStreamingStage] = useState<string | null>(null);
  const [streamingSources, setStreamingSources] = useState<SourceReference[]>(
    [],
  );
  const [streamAbort, setStreamAbort] = useState<AbortController | null>(null);
  const [bedrockConsent, setBedrockConsent] = useState<{
    authorized: boolean;
    notice: string;
  }>({
    authorized: false,
    notice:
      "Relevant email content will be processed by AWS Bedrock when the live AI assistant is enabled.",
  });
  const [chatInput, setChatInput] = useState("");

  const [accountModal, setAccountModal] = useState<{
    mode: "reconnect" | "remove";
    account: ConnectedAccount;
  } | null>(null);
  const [accountActionBusy, setAccountActionBusy] = useState(false);
  const [pendingGmailSwitch, setPendingGmailSwitch] = useState<{
    pendingSwitchId: string;
    previousAccount: ConnectedAccount;
    newEmail: string;
    targetSnapshot: WorkspaceSnapshot | null;
  } | null>(null);
  const [currentSwitchAction, setCurrentSwitchAction] = useState<
    "archive" | "clear"
  >("archive");
  const [targetSwitchAction, setTargetSwitchAction] = useState<
    "restore" | "fresh"
  >("restore");
  const [confirmFresh, setConfirmFresh] = useState(false);
  const [retentionAction, setRetentionAction] = useState<"retain" | "clear">(
    "retain",
  );
  const [confirmClear, setConfirmClear] = useState(false);
  const [snapshots, setSnapshots] = useState<WorkspaceSnapshot[]>([]);
  const [workspaceStatus, setWorkspaceStatus] =
    useState<WorkspaceStatus | null>(null);
  const [archiveBusy, setArchiveBusy] = useState<string | null>(null);
  const [deleteSnapshotModal, setDeleteSnapshotModal] =
    useState<WorkspaceSnapshot | null>(null);
  const [confirmDeleteSnapshot, setConfirmDeleteSnapshot] = useState(false);

  const [healthInfo, setHealthInfo] = useState<Record<string, unknown> | null>(
    null,
  );
  const [errorMsg, setErrorMsg] = useState<string | null>(null);

  const activeAccount =
    accounts.find(
      (a) => a.account_id === activeAccountId && a.status === "active",
    ) || null;

  const selection = useRef(0);
  const epoch = useRef(0);
  const handledOAuthStates = useRef<Set<string>>(new Set());
  const [loading, setLoading] = useState(true);
  const [startupAttempt, setStartupAttempt] = useState(0);
  const [reading, setReading] = useState(false);
  const [retry, setRetry] = useState("");
  const [accountErrors, setAccountErrors] = useState<Record<string, string>>({});
  const [threadsLoaded, setThreadsLoaded] = useState(false);
  const [moreThreads, setMoreThreads] = useState(false);
  const [loadingMoreThreads, setLoadingMoreThreads] = useState(false);
  const loadedAccount = useRef<string | null>(null);
  const inboxVersion = useRef(0);

  const readAccountData = useCallback(async (token: string, accountId: string, includeHistory: boolean) => {
    const rev = epoch.current;
    const initial = selection.current;
    const request = inboxVersion.current;
    const load = async <T,>(key: string, promise: Promise<T>, apply: (value: T) => void) => {
      try {
        const value = await promise;
        if (epoch.current !== rev) return;
        apply(value);
        setAccountErrors((previous) => {
          if (!(key in previous)) return previous;
          const next = { ...previous };
          delete next[key];
          return next;
        });
      } catch (error) {
        if (epoch.current !== rev) return;
        setAccountErrors((previous) => ({ ...previous, [key]: error instanceof Error ? error.message : "Request failed" }));
      }
    };
    const reads = [
      load("Inbox", api.listThreads(token, accountId), (list) => {
        if (request !== inboxVersion.current) return;
        setThreads((previous) => {
          if (includeHistory || previous.length <= 200) return list;
          const latest = new Set(list.map((thread) => thread.thread_id));
          return [...list, ...previous.filter((thread) => !latest.has(thread.thread_id))];
        });
        if (includeHistory || list.length < 200) setMoreThreads(list.length === 200);
        setThreadsLoaded(true);
        if (includeHistory && list.length && initial === selection.current) {
          setSelectedThreadId(list[0].thread_id);
          setReading(true);
          void load("Email", api.getThreadDetail(token, accountId, list[0].thread_id), (detail) => {
            if (initial === selection.current) setThreadMessages(detail.messages);
          }).finally(() => {
            if (epoch.current === rev && initial === selection.current) setReading(false);
          });
        }
      }),
      load("Synchronization", api.getSyncStatus(token, accountId), (result) => {
        setCheckpoint(result.checkpoint);
        setSchedulerStatus(result.scheduler || null);
      }),
      load("Gmail authorization", api.getGmailStatus(token, accountId), (result) => setGmailAuthStatus(result.authorization_status)),
    ];
    if (includeHistory) reads.push(load("Conversation history", api.listSessions(token, accountId), setSessions));
    await Promise.all(reads);
    if (epoch.current !== rev) return;
    const secondary = [
      load("Memory indexing", api.getMemoryCoverage(token, accountId), setIngestionCoverage),
    ];
    if (includeHistory) secondary.push(
      load("Jobs", api.listJobs(token, accountId), setJobs),
      load("Memory synchronization", api.listMemorySyncStatus(token, accountId), setMemorySync),
    );
    await Promise.all(secondary);
  }, []);

  const loadAccountScope = useCallback(async (token: string, account: ConnectedAccount) => {
    const accountId = account.account_id;
    if (loadedAccount.current !== accountId) {
      loadedAccount.current = accountId;
      epoch.current += 1;
      selection.current += 1;
      inboxVersion.current += 1;
      setRetry("");
      setChatInput("");
      setStreamingText(null);
      setStreamingSources([]);
      setStreamAbort(null);
      setStreamingStage(null);
      setReading(false);
      setThreads([]);
      setThreadsLoaded(false);
      setMoreThreads(false);
      setLoadingMoreThreads(false);
      setSelectedThreadId(null);
      setThreadMessages([]);
      setSessions([]);
      setActiveSessionId(null);
      setChatMessages([]);
      setCheckpoint(null);
      setSchedulerStatus(null);
      setJobs([]);
      setMemorySync([]);
      setIngestionCoverage([]);
      setGmailAuthStatus("unknown");
      setAccountErrors({});
    }
    await readAccountData(token, accountId, true);
  }, [readAccountData]);

  const loadMoreThreads = async () => {
    if (!activeAccountId || loadingMoreThreads || !moreThreads) return;
    const rev = epoch.current;
    inboxVersion.current += 1;
    setLoadingMoreThreads(true);
    try {
      const list = await api.listThreads(accessToken, activeAccountId, threads.length);
      if (rev !== epoch.current) return;
      setThreads((previous) => {
        const existing = new Set(previous.map((thread) => thread.thread_id));
        return [...previous, ...list.filter((thread) => !existing.has(thread.thread_id))];
      });
      setMoreThreads(list.length === 200);
    } catch (error) {
      if (rev === epoch.current) setErrorMsg(error instanceof Error ? error.message : "Could not load older emails.");
    } finally {
      if (rev === epoch.current) setLoadingMoreThreads(false);
    }
  };

  useEffect(() => {
    let cancelled = false;
    async function bootstrap() {
      try {
        setErrorMsg(null);
        // Keep the shell and a session-pending state visible while the essential
        // identity request runs; readiness probes never own the global loader.
        setLoading(false);

        const { user: activeUser, token, accounts: allAccounts } = await resolveStartupIdentity();

        if (cancelled) return;
        setUser(activeUser);
        setAccessToken(token);
        setAccounts(allAccounts);
        const firstActive = allAccounts.find((a) => a.status === "active" && a.provider === "gmail") || null;
        setActiveAccountId(firstActive?.account_id || null);
        // Account hydration owns the inbox and history. Management panels
        // request their data when opened, so they do not queue ahead of either.
        setLoading(false);
        if (firstActive) void loadAccountScope(token, firstActive);
        // Handle OAuth callback params if returning from Google OAuth consent
        const params = new URLSearchParams(window.location.search);
        const oauthCode = params.get("code");
        const oauthState = params.get("state");
        if (oauthCode && oauthState && token && !handledOAuthStates.current.has(oauthState)) {
          handledOAuthStates.current.add(oauthState);
          const allowOnboardingAI = window.sessionStorage.getItem("strands_onboarding_consent") === oauthState;
          if (allowOnboardingAI) window.sessionStorage.removeItem("strands_onboarding_consent");
          // Immediately strip code/state and redirect away from /oauth/gmail/callback
          // so refreshes/StrictMode never replay single-use state tokens.
          window.history.replaceState({}, "", "/");
          setArchiveBusy("Connecting & restoring workspace");
          try {
            const cb = await api.completeGmailCallback(
              token,
              oauthCode,
              oauthState,
            );
            setArchiveBusy(null);
            if (cancelled) return;
            if (
              cb.status === "confirmation_required" &&
              cb.pending_switch_id &&
              cb.previous_account
            ) {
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
              setLoading(false);
              return;
            } else if (cb.account) {
              const newAcct = cb.account;
              setAccounts((prev) => {
                const others = prev.filter((a) => a.account_id !== newAcct.account_id);
                return [newAcct, ...others];
              });
              setActiveAccountId(newAcct.account_id);
              const consentRequest = allowOnboardingAI
                ? api.setBedrockConsent(token, newAcct.account_id, true)
                : api.getBedrockConsent(token);
              void consentRequest.then((consent) => {
                if (!cancelled) setBedrockConsent({ authorized: consent.bedrock_gmail_authorized, notice: consent.notice });
              }).catch(() => {});
              setLoading(false);
              // Kick off account data & workspace refresh in background (never block OAuth callback UI).
              void api
                .listAccounts(token)
                .then((refreshed) => {
                  if (!cancelled) setAccounts(refreshed);
                })
                .catch(() => {});
              void refreshWorkspaceLists(token).catch(() => {});
              void loadAccountScope(token, newAcct);
              return;
            }
          } catch (cbErr) {
            if (!cancelled) {
              setArchiveBusy(null);
              setErrorMsg(
                cbErr instanceof Error
                  ? cbErr.message
                  : "Gmail authorization callback failed. Please try reconnecting in Settings.",
              );
              setLoading(false);
            }
            return;
          }
        }


      } catch (err) {
        if (!cancelled) {
          setErrorMsg(err instanceof Error ? err.message : "Bootstrap failed");
          setLoading(false);
        }
      }
    }
    void bootstrap().finally(() => {
      if (!cancelled) setLoading(false);
    });
    return () => {
      cancelled = true;
    };
  }, [loadAccountScope, startupAttempt]);

  useEffect(() => {
    if (!accessToken) return;
    let active = true;
    const apply = <T,>(request: Promise<T>, commit: (value: T) => void) => {
      void request.then((value) => { if (active) commit(value); }).catch(() => {});
    };
    if (!activeAccountId || page === "Settings") {
      apply(api.listConnectors(), (value) => setGmailConfigured(value.gmail_oauth_configured));
    }
    if (page === "Settings") {
      apply(api.health(), setHealthInfo);
      apply(api.getBedrockConsent(accessToken), (value) => setBedrockConsent({
        authorized: value.bedrock_gmail_authorized, notice: value.notice,
      }));
    }
    if (page === "Archived Workspaces") {
      apply(api.listSnapshots(accessToken), setSnapshots);
    }
    if (page === "Settings" || page === "Archived Workspaces") {
      apply(api.getWorkspaceStatus(accessToken), setWorkspaceStatus);
    }
    if (page === "Memory Explorer" || page === "Memory Visualizer" || page === "Synchronization") {
      apply(api.listProviders(), setProviders);
    }
    return () => { active = false; };
  }, [accessToken, activeAccountId, page]);

  const handleSelectAccount = async (acct: ConnectedAccount) => {
    if (!accessToken || acct.status !== "active" || acct.provider !== "gmail") return;
    setErrorMsg(null);
    await api.switchAccount(accessToken, acct.account_id);
    setActiveAccountId(acct.account_id);
    await loadAccountScope(accessToken, acct);
  };

  const beginGmailAuthorization = async (reconnect: boolean) => {
    if (!accessToken) return;
    setErrorMsg(null);
    setAccountActionBusy(true);
    try {
      const allow = !reconnect && !activeAccount
        && window.confirm("Allow AWS Bedrock to process Gmail email content for AI answers and memory indexing? Choose Cancel to connect Gmail without enabling AI processing.");
      const auth = await api.authorizeGmail(accessToken, reconnect ? activeAccountId || undefined : undefined);
      if (allow) window.sessionStorage.setItem("strands_onboarding_consent", auth.state);
      window.location.href = auth.authorization_url;
    } catch (err) {
      setErrorMsg(
        err instanceof Error ? err.message : "Gmail OAuth initiation failed",
      );
    } finally {
      setAccountActionBusy(false);
    }
  };

  const handleConnectGmail = () => beginGmailAuthorization(false);
  const reconnectGmail = () => beginGmailAuthorization(true);

  const retryStartup = () => {
    setErrorMsg(null);
    setLoading(true);
    setStartupAttempt((attempt) => attempt + 1);
  };

  const gmailNeedsReconnect = ["missing", "reauth_required", "revoked"].includes(gmailAuthStatus);

  const retryAccountLoad = () => {
    if (!accessToken || !activeAccount) return;
    setErrorMsg(null);
    void loadAccountScope(accessToken, activeAccount).catch((error) => {
      setErrorMsg(error instanceof Error ? `Account data could not be loaded: ${error.message}` : "Account data could not be loaded. Try again.");
    });
  };

  const handleSyncNow = async () => {
    if (!accessToken || !activeAccount || activeAccount.provider !== "gmail" || gmailNeedsReconnect) return;
    setErrorMsg(null);
    const rev = epoch.current;
    setSyncInProgress(true);
    try {
      const result = await api.syncEmails(accessToken, activeAccount.account_id, true);
      if (rev === epoch.current && result.scheduler) setSchedulerStatus(result.scheduler);
      if (rev === epoch.current) await refreshInbox();
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Email sync failed");
    } finally {
      setSyncInProgress(false);
    }
  };

  const runSyncAction = async (action: "pause" | "resume" | "retry") => {
    if (!accessToken || !activeAccountId || gmailNeedsReconnect) return;
    setErrorMsg(null);
    try {
      const result = action === "pause" ? await api.pauseSync(accessToken, activeAccountId) : action === "resume" ? await api.resumeSync(accessToken, activeAccountId) : await api.retrySync(accessToken, activeAccountId);
      setSchedulerStatus(result.scheduler);
      setCheckpoint(result.checkpoint);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : `Could not ${action} synchronization`);
    }
  };

  const refreshInbox = async () => {
    if (activeAccountId && accessToken) await readAccountData(accessToken, activeAccountId, false);
  };

  useEffect(() => {
    if (!accessToken || !activeAccountId || archiveBusy) return;
    const rev = epoch.current;
    let pending = false;
    const timer = window.setInterval(async () => {
      if (pending || rev !== epoch.current) return;
      pending = true;
      try {
        await readAccountData(accessToken, activeAccountId, false);
      } finally {
        pending = false;
      }
    }, 10000);
    return () => window.clearInterval(timer);
  }, [accessToken, activeAccountId, readAccountData, archiveBusy]);

  useEffect(() => {
    let active = true;
    let pending = false;
    const refresh = async () => {
      if (pending) return;
      pending = true;
      try {
        const report = await api.getProvidersStatus();
        if (active) setProvidersStatus(report);
      } catch {
        if (active) setProvidersStatus(null);
      } finally {
        pending = false;
      }
    };
    void refresh();
    const timer = window.setInterval(refresh, 5000);
    return () => { active = false; window.clearInterval(timer); };
  }, []);
  const handleSelectThread = async (threadId: string) => {
    if (!activeAccountId) return;
    const rev = ++selection.current;
    setSelectedThreadId(threadId);
    setReading(true);
    setThreadMessages([]);
    try {
      const detail = await api.getThreadDetail(
        accessToken,
        activeAccountId,
        threadId,
      );
      if (rev === selection.current) setThreadMessages(detail.messages);
    } catch (e) {
      if (rev === selection.current) setErrorMsg(String(e));
    } finally {
      if (rev === selection.current) setReading(false);
    }
  };
  const handleSwitchProvider = async (providerName: string) => {
    if (!accessToken || !activeAccountId) return;
    setErrorMsg(null);
    const rev = epoch.current;
    try {
      await api.switchProvider(
        accessToken,
        activeAccountId,
        providerName,
        activeSessionId || undefined,
      );
      const accounts = await api.listAccounts(accessToken);
      if (rev !== epoch.current) return;
      setAccounts(accounts);
      setMemorySync(
        await api.listMemorySyncStatus(accessToken, activeAccountId),
      );
      const coverage = await api.getMemoryCoverage(
        accessToken,
        activeAccountId,
      );
      if (rev === epoch.current) setIngestionCoverage(coverage);
    } catch (err) {
      setErrorMsg(
        err instanceof Error ? err.message : "Failed to switch memory provider",
      );
    }
  };

  const handleBackfillProvider = async () => {
    if (!accessToken || !activeAccountId) return;
    setErrorMsg(null);
    try {
      const response = await api.backfillMemory(
        accessToken,
        activeAccountId,
        activeAccount?.active_memory_provider,
        true,
      );
      if (response.job) {
        setJobs((current) => [response.job!, ...current.filter((job) => job.job_id !== response.job!.job_id)]);
      } else {
        throw new Error("The backend did not return an indexing job. No emails were indexed.");
      }
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Backfill failed");
    }
  };

  const refreshProviderStatus = async () => {
    setErrorMsg(null);
    try {
      setProvidersStatus(await api.getProvidersStatus());
    } catch (err) {
      setErrorMsg(err instanceof Error ? `Provider status check failed: ${err.message}` : "Provider status check failed. Try again.");
    }
  };

  const handleSendChat = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!accessToken || !activeAccountId || !chatInput.trim())
      return;
    if (providersStatus?.agent.mode !== "live") {
      setErrorMsg(providersStatus?.agent.reason || `Live assistant unavailable (${providersStatus?.agent.status || "not ready"}).`);
      return;
    }
    if (!["cognee", "mem0"].includes(activeAccount?.active_memory_provider || "")) {
      setErrorMsg("Select Cognee or Mem0 before starting an assistant turn.");
      return;
    }
    const rev = epoch.current;
    let finished = false;
    if (streamAbort) return;
    setRetry("");
    const text = chatInput.trim();
    let sessionId = activeSessionId;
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
    setStreamingStage(null);
    setStreamingSources([]);
    const controller = new AbortController();
    setStreamAbort(controller);
    try {
      if (!sessionId) {
        const created = await api.createSession(
          accessToken,
          activeAccountId,
          text.slice(0, 80) || "New conversation",
        );
        if (rev !== epoch.current) return;
        sessionId = created.session_id;
        setActiveSessionId(sessionId);
      }
      await api.streamTurn(
        accessToken,
        activeAccountId,
        sessionId,
        text,
        {
          onAccepted: () =>
            rev === epoch.current && setStreamingStage("accepted"),
          onStatus: (stage) =>
            rev === epoch.current && setStreamingStage(stage),
          onToolExecution: (toolName) =>
            rev === epoch.current &&
            setStreamingStage(`tool_execution:${toolName}`),
          onDelta: (chunk) => {
            if (rev !== epoch.current) return;
            setStreamingStage("streaming_response");
            setStreamingText((prev) => (prev ?? "") + chunk);
          },
          onSources: (sources) =>
            rev === epoch.current && setStreamingSources(sources),
          onRecoverableError: (detail) => setErrorMsg(detail),
          onDone: (payload) => {
            finished = true;
            if (rev !== epoch.current) return;
            setStreamingText(null);
            setStreamingStage(null);
            setStreamingSources([]);
            setStreamAbort(null);
            setChatMessages((prev) => [
              ...prev.filter((m) => m.message_id !== tempUserMsg.message_id),
              payload.user_message,
              payload.assistant_message,
            ]);
            void api.listSessions(accessToken, activeAccountId).then((rows) => {
              if (rev === epoch.current) setSessions(rows);
            });
          },
        },
        controller.signal,
      );
      if (!finished)
        throw Error(
          "The stream ended before completion. Check history before retrying.",
        );
    } catch (err) {
      if (rev !== epoch.current) return;
      setRetry(text);
      setChatMessages((prev) => prev.filter((m) => m !== tempUserMsg));
      const wasAborted =
        err instanceof DOMException && err.name === "AbortError";
      setStreamingStage(null);
      setStreamAbort(null);
      if (wasAborted) {
        setStreamingText((prev) =>
          prev ? `${prev}\n\n[Generation stopped before completion]` : null,
        );
        setErrorMsg(
          "Generation stopped by user; incomplete response was not saved as completed.",
        );
      } else {
        setStreamingText(null);
        setErrorMsg(
          err instanceof Error ? err.message : "Assistant turn failed",
        );
      }
    }
  };

  const refreshWorkspaceLists = useCallback(async (token: string) => {
    const updatedAccounts = await api.listAccounts(token);
    setAccounts(updatedAccounts);
    void api.listSnapshots(token).then(setSnapshots).catch(() => {});
    void api.getWorkspaceStatus(token).then(setWorkspaceStatus).catch(() => {});
    void api.getBedrockConsent(token).then((consent) => setBedrockConsent({
      authorized: consent.bedrock_gmail_authorized,
      notice: consent.notice,
    })).catch(() => {});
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
        if (!next) { epoch.current += 1; selection.current += 1; loadedAccount.current = null; }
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
      setErrorMsg(
        err instanceof Error ? err.message : "Workspace archive failed",
      );
      await refreshWorkspaceLists(accessToken).catch(() => {});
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
      setErrorMsg(
        err instanceof Error ? err.message : "Workspace restore failed",
      );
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
    if (!accessToken || !accountModal || accountActionBusy) return;
    setErrorMsg(null);
    setAccountActionBusy(true);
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
        if (streamAbort) {
          streamAbort.abort();
          setStreamAbort(null);
        }
        const processOngoing =
          !!streamAbort ||
          syncInProgress ||
          jobs.some((j) => ["queued", "running"].includes(j.status));
        await api.removeAccount(
          accessToken,
          target.account_id,
          retentionAction,
          retentionAction === "clear" ? confirmClear : false,
          processOngoing || retentionAction === "clear",
        );
        const updated = await api.listAccounts(accessToken);
        setAccounts(updated);
        if (activeAccountId === target.account_id) {
          // Never auto-select a mock/simulated account after removing a Gmail account.
          const next = updated.find((a) => a.status === "active" && a.provider === "gmail") || null;
          setActiveAccountId(next ? next.account_id : null);
          if (next) {
            void loadAccountScope(accessToken, next);
          } else {
            epoch.current += 1;
            setThreads([]);
            setSelectedThreadId(null);
            setThreadMessages([]);
            setSessions([]);
            setActiveSessionId(null);
            setChatMessages([]);
            setCheckpoint(null);
            setSchedulerStatus(null);
            setJobs([]);
            setMemorySync([]);
            setIngestionCoverage([]);
            setGmailAuthStatus("unknown");
            setBedrockConsent((prev) => ({ ...prev, authorized: false }));
          }
        }
      }
      setAccountModal(null);
      setConfirmClear(false);
    } catch (err) {
      setErrorMsg(err instanceof Error ? err.message : "Account action failed");
    } finally {
      setAccountActionBusy(false);
    }
  };

  useEffect(() => {
    if (!accessToken || !archiveBusy) return;
    let alive = true;
    const timer = setInterval(
      () =>
        api
          .getWorkspaceStatus(accessToken)
          .then((x) => {
            if (alive) setWorkspaceStatus(x);
          })
          .catch(() => {}),
      1500,
    );
    return () => {
      alive = false;
      clearInterval(timer);
    };
  }, [archiveBusy, accessToken]);

  useEffect(() => {
    if (!accessToken || !activeAccountId) return;
    const hasActiveBackfill = jobs.some(
      (job) => job.job_type.startsWith("memory_backfill:") && ["queued", "running"].includes(job.status),
    );
    if (!hasActiveBackfill) return;
    const requestAccountId = activeAccountId;
    const requestEpoch = epoch.current;
    let alive = true;
    let polling = false;
    const timer = window.setInterval(async () => {
      if (!alive || polling || epoch.current !== requestEpoch) return;
      polling = true;
      try {
        const [updatedJobs, coverage] = await Promise.all([
          api.listJobs(accessToken, requestAccountId),
          api.getMemoryCoverage(accessToken, requestAccountId),
        ]);
        if (!alive || epoch.current !== requestEpoch) return;
        setJobs(updatedJobs);
        setIngestionCoverage(coverage);
        const failed = updatedJobs.find(
          (job) => job.job_type.startsWith("memory_backfill:") && job.status === "failed",
        );
        if (failed) {
          setErrorMsg(`Memory indexing failed: ${failed.error_summary || "The provider did not complete this job. Check provider status and retry."}`);
        }
      } catch (err) {
        if (alive && epoch.current === requestEpoch) {
          setErrorMsg(err instanceof Error ? `Indexing status could not be refreshed: ${err.message}` : "Indexing status could not be refreshed. Retry the status check.");
        }
      } finally {
        polling = false;
      }
    }, 2000);
    return () => {
      alive = false;
      window.clearInterval(timer);
    };
  }, [accessToken, activeAccountId, jobs]);
  const modalOpen = !!(
    pendingGmailSwitch ||
    accountModal ||
    deleteSnapshotModal
  );
  const dialogs = (
    <>
      {" "}
      {pendingGmailSwitch && (
        <div className="modal-backdrop">
          <div
            className="modal-card"
            role="dialog"
            aria-modal="true"
            aria-label="Account action"
          >
            <h3 style={{ marginTop: 0 }}>Switch Active Gmail Account</h3>
            <p style={{ fontSize: 13, color: "#475569" }}>
              Verified target account:{" "}
              <strong>{pendingGmailSwitch.newEmail}</strong>. Original Gmail
              emails are never modified or deleted.
            </p>
            <div
              style={{
                marginBottom: 12,
                padding: 10,
                background: "#f8fafc",
                borderRadius: 6,
              }}
            >
              <div style={{ fontWeight: 600, fontSize: 12, marginBottom: 6 }}>
                1. Current Account (
                {pendingGmailSwitch.previousAccount.display_label})
              </div>
              <label
                style={{ display: "block", marginBottom: 6, fontSize: 13 }}
              >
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
              <label
                style={{ display: "block", marginBottom: 6, fontSize: 13 }}
              >
                <input
                  type="radio"
                  checked={currentSwitchAction === "clear"}
                  onChange={() => setCurrentSwitchAction("clear")}
                />{" "}
                Permanently clear application data
              </label>
              {currentSwitchAction === "clear" && (
                <label
                  style={{
                    display: "block",
                    marginTop: 4,
                    fontSize: 12,
                    color: "#b91c1c",
                  }}
                >
                  <input
                    type="checkbox"
                    checked={confirmClear}
                    onChange={(e) => setConfirmClear(e.target.checked)}
                  />{" "}
                  I confirm permanently clearing{" "}
                  {pendingGmailSwitch.previousAccount.display_label}.
                </label>
              )}
            </div>

            {pendingGmailSwitch.targetSnapshot && (
              <div
                style={{
                  marginBottom: 12,
                  padding: 10,
                  background: "#f8fafc",
                  borderRadius: 6,
                }}
              >
                <div style={{ fontWeight: 600, fontSize: 12, marginBottom: 6 }}>
                  2. Target Account ({pendingGmailSwitch.newEmail}) — Archived
                  Snapshot Found
                </div>
                <div
                  style={{ fontSize: 11, color: "#64748b", marginBottom: 6 }}
                >
                  Created{" "}
                  {new Date(
                    pendingGmailSwitch.targetSnapshot.created_at,
                  ).toLocaleString()}{" "}
                  ·{" "}
                  {(
                    pendingGmailSwitch.targetSnapshot.size_bytes / 1024
                  ).toFixed(1)}{" "}
                  KB
                </div>
                <label
                  style={{ display: "block", marginBottom: 6, fontSize: 13 }}
                >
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
                <label
                  style={{ display: "block", marginBottom: 6, fontSize: 13 }}
                >
                  <input
                    type="radio"
                    checked={targetSwitchAction === "fresh"}
                    onChange={() => setTargetSwitchAction("fresh")}
                  />{" "}
                  Start fresh and delete the archived snapshot
                </label>
                {targetSwitchAction === "fresh" && (
                  <label
                    style={{
                      display: "block",
                      marginTop: 4,
                      fontSize: 12,
                      color: "#b91c1c",
                    }}
                  >
                    <input
                      type="checkbox"
                      checked={confirmFresh}
                      onChange={(e) => setConfirmFresh(e.target.checked)}
                    />{" "}
                    I confirm permanently deleting the archived snapshot and
                    starting fresh.
                  </label>
                )}
              </div>
            )}

            <div
              style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}
            >
              <button
                autoFocus
                className="btn"
                onClick={() => setPendingGmailSwitch(null)}
              >
                Cancel
              </button>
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
                    setArchiveBusy("Switching workspaces");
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
                    setPendingGmailSwitch(null);
                    setConfirmClear(false);
                    setConfirmFresh(false);
                    await refreshWorkspaceLists(accessToken);
                    setActiveAccountId(res.account.account_id);
                    await loadAccountScope(accessToken, res.account);
                  } catch (err) {
                    setErrorMsg(
                      err instanceof Error
                        ? err.message
                        : "Account switch failed",
                    );
                  } finally {
                    setArchiveBusy(null);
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
          <div
            className="modal-card"
            role="dialog"
            aria-modal="true"
            aria-label="Account action"
          >
            <h3 style={{ marginTop: 0 }}>
              Permanently Delete Archived Snapshot
            </h3>
            <p style={{ fontSize: 13, color: "#475569" }}>
              This will permanently delete the archived workspace snapshot for{" "}
              <strong>{deleteSnapshotModal.display_label}</strong> (
              {deleteSnapshotModal.email || deleteSnapshotModal.account_id})
              from object storage. Original Gmail emails are never affected.
            </p>
            <label
              style={{
                display: "block",
                marginBottom: 12,
                fontSize: 12,
                color: "#b91c1c",
              }}
            >
              <input
                type="checkbox"
                checked={confirmDeleteSnapshot}
                onChange={(e) => setConfirmDeleteSnapshot(e.target.checked)}
              />{" "}
              I confirm permanently deleting this workspace snapshot.
            </label>
            <div
              style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}
            >
              <button
                autoFocus
                className="btn"
                onClick={() => setDeleteSnapshotModal(null)}
              >
                Cancel
              </button>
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
                    setErrorMsg(
                      err instanceof Error
                        ? err.message
                        : "Snapshot deletion failed",
                    );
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
          <div
            className="modal-card"
            role="dialog"
            aria-modal="true"
            aria-label="Account action"
          >
            <h3 style={{ marginTop: 0 }}>
              {accountModal.mode === "reconnect" ? "Reconnect" : "Remove"}{" "}
              {accountModal.account.display_label}
            </h3>
            {accountModal.mode === "remove" &&
              (!!streamAbort ||
                syncInProgress ||
                jobs.some((j) => ["queued", "running"].includes(j.status))) && (
                <p style={{ fontSize: 12.5, color: "#b45309", marginTop: 0 }}>
                  A background sync, indexing, or assistant process is currently
                  running. Removing now will force-quit all ongoing processes,
                  skip storing a snapshot, and clear local data so you can start
                  fresh.
                </p>
              )}
            <p style={{ fontSize: 13, color: "#475569" }}>
              Choose whether to keep or clear local cached emails,
              conversations, memory namespaces, and checkpoints. Original emails
              on Gmail are never modified or deleted.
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
              <label
                style={{
                  display: "block",
                  marginBottom: 12,
                  fontSize: 12,
                  color: "#b91c1c",
                }}
              >
                <input
                  type="checkbox"
                  checked={confirmClear}
                  onChange={(e) => setConfirmClear(e.target.checked)}
                />{" "}
                I confirm I want to permanently clear local application data for
                this account.
              </label>
            )}
            <div
              style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}
            >
              <button
                autoFocus
                className="btn"
                disabled={accountActionBusy}
                onClick={() => setAccountModal(null)}
              >
                Cancel
              </button>
              <button
                className={
                  retentionAction === "clear"
                    ? "btn btn-danger"
                    : "btn btn-primary"
                }
                disabled={accountActionBusy || (retentionAction === "clear" && !confirmClear)}
                onClick={() => void handleConfirmAccountModal()}
              >
                {accountActionBusy
                  ? accountModal.mode === "reconnect"
                    ? "Reconnecting…"
                    : "Removing…"
                  : accountModal.mode === "reconnect"
                    ? "Confirm Reconnect"
                    : "Confirm Remove"}
              </button>
            </div>
          </div>
        </div>
      )}
    </>
  );
  return {
    modalOpen,
    epoch,
    dialogs,
    accessToken,
    loading,
    reading,
    user,
    accounts,
    activeAccount,
    activeAccountId,
    providers,
    providersStatus,
    checkpoint,
    jobs,
    threads,
    threadsLoaded,
    moreThreads,
    loadingMoreThreads,
    loadMoreThreads,
    accountErrors,
    threadMessages,
    selectedThreadId,
    handleSelectThread,
    handleSyncNow,
    runSyncAction,
    schedulerStatus,
    syncInProgress,
    refreshInbox,
    ingestionCoverage,
    handleBackfillProvider,
    refreshProviderStatus,
    handleSwitchProvider,
    handleSendChat,
    streamAbort,
    streamingSources,
    streamingText,
    streamingStage,
    chatMessages,
    chatInput,
    setChatInput,
    retry,
    sessions,
    setSessions,
    activeSessionId,
    setActiveSessionId,
    setChatMessages,
    bedrockConsent,
    setBedrockConsent,
    workspaceStatus,
    archiveBusy,
    snapshots,
    handleRestoreSnapshot,
    handleArchiveAccount,
    handleDisconnect,
    handleConnectGmail,
    accountActionBusy,
    retryStartup,
    retryAccountLoad,
    gmailConfigured,
    gmailAuthStatus,
    gmailNeedsReconnect,
    reconnectGmail,
    handleSelectAccount,
    errorMsg,
    setErrorMsg,
    healthInfo,
    manage: (account: ConnectedAccount, mode: "remove" | "reconnect") => {
      const processOngoing =
        mode === "remove" &&
        (!!streamAbort ||
          syncInProgress ||
          jobs.some((j) => ["queued", "running"].includes(j.status)));
      setRetentionAction(processOngoing ? "clear" : "retain");
      setConfirmClear(false);
      setAccountModal({ account, mode });
    },
    deleteArchive: (snap: WorkspaceSnapshot) => {
      setConfirmDeleteSnapshot(false);
      setDeleteSnapshotModal(snap);
    },
    run: async (fn: () => Promise<unknown>) => {
      try {
        setErrorMsg(null);
        await fn();
      } catch (e) {
        setErrorMsg(e instanceof Error ? e.message : "Action failed");
      }
    },
  };
}
export type Workspace = ReturnType<typeof useWorkspace>;
