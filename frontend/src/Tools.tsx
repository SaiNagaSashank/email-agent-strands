import { useState, useEffect } from "react";
import type { Workspace } from "./useWorkspace";
import { api } from "./api";
import type { MemoryItem } from "./types";
import { RefreshCw, Search, Mail } from "lucide-react";
const safeProviderMessage = (value: string) => value
  .replace(/Bearer\s+\S+/gi, "Bearer [redacted]")
  .replace(/((?:token|secret|password|api[_-]?key)\s*[:=]\s*)[^\s,;]+/gi, "$1[redacted]");
export function Provider({ w }: { w: Workspace }) {
  const names = ["cognee", "mem0"];
  return (
    <select
      aria-label="Memory provider"
      disabled={!!w.streamAbort || w.syncInProgress}
      value={["cognee", "mem0"].includes(w.activeAccount?.active_memory_provider || "") ? w.activeAccount?.active_memory_provider : ""}
      onChange={(e) => w.handleSwitchProvider(e.target.value)}
    >
      <option value="">Select live provider</option>
      {names.map((name) => {
        const s = w.providersStatus?.memory[name];
        return (
          <option
            disabled={!s?.ready}
            key={name}
            value={name}
          >
            {name === "cognee" ? "Cognee" : "Mem0"} · {s?.ready ? s.mode : s?.status || "Unavailable"}
          </option>
        );
      })}
    </select>
  );
}
function Memory({
  w,
  open,
}: {
  w: Workspace;
  open: (id: string, email: string) => void;
}) {
  const [items, list] = useState<MemoryItem[]>([]),
    [q, query] = useState(""),
    [selected, select] = useState<MemoryItem>(),
    [draft, edit] = useState(""),
    [busy, set] = useState(false),
    [notice, tell] = useState("");
  const id = w.activeAccountId!,
    p = w.activeAccount!.active_memory_provider,
    cap = w.providers.find((x) => x.provider_name === p);
  const load = async () => {
    set(true);
    select(undefined);
    list([]);
    if (!["cognee", "mem0"].includes(p)) {
      tell("This account has no live memory provider selected. Choose Cognee or Mem0 before reading memories.");
      set(false);
      return;
    }
    try {
      list(
        q.trim()
          ? (await api.searchMemoryItems(w.accessToken, id, q, p)).map(
              (m) => m.record,
            )
          : await api.listMemoryItems(w.accessToken, id, p),
      );
      tell("");
    } catch (e) {
      tell("Unable to read memory. " + String(e));
    } finally {
      set(false);
    }
  };
  useEffect(() => {
    void load();
  }, []);
  const save = async (del: boolean) => {
    if (
      !selected ||
      (del &&
        !confirm(
          "Permanently delete this memory? The original email will be kept.",
        ))
    )
      return;
    set(true);
    try {
      if (del) {
        if (
          !(
            await api.deleteMemoryItem(w.accessToken, id, selected.memory_id, p)
          ).deleted
        )
          throw Error("Deletion not confirmed");
      } else
        await api.updateMemoryItem(
          w.accessToken,
          id,
          selected.memory_id,
          draft,
          p,
        );
      await load();
    } catch (e) {
      tell(
        "Outcome uncertain. Refresh to verify before retrying. " + String(e),
      );
      select(undefined);
    } finally {
      set(false);
    }
  };
  return (
    <>
      <form
        className="row"
        onSubmit={(e) => {
          e.preventDefault();
          void load();
        }}
      >
        <input
          className="grow"
          placeholder="Search memories"
          aria-label="Search memories"
          value={q}
          onChange={(e) => query(e.target.value)}
        />
        <button disabled={busy}>
          <Search />
          Search
        </button>
        <button disabled={busy} type="button" onClick={load}>
          Refresh
        </button>
      </form>
      {notice && <p role="alert">{notice}</p>}
      {busy ? (
        <div className="skeleton" />
      ) : items.length ? (
        items.map((m) => (
          <section key={m.memory_id}>
            <button
              onClick={() => {
                select(m);
                edit(m.content);
              }}
            >
              {m.content}
            </button>
            {selected === m && (
              <>
                <small>{m.memory_id}</small>
                <textarea
                  aria-label="Memory content"
                  readOnly={!cap?.supports_update}
                  value={draft}
                  onChange={(e) => edit(e.target.value)}
                />
                <div className="row">
                  {!!m.metadata.source_id && (
                    <button
                      onClick={() =>
                        open(
                          String(m.metadata.thread_id || ""),
                          String(m.metadata.source_id),
                        )
                      }
                    >
                      <Mail />
                      {String(m.metadata.subject || m.metadata.source_id)}
                    </button>
                  )}
                  {cap?.supports_update && (
                    <button
                      className="primary"
                      disabled={!draft.trim()}
                      onClick={() => save(false)}
                    >
                      Save
                    </button>
                  )}
                  {cap?.supports_delete && (
                    <button className="danger" onClick={() => save(true)}>
                      Delete
                    </button>
                  )}
                </div>
              </>
            )}
          </section>
        ))
      ) : (
        <p>No memories found for this provider.</p>
      )}
    </>
  );
}
function TasksPanel({ w, page }: { w: Workspace; page: string }) {
  const [tasks, setTasks] = useState<
    Array<{
      task_id: string;
      title: string;
      description?: string | null;
      due_at?: string | null;
      status: string;
      priority: string;
    }>
  >([]);
  const [loading, setLoading] = useState(true);
  const [extracting, setExtracting] = useState(false);
  const [err, setErr] = useState<string | null>(null);

  const loadTasks = async (aliveCheck?: () => boolean) => {
    if (!w.accessToken || !w.activeAccountId) {
      setLoading(false);
      return;
    }
    setLoading(true);
    setErr(null);
    try {
      const rows = await api.listTasks(w.accessToken, w.activeAccountId);
      if (!aliveCheck || aliveCheck()) setTasks(rows);
    } catch (e) {
      if (!aliveCheck || aliveCheck()) setErr(e instanceof Error ? e.message : "Failed to load tasks");
    } finally {
      if (!aliveCheck || aliveCheck()) setLoading(false);
    }
  };

  useEffect(() => {
    let alive = true;
    void loadTasks(() => alive);
    return () => {
      alive = false;
    };
  }, [w.accessToken, w.activeAccountId]);

  const handleExtract = async () => {
    if (!w.accessToken || !w.activeAccountId || extracting) return;
    setExtracting(true);
    setErr(null);
    try {
      await api.extractTasks(w.accessToken, w.activeAccountId);
      await new Promise((r) => setTimeout(r, 1200));
      await loadTasks();
    } catch (e) {
      setErr(e instanceof Error ? e.message : "Task extraction failed");
    } finally {
      setExtracting(false);
    }
  };

  const shown = page === "Calendar" ? tasks.filter((t) => Boolean(t.due_at)) : tasks;
  return (
    <section>
      <div style={{ display: "flex", alignItems: "center", justifyContent: "space-between", gap: "12px", marginBottom: "12px" }}>
        <h2 style={{ margin: 0 }}>{page}</h2>
        <button
          type="button"
          className="btn-primary"
          disabled={extracting || !w.activeAccountId}
          onClick={() => void handleExtract()}
        >
          {extracting
            ? "Scanning emails…"
            : page === "Calendar"
              ? "Scan Emails for Deadlines"
              : "Extract Tasks from Emails"}
        </button>
      </div>
      {loading && <p>Loading…</p>}
      {err && <p>{err}</p>}
      {!loading && !err && shown.length === 0 && (
        <p>
          {page === "Calendar"
            ? "No scheduled deadlines extracted for this account yet."
            : "No tasks extracted for this account yet."}
        </p>
      )}
      {shown.map((t) => (
        <div key={t.task_id} style={{ padding: "8px 0", borderBottom: "1px solid var(--border, #2a2a35)" }}>
          <strong>{t.title}</strong> · {t.status} · {t.priority}
          {t.due_at && <p>Due: {new Date(t.due_at).toLocaleString()}</p>}
          {t.description && <p>{t.description}</p>}
        </div>
      ))}
    </section>
  );
}

export function Tools({
  w,
  page,
  open,
}: {
  w: Workspace;
  page: string;
  open: (id: string, email: string) => void;
}) {
  const a = w.activeAccount,
    c = w.checkpoint,
    p = a?.active_memory_provider,
    cov = w.ingestionCoverage.find((x) => x.provider_name === p);
  const [busy, set] = useState(false);
  const locked = busy || !!w.streamAbort || !!w.archiveBusy;
  const authBlocked = w.gmailNeedsReconnect;
  const providerHealth = p ? w.providersStatus?.memory[p] : undefined;
  const providerJobs = w.jobs
    .filter((job) => job.job_type === `memory_backfill:${p || "active"}`)
    .sort((left, right) => right.created_at.localeCompare(left.created_at));
  const activeIndexJob = providerJobs.find((job) => ["queued", "running"].includes(job.status));
  const failedIndexJob = providerJobs.find((job) => job.status === "failed");
  const syncState = authBlocked ? "Authorization required" : w.schedulerStatus?.paused ? "Paused" : (w.schedulerStatus?.consecutive_failures || 0) > 0 ? "Retrying" : w.syncInProgress || ["fetching", "processing", "indexing"].includes(c?.stage || "") ? "Processing" : c?.status === "failed" || (c?.failed_count || 0) > 0 ? "Failed" : c?.status === "completed" ? "Completed" : "Automatic sync enabled";
  return (
    <main className="tools scroll">
      <h1>{page}</h1>
      {page === "Settings" ? (
        <>
          <section>
            <h3>Accounts</h3>
            {w.accounts
              .filter((x) => x.provider === "gmail" && ["active", "disconnected"].includes(x.status))
              .map((x) => (
                <div className="row" key={x.account_id}>
                  <div className="grow">
                    <b>{x.display_label}</b>
                    <small>
                      {x.email} ·{" "}
                      Read-only Gmail{" "}
                      · {x.status}
                    </small>
                  </div>
                  {x.status === "active" ? (
                    <>
                      <button
                        disabled={locked}
                        onClick={() => w.run(() => w.handleSelectAccount(x))}
                      >
                        {a === x ? "Selected" : "Select"}
                      </button>
                      <button
                        disabled={locked}
                        onClick={() => w.handleArchiveAccount(x)}
                      >
                        Archive
                      </button>
                      <button
                        disabled={locked}
                        onClick={() => w.run(() => w.handleDisconnect(x))}
                      >
                        Disconnect
                      </button>
                    </>
                  ) : (
                    <button
                      disabled={locked}
                      onClick={() => w.manage(x, "reconnect")}
                    >
                      Reconnect
                    </button>
                  )}
                  <button
                    disabled={w.accountActionBusy || !!w.archiveBusy}
                    onClick={() => w.manage(x, "remove")}
                  >
                    Remove
                  </button>
                </div>
              ))}
            <p>
              <strong>Onboarding:</strong> Connecting Gmail grants (1) read-only Gmail access via Google, (2) automatic background sync (enabled by default, pause anytime), and (3) optional AWS Bedrock processing with your explicit consent (changeable below in Privacy).
            </p>
            <button
              className="primary"
              disabled={w.gmailConfigured === false || locked || w.accountActionBusy}
              onClick={w.gmailNeedsReconnect ? w.reconnectGmail : w.handleConnectGmail}
            >
              {w.gmailNeedsReconnect
                ? "Reconnect Gmail"
                : w.accounts.some((x) => x.provider === "gmail")
                  ? "Connect another Gmail account"
                  : "Connect Gmail"}
            </button>
            {w.gmailConfigured === false && <p>Gmail OAuth is not configured.</p>}
            {w.gmailConfigured === null && <p>Checking Gmail OAuth availability. Account management remains available.</p>}
          </section>
          <section>
            <h3>Service status</h3>
            <p>Frontend · {__BUILD_ID__} · {__BUILD_BRANCH__}</p>
            <p>
              Backend · {String(w.healthInfo?.commit_sha || "unknown")} ·{" "}
              {String(w.healthInfo?.branch || "unknown")}
            </p>
            <p>Application version · {String(w.healthInfo?.version || "unknown")}</p>
            <p>
              Workspace ·{" "}
              {a && a.provider === "gmail" && a.status === "active"
                ? `Active (${a.email || a.display_label})`
                : "No active Gmail account connected"}
            </p>
            <p>
              Assistant · {w.providersStatus?.agent.mode || "unknown"} ·{" "}
              {w.providersStatus?.agent.status || "Status unknown"}
            </p>
            <p>
              Storage ·{" "}
              {w.providersStatus?.object_storage?.provider || "Unavailable"} ·{" "}
              {w.providersStatus?.object_storage?.status || "Status unknown"}
            </p>
            {Object.entries(w.providersStatus?.memory || {})
              .filter(([name]) => ["cognee", "mem0"].includes(name))
              .map(([name, s]) => (
                <p key={name}>
                  {name} · {s.mode} · {s.ready ? "Ready" : s.status.replaceAll("_", " ")}
                  {!s.ready && typeof s.details?.reason === "string"
                    ? ` — ${s.details.reason}`
                    : ""}
                </p>
              ))}
          </section>
          <section>
            <h3>Privacy</h3>
            <p>{w.bedrockConsent.notice}</p>
            <p>
              Persisted consent status ·{" "}
              <strong>{w.bedrockConsent.authorized ? "Enabled" : "Disabled"}</strong>
            </p>
            <label>
              <input
                type="checkbox"
                disabled={locked || a?.provider !== "gmail"}
                checked={w.bedrockConsent.authorized}
                onChange={(e) => {
                  if (!a) return;
                  const checked = e.target.checked;
                  void w.run(async () => {
                    const r = await api.setBedrockConsent(
                      w.accessToken,
                      a.account_id,
                      checked,
                    );
                    w.setBedrockConsent({
                      authorized: r.bedrock_gmail_authorized,
                      notice: r.notice,
                    });
                  });
                }}
              />{" "}
              Allow AWS Bedrock to process Gmail content
            </label>
            {(locked || a?.provider !== "gmail") && (
              <p>
                {locked
                  ? "Consent cannot be changed while a workspace operation or stream is in progress."
                  : "Connect and select an active Gmail account to change AWS Bedrock consent."}
              </p>
            )}
          </section>
        </>
      ) : page === "Archived Workspaces" ? (
        <>
          <p>
            Archive the current account in Settings before restoring another
            workspace.
          </p>
          {!w.snapshots.length && <p>No archived workspaces yet.</p>}
          {w.snapshots
            .filter((s) => s.status !== "deleted")
            .map((s) => (
              <section key={s.snapshot_id}>
                <h3>{s.display_label}</h3>
                {s.email} · {new Date(s.created_at).toLocaleString()} ·{" "}
                {Math.ceil(s.size_bytes / 1024)} KB
                <p>
                  {s.status} · {s.progress_stage?.replaceAll("_", " ")}{" "}
                  {s.error_message}
                </p>
                <button
                  disabled={
                    locked ||
                    !!a ||
                    s.status !== "archived" ||
                    w.workspaceStatus?.operation_stage === "rollback_pending"
                  }
                  onClick={() => w.handleRestoreSnapshot(s)}
                >
                  Restore
                </button>
                <button
                  className="danger"
                  disabled={locked}
                  onClick={() => w.deleteArchive(s)}
                >
                  Delete permanently
                </button>
              </section>
            ))}
        </>
      ) : page === "My Tasks" || page === "Calendar" ? (
        <TasksPanel w={w} page={page} />
      ) : !a ? (
        <p>Select an active account in Settings.</p>
      ) : (
        <>
          <section>
            <div className="row">
              <Provider w={w} />
              <span>
                {cov
                  ? cov.processed +
                    " of " +
                    cov.available +
                    " indexed · " +
                    cov.pending +
                    " pending"
                  : "Coverage unavailable"}
              </span>
              <button
                disabled={locked || !!activeIndexJob || providerHealth?.ready === false}
                onClick={async () => {
                  set(true);
                  try {
                    await w.handleBackfillProvider();
                  } finally {
                    set(false);
                  }
                }}
              >
                {busy ? "Queueing index…" : activeIndexJob ? `Indexing ${activeIndexJob.progress}%…` : providerHealth?.ready === false ? providerHealth.status.replaceAll("_", " ") : "Index missing emails"}
              </button>
            </div>
            {providerHealth?.ready === false && (
              <div className="warn" role="alert">
                <strong>{p === "cognee" ? "Cognee" : "Mem0"}: {providerHealth.status.replaceAll("_", " ")}.</strong>{" "}
                {safeProviderMessage(typeof providerHealth.details?.error === "string" ? providerHealth.details.error : typeof providerHealth.details?.reason === "string" ? providerHealth.details.reason : `Provider readiness returned ${providerHealth.status}.`)}
                <button type="button" disabled={busy} onClick={() => void w.refreshProviderStatus()}>Check provider again</button>
              </div>
            )}
            {!providerHealth && (
              <div className="warn" role="alert">
                Provider readiness has not returned yet. Indexing remains available only if the backend accepts it.
                <button type="button" disabled={busy} onClick={() => void w.refreshProviderStatus()}>Check provider status</button>
              </div>
            )}
            {activeIndexJob && <p role="status">{activeIndexJob.status === "queued" ? "Indexing is queued" : "Indexing is running"} · {activeIndexJob.progress}% reported by the backend. You can continue using the app.</p>}
            {!activeIndexJob && failedIndexJob && <p className="warn" role="alert">Last {p} indexing job failed: {safeProviderMessage(failedIndexJob.error_summary || "The provider did not complete the job.")} You can retry after checking provider readiness.</p>}
          </section>
          {page === "Memory Explorer" ? (
            <Memory key={p} w={w} open={open} />
          ) : (
            <>
              <section>
                <h3>Inbox availability</h3>
                <p>{syncState}{w.schedulerStatus?.last_error ? ` · ${w.schedulerStatus.last_error}` : ""}</p>
                <p>{c?.emails_synced ?? "—"} emails fetched · {c ? `${c.progress_percent}% current fetch progress` : "Fetch progress unavailable"}</p>
                {c && <progress aria-label="Email fetching progress" value={c.progress_percent} max={100} />}
                <div style={{ display: "flex", flexWrap: "wrap", alignItems: "center", gap: "0.5rem", margin: "0.75rem 0" }}>
                  <label htmlFor="sync-window-select"><strong>Inbox sync window:</strong></label>
                  <select
                    id="sync-window-select"
                    disabled={locked || !w.activeAccountId}
                    value={c?.sync_window_days ?? "all"}
                    onChange={(e) => {
                      const val = e.target.value === "all" ? null : Number(e.target.value);
                      void w.run(async () => {
                        await api.setSyncWindow(w.accessToken, w.activeAccountId!, val);
                        await w.refreshInbox();
                      });
                    }}
                  >
                    <option value="10">Last 10 days</option>
                    <option value="20">Last 20 days</option>
                    <option value="30">Last 30 days</option>
                    <option value="90">Last 90 days</option>
                    <option value="all">Entire inbox (optional)</option>
                  </select>
                  <label htmlFor="memory-window-select"><strong>Cognee / Memory days:</strong></label>
                  <select
                    id="memory-window-select"
                    disabled={locked || !w.activeAccountId}
                    value={c?.memory_window_days === 0 ? "0" : (c?.memory_window_days ?? "all")}
                    onChange={(e) => {
                      const memVal = e.target.value === "all" ? null : Number(e.target.value);
                      void w.run(async () => {
                        await api.setSyncWindow(
                          w.accessToken,
                          w.activeAccountId!,
                          c?.sync_window_days ?? null,
                          memVal,
                        );
                        await w.refreshInbox();
                      });
                    }}
                  >
                    <option value="10">Last 10 days</option>
                    <option value="20">Last 20 days</option>
                    <option value="30">Last 30 days</option>
                    <option value="all">All synced emails</option>
                    <option value="0">Manual only (paused)</option>
                  </select>
                  <small>
                    {c?.sync_window_days
                      ? `Rolling ${c.sync_window_days}-day inbox window. Increasing days only fetches missing older days.`
                      : "Full inbox crawl. Choose a day limit to stop fetching old years; existing emails are kept."}
                  </small>
                </div>
                {authBlocked ? <button onClick={() => a && w.manage(a, "reconnect")}>Reconnect Gmail</button> : <>
                  {w.schedulerStatus?.paused ? <button disabled={locked} onClick={() => w.run(() => w.runSyncAction("resume"))}>Resume</button> : <button disabled={locked} onClick={() => w.run(() => w.runSyncAction("pause"))}>Pause</button>}
                  <button disabled={locked || w.syncInProgress} onClick={w.handleSyncNow}>Sync now</button>
                  {(w.schedulerStatus?.consecutive_failures || c?.failed_count || 0) > 0 && <button disabled={locked} onClick={() => w.run(() => w.runSyncAction("retry"))}>Retry failures</button>}
                </>}
                <button onClick={() => w.run(w.refreshInbox)}>Refresh</button>
              </section>
              {w.ingestionCoverage.filter((x) => ["cognee", "mem0"].includes(x.provider_name)).map((x) => (
                <section key={x.provider_name}>
                  <h3>
                    {x.provider_name} ·{" "}
                    {w.providersStatus?.memory[x.provider_name]?.status}
                  </h3>
                  {x.available > 0 && (
                    <progress
                      aria-label={x.provider_name}
                      value={x.processed}
                      max={x.available}
                    />
                  )}
                  <p>
                    {x.processed} indexed · {x.pending} pending ·{" "}
                    {x.failed_count ?? "—"} failed batches ·{" "}
                    {x.retried_count ?? "—"} retries ·{" "}
                    {x.artifacts_stored ?? "—"} artifacts
                  </p>
                </section>
              ))}
            </>
          )}
        </>
      )}
    </main>
  );
}
