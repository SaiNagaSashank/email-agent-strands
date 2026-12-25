import { lazy, Suspense } from "react";
import { useState, useEffect } from "react";
import { api } from "./api";
import {
  Inbox,
  Sparkles,
  Brain,
  Network,
  Archive,
  RefreshCw,
  Settings,
  Moon,
  Sun,
  ChevronsUpDown,
  PanelLeft,
  X,
  Menu,
  ListTodo,
  CalendarDays,
} from "lucide-react";
import { useWorkspace } from "./useWorkspace";
import { Mail, Avatar } from "./Mail";
import { Assistant } from "./Assistant";
import { Tools } from "./Tools";
const Visualizer = lazy(() => import("./Visualizer"));
const nav = [
  ["AI Assistant", Sparkles],
  ["My Tasks", ListTodo],
  ["Calendar", CalendarDays],
  ["Memory Explorer", Brain],
  ["Memory Visualizer", Network],
  ["Inbox", Inbox],
  ["Archived Workspaces", Archive],
  ["Synchronization", RefreshCw],
  ["Settings", Settings],
] as const;
export function App() {
  const [page, go] = useState("AI Assistant");
  const w = useWorkspace(page),
    a = w.activeAccount;
  const [compact, collapse] = useState(false),
    [drawer, toggle] = useState(false),
    [mode, dock] = useState(innerWidth >= 1200 ? "dock" : "off"),
    [dark, theme] = useState(localStorage.theme === "dark"),
    [focus, setFocus] = useState("");
  useEffect(() => {
    localStorage.theme = dark ? "dark" : "light";
    document.documentElement.dataset.theme = localStorage.theme;
  }, [dark]);
  useEffect(() => {
    setFocus("");
  }, [a?.account_id]);
  useEffect(() => {
    if (a) go("AI Assistant");
  }, [a?.account_id]);
  const open = (thread: string, email: string) => {
    const id =
      w.threads.find(
        (t) => t.thread_id === thread || t.external_thread_id === thread,
      )?.thread_id || thread;
    if (!id) {
      w.setErrorMsg("No thread reference available for this memory.");
      return;
    }
    go("Inbox");
    dock(innerWidth >= 1200 ? "dock" : "off");
    setFocus(email);
    void w.handleSelectThread(id);
  };
  const visit = (p: string) => {
    toggle(false);
    dock("off");
    go(p);
  };
  useEffect(() => {
    const mq = matchMedia("(max-width:1199px)");
    const change = () => {
      if (mq.matches) dock("off");
      else toggle(false);
    };
    mq.addEventListener("change", change);
    return () => mq.removeEventListener("change", change);
  }, []);
  const current = !a && page === "Inbox" ? "Settings" : page;
  const ws = w.workspaceStatus;
  const [setupInboxDays, setSetupInboxDays] = useState<string>("10");
  const [setupMemoryDays, setSetupMemoryDays] = useState<string>("10");
  const [setupSaving, setSetupSaving] = useState(false);
  return (
    <div
      className={
        "shell " + (compact ? "compact " : "") + (drawer ? "drawer" : "")
      }
    >
      {drawer && (
        <button
          className="shade"
          title="Dismiss navigation"
          onClick={() => toggle(false)}
        />
      )}
      <nav inert={w.modalOpen || !!w.archiveBusy || mode === "full"}>
        <header>
          <svg
            viewBox="0 0 36 36"
            className="logo"
            fill="none"
            strokeLinecap="round"
            strokeWidth="4"
          >
            {[0, 6, 12].map((n, i) => (
              <path
                key={n}
                transform={"translate(0 " + n + ")"}
                stroke={["#ebe6ff", "#b59aff", "#8a6aff"][i]}
                d="M4 16 C12 16 13 4 22 4 H32 L25 11"
              />
            ))}
          </svg>
          <span>Strands</span>
          <i />
          <button
            title="Collapse navigation"
            onClick={() =>
              innerWidth <= 960 ? toggle(false) : collapse(!compact)
            }
          >
            <PanelLeft />
          </button>
        </header>
        <button
          className="account"
          title="Manage accounts"
          onClick={() => visit("Settings")}
        >
          <Avatar name={a?.display_label || "User"} />
          <span>
            {a?.display_label || "Add account"}
            <small>
              {a?.provider === "gmail"
                ? "Gmail · Read only"
                : a
                  ? "Synthetic account"
                  : "Connect Gmail"}
            </small>
          </span>
          <ChevronsUpDown />
        </button>
        {nav.map(([name, Icon], i) => (
          <div key={name}>
            {[0, 6].includes(i) && (
              <div className="eyebrow">{i ? "Manage" : "Workspace"}</div>
            )}
            <button
              title={name}
              aria-current={
                (mode === "expanded" ? "AI Assistant" : current) === name
                  ? "page"
                  : undefined
              }
              onClick={() => visit(name)}
            >
              <Icon />
              <span>{name}</span>
            </button>
          </div>
        ))}
        <i />
        <button title="Change theme" onClick={() => theme(!dark)}>
          {dark ? <Sun /> : <Moon />}
          <span>{dark ? "Light mode" : "Dark mode"}</span>
        </button>
        {a && (
          <button
            className="sync"
            title="Synchronization status"
            onClick={() => visit("Synchronization")}
          >
            <RefreshCw className={w.syncInProgress && w.gmailAuthStatus === "active" ? "spin" : ""} />
            <span>
              {w.gmailNeedsReconnect
                ? "Authorization required"
                : w.schedulerStatus?.paused
                  ? "Sync paused"
                  : (w.schedulerStatus?.consecutive_failures || 0) > 0
                    ? "Retrying sync"
                    : w.syncInProgress
                      ? "Processing email sync"
                      : w.checkpoint?.coverage_label || "Automatic sync"}
              <small>{w.checkpoint ? `${w.checkpoint.emails_synced} emails fetched` : "Email count unavailable"}</small>
            </span>
          </button>
        )}
      </nav>
      <div className="stage" inert={w.modalOpen || !!w.archiveBusy || drawer}>
        <button
          title="Open navigation"
          className="mobile"
          onClick={() => {
            if (mode === "expanded") dock("off");
            toggle(true);
          }}
        >
          <Menu />
        </button>
        {w.errorMsg && (
          <div className="alert" role="alert">
            {w.errorMsg}
            {!w.user ? (
              <button type="button" onClick={w.retryStartup}>Retry startup</button>
            ) : w.activeAccount && w.errorMsg.startsWith("Account data could not be loaded:") ? (
              <button type="button" onClick={w.retryAccountLoad}>Retry account data</button>
            ) : null}
            <button title="Dismiss error" onClick={() => w.setErrorMsg(null)}>
              <X />
            </button>
          </div>
        )}
        {ws?.operation_error && (
          <div role="alert" className="warn">
            {ws.operation_stage?.replaceAll("_", " ")} · {ws.operation_error}
          </div>
        )}
        {w.loading ? (
          <div className="skeleton" />
        ) : (
          <div className="panes" key={a?.account_id || "empty"}>
            {!w.user ? (
              <section className="connect-splash" aria-live="polite">
                <div className="connect-splash-icon"><RefreshCw className={!w.errorMsg ? "spin" : ""} /></div>
                <p className="eyebrow">LOCAL WORKSPACE</p>
                <h1>{w.errorMsg ? "Workspace startup needs attention" : "Starting your workspace"}</h1>
                <p>{w.errorMsg ? "The application is available, but the account session could not be restored." : "Checking for an existing account session. The rest of the app is available while this completes."}</p>
              </section>
            ) : current === "AI Assistant" && !a ? (
              <div style={{ display: "flex", alignItems: "center", justifyContent: "center", minHeight: "70vh", width: "100%" }}>
              <section className="connect-splash" style={{ textAlign: "center", margin: "0 auto", display: "flex", flexDirection: "column", alignItems: "center" }}>
                <div className="connect-splash-icon"><Sparkles /></div>
                <p className="eyebrow">YOUR EMAIL WORKSPACE</p>
                <h1>Connect Gmail to get started</h1>
                <p>Connect a Gmail account to sync your inbox and use the assistant, tasks, and account memories.</p>
                {w.gmailConfigured === false && <p className="connect-config-error" role="alert">Gmail authorization is not configured on this backend. Check Settings &amp; Health.</p>}
                {w.gmailConfigured === null && <p className="connect-config-pending">Checking Gmail authorization availability…</p>}
                <div className="row" style={{ justifyContent: "center" }}>
                  <button className="primary" disabled={!w.accessToken || w.gmailConfigured === false || w.accountActionBusy} onClick={w.handleConnectGmail}>
                    {!w.accessToken ? "Preparing account…" : w.accountActionBusy ? "Starting connection…" : "Connect Gmail"}
                  </button>
                  <button onClick={() => visit("Settings")}>Manage accounts</button>
                </div>
              </section>
              </div>
            ) :
            current === "AI Assistant" && a ? (
              <div className="home scroll">
                <Assistant
                  w={w}
                  mode="home"
                  setMode={() => {}}
                  source={(s) => open(s.thread_id, s.email_id)}
                />
                <section className="recent">
                  <div className="row"><h2>Recent inbox</h2><i /><button onClick={() => visit("Inbox")}>Open inbox</button></div>
                  {w.threads.slice(0, 5).map((t) => (
                    <button className="recent-item" key={t.thread_id} onClick={() => open(t.thread_id, "")}>
                      <b>{t.subject || "(No subject)"}</b><span>{t.snippet || "Open this conversation"}</span><small>{t.participants?.join(", ") || "Email"}</small>
                    </button>
                  ))}
                  {!w.threads.length && <p>Recent email appears here after inbox synchronization.</p>}
                </section>
              </div>
            ) : current === "Memory Visualizer" && a ? (
              <Suspense fallback={<div className="skeleton" />}>
                <Visualizer
                  key={JSON.stringify([
                    a.user_id,
                    a.account_id,
                    a.active_memory_provider,
                    ws?.generation,
                  ])}
                  w={w}
                  open={open}
                />
              </Suspense>
            ) : current === "Inbox" && a ? (
              <Mail
                w={w}
                focus={focus}
                ask={() => {
                  dock("dock");
                  w.setChatInput(
                    "Summarize the email thread “" +
                      w.threadMessages[0].subject +
                      "” and cite the relevant messages.",
                  );
                }}
              />
            ) : (
              <Tools w={w} page={current} open={open} />
            )}
            {a && current !== "AI Assistant" && (
              <>
                <button
                  className="launch primary"
                  hidden={mode !== "off"}
                  onClick={() => dock("dock")}
                >
                  <Sparkles />
                  Ask Strands
                </button>
                <Assistant
                  w={w}
                  mode={mode}
                  setMode={dock}
                  source={(s) => open(s.thread_id, s.email_id)}
                />
              </>
            )}
          </div>
        )}
      </div>
      {w.dialogs}
      {w.activeAccount && w.checkpoint && w.checkpoint.setup_completed === false && (
        <div className="modal-backdrop">
          <div className="modal-card" role="dialog" aria-modal="true" aria-labelledby="sync-setup-title">
            <h3 id="sync-setup-title">Choose Sync &amp; Cognee Window</h3>
            <p>
              Connected <strong>{w.activeAccount.email || w.activeAccount.display_label}</strong>. Choose how many days
              of emails to sync &amp; display and how many days Cognee should index. You can expand these anytime without
              restarting from zero.
            </p>
            <div style={{ display: "flex", flexDirection: "column", gap: "0.75rem", margin: "1rem 0" }}>
              <label>
                <strong>Inbox days to sync &amp; display</strong>
                <select
                  value={setupInboxDays}
                  onChange={(e) => setSetupInboxDays(e.target.value)}
                  style={{ display: "block", width: "100%", marginTop: "0.25rem" }}
                >
                  <option value="10">Last 10 days (Recommended)</option>
                  <option value="20">Last 20 days</option>
                  <option value="30">Last 30 days</option>
                  <option value="90">Last 90 days</option>
                  <option value="all">Entire inbox</option>
                </select>
              </label>
              <label>
                <strong>Days for Cognee / Memory to index</strong>
                <select
                  value={setupMemoryDays}
                  onChange={(e) => setSetupMemoryDays(e.target.value)}
                  style={{ display: "block", width: "100%", marginTop: "0.25rem" }}
                >
                  <option value="10">Last 10 days (Recommended)</option>
                  <option value="20">Last 20 days</option>
                  <option value="30">Last 30 days</option>
                  <option value="all">All synced emails</option>
                  <option value="0">Manual only (paused)</option>
                </select>
              </label>
            </div>
            <div className="row" style={{ justifyContent: "flex-end", gap: "0.5rem" }}>
              <button
                type="button"
                disabled={setupSaving}
                onClick={() => {
                  setSetupSaving(true);
                  void w
                    .run(async () => {
                      await api.setSyncWindow(
                        w.accessToken,
                        w.activeAccountId!,
                        setupInboxDays === "all" ? null : Number(setupInboxDays),
                        setupMemoryDays === "all" ? null : Number(setupMemoryDays),
                        true,
                      );
                      await w.refreshInbox();
                    })
                    .finally(() => setSetupSaving(false));
                }}
              >
                {setupSaving ? "Starting..." : "Apply & Start Sync"}
              </button>
            </div>
          </div>
        </div>
      )}
      {w.archiveBusy && (
        <div className="modal-backdrop">
          <div className="modal-card" role="status">
            <RefreshCw className="spin" /> {w.archiveBusy} ·{" "}
            {ws?.operation_stage && !ws.operation_stage.endsWith("_failed") && ws.operation_stage !== "completed" && ws.operation_stage !== "idle"
              ? ws.operation_stage.replaceAll("_", " ")
              : "starting…"}
          </div>
        </div>
      )}
    </div>
  );
}
