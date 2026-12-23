import { lazy, Suspense } from "react";
import { useState, useEffect } from "react";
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
  const w = useWorkspace(),
    a = w.activeAccount;
  const [page, go] = useState("AI Assistant"),
    [compact, collapse] = useState(false),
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
              {a.provider === "gmail" && w.gmailAuthStatus !== "active"
                ? "Authorization required"
                : w.schedulerStatus?.paused
                  ? "Sync paused"
                  : (w.schedulerStatus?.consecutive_failures || 0) > 0
                    ? "Retrying sync"
                    : w.syncInProgress
                      ? "Processing email sync"
                      : w.checkpoint?.coverage_label || "Automatic sync"}
              <small>{w.checkpoint?.emails_synced ?? 0} emails fetched</small>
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
            {current === "AI Assistant" && a ? (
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
      {w.archiveBusy && (
        <div className="modal-backdrop">
          <div className="modal-card" role="status">
            <RefreshCw className="spin" /> {w.archiveBusy} ·{" "}
            {ws?.operation_stage?.replaceAll("_", " ")}
          </div>
        </div>
      )}
    </div>
  );
}
