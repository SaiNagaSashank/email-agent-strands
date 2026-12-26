import { useState, useRef, useEffect, Fragment } from "react";
import Markdown from "react-markdown";
import {
  ArrowUp,
  ArrowUpRight,
  History,
  Maximize2,
  Minimize2,
  Plus,
  Square,
  X,
  Mail,
  Sparkles,
  Search,
  Pencil,
  Trash2,
  Loader2,
} from "lucide-react";
import { safe } from "./Mail";
import type { Workspace } from "./useWorkspace";
import { api } from "./api";
import type { SourceReference } from "./types";
function progress(stage: string | null) {
  if (!stage || stage === "accepted") return "Thinking…";
  if (stage.includes("skipped_busy"))
    return "Memory busy — continuing with inbox & model…";
  if (stage.includes("memory") || stage.includes("memories"))
    return "Checking saved memories…";
  if (stage.includes("search")) return "Searching your inbox…";
  if (stage.startsWith("tool_execution")) return "Using a tool…";
  if (stage.includes("llm_inference")) return "Generating answer…";
  if (stage.includes("stream") || stage.includes("generat"))
    return "Streaming response…";
  return "Processing your request…";
}
function sessionDay(value: string) {
  const date = new Date(value);
  const today = new Date();
  if (date.toDateString() === today.toDateString()) return "Today";
  if (date.toDateString() === new Date(today.getTime() - 86400000).toDateString()) return "Yesterday";
  return date.toLocaleDateString(undefined, { month: "long", year: "numeric" });
}
export function Assistant({
  w,
  mode,
  setMode,
  source,
}: {
  w: Workspace;
  mode: string;
  setMode: (m: string) => void;
  source: (s: SourceReference) => void;
}) {
  const [history, toggle] = useState(false),
    [pending, wait] = useState(false),
    [query, setQuery] = useState("");
  const end = useRef<HTMLDivElement>(null);
  useEffect(() => {
    end.current?.scrollIntoView({ block: "nearest" });
  }, [w.streamingText, w.streamingStage, w.chatMessages, mode]);
  const busy = !!w.streamAbort || pending;
  const visibleSessions = w.sessions.filter((s) => s.title.toLowerCase().includes(query.toLowerCase()));
  const choose = (id?: string) =>
    w.run(async () => {
      const rev = w.epoch.current;
      wait(true);
      try {
        if (!id) {
          w.setActiveSessionId(null);
          w.setChatMessages([]);
          w.setChatInput("");
          toggle(false);
          return;
        }
        const session = id;
        const rows = await api.listSessionMessages(
          w.accessToken,
          w.activeAccountId!,
          session,
        );
        const sessions = await api.listSessions(
          w.accessToken,
          w.activeAccountId!,
        );
        if (rev !== w.epoch.current) return;
        w.setSessions(sessions);
        w.setActiveSessionId(session);
        w.setChatMessages(rows);
        toggle(false);
        w.setChatInput("");
      } finally {
        wait(false);
      }
    });
  const cards = (refs?: SourceReference[]) =>
    refs?.map((s, i) => (
      <button className="source" key={i} onClick={() => source(s)}>
        <Mail />
        {s.subject || s.email_id}
        <ArrowUpRight />
      </button>
    ));
  const reply = (value: string) => (
    <Markdown
      components={{
        img: () => null,
        a: ({ href, children }) => (
          <a href={safe(href || "")} target="_blank" rel="noopener noreferrer">
            {children}
          </a>
        ),
      }}
    >
      {value}
    </Markdown>
  );
  const [width, setWidth] = useState(0);
  const resize = (x: number) => {
    const size = Math.round(Math.max(300, Math.min(innerWidth * 0.45, x)));
    setWidth(size);
    document.documentElement.style.setProperty("--dock", size + "px");
  };
  return (
    <aside className={"assistant " + (mode === "home" ? "home-chat" : mode)}>
      <div
        className="grip"
        role="separator"
        aria-valuenow={
          width || Math.round(Math.min(420, Math.max(304, innerWidth * 0.24)))
        }
        aria-valuemin={300}
        aria-valuemax={Math.max(420, Math.ceil(innerWidth * 0.45))}
        aria-label="Assistant width"
        aria-orientation="vertical"
        tabIndex={0}
        onKeyDown={(e) => {
          if (["ArrowLeft", "ArrowRight"].includes(e.key))
            resize(
              e.currentTarget.parentElement!.offsetWidth +
                (e.key === "ArrowLeft" ? 20 : -20),
            );
        }}
        onPointerDown={(e) => e.currentTarget.setPointerCapture(e.pointerId)}
        onPointerMove={(e) => {
          if (e.currentTarget.hasPointerCapture(e.pointerId))
            resize(innerWidth - e.clientX);
        }}
      />
      <header>
        <Sparkles /> <strong>AI Assistant</strong>
        <i />
        <button
          title="Conversation history"
          disabled={busy}
          onClick={() => toggle(!history)}
        >
          <History />
        </button>
        <button
          disabled={busy}
          title="New conversation"
          onClick={() => choose()}
        >
          <Plus />
        </button>
        <button
          title="Toggle full screen"
          onClick={() => setMode(mode === "full" ? "dock" : "full")}
        >
          {mode === "full" ? <Minimize2 /> : <Maximize2 />}
        </button>
        <button title="Close assistant" onClick={() => setMode("off")}>
          <X />
        </button>
      </header>
      {history ? (
        <div className="scroll">
          <input aria-label="Search conversations" placeholder="Search conversations" value={query} onChange={(e) => setQuery(e.target.value)} />
          {visibleSessions.map((s, index) => (
            <Fragment key={s.session_id}>
            {(index === 0 || sessionDay(visibleSessions[index - 1].created_at) !== sessionDay(s.created_at)) && <h3>{sessionDay(s.created_at)}</h3>}
            <div className="history-row" key={s.session_id}>
            <button
              className="source"
              onClick={() => choose(s.session_id)}
            >
              {s.title} · {new Date(s.created_at).toLocaleString()}
            </button>
            <button title="Rename conversation" onClick={async () => { const title = prompt("Rename conversation", s.title)?.trim(); if (title) { const updated = await api.renameSession(w.accessToken,w.activeAccountId!,s.session_id,title); w.setSessions(w.sessions.map(row => row.session_id === s.session_id ? updated : row)); } }}><Pencil /></button>
            <button title="Delete conversation" onClick={async () => { if (confirm(`Delete this conversation?`)) { await api.deleteSession(w.accessToken,w.activeAccountId!,s.session_id); w.setSessions(w.sessions.filter(row => row.session_id !== s.session_id)); if (w.activeSessionId === s.session_id) { w.setActiveSessionId(null); w.setChatMessages([]); } } }}><Trash2 /></button>
            </div>
            </Fragment>
          ))}
        </div>
      ) : (
        <>
          {w.activeAccount && (() => {
            const chk = w.checkpoint;
            const activeProv = w.activeAccount.active_memory_provider;
            const cov = w.ingestionCoverage.find((x) => x.provider_name === activeProv);
            const syncing = !!chk && chk.stage !== "completed" && chk.stage !== "idle" && !chk.paused;
            const indexing = !!cov && cov.pending > 0 && (w.providersStatus?.memory[activeProv]?.status === "busy" || cov.processed > 0);
            if (!syncing && !indexing) return null;
            return (
              <div
                role="status"
                style={{
                  margin: "0 1.25rem 0.5rem",
                  padding: "0.6rem 0.9rem",
                  borderRadius: "10px",
                  border: "1px solid var(--line)",
                  background: "var(--soft)",
                  color: "var(--ink)",
                  fontSize: "0.85rem",
                  display: "flex",
                  flexDirection: "column",
                  gap: "0.35rem",
                }}
              >
                <div style={{ display: "flex", justifyContent: "space-between", gap: "0.5rem", flexWrap: "wrap" }}>
                  <strong>
                    {syncing
                      ? `Background sync: ${chk.emails_synced} fetched (${chk.sync_window_days ? `last ${chk.sync_window_days} days` : "entire inbox"}) · ${chk.progress_percent}%`
                      : "Inbox up to date"}
                  </strong>
                  <span>You can keep chatting with existing emails while background work runs.</span>
                </div>
                {syncing && <progress aria-label="Sync progress" value={chk.progress_percent} max={100} style={{ width: "100%", height: "6px", accentColor: "var(--accent)" }} />}
                {indexing && cov && (
                  <>
                    <div style={{ display: "flex", justifyContent: "space-between", gap: "0.5rem", flexWrap: "wrap", color: "var(--muted)" }}>
                      <span>{activeProv} indexing: {cov.processed} / {cov.available} indexed ({cov.pending} pending)</span>
                      <span>{w.providersStatus?.memory[activeProv]?.status ?? "active"}</span>
                    </div>
                    <progress aria-label="Indexing progress" value={cov.processed} max={Math.max(1, cov.available)} style={{ width: "100%", height: "6px", accentColor: "var(--accent)" }} />
                  </>
                )}
              </div>
            );
          })()}
          <div className="scroll">
            <div className="chat">
              {!w.chatMessages.length && (
                <div className="welcome">
                  <svg
                    className="waves"
                    viewBox="0 0 360 140"
                    aria-hidden="true"
                    preserveAspectRatio="none"
                  >
                    {Array.from({ length: 32 }, (_, i) => (
                      <path
                        key={i}
                        d={
                          "M-10 " +
                          (25 + i * 2) +
                          " C110 " +
                          (190 - i * 4) +
                          " 210 " +
                          (-70 + i * 6) +
                          " 370 " +
                          (76 - i * 1.5)
                        }
                        fill="none"
                        stroke="currentColor"
                        opacity=".24"
                        strokeWidth=".8"
                      />
                    ))}
                  </svg>
                  <span className="orb">
                    <Sparkles />
                  </span>
                  <h2>How can I help?</h2>
                  <p>Ask about your emails, threads or saved memories.</p>
                </div>
              )}
              {w.chatMessages.map((m) => (
                <div className={"bubble " + m.role} key={m.message_id}>
                  {m.role === "user" ? m.content : reply(m.content)}
                  {cards(m.metadata?.sources)}
                </div>
              ))}
              {w.streamingText !== null && (
                <div className="bubble">
                  <small
                    role="status"
                    style={{ display: "inline-flex", alignItems: "center", gap: "0.4rem", opacity: 0.85 }}
                  >
                    {!w.streamingText && <Loader2 size={14} className="spin" />}
                    {progress(w.streamingStage)}
                  </small>
                  {w.streamingText ? reply(w.streamingText) : null}
                  {cards(w.streamingSources)}
                </div>
              )}
              <div ref={end} />
            </div>
          </div>
          <form className="compose" onSubmit={w.handleSendChat}>
            {w.retry && !busy && (
              <button type="button" onClick={() => w.setChatInput(w.retry)}>
                Restore prompt to retry
              </button>
            )}
            <textarea
              aria-label="Ask assistant"
              placeholder="Ask Strands anything…"
              value={w.chatInput}
              onChange={(e) => w.setChatInput(e.target.value)}
              onKeyDown={(e) => {
                if (
                  e.key === "Enter" &&
                  !e.shiftKey &&
                  !e.nativeEvent.isComposing
                ) {
                  e.preventDefault();
                  if (!busy)
                    e.currentTarget.form?.requestSubmit();
                }
              }}
            />
            <div className="row">
              <small>
                {w.providersStatus?.agent.mode === "live" ? "Live" : "Unavailable"}{" "}
                ·{" "}
                {w.activeAccount?.active_memory_provider === "cognee" ? "Cognee" : w.activeAccount?.active_memory_provider === "mem0" ? "Mem0" : "No live memory provider selected"}
              </small>
              <i />
              {w.streamAbort ? (
                <button
                  type="button"
                  title="Stop generation"
                  onClick={() => w.streamAbort?.abort()}
                >
                  <Square />
                </button>
              ) : (
                <button
                  className="primary"
                  disabled={busy || !w.chatInput.trim()}
                  title="Send"
                >
                  <ArrowUp />
                </button>
              )}
            </div>
          </form>
        </>
      )}
    </aside>
  );
}
