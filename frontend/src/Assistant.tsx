import { useState, useRef, useEffect } from "react";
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
  ListChecks,
  MessagesSquare,
  TextQuote,
} from "lucide-react";
import { safe } from "./Mail";
import type { Workspace } from "./useWorkspace";
import { api } from "./api";
import type { SourceReference } from "./types";
function progress(stage: string | null) {
  if (!stage) return "";
  if (stage.includes("memory") || stage.includes("memories"))
    return "Retrieving relevant memories";
  if (stage.includes("search")) return "Searching your inbox";
  if (stage.startsWith("tool_execution")) return "Using a tool";
  if (stage.includes("stream") || stage.includes("generat"))
    return "Generating response";
  return "Processing your request";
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
    [pending, wait] = useState(false);
  const end = useRef<HTMLDivElement>(null);
  useEffect(() => {
    end.current?.scrollIntoView({ block: "nearest" });
  }, [w.streamingText, w.chatMessages, mode]);
  const busy = !!w.streamAbort || pending;
  const choose = (id?: string) =>
    w.run(async () => {
      const rev = w.epoch.current;
      wait(true);
      try {
        const session =
          id ||
          (
            await api.createSession(
              w.accessToken,
              w.activeAccountId!,
              "Inbox assistant",
            )
          ).session_id;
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
    <aside className={"assistant " + mode}>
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
          {w.sessions.map((s) => (
            <button
              key={s.session_id}
              className="source"
              onClick={() => choose(s.session_id)}
            >
              {s.title} · {new Date(s.created_at).toLocaleString()}
            </button>
          ))}
        </div>
      ) : (
        <>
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
                  {[
                    "Summarize this thread",
                    "Find my action items",
                    "Catch me up on recent emails",
                  ].map((label, i) => {
                    const Icon = [TextQuote, ListChecks, MessagesSquare][i];
                    return (
                      <button
                        className="prompt"
                        key={label}
                        onClick={() =>
                          w.setChatInput(
                            i === 0 && w.threadMessages.length
                              ? label + ": " + w.threadMessages[0].subject
                              : label,
                          )
                        }
                      >
                        <Icon />
                        {label}
                        <ArrowUpRight />
                      </button>
                    );
                  })}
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
                  <small role="status">{progress(w.streamingStage)}</small>
                  {reply(w.streamingText)}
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
                  if (!busy && w.activeSessionId)
                    e.currentTarget.form?.requestSubmit();
                }
              }}
            />
            <div className="row">
              <small>
                {w.providersStatus?.agent.mode === "live"
                  ? "Live"
                  : w.providersStatus?.agent.mode === "mock"
                    ? "Simulated"
                    : "Unavailable"}{" "}
                ·{" "}
                {w.activeAccount?.active_memory_provider
                  .replace("mock_", "")
                  .replace("cognee", "Cognee")
                  .replace("mem0", "Mem0")}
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
              ) : w.activeSessionId ? (
                <button
                  className="primary"
                  disabled={busy || !w.chatInput.trim()}
                  title="Send"
                >
                  <ArrowUp />
                </button>
              ) : (
                <button type="button" disabled={busy} onClick={() => choose()}>
                  Start chat
                </button>
              )}
            </div>
          </form>
        </>
      )}
    </aside>
  );
}
