import { useState, useMemo, useEffect, useRef } from "react";
import DOMPurify from "dompurify";
import {
  Search,
  Paperclip,
  ChevronLeft,
  ChevronRight,
  SlidersHorizontal,
  FileText,
  RefreshCw,
  Sparkles,
  Inbox,
  Expand,
  Shrink,
} from "lucide-react";
import type { Workspace } from "./useWorkspace";
import { api } from "./api";
import type { EmailMessage } from "./types";
export const nameOf = (s: string) =>
  s.split("<")[0].trim().replaceAll('"', "") || s;
export function Avatar({ name }: { name: string }) {
  const n = nameOf(name).split("@")[0];
  return (
    <span
      className={
        "avatar c" + ([...n].reduce((a, c) => a + c.charCodeAt(0), 0) % 6)
      }
    >
      {n
        .split(/[ ._-]+/)
        .slice(0, 2)
        .map((x) => x[0])
        .join("")
        .toUpperCase()}
    </span>
  );
}
export function safe(h: string) {
  try {
    const u = new URL(h);
    return ["https:", "http:"].includes(u.protocol) &&
      !u.username &&
      !u.password
      ? u.href
      : undefined;
  } catch {
    return;
  }
}
function Plain({ text }: { text: string }) {
  return (
    <div className="plain">
      {text.split(/(https?:\/\/[^\s<>]+)/gi).map((x, i) =>
        i % 2 && safe(x) ? (
          <a key={i} href={safe(x)} rel="noopener noreferrer" target="_blank">
            {x}
          </a>
        ) : (
          x
        ),
      )}
    </div>
  );
}
function Body({ msg }: { msg: EmailMessage }) {
  const [images, show] = useState(false);
  const html = useMemo(() => {
    if (!msg.body_html) return;
    const fragment = DOMPurify.sanitize(msg.body_html, {
      RETURN_DOM_FRAGMENT: true,
      ALLOWED_TAGS:
        "div p br span strong em b i u s h1 h2 h3 h4 hr ol ul li table thead tbody tr td th img a pre code blockquote".split(
          " ",
        ),
      ALLOWED_ATTR: ["href", "alt", "src", "colspan", "rowspan"],
      ALLOW_DATA_ATTR: false,
    });
    if (!fragment) return;
    let remote = false;
    fragment.querySelectorAll("img").forEach((img) => {
      const url = img.getAttribute("src") || "";
      if (/^data:image\/(png|jpe?g|gif|webp);base64,/i.test(url)) return;
      if (safe(url)) {
        remote = true;
        if (images) {
          img.referrerPolicy = "no-referrer";
          return;
        }
      }
      img.replaceWith(img.alt || "");
    });
    fragment.querySelectorAll("a").forEach((a) => {
      const url = safe(a.getAttribute("href") || "");
      if (!url) {
        a.removeAttribute("href");
        return;
      }
      a.href = url;
      a.target = "_blank";
      a.rel = "noopener noreferrer";
    });
    fragment.querySelectorAll("blockquote").forEach((q) => {
      const d = fragment.ownerDocument.createElement("details");
      d.innerHTML = "<summary>Quoted message</summary>";
      q.replaceWith(d);
      d.append(q);
    });
    const box = document.createElement("template");
    box.content.append(fragment);
    return {
      remote,
      src:
        "<meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'; img-src data: " +
        (images ? "https: http:" : "") +
        '"><meta name="referrer" content="no-referrer"><style>body{margin:0;font:15px/1.65 system-ui;color:#24263b;background:white;overflow-wrap:anywhere}img,table{max-width:100%!important;height:auto}table{table-layout:fixed;width:100%}pre{white-space:pre-wrap}blockquote{margin:8px}</style>' +
        box.innerHTML,
    };
  }, [msg.body_html, images]);
  if (html)
    return (
      <>
        {html.remote && !images && (
          <button onClick={() => show(true)}>Load external images</button>
        )}
        <iframe
          title="Email content"
          sandbox="allow-popups allow-popups-to-escape-sandbox"
          referrerPolicy="no-referrer"
          srcDoc={html.src}
        />
      </>
    );
  const split = msg.body_text.search(
    /^(?:>|On .+wrote:|-----Original Message-----)/im,
  );
  return split < 0 ? (
    <Plain text={msg.body_text} />
  ) : (
    <>
      <Plain text={msg.body_text.slice(0, split)} />
      <details>
        <summary>Quoted message</summary>
        <Plain text={msg.body_text.slice(split)} />
      </details>
    </>
  );
}
function Message({ msg, w }: { msg: EmailMessage; w: Workspace }) {
  const [preview, set] = useState("");
  return (
    <article id={"mail-" + msg.email_id}>
      <div className="row sender">
        <Avatar name={msg.sender} />
        <div className="grow">
          <strong title={msg.sender}>{nameOf(msg.sender)}</strong>
          <details>
            <summary>To {msg.recipients.join(", ")}</summary>From {msg.sender}
          </details>
        </div>
        <small>
          {new Date(msg.sent_at).toLocaleString(undefined, {
            month: "short",
            day: "numeric",
            hour: "numeric",
            minute: "2-digit",
          })}
        </small>
      </div>
      <Body msg={msg} />
      {!!msg.attachments?.length && (
        <footer>
          <h4>
            <Paperclip />
            {msg.attachments.length} attachment
            {msg.attachments.length > 1 ? "s" : ""}
          </h4>
          {msg.attachments.map((a) => (
            <button
              key={a.attachment_id}
              className="file"
              onClick={() =>
                w.run(async () =>
                  set(
                    (
                      await api.getAttachmentPreview(
                        w.accessToken,
                        w.activeAccountId!,
                        a.attachment_id,
                      )
                    ).preview_text,
                  ),
                )
              }
            >
              <FileText />
              <span>
                {a.filename}
                <small>{Math.ceil(a.size_bytes / 1024)} KB · Preview</small>
              </span>
            </button>
          ))}
          {preview && <pre>{preview}</pre>}
        </footer>
      )}
    </article>
  );
}
export function Mail({
  w,
  ask,
  focus,
}: {
  w: Workspace;
  ask: () => void;
  focus: string;
}) {
  const [q, setQ] = useState(""),
    [filter, setFilter] = useState("All"),
    [hits, setHits] = useState<EmailMessage[] | null>(null),
    [page, setPage] = useState(0),
    [wide, setWide] = useState(false),
    [phone, setPhone] = useState(false),
    [busy, setBusy] = useState(false);
  const reader = useRef<HTMLDivElement>(null);
  useEffect(() => {
    if (focus) setPhone(true);
    reader.current?.scrollTo(0, 0);
    if (focus)
      document
        .getElementById(
          "mail-" +
            (w.threadMessages.find((m) => m.external_message_id === focus)
              ?.email_id || focus),
        )
        ?.scrollIntoView({ block: "start" });
  }, [focus, w.threadMessages]);
  useEffect(() => {
    let alive = true;
    setPage(0);
    setHits(null);
    if (!q.trim() && filter === "All") {
      setBusy(false);
      return;
    }
    setBusy(true);
    const t = setTimeout(
      () =>
        api
          .searchMessages(w.accessToken, w.activeAccountId!, q.trim(), filter)
          .then((x) => {
            if (alive) setHits(x);
          })
          .catch((e) => {
            if (alive) {
              w.setErrorMsg(e.message);

            }
          })
          .finally(() => {
            if (alive) setBusy(false);
          }),
      300,
    );
    return () => {
      alive = false;
      clearTimeout(t);
    };
  }, [q, filter, w.activeAccountId, w.accessToken]);
  const results = hits?.filter(
    (m) =>
      filter === "All" ||
      (filter === "Unread" ? m.is_unread : m.has_attachments),
  );
  const threads = results
    ? Array.from(new Set(results.map((m) => m.thread_id))).map((id) => {
        const m = results.find((x) => x.thread_id === id)!;
        return (
          w.threads.find((t) => t.thread_id === id) ?? {
            thread_id: id,
            subject: m.subject,
            participants: [m.sender],
            last_message_at: m.sent_at,
            message_count: 1,
            snippet: m.snippet,
          }
        );
      })
    : w.threads;
  useEffect(() => {
    if (page * 30 >= threads.length) setPage(0);
  }, [threads.length, page]);
  const idx = threads.findIndex((t) => t.thread_id === w.selectedThreadId);
  const open = (i: number) => {
    setPhone(true);
    setPage(Math.floor(i / 30));
    void w.handleSelectThread(threads[i].thread_id);
  };
  return (
    <div className={"mail " + (wide ? "wide " : "") + (phone ? "reading" : "")}>
      <section className="list">
        <header>
          <h1>Inbox</h1>
          <span className="count">{results || w.threadsLoaded ? threads.length : "—"}</span>
          <i />
          {w.gmailNeedsReconnect ? (
            <button onClick={w.reconnectGmail}>Reconnect Gmail</button>
          ) : (
            <button title="Sync now" disabled={w.syncInProgress} onClick={w.handleSyncNow}>
              <RefreshCw className={w.syncInProgress ? "spin" : ""} />
            </button>
          )}
        </header>
        {w.accountErrors.Inbox && <p role="status">
          {w.threadsLoaded ? "Showing previously loaded emails." : "Inbox could not be loaded."}{" "}
          <button onClick={() => void w.refreshInbox()}>Retry inbox</button>
        </p>}
        <div className="search">
          <Search />
          <input
            type="search"
            placeholder="Search emails"
            aria-label="Search emails"
            value={q}
            onChange={(e) => setQ(e.target.value)}
          />
          <label title="Filter messages">
            <SlidersHorizontal />
            <select
              aria-label="Filter messages"
              value={filter}
              onChange={(e) => setFilter(e.target.value)}
            >
              {["All", "Unread", "Attachments"].map((f) => (
                <option key={f}>{f}</option>
              ))}
            </select>
          </label>
        </div>
        <div className="row eyebrow">
          {filter === "All"
            ? q
              ? "Search results"
              : "All conversations"
            : filter}
          <i />
          {!results && w.moreThreads && (page + 1) * 30 >= threads.length && (
            <button disabled={w.loadingMoreThreads} onClick={() => void w.loadMoreThreads()}>
              {w.loadingMoreThreads ? "Loading..." : "Load older emails"}
            </button>
          )}
          {threads.length > 30 && (
            <>
              <button
                disabled={!page}
                title="Previous page"
                onClick={() => setPage(page - 1)}
              >
                <ChevronLeft />
              </button>
              {page + 1}
              <button
                disabled={(page + 1) * 30 >= threads.length}
                title="Next page"
                onClick={() => setPage(page + 1)}
              >
                <ChevronRight />
              </button>
            </>
          )}
        </div>
        <div className="scroll">
          {busy ? (
            <div className="skeleton" />
          ) : (
            threads.slice(page * 30, page * 30 + 30).map((t, j) => {
              const info = [...w.threadMessages, ...(results || [])].filter(
                (m) => m.thread_id === t.thread_id,
              );
              const sender = info[0]?.sender || t.participants[0] || "Unknown";
              return (
                <button
                  className="thread"
                  key={t.thread_id}
                  aria-pressed={idx === page * 30 + j}
                  onClick={() => open(page * 30 + j)}
                >
                  <Avatar name={sender} />
                  <span className="grow">
                    <span className="row">
                      <b>{nameOf(sender)}</b>
                      {info.some((m) => m.is_unread) && (
                        <em aria-label="Unread" />
                      )}
                      <i />
                      <small>
                        {new Date(t.last_message_at).toLocaleDateString(
                          undefined,
                          { month: "short", day: "numeric" },
                        )}
                      </small>
                    </span>
                    <span className="row">
                      <strong>{t.subject || "(No subject)"}</strong>
                      {info.some((m) => m.has_attachments) && <Paperclip />}
                      {t.message_count > 1 && (
                        <small className="count">{t.message_count}</small>
                      )}
                    </span>
                    <small>{t.snippet}</small>
                  </span>
                </button>
              );
            })
          )}
          {!busy && !threads.length && (
            <div className="empty">
              <Inbox />
              {hits
                ? "No matching emails"
                : "No mail yet. Sync your inbox to begin."}
            </div>
          )}
        </div>
      </section>
      <section className="reader">
        <header>
          <button
            className="back"
            title="Back to inbox"
            onClick={() => {
              setPhone(false);
              setWide(false);
            }}
          >
            <ChevronLeft />
          </button>
          <button
            className="accent"
            disabled={!w.threadMessages.length}
            onClick={ask}
          >
            <Sparkles />
            Summarize
          </button>
          <i />
          <button
            title="Previous conversation"
            disabled={idx <= 0}
            onClick={() => open(idx - 1)}
          >
            <ChevronLeft />
          </button>
          <button
            title="Next conversation"
            disabled={idx < 0 || idx + 1 >= threads.length}
            onClick={() => open(idx + 1)}
          >
            <ChevronRight />
          </button>
          <button title="Toggle reading width" onClick={() => setWide(!wide)}>
            {wide ? <Shrink /> : <Expand />}
          </button>
        </header>
        <div className="scroll" ref={reader}>
          {w.reading ? (
            <div className="skeleton" />
          ) : w.threadMessages.length ? (
            <>
              <h2>{w.threadMessages[0].subject || "(No subject)"}</h2>
              {w.threadMessages.map((m) => (
                <Message key={m.email_id} msg={m} w={w} />
              ))}
            </>
          ) : (
            <div className="empty">
              <Inbox />
              Select a conversation
            </div>
          )}
        </div>
      </section>
    </div>
  );
}
