import { useEffect, useMemo, useRef, useState } from "react";
import {
  Network,
  Maximize2,
  Minimize2,
  ChartScatter,
  RefreshCw,
  Shapes,
  ChevronRight,
  Mail,
  X,
  Layers,
} from "lucide-react";
import { api } from "./api";
import type { MemoryItem } from "./types";
import type { Workspace } from "./useWorkspace";
import { Provider } from "./Tools";
import { MemoryCanvas } from "./MemoryCanvas";
import "./visualizer.css";
const modes = [
  ["Memory Map", Shapes],
  ["Detailed Knowledge Graph", Network],
  ["Vector Space", ChartScatter],
] as const;
function field(m: MemoryItem, k: string) {
  const value = m.metadata[k];
  return typeof value === "string" ? value.trim() : "";
}
function excerpt(m: MemoryItem) {
  const text = m.content.trim();
  return (
    (text === "[Cognee source record]" ? field(m, "subject") : text).slice(
      0,
      180,
    ) || "Preview unavailable"
  );
}
function groupBy(rows: MemoryItem[], key: string) {
  const groups = new Map<string, MemoryItem[]>();
  for (const m of rows) {
    const label =
      key === "sender"
        ? field(m, "sender")
        : key === "tag"
          ? m.tags[0]?.trim()
          : field(m, "category");
    const name = label || "No " + key;
    if (!groups.has(name)) groups.set(name, []);
    groups.get(name)!.push(m);
  }
  return [...groups].sort(
    (a, b) => b[1].length - a[1].length || a[0].localeCompare(b[0]),
  );
}
function Inspector({
  item,
  close,
  open,
}: {
  item: MemoryItem;
  close: () => void;
  open: (t: string, e: string) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  useEffect(() => {
    const el = dialog.current!;
    el.showModal();
    return () => el.close();
  }, []);
  const thread = field(item, "thread_id"),
    email = field(item, "email_id") || field(item, "source_id");
  return (
    <dialog
      className="inspect"
      aria-label="Memory details"
      ref={dialog}
      onCancel={close}
    >
      <div className="row">
        <Layers />
        <strong>Memory details</strong>
        <i />
        <button title="Close details" onClick={close}>
          <X />
        </button>
      </div>
      <h2>{field(item, "subject") || "Saved memory"}</h2>
      <small>
        {item.provider_name} · {new Date(item.updated_at).toLocaleString()}
      </small>
      <p>{item.content}</p>
      {item.tags.length > 0 && <p>Tags · {item.tags.join(", ")}</p>}
      <small>Memory ID · {item.memory_id}</small>
      {thread && email ? (
        <button className="source" onClick={() => open(thread, email)}>
          <Mail />
          Open source email & attachments
          <ChevronRight />
        </button>
      ) : (
        <p>No linked email available.</p>
      )}
    </dialog>
  );
}
export default function Visualizer({
  w,
  open,
}: {
  w: Workspace;
  open: (t: string, e: string) => void;
}) {
  const account = w.activeAccount!,
    provider = account.active_memory_provider;
  const [mode, view] = useState(0),
    [full, expand] = useState(false),
    [rows, set] = useState<MemoryItem[]>(),
    [error, fail] = useState(""),
    [revision, reload] = useState(0),
    [key, group] = useState(""),
    [selected, choose] = useState<number>(),
    [item, inspect] = useState<MemoryItem>();
  const root = useRef<HTMLElement>(null);
  useEffect(() => {
    const el = root.current!;
    function changed() {
      expand(document.fullscreenElement === el);
    }
    document.addEventListener("fullscreenchange", changed);
    return () => document.removeEventListener("fullscreenchange", changed);
  }, []);
  useEffect(() => {
    const request = new AbortController();
    if (!["cognee", "mem0"].includes(provider)) {
      fail("No live memory provider is selected for this account. Choose Cognee or Mem0.");
      return () => request.abort();
    }
    const timer = setTimeout(async () => {
      try {
        const result = await api.listMemoryItems(
          w.accessToken,
          account.account_id,
          provider,
          request.signal,
        );
        if (request.signal.aborted) return;
        if (
          result.some(
            (m) =>
              m.user_id !== account.user_id ||
              m.account_id !== account.account_id ||
              m.provider_name !== provider,
          )
        )
          throw Error("Unexpected memory scope in response.");
        set(result);
      } catch (e) {
        if (!request.signal.aborted)
          fail(e instanceof Error ? e.message : "Could not load scoped memories.");
      }
    }, 0);
    return () => {
      clearTimeout(timer);
      request.abort();
    };
  }, [revision, account.account_id, account.user_id, provider, w.accessToken]);
  const hasCategories = rows?.some((m) => field(m, "category"));
  const dimension =
    key ||
    (hasCategories
      ? "category"
      : rows?.some((m) => field(m, "sender"))
        ? "sender"
        : "tag");
  const groups = useMemo(
    () => groupBy(rows || [], dimension),
    [rows, dimension],
  );
  const current = selected === undefined ? undefined : groups[selected];
  const back = () => {
    choose(undefined);
    inspect(undefined);
  };
  const refresh = () => {
    back();
    fail("");
    set(undefined);
    group("");
    reload(revision + 1);
  };
  const cognee = provider === "cognee";
  return (
    <main ref={root} className="visualizer">
      <div className="maphead row">
        <h1>Memory Visualizer</h1>
        <i />
        <Provider w={w} />
        <button
          title="Refresh memories"
          disabled={!rows && !error}
          onClick={refresh}
        >
          <RefreshCw />
        </button>
        <button
          title={full ? "Exit full screen" : "Explore full screen"}
          onClick={() =>
            w.run(() =>
              full
                ? document.exitFullscreen()
                : root.current!.requestFullscreen(),
            )
          }
        >
          {full ? <Minimize2 /> : <Maximize2 />}
        </button>
      </div>
      <div className="mapmodes">
        {modes.map(([name, Icon], i) => (
          <button key={name} aria-pressed={mode === i} onClick={() => view(i)}>
            <Icon />
            {name}
          </button>
        ))}
      </div>
      {mode !== 0 ? (
        <div className="empty">
          <Network />
          <h2>{modes[mode][0]} is unavailable</h2>
          {mode === 1
            ? cognee
              ? "Cognee entities and relationships are not exposed by the current API."
              : "Requires a live Cognee graph. Memory groups do not establish facts."
            : "The selected provider does not expose projected vector coordinates or cluster memberships."}
          <button onClick={() => view(0)}>Return to Memory Map</button>
        </div>
      ) : error ? (
        <div role="alert" className="empty">
          {error}
          <button onClick={refresh}>Retry</button>
        </div>
      ) : !rows ? (
        <div className="skeleton" aria-label="Loading memories" />
      ) : !rows.length ? (
        <div className="empty">
          <Layers />
          No memories returned for this provider. Check indexing in
          Synchronization.
        </div>
      ) : (
        <>
          <div className="mapcrumb row">
            <button onClick={back} disabled={!current}>
              All loaded memories ({rows.length})
            </button>
            {current && (
              <>
                <ChevronRight />
                <b>{current[0]}</b>
              </>
            )}
            <i />
            <label>
              Group by{" "}
              <select
                value={dimension}
                onChange={(e) => {
                  back();
                  group(e.target.value);
                }}
              >
                {hasCategories && <option value="category">Category</option>}
                <option value="sender">Sender</option>
                <option value="tag">First tag</option>
              </select>
            </label>
          </div>
          <MemoryCanvas
            sender={dimension === "sender"}
            key={JSON.stringify([dimension, selected])}
            title={current?.[0] || account.display_label}
            count={current?.[1].length || rows.length}
            nodes={
              current
                ? current[1].map((m) => ({
                    title:
                      field(m, "subject") || field(m, "sender") || m.memory_id,
                    preview: excerpt(m),
                  }))
                : groups.map(([title, items]) => ({
                    title,
                    count: items.length,
                    preview: excerpt(items[0]),
                  }))
            }
            select={(i) => (current ? inspect(current[1][i]) : choose(i))}
            collapse={current ? back : undefined}
          />
          <div className="mapnote">
            <span>Lines show group membership only</span>
            <span>Based on {rows.length} loaded records · API limit 100</span>
          </div>
          {item && (
            <Inspector
              item={item}
              close={() => inspect(undefined)}
              open={async (t, e) => {
                if (full) await document.exitFullscreen();
                open(t, e);
              }}
            />
          )}
        </>
      )}
    </main>
  );
}
