import { useState, useEffect } from "react";
import type { Workspace } from "./useWorkspace";
import { api } from "./api";
import type { MemoryItem } from "./types";
import { RefreshCw, Search, Mail } from "lucide-react";
export function Provider({ w }: { w: Workspace }) {
  return (
    <select
      aria-label="Memory provider"
      disabled={!!w.streamAbort || w.syncInProgress}
      value={w.activeAccount?.active_memory_provider}
      onChange={(e) => w.handleSwitchProvider(e.target.value)}
    >
      {w.providers.map((p) => {
        const s = w.providersStatus?.memory[p.provider_name];
        return (
          <option
            disabled={!s?.ready}
            key={p.provider_name}
            value={p.provider_name}
          >
            {p.provider_name} · {s?.ready ? s.mode : "Unavailable"}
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
  const locked = busy || w.syncInProgress || !!w.streamAbort || !!w.archiveBusy;
  return (
    <main className="tools scroll">
      <h1>{page}</h1>
      {page === "Settings" ? (
        <>
          <section>
            <h3>Accounts</h3>
            {w.accounts
              .filter((x) => ["active", "disconnected"].includes(x.status))
              .map((x) => (
                <div className="row" key={x.account_id}>
                  <div className="grow">
                    <b>{x.display_label}</b>
                    <small>
                      {x.email} ·{" "}
                      {x.provider === "gmail" ? "Read-only Gmail" : "Synthetic"}{" "}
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
                    disabled={locked}
                    onClick={() => w.manage(x, "remove")}
                  >
                    Remove
                  </button>
                </div>
              ))}
            <button
              className="primary"
              disabled={!w.gmailConfigured || locked}
              onClick={w.handleConnectGmail}
            >
              Connect Gmail
            </button>
            {!w.gmailConfigured && <p>Gmail OAuth is not configured.</p>}
          </section>
          <section>
            <h3>Service status</h3>
            <p>Frontend SHA · {__BUILD_ID__}</p>
            <p>Backend SHA · {String(w.healthInfo?.commit_sha || "unknown")}</p>
            <p>Application version · {String(w.healthInfo?.version || "unknown")}</p>
            <p>
              Assistant ? {w.providersStatus?.agent.mode} ?{" "}
              {w.providersStatus?.agent.status}
            </p>
            <p>
              Storage ?{" "}
              {w.providersStatus?.object_storage?.provider || "Unavailable"} ?{" "}
              {w.providersStatus?.object_storage?.status}
            </p>
            {Object.entries(w.providersStatus?.memory || {}).map(
              ([name, s]) => (
                <p key={name}>
                  {name} ? {s.mode} ? {s.ready ? "Ready" : "Unavailable"}
                </p>
              ),
            )}
          </section>
          <section>
            <h3>Privacy</h3>
            <p>{w.bedrockConsent.notice}</p>
            <label>
              <input
                type="checkbox"
                disabled={locked || a?.provider !== "gmail"}
                checked={w.bedrockConsent.authorized}
                onChange={(e) => {
                  const checked = e.target.checked;
                  void w.run(async () => {
                    const r = await api.setBedrockConsent(
                      w.accessToken,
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
          </section>
          <section>
            <details>
              <summary>Developer · Synthetic accounts</summary>
              <form
                className="row"
                onSubmit={(e) => w.run(() => w.handleConnectMockAccount(e))}
              >
                <input
                  required
                  aria-label="Account label"
                  placeholder="Account label"
                  value={w.newLabel}
                  onChange={(e) => w.setNewLabel(e.target.value)}
                />
                <input
                  type="email"
                  aria-label="Synthetic email"
                  placeholder="Email (optional)"
                  value={w.newEmail}
                  onChange={(e) => w.setNewEmail(e.target.value)}
                />
                <button disabled={locked}>Add synthetic account</button>
              </form>
            </details>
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
        <section>
          <h2>{page} data is not connected yet</h2>
          <p>The current backend does not expose an account scoped task service contract. No Gmail derived tasks or calendar events are being shown.</p>
          <p>When the task API is available, tasks and calendar views can share completion state and source email links.</p>
        </section>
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
                disabled={locked}
                onClick={async () => {
                  set(true);
                  try {
                    await w.handleBackfillProvider();
                  } finally {
                    set(false);
                  }
                }}
              >
                {busy ? "Indexing…" : "Index missing emails"}
              </button>
            </div>
          </section>
          {page === "Memory Explorer" ? (
            <Memory key={p} w={w} open={open} />
          ) : (
            <>
              <section>
                <h3>Inbox availability</h3>
                <p>
                  {c?.coverage_label || "No checkpoint"} ·{" "}
                  {c?.stage?.replaceAll("_", " ") || "Idle"} ·{" "}
                  {w.gmailAuthStatus}
                </p>
                <p>
                  {c?.emails_synced ?? "—"} fetched · {cov?.available ?? "—"}{" "}
                  available for local search · {c?.failed_count ?? "—"} sync
                  failures
                </p>
                <button disabled={locked} onClick={w.handleSyncNow}>
                  <RefreshCw />
                  {w.syncInProgress ? "Syncing…" : "Sync next batch"}
                </button>
                <button onClick={() => w.run(w.refreshInbox)}>Refresh</button>
              </section>
              {w.ingestionCoverage.map((x) => (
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
