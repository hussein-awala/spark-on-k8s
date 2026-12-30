import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { StatusBadge } from "./Applications";
import {
  checkResponse,
  consolePath,
  driverHeaders,
  errorMessage,
  runPath,
} from "./client";
import { Dialog } from "./Dialog";
import { Icon } from "./icons";
import { SnapshotAge } from "./SnapshotAge";
import type { ConsoleConfig } from "./types";
import "./connect.css";

interface Server {
  app_id: string;
  namespace: string;
  name: string | null;
  driver_pod: string;
  driver_uid: string;
  driver_phase: string | null;
  status: string;
  spark_version: string | null;
  image: string | null;
  age_seconds: number | null;
  max_runtime: number | null;
  remaining_seconds: number | null;
}

interface Observation {
  status: string;
  missing: string[];
  endpoint: string;
  driver_reason: string | null;
  activity: { active_sessions: number; active_operations: number } | null;
}

const apiPath = "/webserver/api/connect";
const warningSeconds = 15 * 60;
const phases = [
  "Running",
  "Pending",
  "Failed",
  "Succeeded",
  "Deleting",
  "Unknown",
];

function phase(server: Server) {
  return server.status === "deleting"
    ? "Deleting"
    : server.driver_phase || "Unknown";
}

// Each page has a different observation time. Sort by estimated deadline,
// never by the raw seconds remaining at the time of each request.
function deadline(server: Server, observed: number) {
  if (
    server.status === "terminated" ||
    server.status === "deleting" ||
    server.max_runtime == null ||
    server.remaining_seconds == null
  )
    return Infinity;
  return observed + server.remaining_seconds * 1000;
}

type ListedServer = Server & { observed: number; deadline: number };

function secondsLeft(server: ListedServer, now: number) {
  const elapsedUntil = Math.max(server.observed, now);
  return Math.max(0, Math.ceil((server.deadline - elapsedUntil) / 1000));
}

function duration(seconds: number) {
  if (seconds < 60) return `${seconds}s`;
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m`;
  const hours = Math.floor(seconds / 3600);
  return hours >= 24
    ? `${Math.floor(hours / 24)}d ${hours % 24}h`
    : `${hours}h ${Math.floor(seconds / 60) % 60}m`;
}

function Lifetime({ server, now }: { server: ListedServer; now: number }) {
  const { max_runtime: limit, status } = server;
  if (limit == null) return <span className="muted">No runtime limit</span>;
  if (status === "terminated" || status === "deleting")
    return <span>{duration(limit)} limit</span>;
  if (!Number.isFinite(server.deadline))
    return <span>{duration(limit)} limit · Deadline unknown</span>;
  const left = secondsLeft(server, now);
  return (
    <div className={left <= warningSeconds ? "connect-warning" : ""}>
      <strong>{left ? `${duration(left)} left` : "Deadline reached"}</strong> ·{" "}
      {duration(limit)} limit
      <progress aria-label="Runtime used" max={limit} value={limit - left} />
    </div>
  );
}

interface Props {
  config: ConsoleConfig;
  onNamespaceChange: (namespace: string) => void;
}

export function ConnectServers(props: Props) {
  const { config } = props;
  if (!config.connectEnabled || config.embedded)
    return <p role="status">Spark Connect is unavailable.</p>;
  // Drop the previous scope's list, selection and receipt together.
  return (
    <ServerList
      key={JSON.stringify([config.basePath, config.namespace])}
      {...props}
    />
  );
}

function ServerList({ config, onNamespaceChange }: Props) {
  const { namespace } = config;
  const [scope, setScope] = useState(namespace);
  const [servers, setServers] = useState<ListedServer[]>([]);
  const [search, setSearch] = useState("");
  const [status, setStatus] = useState("all");
  const [expiring, setExpiring] = useState(false);
  const [order, setOrder] = useState("default");
  const [cursor, setCursor] = useState<string | null>(null);
  const [canDelete, setCanDelete] = useState(false);
  const [selected, setSelected] = useState<Server | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const [now, setNow] = useState(Date.now);
  const request = useRef<AbortController | null>(null);

  const load = useCallback(
    async (next?: string) => {
      request.current?.abort();
      const controller = new AbortController();
      request.current = controller;
      setLoading(true);
      setError("");
      if (!next) {
        setCursor(null);
        setServers([]);
      }
      try {
        const query = new URLSearchParams({ namespace });
        if (next) query.set("continue_from", next);
        const response = await checkResponse(
          await fetch(consolePath(config.basePath, apiPath + "?" + query), {
            signal: AbortSignal.any([
              controller.signal,
              AbortSignal.timeout(30000),
            ]),
            credentials: "same-origin",
          }),
        );
        const page: {
          items: Server[];
          next_cursor: string | null;
          allow_delete: boolean;
        } = await response.json();
        if (controller.signal.aborted) return;
        if (
          !Array.isArray(page?.items) ||
          page.items.some(
            (server) =>
              server?.namespace !== namespace ||
              typeof server.app_id !== "string" ||
              typeof server.driver_uid !== "string" ||
              !server.driver_uid,
          )
        )
          throw new Error("Invalid server list for this namespace.");
        const observed = Date.now();
        const rows = page.items.map((server) => ({
          ...server,
          observed,
          deadline: deadline(server, observed),
        }));
        setServers((previous) => (next ? [...previous, ...rows] : rows));
        setCursor(page.next_cursor);
        setCanDelete(page.allow_delete === true && config.allowDelete);
        setNow(observed);
      } catch (failure) {
        if (!controller.signal.aborted) setError(errorMessage(failure));
      } finally {
        if (!controller.signal.aborted) setLoading(false);
      }
    },
    [config.basePath, namespace, config.allowDelete],
  );

  useEffect(() => {
    void load();
    const timer = window.setInterval(() => setNow(Date.now()), 10000);
    return () => {
      request.current?.abort();
      window.clearInterval(timer);
    };
  }, [load]);

  const ordered = useMemo(
    () =>
      order === "deadline"
        ? [...servers].sort((a, b) => a.deadline - b.deadline)
        : servers,
    [servers, order],
  );
  const query = search.trim().toLowerCase();
  const due = ordered.filter(
    (server) => secondsLeft(server, now) <= warningSeconds,
  );
  const matches = (expiring ? due : ordered).filter(
    (server) =>
      (status === "all" || phase(server) === status) &&
      (!query ||
        server.app_id.toLowerCase().includes(query) ||
        server.name?.toLowerCase().includes(query)),
  );
  const filtered = !!query || status !== "all" || expiring;

  return (
    <>
      <header className="page-heading">
        <div>
          <div className="eyebrow">SPARK ON KUBERNETES</div>
          <h1 tabIndex={-1}>
            Spark Connect<span className="heading-dot">.</span>
          </h1>
          <p className="page-description">
            Inspect labeled server drivers. Verify a receipt to check Services
            and session activity.
          </p>
        </div>
        <button
          className="button button-secondary refresh-button"
          disabled={loading}
          onClick={() => {
            setNotice("");
            void load();
          }}
        >
          <Icon name="refresh" className={loading ? "spinning" : ""} /> Refresh
        </button>
      </header>
      <div className="scope-bar connect-scope">
        {config.namespaceEditable === false ? (
          <span className="namespace-label">
            Namespace <strong>{namespace}</strong>
          </span>
        ) : (
          <form
            className="namespace-form"
            onSubmit={(event) => {
              event.preventDefault();
              onNamespaceChange(scope);
            }}
          >
            <label htmlFor="connect-scope">
              <Icon name="layers" /> Namespace
            </label>
            {config.namespaces?.length ? (
              <select
                id="connect-scope"
                value={namespace}
                onChange={(event) => onNamespaceChange(event.target.value)}
              >
                {config.namespaces.map((name) => (
                  <option key={name}>{name}</option>
                ))}
              </select>
            ) : (
              <>
                <input
                  id="connect-scope"
                  value={scope}
                  onChange={(event) => setScope(event.target.value)}
                  maxLength={63}
                  pattern="[a-z0-9](([a-z0-9]|-)*[a-z0-9])?"
                  required
                  autoComplete="off"
                  spellCheck={false}
                />
                <button
                  type="submit"
                  className="button button-small button-secondary"
                  disabled={!scope || scope === namespace}
                >
                  Apply
                </button>
              </>
            )}
          </form>
        )}
        <button
          className={`button button-small ${expiring ? "button-active" : "button-secondary"}`}
          aria-pressed={expiring}
          onClick={() => setExpiring(!expiring)}
        >
          <Icon name="clock" /> 15 min left or less · {due.length} loaded
        </button>
      </div>
      {notice && (
        <p role="status" className="notice notice-info">
          {notice}
        </p>
      )}
      {error && (
        <p role="alert" className="notice notice-error">
          {error}
        </p>
      )}
      {!error && !servers.length && !cursor && !loading && (
        <div role="status" className="empty-state">
          No Connect drivers found in {namespace}.
        </div>
      )}
      {servers.length > 0 && (
        <section
          className="applications-card connect-list"
          aria-label="Connect servers"
        >
          <div className="table-toolbar application-controls">
            <div className="section-title">
              <h2>Servers</h2>
              <span className="count-pill" role="status">
                {filtered && `${matches.length} of `}
                {servers.length} loaded{cursor ? " · More available" : ""}
              </span>
            </div>
            <div className="table-filters">
              <label className="search-field">
                <Icon name="search" />
                <span className="sr-only">Search loaded Connect servers</span>
                <input
                  type="search"
                  placeholder="Name or application ID…"
                  value={search}
                  onChange={(event) => setSearch(event.target.value)}
                />
              </label>
              <label className="status-select">
                <span className="sr-only">Filter by driver status</span>
                <select
                  value={status}
                  onChange={(event) => setStatus(event.target.value)}
                >
                  <option value="all">All statuses</option>
                  {phases.map((name) => (
                    <option key={name}>{name}</option>
                  ))}
                </select>
              </label>
              <label className="status-select">
                <span className="sr-only">Sort loaded Connect servers</span>
                <select
                  value={order}
                  onChange={(event) => setOrder(event.target.value)}
                >
                  <option value="default">Default order</option>
                  <option value="deadline">Deadline first</option>
                </select>
              </label>
            </div>
          </div>
          {!matches.length && (
            <div className="empty-state">
              <h3>No matching servers on loaded pages</h3>
              {cursor && <p>Load more to search additional servers.</p>}
              <button
                className="button button-secondary"
                onClick={() => {
                  setSearch("");
                  setStatus("all");
                  setExpiring(false);
                }}
              >
                Clear filters
              </button>
            </div>
          )}
          {matches.map((server) => {
            const elapsed = Math.max(
              0,
              Math.floor((now - server.observed) / 1000),
            );
            return (
              <article key={server.driver_uid} className="connect-row">
                <div>
                  <h2>{server.name || server.app_id}</h2>
                  <span className="mono">{server.app_id}</span>
                </div>
                <div>
                  <StatusBadge status={phase(server)} />
                  <span className="muted">
                    {server.spark_version && `Spark ${server.spark_version} · `}
                    {server.age_seconds == null
                      ? "Age unknown"
                      : `Age ${duration(server.age_seconds + elapsed)}`}
                  </span>
                </div>
                <Lifetime server={server} now={now} />
                <button
                  className="button button-secondary button-small"
                  disabled={loading}
                  onClick={() => setSelected(server)}
                  aria-label={`Inspect ${server.app_id}`}
                >
                  Inspect <Icon name="arrow" />
                </button>
              </article>
            );
          })}
        </section>
      )}
      {loading && (
        <p role="status" className="empty-state">
          Loading servers…
        </p>
      )}
      {cursor && !loading && (
        <button
          className="button button-secondary connect-more"
          onClick={() => void load(cursor)}
        >
          Load more
        </button>
      )}
      {selected && (
        <ServerDialog
          server={selected}
          config={config}
          allowDelete={canDelete}
          close={() => setSelected(null)}
          onDeleted={(message) => {
            setSelected(null);
            setNotice(message);
            void load();
          }}
        />
      )}
    </>
  );
}

async function readReceipt(file: File, server: Server) {
  if (file.size > 65536)
    throw new Error("Choose a receipt no larger than 64 KiB.");
  const text = await file.text();
  let document;
  try {
    document = JSON.parse(text);
  } catch {
    throw new Error("Choose a JSON server receipt.");
  }
  const handle = document?.server;
  const run = handle?.run;
  if (
    document?.schema_version !== 1 ||
    !handle ||
    !run ||
    Object.keys(document).length !== 2 ||
    Object.keys(handle).length !== 5 ||
    Object.keys(run).length !== 4 ||
    typeof handle.service_uid !== "string" ||
    typeof handle.driver_service_uid !== "string" ||
    handle.service_name !== server.app_id + "-connect" ||
    !Number.isInteger(handle.port) ||
    run.namespace !== server.namespace ||
    run.app_id !== server.app_id ||
    run.driver_pod !== server.driver_pod ||
    run.driver_uid !== server.driver_uid
  )
    throw new Error(
      "Choose the original receipt for this driver and namespace.",
    );
  return text;
}

function ServerDialog({
  server,
  config,
  allowDelete,
  close,
  onDeleted,
}: {
  server: Server;
  config: ConsoleConfig;
  allowDelete: boolean;
  close: () => void;
  onDeleted: (message: string) => void;
}) {
  // Keep the selected receipt for retries, but only a successful inspection
  // can enable driver navigation or deletion.
  const [receipt, setReceipt] = useState("");
  const [verified, setVerified] = useState<{
    fetchedAt: Date;
    observation: Observation;
  } | null>(null);
  const inspection = useRef<AbortController | null>(null);
  useEffect(() => () => inspection.current?.abort(), []);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [confirm, setConfirm] = useState(false);
  const [typed, setTyped] = useState("");
  const { namespace, app_id: id } = server;
  const observation = verified?.observation;
  const canDelete =
    allowDelete && observation && !observation.missing.includes("driver");
  const canViewRun =
    observation &&
    !observation.missing.length &&
    (observation.status === "running" || observation.status === "starting");
  const path =
    apiPath +
    "/" +
    encodeURIComponent(namespace) +
    "/" +
    encodeURIComponent(id);

  async function send(body: string, deleting: boolean, signal?: AbortSignal) {
    const timeout = AbortSignal.timeout(30000);
    const response = await checkResponse(
      await fetch(
        consolePath(config.basePath, path + (deleting ? "" : "/status")),
        {
          method: deleting ? "DELETE" : "POST",
          credentials: "same-origin",
          redirect: "error",
          signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
          headers: {
            "Content-Type": "application/json",
            ...driverHeaders(server.driver_uid),
            ...(deleting ? { "X-Spark-Confirm-Delete": id } : {}),
          },
          body,
        },
      ),
    );
    return response.json();
  }

  async function inspect(file?: File) {
    if (busy || (!file && !receipt)) return;
    const controller = new AbortController();
    inspection.current = controller;
    setError("");
    setBusy(true);
    setConfirm(false);
    setTyped("");
    setVerified(null);
    if (file) setReceipt("");
    try {
      const selected = file ? await readReceipt(file, server) : receipt;
      if (controller.signal.aborted) return;
      setReceipt(selected);
      const result: Observation = await send(
        selected,
        false,
        controller.signal,
      );
      if (controller.signal.aborted) return;
      if (
        !Array.isArray(result?.missing) ||
        ![
          "running",
          "starting",
          "deleting",
          "terminated",
          "unknown",
          "missing",
        ].includes(result.status) ||
        (result.status === "missing") !== Boolean(result.missing.length) ||
        typeof result.endpoint !== "string" ||
        (result.driver_reason != null &&
          typeof result.driver_reason !== "string") ||
        result.missing.some(
          (name) =>
            !["driver", "driver_service", "connect_service"].includes(name),
        ) ||
        (result.activity != null &&
          ![
            result.activity.active_sessions,
            result.activity.active_operations,
          ].every((count) => Number.isSafeInteger(count) && count >= 0))
      )
        throw new Error("Invalid server status. Verify the receipt again.");
      setVerified({ fetchedAt: new Date(), observation: result });
    } catch (failure) {
      if (!controller.signal.aborted) setError(errorMessage(failure));
    } finally {
      inspection.current = null;
      if (!controller.signal.aborted) setBusy(false);
    }
  }

  async function remove() {
    if (!canDelete || !receipt || !confirm || typed !== id || busy) return;
    setBusy(true);
    try {
      const result = await send(receipt, true);
      if (result.status === "absent") onDeleted(`${id} is already absent.`);
      else if (result.status === "deletion_requested")
        onDeleted(
          `Deletion requested for ${id}. Kubernetes cleanup can take time.`,
        );
      else throw new Error("Unexpected response.");
    } catch (failure) {
      setError(
        `${errorMessage(failure)} Deletion could be incomplete. Verify the receipt again before retrying.`,
      );
      setVerified(null);
      setConfirm(false);
      setTyped("");
    } finally {
      setBusy(false);
    }
  }

  return (
    <Dialog
      title={confirm ? "Delete Connect server?" : server.name || id}
      onClose={() => {
        if (!busy || !confirm) close();
      }}
      className="connect-dialog"
    >
      <dl className="detail-grid">
        <div>
          <dt>Application ID</dt>
          <dd className="mono">{id}</dd>
        </div>
        <div>
          <dt>Namespace</dt>
          <dd>{namespace}</dd>
        </div>
        <div>
          <dt>Driver</dt>
          <dd>{server.driver_pod}</dd>
        </div>
        <div>
          <dt>Driver UID</dt>
          <dd className="mono">{server.driver_uid}</dd>
        </div>
        {!confirm && (
          <div>
            <dt>Image</dt>
            <dd>{server.image || "Unknown"}</dd>
          </div>
        )}
      </dl>
      {error && (
        <p role="alert" className="notice notice-error">
          {error}
        </p>
      )}
      {!confirm && (
        <label className="connect-input">
          Server receipt
          <span className="muted">
            Choose the JSON file saved by connect server create. The API checks
            the recorded resource identities.
          </span>
          <input
            type="file"
            accept=".json,application/json"
            disabled={busy}
            onChange={(event) => {
              const file = event.target.files?.[0];
              event.target.value = "";
              if (file) void inspect(file);
            }}
          />
        </label>
      )}
      {busy && (
        <p role="status">
          {confirm ? "Requesting deletion…" : "Verifying receipt…"}
        </p>
      )}
      {receipt && (
        <div className="connect-verification">
          <button
            className="button button-secondary button-small"
            disabled={busy}
            onClick={() => void inspect()}
          >
            <Icon name="refresh" /> Recheck receipt
          </button>
          {verified && (
            <span className="muted">
              <SnapshotAge label="Status" fetchedAt={verified.fetchedAt} />
            </span>
          )}
          {!confirm && canViewRun && (
            <a className="text-link" href={runPath(config, server)}>
              View this run <Icon name="arrow" />
            </a>
          )}
        </div>
      )}
      {observation && (
        <>
          {observation.missing.length ? (
            <p className="notice notice-warning" role="status">
              Missing resources · {observation.missing.join(", ")}
            </p>
          ) : (
            <p className="notice notice-success" role="status">
              Resource identities verified · {observation.status}
            </p>
          )}
          <dl className="detail-grid">
            <div>
              <dt>Active sessions</dt>
              <dd>{observation.activity?.active_sessions ?? "Unknown"}</dd>
            </div>
            <div>
              <dt>Active operations</dt>
              <dd>{observation.activity?.active_operations ?? "Unknown"}</dd>
            </div>
            {observation.driver_reason && (
              <div>
                <dt>Driver reason</dt>
                <dd>{observation.driver_reason}</dd>
              </div>
            )}
          </dl>
          {!confirm && observation.missing.length === 0 && (
            <p className="connect-endpoint">
              Private endpoint <code>{observation.endpoint}</code> · Query
              readiness unchecked
            </p>
          )}
          {canDelete &&
            (confirm ? (
              <>
                <label className="connect-input">
                  Type {id} to confirm
                  <span className="muted">
                    This stops the driver and removes its Services. Activity can
                    change. Connected clients will lose their sessions.
                  </span>
                  <input
                    autoComplete="off"
                    spellCheck={false}
                    value={typed}
                    onChange={(event) => setTyped(event.target.value)}
                    disabled={busy}
                  />
                </label>
                <div className="dialog-actions">
                  <button
                    className="button button-secondary"
                    disabled={busy}
                    onClick={() => {
                      setConfirm(false);
                      setTyped("");
                    }}
                  >
                    Cancel
                  </button>
                  <button
                    className="button button-danger"
                    disabled={busy || typed !== id}
                    onClick={() => void remove()}
                  >
                    Confirm deletion
                  </button>
                </div>
              </>
            ) : (
              <div className="dialog-actions destructive-actions">
                <button
                  className="button button-danger-outline"
                  onClick={() => setConfirm(true)}
                >
                  Delete server
                </button>
              </div>
            ))}
        </>
      )}
    </Dialog>
  );
}
