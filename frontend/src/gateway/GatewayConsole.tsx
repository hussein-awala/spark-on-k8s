import { useCallback, useEffect, useRef, useState } from "react";
import { QueueDialog } from "./QueueDialog";
import { PlacementDialog } from "./PlacementDialog";
import { FleetSignals } from "./FleetSignals";
import { Dialog } from "../Dialog";
import {
  AccessDenied,
  drain,
  overview,
  retryCleanup,
  type Driver,
  type Overview,
} from "./client";
import { Icon, SparkMark } from "../icons";
import { SnapshotAge } from "../SnapshotAge";
import "../styles.css";
import "./gateway.css";

const views = {
  drivers: {
    label: "Drivers",
    icon: "layers",
    note: "Including quarantined",
    time: "Updated",
  },
  leases: {
    label: "Leases",
    icon: "clock",
    note: "Starting or ready",
    time: "Lease expiry",
  },
  sessions: {
    label: "Sessions",
    icon: "terminal",
    note: "Opening, active or closing",
    time: "Created",
  },
} as const;
type View = keyof typeof views;

function time(value: string) {
  return Number.isFinite(Date.parse(value))
    ? new Date(value).toLocaleString()
    : "Unknown";
}

function badge(state: string) {
  if (["active", "ready"].includes(state)) return "running";
  if (["quarantined", "failed", "expired"].includes(state)) return "failed";
  if (
    [
      "pending",
      "deleting",
      "creating",
      "opening",
      "starting",
      "closing",
      "verifying",
      "draining",
    ].includes(state)
  )
    return "pending";
  if (state === "idle") return "succeeded";
  return "unknown";
}

type Row = {
  id: string;
  state: string;
  principal?: string;
  profile?: string;
  name: string;
  timestamp: string;
  fields: Record<string, string>;
  links: [View, string, string][];
  driver?: Driver;
};

// Retain the exact UTC timestamps so an operator can paste a receipt
// timestamp into search and distinguish sequential leases on the same Pod.
function leaseEvidence(lease?: Overview["leases"][number]) {
  const unknown = lease ? "Unavailable" : "Outside snapshot";
  return {
    "Driver Pod UID": lease?.driver_uid ?? unknown,
    "Lease started": lease?.created_at ?? unknown,
    "Lease ended":
      lease?.ended_at ??
      (lease?.ended_at === null && ["starting", "ready"].includes(lease.state)
        ? "In progress"
        : unknown),
  };
}

function records(data: Overview, view: View): Row[] {
  switch (view) {
    case "drivers":
      return data.drivers.map((d) => ({
        ...d,
        state:
          d.draining && !["gone", "deleting", "quarantined"].includes(d.state)
            ? "draining"
            : d.state,
        name: d.app_id || "Awaiting application ID",
        timestamp: d.updated_at,
        fields: {
          "Driver ID": d.id,
          "Application ID": d.app_id ?? "Unavailable",
          Created: time(d.created_at),
          "Driver state": d.state,
          "Driver Pod UID": d.driver_uid ?? "Unavailable",
        },
        links: [["leases", d.id, "View leases"]],
        driver: d,
      }));
    case "leases":
      return data.leases.map((l) => ({
        ...l,
        name: l.slots === 1 ? "1 session slot" : l.slots + " session slots",
        timestamp: l.expires_at,
        fields: {
          "Lease ID": l.id,
          "Request ID": l.request_id,
          "Driver ID": l.driver_id,
          "Application ID": l.app_id ?? "Unavailable",
          ...leaseEvidence(l),
        },
        links: [
          ["drivers", l.driver_id, "View driver"],
          ["sessions", l.id, "View sessions"],
        ],
      }));
    case "sessions": {
      const byLease = new Map(data.leases.map((lease) => [lease.id, lease]));
      return data.sessions.map((session) => {
        const lease = byLease.get(session.lease_id);
        return {
          ...session,
          name: "Lease " + session.lease_id.slice(0, 8),
          principal: lease?.principal,
          profile: lease?.profile,
          timestamp: session.created_at,
          fields: {
            "Session ID": session.id,
            "Lease ID": session.lease_id,
            "Driver ID": lease?.driver_id ?? "Outside snapshot",
            "Request ID": lease?.request_id ?? "Outside snapshot",
            ...leaseEvidence(lease),
          },
          links: [["leases", session.lease_id, "View lease"]],
        };
      });
    }
  }
}

const drainAction = {
  label: "Drain driver",
  title: "Drain this driver?",
  description:
    "New runs will no longer use this driver. Its current run can finish before the gateway retires it.",
  confirm: "Confirm drain",
  pending: "Draining…",
  requested: "Drain requested",
  uncertain: "Drain unconfirmed",
  submit: drain,
};

const cleanupAction = {
  label: "Retry cleanup",
  title: "Retry cleanup for this driver?",
  description:
    "The controller will check the recorded Kubernetes identities before retrying deletion. The driver still counts against capacity until its state is gone.",
  confirm: "Confirm retry",
  pending: "Requesting cleanup…",
  requested: "Cleanup retry requested",
  uncertain: "Cleanup retry unconfirmed",
  submit: retryCleanup,
};

function driverAction(driver?: Driver) {
  if (!driver) return;
  if (driver.state === "quarantined" && driver.recovery === "retry_delete")
    return cleanupAction;
  if (
    !driver.draining &&
    ["pending", "creating", "active", "verifying", "idle"].includes(
      driver.state,
    )
  )
    return drainAction;
}

function Fleet({
  data,
  stale,
  onInspect,
  onSelectDriver,
}: {
  data: Overview;
  stale: boolean;
  onInspect: (id: string) => void;
  onSelectDriver: (driver: Driver) => void;
}) {
  const [view, setView] = useState<View>("drivers");
  const [filter, setFilter] = useState("");
  const [query, setQuery] = useState("");
  const search = useRef<HTMLInputElement>(null);
  const items = records(data, view);
  const term = query.trim().toLowerCase();
  const states = [...new Set(items.map((item) => item.state))].sort();
  if (filter && !states.includes(filter)) states.push(filter);
  const filtered = items.filter(
    (item) =>
      (!filter || item.state === filter) &&
      [
        item.name,
        item.principal,
        item.profile,
        ...Object.values(item.fields),
      ].some((value) => value?.toLowerCase().includes(term)),
  );
  function show(next: View, term = "") {
    setView(next);
    setFilter("");
    setQuery(term);
    if (term) search.current?.focus();
  }
  function driverControl(driver: Driver) {
    const action = driverAction(driver);
    if (action)
      return (
        <button
          className="button button-danger-outline"
          disabled={stale}
          onClick={() => onSelectDriver(driver)}
        >
          {action.label}
        </button>
      );
    if (driver.state !== "quarantined") return null;
    return (
      <span className="status-failed">
        {driver.recovery === "verify_absence"
          ? "No ownership receipt. Follow the operator runbook to stop outstanding submissions and verify absence through the API."
          : "Operator review required before cleanup."}
      </span>
    );
  }
  return (
    <>
      <nav aria-label="Gateway records" className="stats-grid">
        {(Object.keys(views) as View[]).map((key) => (
          <button
            type="button"
            className="stat-card"
            key={key}
            aria-pressed={key === view}
            onClick={() => show(key)}
          >
            <span className="stat-label">
              {views[key].label}
              <Icon name={views[key].icon} />
            </span>
            <strong>{data.counts[key].toLocaleString()}</strong>
            <span className="stat-note">{views[key].note}</span>
          </button>
        ))}
      </nav>
      {data.telemetry && (
        <FleetSignals data={data.telemetry} drivers={data.counts.drivers} />
      )}
      <section className="applications-card" aria-label={views[view].label}>
        <div className="table-toolbar">
          <div>
            <h2>{views[view].label}</h2>
            <p className="muted" role="status">
              {filtered.length} of {items.length} recent records · Includes
              history
            </p>
          </div>
          <div className="table-filters">
            <label className="search-field">
              <Icon name="search" />
              <input
                ref={search}
                type="search"
                placeholder="Search ID, profile or owner"
                aria-label="Search recent records"
                value={query}
                onChange={(event) => setQuery(event.target.value)}
              />
            </label>
            <select
              aria-label="Filter by state"
              value={filter}
              onChange={(event) => setFilter(event.target.value)}
            >
              <option value="">All states</option>
              {states.map((state) => (
                <option key={state} value={state}>
                  {state}
                </option>
              ))}
            </select>
            {(filter || query) && (
              <button
                className="button button-secondary"
                onClick={() => show(view)}
              >
                Clear
              </button>
            )}
          </div>
        </div>
        {!filtered.length ? (
          <div className="empty-state">
            <span className="empty-icon">
              <Icon name={query || filter ? "search" : views[view].icon} />
            </span>
            <h3>
              {query || filter
                ? "No matches in this snapshot"
                : "No " + view + " yet"}
            </h3>
            <p>
              {query || filter
                ? "Only the 100 most recent records of each type are available."
                : "Records appear here when a client requests compute."}
            </p>
          </div>
        ) : (
          <>
            <div className="gw-grid gw-head" aria-hidden="true">
              <span>{view === "drivers" ? "Application" : "Reservation"}</span>
              <span>State</span>
              <span>Owner / Profile</span>
              <span>{views[view].time}</span>
            </div>
            {filtered.map((item) => (
              <details
                className="gw-row"
                key={view + item.id + (item.fields["Lease ID"] || "")}
              >
                <summary className="gw-grid">
                  <span className="gw-name">
                    <Icon name="arrow" />
                    <span>
                      <strong>{item.name}</strong>
                      <span className="mono">{item.id}</span>
                    </span>
                  </span>
                  <span className={"status-badge status-" + badge(item.state)}>
                    <span className="status-dot" />
                    {item.state}
                  </span>
                  <span>
                    {item.principal || "Outside snapshot"}
                    <span className="muted">{item.profile}</span>
                  </span>
                  <span className="muted">
                    <span className="gw-time">{views[view].time} </span>
                    {time(item.timestamp)}
                  </span>
                </summary>
                <div className="gw-info">
                  <dl className="detail-grid">
                    {Object.entries(item.fields).map(([field, value]) => (
                      <div key={field}>
                        <dt>{field}</dt>
                        <dd className="mono">{value}</dd>
                      </div>
                    ))}
                  </dl>
                  <div className="gw-actions">
                    {item.links.map(([to, term, label]) => (
                      <button
                        key={to}
                        className="button button-secondary"
                        onClick={() => show(to, term)}
                      >
                        {label}
                        <Icon name="arrow" />
                      </button>
                    ))}
                    {item.driver &&
                      [
                        "pending",
                        "creating",
                        "active",
                        "verifying",
                        "idle",
                      ].includes(item.driver.state) && (
                        <button
                          className="button button-secondary"
                          disabled={stale}
                          onClick={() => onInspect(item.id)}
                        >
                          Inspect placement
                        </button>
                      )}
                    {item.driver && driverControl(item.driver)}
                  </div>
                </div>
              </details>
            ))}
          </>
        )}
      </section>
    </>
  );
}

export function GatewayConsole() {
  const [token, setToken] = useState("");
  const [snapshot, setSnapshot] = useState<{ data: Overview; at: Date }>();
  const [error, setError] = useState("");
  const [feedback, setFeedback] = useState("");
  const [loading, setLoading] = useState(false);
  const [interval, setRefreshSeconds] = useState(15);
  const [queueOpen, setQueueOpen] = useState(false);
  const [inspect, setInspect] = useState<string>();
  const [target, setTarget] = useState<Driver>();
  const action = driverAction(target);
  const [submitting, setSubmitting] = useState(false);
  const request = useRef<AbortController | null>(null);
  const disconnect = useCallback((message = "") => {
    request.current?.abort();
    request.current = null;
    setToken("");
    setSnapshot(undefined);
    setInspect(undefined);
    setQueueOpen(false);
    setError(message);
    setTarget(undefined);
    setLoading(false);
    setSubmitting(false);
    setFeedback("");
  }, []);
  const refresh = useCallback(
    async (key: string) => {
      if (request.current) return;
      const controller = new AbortController();
      request.current = controller;
      setLoading(true);
      try {
        const data = await overview(key, controller.signal);
        if (controller.signal.aborted) return;
        setToken(key);
        setSnapshot({ data, at: new Date() });
        setError("");
      } catch (reason) {
        if (controller.signal.aborted) return;
        if (reason instanceof AccessDenied)
          disconnect("Access denied. Enter a valid operator token.");
        else
          setError(
            "Could not load a current snapshot. Check the gateway and try again.",
          );
      } finally {
        if (!controller.signal.aborted) {
          request.current = null;
          setLoading(false);
        }
      }
    },
    [disconnect],
  );

  useEffect(() => {
    function clear() {
      disconnect();
    }
    window.addEventListener("pagehide", clear);
    return () => {
      window.removeEventListener("pagehide", clear);
      request.current?.abort();
    };
  }, [disconnect]);
  useEffect(() => {
    if (!token || !interval || target || inspect || queueOpen) return;
    const poll = () => {
      if (!document.hidden) void refresh(token);
    };
    const timer = window.setInterval(poll, interval * 1000);
    document.addEventListener("visibilitychange", poll);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", poll);
    };
  }, [token, interval, refresh, target, inspect, queueOpen]);

  async function confirmAction() {
    if (!target || !action || error || request.current) return;
    const controller = new AbortController();
    request.current = controller;
    setSubmitting(true);
    try {
      await action.submit(token, target.id, controller.signal);
      if (!controller.signal.aborted)
        setFeedback(action.requested + " for driver " + target.id + ".");
    } catch (reason) {
      if (controller.signal.aborted) return;
      if (reason instanceof AccessDenied)
        return disconnect("Access denied. Enter a valid operator token.");
      setFeedback(
        `${action.uncertain} for ${target.id}. Check its state before retrying.`,
      );
    } finally {
      if (!controller.signal.aborted) {
        request.current = null;
        setSubmitting(false);
        setTarget(undefined);
        void refresh(token);
      }
    }
  }

  return (
    <div className="spark-console gateway">
      <header className="gw-bar">
        <div className="gw-wrap">
          <div className="brand">
            <SparkMark />
            <span>
              spark<span className="brand-subtitle">ON KUBERNETES</span>
            </span>
          </div>
          <span className="gw-product">Gateway</span>
          {token && (
            <button className="button" onClick={() => disconnect()}>
              Disconnect
            </button>
          )}
        </div>
      </header>
      {!snapshot ? (
        <main className="gw-access">
          <p className="eyebrow">OPERATOR ACCESS</p>
          <h1>
            Gateway console<span className="heading-dot">.</span>
          </h1>
          <p className="muted">
            Inspect Spark drivers, trace sessions to leases and drain compute
            after a run.
          </p>
          {error && (
            <div role="alert" className="notice notice-error">
              {error}
            </div>
          )}
          {window.isSecureContext ? (
            <form
              autoComplete="off"
              onSubmit={(event) => {
                event.preventDefault();
                const input = event.currentTarget.querySelector("input")!;
                const key = input.value.trim();
                input.value = "";
                if (key) void refresh(key);
                else setError("Enter an operator token.");
              }}
            >
              <label htmlFor="access">Operator token</label>
              <input
                type="password"
                maxLength={4096}
                autoComplete="off"
                id="access"
                required
                disabled={loading}
                aria-describedby="hint"
              />
              <p id="hint" className="muted">
                Kept in memory until you disconnect or reload.
              </p>
              <button type="submit" className="button" disabled={loading}>
                {loading ? "Connecting…" : "Connect"} <Icon name="arrow" />
              </button>
            </form>
          ) : (
            <div className="notice notice-warning" role="alert">
              Open the console over HTTPS to enter a token.
            </div>
          )}
        </main>
      ) : (
        <main className="gw-wrap">
          <div className="page-heading">
            <div>
              <p className="eyebrow">GATEWAY OPERATIONS</p>
              <h1>
                Fleet overview<span className="heading-dot">.</span>
              </h1>
              <p className="page-description">
                <SnapshotAge label="Snapshot" fetchedAt={snapshot.at} />
              </p>
            </div>
            {snapshot.data.scheduler_enabled === true && (
              <button
                className="button button-secondary"
                disabled={loading || !!error}
                onClick={() => setQueueOpen(true)}
              >
                Batch scheduler
              </button>
            )}
            <div className="refresh-settings">
              <label htmlFor="interval">Auto-refresh</label>
              <select
                id="interval"
                value={interval}
                onChange={(event) =>
                  setRefreshSeconds(Number(event.target.value))
                }
              >
                <option value="0">Off</option>
                {[15, 30, 60].map((sec) => (
                  <option key={sec} value={sec}>
                    {sec}s
                  </option>
                ))}
              </select>
              <button
                type="button"
                className="button button-secondary"
                disabled={loading}
                onClick={() => refresh(token)}
              >
                <Icon name="refresh" />
                {loading ? "Refreshing…" : "Refresh"}
              </button>
            </div>
          </div>
          {error && (
            <div role="alert" className="notice notice-error">
              {error} Showing the last snapshot. Driver actions are disabled.
            </div>
          )}
          {feedback && (
            <div className="notice notice-info">
              <span role="status">{feedback}</span>
              <button
                aria-label="Dismiss"
                className="icon-button"
                onClick={() => setFeedback("")}
              >
                <Icon name="close" />
              </button>
            </div>
          )}
          <Fleet
            data={snapshot.data}
            stale={!!error || loading}
            onInspect={setInspect}
            onSelectDriver={setTarget}
          />
          {queueOpen && (
            <QueueDialog
              token={token}
              onClose={() => setQueueOpen(false)}
              onDenied={disconnect}
            />
          )}
          {inspect && (
            <PlacementDialog
              token={token}
              id={inspect}
              onClose={() => setInspect(undefined)}
              onDenied={disconnect}
            />
          )}
          {target && action && (
            <Dialog
              title={action.title}
              className="confirmation-dialog"
              onClose={() => {
                if (!submitting) setTarget(undefined);
              }}
            >
              <p>{action.description}</p>
              <p>
                <strong>{target.app_id ?? "Awaiting application ID"}</strong>
                <br />
                <span className="mono">{target.id}</span>
              </p>
              <p className="muted">
                {target.principal} · {target.profile}
              </p>
              <div className="dialog-actions">
                <button
                  type="button"
                  className="button button-secondary"
                  disabled={submitting}
                  onClick={() => setTarget(undefined)}
                >
                  Cancel
                </button>
                <button
                  type="button"
                  className="button button-danger"
                  disabled={submitting}
                  onClick={confirmAction}
                >
                  {submitting ? action.pending : action.confirm}
                </button>
              </div>
            </Dialog>
          )}
        </main>
      )}
    </div>
  );
}
