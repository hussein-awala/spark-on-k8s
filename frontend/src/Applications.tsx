import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  type ApplicationRow,
  appHistoryPath,
  appLogsPath,
  appUIPath,
  canManage,
  ConsoleRequestError,
  errorMessage,
  mergeApplications,
  runPath,
} from "./client";
import { useApplicationWatch, type WatchSnapshot } from "./useApplicationWatch";
import { Duration } from "./Duration";
import { SnapshotAge } from "./SnapshotAge";
import { Diagnostics } from "./Diagnostics";
import { Dialog } from "./Dialog";
import { Icon } from "./icons";
import type {
  ConsoleApplication,
  ConsoleConfig,
  ConsoleTransport,
} from "./types";

const PAGE_SIZE = 50;
const statuses = ["Running", "Pending", "Succeeded", "Failed", "Unknown"];
// Unknown is uncertain, not finished: it keeps refreshing.
const finishedStatuses = ["Succeeded", "Failed"];
const names = new Intl.Collator(undefined, {
  numeric: true,
  sensitivity: "base",
});

const searchFields = {
  name: "Name",
  app_id: "App ID",
  driver_pod: "Driver pod",
  driver_uid: "Driver UID",
  image: "Image",
  node_name: "Node",
  spark_version: "Spark version",
} as const;
type SearchField = keyof typeof searchFields;
const searchableKeys = Object.keys(searchFields) as SearchField[];

function byRuntime(order: string) {
  return order === "longest" || order === "shortest";
}

function runtime(app: ConsoleApplication, now: number) {
  const start = Date.parse(app.started_at ?? "");
  const end = app.finished_at
    ? Date.parse(app.finished_at)
    : app.status === "Running"
      ? now
      : NaN;
  return end >= start ? end - start : NaN;
}

function sortApplications(apps: ApplicationRow[], order: string) {
  if (order === "default") return apps;
  if (order === "name-asc" || order === "name-desc") {
    const direction = order === "name-asc" ? 1 : -1;
    return [...apps].sort((a, b) => {
      if (!a.name || !b.name) return Number(!a.name) - Number(!b.name);
      return direction * names.compare(a.name, b.name);
    });
  }
  // Parse each timestamp once. Unknown dates sort last in either direction.
  // Freeze the ordering until the next snapshot so running timers don't move rows under the pointer.
  const now = Date.now();
  const duration = byRuntime(order);
  const direction = order === "newest" || order === "longest" ? -1 : 1;
  return apps
    .map((app) => ({
      app,
      time: duration ? runtime(app, now) : Date.parse(app.created_at ?? ""),
    }))
    .sort((a, b) => {
      if (Number.isNaN(a.time) || Number.isNaN(b.time))
        return Number(Number.isNaN(a.time)) - Number(Number.isNaN(b.time));
      return direction * (a.time - b.time);
    })
    .map(({ app }) => app);
}

export function StatusBadge({ status }: { status: string }) {
  const known = statuses.includes(status) ? status.toLowerCase() : "unknown";
  return (
    <span className={`status-badge status-${known}`}>
      <span className="status-dot" />
      {status || "Unknown"}
    </span>
  );
}

function dateLabel(value: string | null): string {
  if (!value) return "—";
  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime())
    ? "—"
    : parsed.toLocaleString(undefined, {
        month: "short",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
      });
}

function AppLinks({
  app,
  config,
  transport,
  onOpenLogs,
}: {
  app: ApplicationRow;
  config: ConsoleConfig;
  transport: ConsoleTransport;
  onOpenLogs: (app: ConsoleApplication) => void;
}) {
  if (app.sharedId) return null;
  const uiUrl = transport.sparkUiUrl
    ? transport.sparkUiUrl(app)
    : appUIPath(config, app);
  const historyUrl = transport.historyUrl
    ? transport.historyUrl(app)
    : appHistoryPath(config, app);
  const identity = `${app.name || app.app_id} (${app.app_id})`;
  return (
    <div className="app-links">
      {app.driver_logs &&
        app.namespace &&
        (config.embedded ? (
          <button
            className="text-link"
            aria-label={`Logs for ${identity}`}
            data-app-logs={app.app_id}
            onClick={() => onOpenLogs(app)}
          >
            <Icon name="logs" />
            Logs
          </button>
        ) : (
          <a
            className="text-link"
            aria-label={`Logs for ${identity}`}
            href={appLogsPath(config, app)}
          >
            <Icon name="logs" />
            Logs
          </a>
        ))}
      {app.spark_ui_proxy &&
        app.namespace &&
        app.status === "Running" &&
        uiUrl && (
          <a
            className="text-link"
            aria-label={`Spark UI for ${identity}`}
            href={uiUrl}
            target="_blank"
            rel="noopener noreferrer"
          >
            Spark UI
            <Icon name="external" />
          </a>
        )}
      {app.spark_history_proxy && historyUrl && (
        <a
          className="text-link"
          aria-label={`History for ${identity}`}
          href={historyUrl}
          target="_blank"
          rel="noopener noreferrer"
        >
          History
          <Icon name="external" />
        </a>
      )}
      {!app.driver_logs && !app.spark_ui_proxy && !app.spark_history_proxy && (
        <span className="muted">No links available</span>
      )}
    </div>
  );
}

interface ApplicationsProps {
  Resources?: React.ComponentType<{
    config: ConsoleConfig;
    app: ConsoleApplication;
  }>;
  restoreLogsFor?: string;
  onFocusRestored?: () => void;
  config: ConsoleConfig;
  transport: ConsoleTransport;
  namespaceEditable: boolean;
  onOpenLogs: (app: ConsoleApplication) => void;
  onNamespaceChange: (namespace: string) => void;
}

export function Applications({
  Resources,
  restoreLogsFor,
  onFocusRestored,
  config,
  transport,
  namespaceEditable,
  onOpenLogs,
  onNamespaceChange,
}: ApplicationsProps) {
  const container = useRef<HTMLDivElement>(null);
  const namespace = config.namespace;
  const [namespaceInput, setNamespaceInput] = useState(config.namespace);
  const [live, setLive] = useState<ConsoleApplication[]>([]);
  const [history, setHistory] = useState<ConsoleApplication[]>([]);
  const [cursor, setCursor] = useState<string | null>(null);
  const [initialLoading, setInitialLoading] = useState(true);
  const [refreshing, setRefreshing] = useState(false);
  const [watchSnapshot, setWatchSnapshot] = useState<WatchSnapshot | null>(
    null,
  );
  const [snapshotCurrent, setSnapshotCurrent] = useState(false);
  const [loadingMore, setLoadingMore] = useState(false);
  const [historyLoading, setHistoryLoading] = useState(config.historyEnabled);
  const [loadError, setLoadError] = useState<{
    message: string;
    cursor?: string;
  } | null>(null);
  const error = loadError?.cursor ? null : loadError?.message;
  const [historyError, setHistoryError] = useState<string | null>(null);
  const [query, setQuery] = useState("");
  const [searchField, setSearchField] = useState<SearchField | "all">("all");
  const [statusFilter, setStatusFilter] = useState("all");
  const [order, setOrder] = useState("default");
  const [refreshInterval, setRefreshInterval] = useState(
    Math.max(0, config.refreshInterval),
  );
  const [updatedAt, setUpdatedAt] = useState<Date | null>(null);
  const [historyUpdatedAt, setHistoryUpdatedAt] = useState<Date | null>(null);
  const [selectedKey, setSelectedKey] = useState<string | null>(null);
  const [confirmation, setConfirmation] = useState<{
    app: ConsoleApplication;
    action: "kill" | "delete";
    fetchedAt: Date | null;
  } | null>(null);
  const [actionBusy, setActionBusy] = useState(false);
  const [actionError, setActionError] = useState<string | null>(null);
  const [feedback, setFeedback] = useState<string | null>(null);
  const appRequest = useRef<AbortController | null>(null);
  const historyRequest = useRef<AbortController | null>(null);
  const loadedCount = useRef(0);
  const busy = useRef(false);
  const historyBusy = useRef(false);

  const loadApps = useCallback(
    async (pageCursor?: string) => {
      const append = Boolean(pageCursor);
      appRequest.current?.abort();
      setWatchSnapshot(null);
      const controller = new AbortController();
      appRequest.current = controller;
      busy.current = true;
      // A later page may clear the request error, but cannot refresh earlier rows.
      if (!append) setSnapshotCurrent(false);
      if (append) setLoadingMore(true);
      else setRefreshing(true);
      setLoadError(null);
      try {
        const items: ConsoleApplication[] = [];
        let next = pageCursor;
        const targetCount = append
          ? PAGE_SIZE
          : Math.max(PAGE_SIZE, loadedCount.current);
        const visited = new Set<string>();
        let nextCursor: string | null = null;
        let version: string | null = null;
        do {
          const page = await transport.listApps({
            namespace,
            limit: PAGE_SIZE,
            cursor: next,
            signal: controller.signal,
          });
          if (!next) version = page.resource_version ?? null;
          else if (version !== page.resource_version) version = null;
          items.push(...page.items);
          nextCursor = page.next_cursor;
          if (append || !nextCursor || items.length >= targetCount) break;
          if (visited.has(nextCursor))
            throw new Error(
              "The server returned a repeated page. Please refresh and try again.",
            );
          visited.add(nextCursor);
          next = nextCursor;
        } while (!controller.signal.aborted);
        if (controller.signal.aborted) return;
        if (!append) setSnapshotCurrent(true);
        // Page continuations cannot be mixed with a newer watch snapshot.
        if (!append && !nextCursor && version)
          setWatchSnapshot({ items, version, signal: controller.signal });
        setLive((previous) => {
          // Keep the original page count for refresh. mergeApplications
          // resolves repeated rows before applying filters or sorting.
          const result = append ? [...previous, ...items] : items;
          loadedCount.current = result.length;
          return result;
        });
        setCursor(nextCursor);
        setUpdatedAt(new Date());
      } catch (failure) {
        if (!controller.signal.aborted) {
          // The API rejects malformed (400) and expired (410) continuations.
          const invalidCursor =
            failure instanceof ConsoleRequestError &&
            [400, 410].includes(failure.status);
          if (invalidCursor) setCursor(null);
          setLoadError({
            message: errorMessage(failure),
            cursor: invalidCursor ? undefined : pageCursor,
          });
        }
      } finally {
        if (appRequest.current === controller && !controller.signal.aborted) {
          busy.current = false;
          setInitialLoading(false);
          setRefreshing(false);
          setLoadingMore(false);
        }
      }
    },
    [namespace, transport],
  );

  const loadHistory = useCallback(async () => {
    historyRequest.current?.abort();
    if (!config.historyEnabled) {
      setHistory([]);
      setHistoryLoading(false);
      return;
    }
    const controller = new AbortController();
    historyRequest.current = controller;
    historyBusy.current = true;
    setHistoryLoading(true);
    setHistoryError(null);
    try {
      const items = await transport.listHistory({ signal: controller.signal });
      if (!controller.signal.aborted) {
        setHistory(items);
        setHistoryUpdatedAt(new Date());
      }
    } catch (failure) {
      if (!controller.signal.aborted) setHistoryError(errorMessage(failure));
    } finally {
      if (historyRequest.current === controller) historyBusy.current = false;
      if (!controller.signal.aborted) setHistoryLoading(false);
    }
  }, [config.historyEnabled, transport]);

  useEffect(() => {
    setNamespaceInput(config.namespace);
  }, [config.namespace]);

  useEffect(() => {
    loadedCount.current = 0;
    setLive([]);
    setCursor(null);
    setSelectedKey(null);
    setUpdatedAt(null);
    setInitialLoading(true);
    void loadApps();
    return () => appRequest.current?.abort();
  }, [loadApps]);

  useEffect(() => {
    void loadHistory();
    return () => historyRequest.current?.abort();
  }, [loadHistory]);

  const refreshEnded =
    Boolean(config.stopRefreshWhenFinished) &&
    live.length > 0 &&
    live.every((app) => finishedStatuses.includes(app.status));

  const watching = useApplicationWatch({
    config,
    snapshot: watchSnapshot,
    enabled: refreshInterval > 0 && !refreshEnded,
    paused: Boolean(selectedKey || confirmation),
    reload: loadApps,
    invalidate() {
      setWatchSnapshot(null);
      setSnapshotCurrent(false);
      if (selectedKey || confirmation)
        setLoadError({ message: "The live snapshot is out of date." });
    },
    publish(items) {
      loadedCount.current = items.length;
      setLive(items);
      setUpdatedAt(new Date());
    },
  });

  useEffect(() => {
    if (!refreshInterval || selectedKey || confirmation || refreshEnded) return;
    const timer = window.setInterval(() => {
      if (!document.hidden && !busy.current) {
        if (!watching.current) void loadApps();
        // Restarting a listing that is slower than the interval would cancel it
        // on every tick, so it could never complete or report its failure.
        if (!historyBusy.current) void loadHistory();
      }
    }, refreshInterval * 1000);
    return () => window.clearInterval(timer);
  }, [
    refreshInterval,
    loadApps,
    loadHistory,
    selectedKey,
    confirmation,
    refreshEnded,
    watching,
  ]);

  useEffect(() => {
    if (!restoreLogsFor || initialLoading) return;
    const button = Array.from(
      container.current?.querySelectorAll<HTMLElement>("[data-app-logs]") ?? [],
    ).find((element) => element.dataset.appLogs === restoreLogsFor);
    if (button) button.focus();
    else {
      container.current?.querySelector<HTMLElement>("h1")?.focus();
      setFeedback(
        "The previous application's Logs control is unavailable. Applications are shown.",
      );
    }
    onFocusRestored?.();
  }, [restoreLogsFor, initialLoading, onFocusRestored]);

  const apps = useMemo(() => mergeApplications(live, history), [live, history]);
  const ordered = useMemo(() => sortApplications(apps, order), [apps, order]);
  const filtered = useMemo(() => {
    const search = query.trim().toLowerCase();
    const keys = searchField === "all" ? searchableKeys : [searchField];
    return ordered.filter(
      (app) =>
        (statusFilter === "all" || app.status === statusFilter) &&
        (!search ||
          keys.some((key) => app[key]?.toLowerCase().includes(search))),
    );
  }, [ordered, query, searchField, statusFilter]);
  const selected = apps.find((app) => app.rowKey === selectedKey);
  useEffect(() => {
    // A selection that a completed refresh no longer lists would otherwise keep
    // auto-refresh paused with no visible dialog, then reopen if the app returns.
    if (
      selected ||
      !selectedKey ||
      initialLoading ||
      refreshing ||
      historyLoading
    )
      return;
    setSelectedKey(null);
    container.current?.querySelector<HTMLElement>("h1")?.focus();
    setFeedback(
      "The selected application is no longer listed. Its details were closed.",
    );
  }, [selectedKey, selected, initialLoading, refreshing, historyLoading]);
  const counts = useMemo(() => {
    const totals = new Map<string, number>();
    for (const { status } of apps)
      totals.set(status, (totals.get(status) ?? 0) + 1);
    return totals;
  }, [apps]);
  const intervals = [...new Set([0, 5, 10, 30, 60, refreshInterval])].sort(
    (a, b) => a - b,
  );

  // A refresh started before confirmation can replace the driver or revoke
  // an action. An application ID alone does not identify that snapshot.
  const sameTarget =
    confirmation &&
    selected &&
    canManage(selected) &&
    selected.app_id === confirmation.app.app_id &&
    selected.namespace === confirmation.app.namespace &&
    selected.namespace === namespace &&
    selected.driver_uid === confirmation.app.driver_uid &&
    selected.driver_pod === confirmation.app.driver_pod &&
    selected.created_at === confirmation.app.created_at &&
    (confirmation.action === "kill"
      ? config.allowKill && selected.status === "Running"
      : config.allowDelete);
  const canConfirm =
    sameTarget && snapshotCurrent && !refreshing && !loadingMore;

  async function performAction() {
    if (!confirmation?.app.namespace || !canConfirm || actionBusy) return;
    setActionBusy(true);
    setActionError(null);
    try {
      const { app, action } = confirmation;
      if (action === "kill")
        await transport.killApp(app.namespace!, app.app_id, app.driver_uid);
      else
        await transport.deleteApp(app.namespace!, app.app_id, app.driver_uid);
      setFeedback(
        action === "kill"
          ? `Stop requested for ${app.name || app.app_id}.`
          : `Deletion requested for ${app.name || app.app_id}.`,
      );
      setConfirmation(null);
      if (action === "delete") setSelectedKey(null);
      void loadApps();
    } catch (failure) {
      if (
        failure instanceof ConsoleRequestError &&
        [404, 409].includes(failure.status)
      ) {
        setSnapshotCurrent(false);
        setLoadError({ message: errorMessage(failure) });
      } else setActionError(errorMessage(failure));
    } finally {
      setActionBusy(false);
    }
  }

  function confirm(app: ConsoleApplication, action: "kill" | "delete") {
    setActionError(null);
    setConfirmation({
      app,
      action,
      fetchedAt: app.source === "history" ? historyUpdatedAt : updatedAt,
    });
  }

  return (
    <div ref={container}>
      <header className="page-heading">
        <div>
          <div className="eyebrow">
            {config.contextLabel || "SPARK ON KUBERNETES"}
          </div>
          <h1 tabIndex={-1}>
            Applications<span className="heading-dot">.</span>
          </h1>
          <p className="page-description">
            Inspect application status, open Spark UIs, and manage driver logs.
          </p>
        </div>
        <button
          type="button"
          className="button button-secondary refresh-button"
          disabled={refreshing || loadingMore}
          onClick={() => {
            void loadApps();
            void loadHistory();
          }}
        >
          <Icon name="refresh" className={refreshing ? "spinning" : ""} />
          {refreshing && !initialLoading ? "Refreshing…" : "Refresh"}
        </button>
      </header>

      <div className="scope-bar">
        {namespaceEditable && config.namespaces?.length ? (
          <div className="namespace-form">
            <label htmlFor="console-namespace">
              <Icon name="layers" />
              Namespace
            </label>
            <select
              id="console-namespace"
              value={namespace}
              onChange={(event) => onNamespaceChange(event.target.value)}
            >
              {config.namespaces.map((name) => (
                <option key={name} value={name}>
                  {name}
                </option>
              ))}
            </select>
          </div>
        ) : namespaceEditable ? (
          <form
            className="namespace-form"
            onSubmit={(event) => {
              event.preventDefault();
              if (namespaceInput.trim())
                onNamespaceChange(namespaceInput.trim());
            }}
          >
            <label htmlFor="console-namespace">
              <Icon name="layers" />
              Namespace
            </label>
            <input
              id="console-namespace"
              value={namespaceInput}
              onChange={(event) => setNamespaceInput(event.target.value)}
              required
              maxLength={63}
              pattern="[a-z0-9](([a-z0-9]|-)*[a-z0-9])?"
              title="Use lowercase letters, numbers, and hyphens; start and end with a letter or number."
              autoComplete="off"
              spellCheck={false}
            />
            <button
              className="button button-small button-secondary"
              type="submit"
              disabled={
                !namespaceInput.trim() || namespaceInput.trim() === namespace
              }
            >
              Apply
              <Icon name="arrow" />
            </button>
          </form>
        ) : (
          <span className="namespace-label">
            <Icon name="layers" />
            Namespace <strong>{namespace}</strong>
          </span>
        )}
        <div className="refresh-settings">
          {refreshEnded ? (
            <span>Auto-refresh ended</span>
          ) : (
            <>
              <label htmlFor="console-refresh">Auto-refresh</label>
              <select
                id="console-refresh"
                value={refreshInterval}
                onChange={(event) =>
                  setRefreshInterval(Number(event.target.value))
                }
              >
                {intervals.map((interval) => (
                  <option key={interval} value={interval}>
                    {interval ? `Every ${interval}s` : "Off"}
                  </option>
                ))}
              </select>
            </>
          )}
        </div>
      </div>

      <section className="stats-grid" aria-label="Loaded application counts">
        {[
          [
            "all",
            `Across loaded pages${config.historyEnabled ? " and history" : ""}`,
          ],
          ["Running", "Currently processing"],
          ["Pending", "Waiting to start"],
          ["Failed", "May need your attention"],
        ].map(([status, note]) => (
          <button
            key={status}
            className="stat-card"
            aria-pressed={statusFilter === status}
            title={
              status === "all" || statusFilter === status
                ? "Show all statuses"
                : `Filter by status: ${status}`
            }
            onClick={() =>
              setStatusFilter(statusFilter === status ? "all" : status)
            }
          >
            <span className="stat-label">
              {status === "all" ? "Loaded applications" : status}
              {status === "all" ? (
                <Icon name="layers" />
              ) : (
                <span
                  className={`stat-marker marker-${status.toLowerCase()}`}
                />
              )}
            </span>
            <strong>
              {initialLoading
                ? "—"
                : status === "all"
                  ? apps.length
                  : (counts.get(status) ?? 0)}
            </strong>
            <span className="stat-note">{note}</span>
          </button>
        ))}
      </section>

      {refreshEnded && (
        <div className="notice notice-info" role="status">
          <Icon name="clock" />
          <span>
            <strong>Live refresh ended.</strong> The application has finished,
            so this view no longer updates automatically. Use Refresh to check
            its latest state.
          </span>
        </div>
      )}
      {feedback && (
        <div className="notice notice-success" role="status">
          <Icon name="check" />
          <span>{feedback}</span>
          <button
            className="icon-button"
            aria-label="Dismiss notification"
            onClick={() => setFeedback(null)}
          >
            <Icon name="close" />
          </button>
        </div>
      )}
      {loadError && (
        <div className="notice notice-error" role="alert">
          <Icon name="alert" />
          <span>
            <strong>
              {loadError.cursor
                ? "The next page could not be loaded."
                : "Applications could not be refreshed."}
            </strong>{" "}
            {loadError.message}
          </span>
          <button
            className="text-link"
            onClick={() => void loadApps(loadError.cursor)}
          >
            Try again
          </button>
        </div>
      )}
      {config.embedded && config.partialSubmission && (
        <div className="notice notice-warning" role="status">
          <Icon name="alert" />
          <span>
            <strong>Submission failed after driver creation.</strong> The driver
            may still be running. Check the task log, driver status and
            application output before retrying.
          </span>
        </div>
      )}
      {historyError && (
        <div className="notice notice-warning" role="status">
          <Icon name="alert" />
          <span>
            <strong>History is unavailable.</strong> Live applications are still
            shown. {historyError}
          </span>
          <button className="text-link" onClick={() => void loadHistory()}>
            Retry history
          </button>
        </div>
      )}

      <section className="applications-card" aria-label="Applications">
        <div className="table-toolbar application-controls">
          <div className="section-title">
            <h2>Workloads</h2>
            <span className="count-pill">{apps.length} loaded</span>
          </div>
          <div className="table-filters">
            <div className="workload-search">
              <select
                aria-label="Search field"
                value={searchField}
                onChange={(event) =>
                  setSearchField(event.target.value as SearchField | "all")
                }
              >
                <option value="all">All fields</option>
                {searchableKeys.map((key) => (
                  <option key={key} value={key}>
                    {searchFields[key]}
                  </option>
                ))}
              </select>
              <label className="search-field">
                <Icon name="search" />
                <span className="sr-only">Search loaded applications</span>
                <input
                  type="search"
                  placeholder={
                    searchField === "all"
                      ? "Search applications…"
                      : `Search ${searchFields[searchField]}…`
                  }
                  value={query}
                  onChange={(event) => setQuery(event.target.value)}
                />
              </label>
            </div>
            <label className="status-select">
              <span className="sr-only">Filter by status</span>
              <select
                value={statusFilter}
                onChange={(event) => setStatusFilter(event.target.value)}
              >
                <option value="all">All statuses</option>
                {statuses.map((status) => (
                  <option key={status} value={status}>
                    {status}
                  </option>
                ))}
              </select>
            </label>
            <label className="status-select">
              <span className="sr-only">Sort loaded applications</span>
              <select
                value={order}
                onChange={(event) => setOrder(event.target.value)}
              >
                <option value="default">Default order</option>
                <option value="name-asc">Name A–Z</option>
                <option value="name-desc">Name Z–A</option>
                <option value="newest">Newest first</option>
                <option value="oldest">Oldest first</option>
                <option value="longest">Longest runtime</option>
                <option value="shortest">Shortest runtime</option>
              </select>
            </label>
          </div>
        </div>
        {initialLoading ? (
          <div className="empty-state" role="status">
            <span className="loading-ring" />
            <h3>Loading applications</h3>
            <p>Checking the workloads in {namespace}.</p>
          </div>
        ) : filtered.length === 0 ? (
          <div className="empty-state">
            <div className="empty-icon">
              <Icon
                name={query || statusFilter !== "all" ? "search" : "layers"}
              />
            </div>
            <h3>
              {query || statusFilter !== "all"
                ? "No matching applications"
                : error
                  ? "Applications are unavailable"
                  : "A little quiet here"}
            </h3>
            <p>
              {query || statusFilter !== "all"
                ? "Try a different search or status. Filters apply to loaded applications."
                : error
                  ? "Try refreshing the list when the connection is available."
                  : `No applications have been found in ${namespace}${config.historyEnabled ? " or the loaded history" : ""}.`}
            </p>
            {(query || statusFilter !== "all") && (
              <button
                className="button button-secondary"
                onClick={() => {
                  setQuery("");
                  setSearchField("all");
                  setStatusFilter("all");
                }}
              >
                Clear filters
              </button>
            )}
          </div>
        ) : (
          <div className="table-scroll">
            <table className="application-table workload-table">
              <caption className="sr-only">
                Loaded Spark applications in {namespace}; archived applications
                may have no namespace.
              </caption>
              <thead>
                <tr>
                  <th
                    scope="col"
                    aria-sort={
                      order === "name-asc" || order === "shortest"
                        ? "ascending"
                        : order === "name-desc" || order === "longest"
                          ? "descending"
                          : undefined
                    }
                  >
                    Application{byRuntime(order) && " · Runtime"}
                  </th>
                  <th scope="col">Status</th>
                  <th
                    scope="col"
                    className="column-created"
                    aria-sort={
                      order === "newest"
                        ? "descending"
                        : order === "oldest"
                          ? "ascending"
                          : undefined
                    }
                  >
                    Created
                  </th>
                  <th scope="col" className="column-driver">
                    Driver
                  </th>
                  <th scope="col">Quick links</th>
                  <th scope="col">
                    <span className="sr-only">Details</span>
                  </th>
                </tr>
              </thead>
              <tbody>
                {filtered.map((app) => (
                  <tr key={app.rowKey}>
                    <td>
                      <button
                        className="application-name"
                        onClick={() => setSelectedKey(app.rowKey)}
                      >
                        {app.name || app.app_id}
                      </button>
                      <div className="application-meta">
                        <span className="mono" title={app.app_id}>
                          {app.app_id}
                        </span>
                        {byRuntime(order) && (
                          <span className="muted">
                            <Duration app={app} />{" "}
                            {app.status === "Running" && !app.finished_at
                              ? "elapsed"
                              : "runtime"}
                          </span>
                        )}
                        {app.sharedId && app.driver_pod && (
                          <span className="mono" title={app.driver_pod}>
                            {app.driver_pod}
                          </span>
                        )}
                        {app.source === "history" && (
                          <span className="archive-label">
                            {config.embedded
                              ? "Driver removed · task reference"
                              : "Archived · namespace unknown"}
                          </span>
                        )}
                      </div>
                    </td>
                    <td>
                      <StatusBadge status={app.status} />
                    </td>
                    <td className="column-created">
                      <time
                        dateTime={app.created_at || undefined}
                        title={app.created_at || undefined}
                      >
                        {dateLabel(app.created_at)}
                      </time>
                      {!byRuntime(order) &&
                        app.started_at &&
                        (app.finished_at || app.status === "Running") && (
                          <span className="muted cell-secondary">
                            <Duration app={app} />{" "}
                            {app.finished_at ? "runtime" : "elapsed"}
                          </span>
                        )}
                    </td>
                    <td className="column-driver">
                      <span
                        className="driver-label mono"
                        title={app.driver_pod || undefined}
                      >
                        {app.driver_pod || "—"}
                      </span>
                      <span className="muted cell-secondary">
                        {app.spark_version
                          ? `Spark ${app.spark_version}`
                          : app.source === "history"
                            ? config.embedded
                              ? "Task reference"
                              : "History server"
                            : "Kubernetes"}
                      </span>
                    </td>
                    <td>
                      {app.sharedId && (
                        <span className="muted">Shared application ID</span>
                      )}
                      <AppLinks
                        app={app}
                        config={config}
                        transport={transport}
                        onOpenLogs={onOpenLogs}
                      />
                    </td>
                    <td>
                      <button
                        className="icon-button"
                        aria-label={`View details for ${app.name || app.app_id}`}
                        onClick={() => setSelectedKey(app.rowKey)}
                      >
                        <Icon name="arrow" />
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        <div className="table-footer">
          <span>
            {initialLoading
              ? "Loading…"
              : `Showing ${filtered.length} of ${apps.length} loaded applications`}
            {historyLoading && !initialLoading ? " · Loading history…" : ""}
          </span>
          {cursor && (
            <button
              className="button button-secondary button-small"
              disabled={loadingMore || refreshing}
              onClick={() => void loadApps(cursor)}
            >
              {loadingMore ? "Loading…" : "Load more"}
              <Icon name="arrow" />
            </button>
          )}
        </div>
      </section>

      <div className="page-footnote">
        <span>
          <Icon name="clock" />
          <SnapshotAge fetchedAt={updatedAt} label="Application list" />
        </span>
        <span>Counts reflect loaded applications, not the entire cluster.</span>
      </div>

      {selected && !confirmation && (
        <Dialog
          title={selected.name || selected.app_id}
          onClose={() => setSelectedKey(null)}
        >
          <div className="detail-summary">
            <StatusBadge status={selected.status} />
            <span className="source-label">
              {selected.source === "history"
                ? config.embedded
                  ? "Driver removed · task reference"
                  : "Archived application"
                : "Kubernetes application"}
            </span>
          </div>
          <p className="muted">
            <SnapshotAge
              fetchedAt={
                selected.source === "history" ? historyUpdatedAt : updatedAt
              }
              label="Application snapshot"
            />{" "}
            {refreshEnded
              ? "Auto-refresh ended because the application finished."
              : refreshInterval > 0
                ? "Auto-refresh paused while details are open."
                : "Auto-refresh is off."}
          </p>
          <button
            className="button button-secondary"
            aria-disabled={refreshing || historyLoading}
            onClick={() => {
              if (refreshing || historyLoading) return;
              void loadApps();
              void loadHistory();
            }}
          >
            Refresh application snapshot
          </button>
          {(selected.source === "history" ? historyError : error) && (
            <p role="alert">
              Snapshot refresh failed. Previous application data is still shown.
            </p>
          )}
          {selected.sharedId && (
            <p className="notice notice-warning" role="status">
              Multiple drivers share this application ID. Logs, Spark UI,
              history, Stop and Delete need a unique ID.
            </p>
          )}
          <DriverDetails selected={selected} />
          <div className="detail-links">
            {!config.embedded &&
              selected.source === "kubernetes" &&
              selected.driver_logs &&
              selected.driver_uid &&
              selected.driver_pod &&
              selected.namespace && (
                <a
                  className="text-link"
                  href={runPath(config, {
                    namespace: selected.namespace,
                    app_id: selected.app_id,
                    driver_pod: selected.driver_pod,
                    driver_uid: selected.driver_uid,
                  })}
                >
                  View this run <Icon name="arrow" />
                </a>
              )}
            <AppLinks
              app={selected}
              config={config}
              transport={transport}
              onOpenLogs={onOpenLogs}
            />
          </div>
          {!config.embedded &&
            Resources &&
            selected.source === "kubernetes" &&
            selected.driver_uid && (
              <Resources
                key={selected.driver_uid}
                app={selected}
                config={config}
              />
            )}
          <Diagnostics app={selected} transport={transport} />
          {canManage(selected) &&
            ((config.allowKill && selected.status === "Running") ||
              config.allowDelete) && (
              <div className="dialog-actions destructive-actions">
                {config.allowKill && selected.status === "Running" && (
                  <button
                    className="button button-secondary"
                    onClick={() => confirm(selected, "kill")}
                  >
                    <Icon name="stop" />
                    Stop application
                  </button>
                )}
                {config.allowDelete && (
                  <button
                    className="button button-danger-outline"
                    onClick={() => confirm(selected, "delete")}
                  >
                    <Icon name="trash" />
                    Delete application
                  </button>
                )}
              </div>
            )}
        </Dialog>
      )}

      {confirmation && (
        <Dialog
          title={
            confirmation.action === "kill"
              ? "Stop this application?"
              : "Delete this application?"
          }
          onClose={() => {
            if (!actionBusy) setConfirmation(null);
          }}
          className="confirmation-dialog"
        >
          <div className="confirmation-icon">
            <Icon name={confirmation.action === "kill" ? "stop" : "trash"} />
          </div>
          <p>
            <strong>{confirmation.app.name || confirmation.app.app_id}</strong>{" "}
            in <strong>{confirmation.app.namespace}</strong>
          </p>
          <p className="mono">
            Application ID: {confirmation.app.app_id} · Driver pod:{" "}
            {confirmation.app.driver_pod || "Unknown"}
          </p>
          <p className="muted">
            <SnapshotAge
              fetchedAt={confirmation.fetchedAt}
              label="Application snapshot"
            />{" "}
            Auto-refresh paused during confirmation.
          </p>
          <p className="muted">
            {confirmation.action === "kill"
              ? "This stops the running driver. The application will stop processing, and its existing resources remain available for inspection."
              : "This removes the driver pod and its dependent resources. This action cannot be undone."}
          </p>
          {!actionBusy && !sameTarget && (
            <p role="alert">
              The driver or available actions changed. Review the current
              application before trying again.
            </p>
          )}
          {!actionBusy && sameTarget && !refreshing && !snapshotCurrent && (
            <p role="alert">
              Snapshot refresh failed. {error} Cancel and refresh the
              application snapshot before trying again.
            </p>
          )}
          {actionError && (
            <div className="notice notice-error" role="alert">
              {actionError}
            </div>
          )}
          <div className="dialog-actions">
            <button
              className="button button-secondary"
              disabled={actionBusy}
              onClick={() => setConfirmation(null)}
            >
              Cancel
            </button>
            <button
              className="button button-danger"
              disabled={actionBusy || !canConfirm}
              onClick={() => void performAction()}
            >
              {actionBusy
                ? "Working…"
                : confirmation.action === "kill"
                  ? "Stop application"
                  : "Delete application"}
            </button>
          </div>
        </Dialog>
      )}
    </div>
  );
}

export function DriverDetails({ selected }: { selected: ConsoleApplication }) {
  return (
    <dl className="detail-grid">
      {[
        ["Application ID", selected.app_id],
        ["Namespace", selected.namespace || "Unknown · archived application"],
        ["Created", dateLabel(selected.created_at)],
        ["Driver pod", selected.driver_pod],
        ["Image", selected.image],
        ["Spark version", selected.spark_version],
        ["Node", selected.node_name],
        [
          "Started",
          selected.started_at && new Date(selected.started_at).toLocaleString(),
        ],
        [
          "Finished",
          selected.finished_at &&
            new Date(selected.finished_at).toLocaleString(),
        ],
      ].map(([label, value]) => (
        <div key={label}>
          <dt>{label}</dt>
          <dd>{value || "—"}</dd>
        </div>
      ))}
      <div>
        <dt>Duration</dt>
        <dd>
          <Duration app={selected} />
        </dd>
      </div>
    </dl>
  );
}
