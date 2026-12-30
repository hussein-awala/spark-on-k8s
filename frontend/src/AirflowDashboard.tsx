import { useEffect, useRef, useState, type ReactNode } from "react";
import { StatusBadge } from "./Applications";
import { checkResponse, errorMessage, snapshotSignal } from "./client";
import { Icon } from "./icons";
import type { ConsoleApplication } from "./types";
import "./airflowDashboard.css";

interface Attempt {
  id: string;
  dag_id: string;
  run_id: string;
  task_id: string;
  map_index: number;
  try_number: number;
  region_id: string;
  region_index: number;
  start_date: string;
  state: string | null;
}

interface Page {
  items: Attempt[];
  has_more: boolean;
}

function taskQuery(row: Attempt) {
  return new URLSearchParams({
    dag_id: row.dag_id,
    run_id: row.run_id,
    task_id: row.task_id,
    region_id: row.region_id,
    region_index: String(row.region_index),
    try_number: String(row.try_number),
  }).toString();
}

function taskName(row: Attempt) {
  const name =
    row.map_index < 0 ? row.task_id : `${row.task_id} [${row.map_index}]`;
  // Loop passes and nested maps can share a public map index.
  if (row.region_id === "00000000-0000-0000-0000-000000000000") return name;
  return `${name} · Region …${row.region_id.slice(-8)} [${row.region_index}]`;
}

function useAttempts(url: string, revision: number) {
  const [page, setPage] = useState<Page>();
  const [error, setError] = useState<string>();
  const [apps, setApps] = useState<Record<string, ConsoleApplication | null>>(
    {},
  );

  useEffect(() => {
    if (!url) return;
    const controller = new AbortController();
    const { signal } = controller;
    setError(undefined);
    setPage(undefined);
    setApps({});

    async function read(endpoint: URL) {
      const response = await checkResponse(
        await fetch(endpoint, {
          signal: snapshotSignal(signal),
          credentials: "same-origin",
          cache: "no-store",
        }),
      );
      return response.json();
    }
    async function load() {
      const next: Page = await read(new URL(url));
      if (signal.aborted) return;
      setPage(next);
      // Let Airflow history render immediately. Load only three task-bound
      // snapshots at once, keeping a failed lookup local to its row.
      const attempts = next.items.values();
      async function worker() {
        for (const row of attempts) {
          if (signal.aborted) return;
          const endpoint = new URL("application", url);
          endpoint.search = taskQuery(row);
          const app: ConsoleApplication | null = await read(endpoint).catch(
            () => null,
          );
          if (!signal.aborted)
            setApps((current) => ({ ...current, [row.id]: app }));
        }
      }
      await Promise.all([worker(), worker(), worker()]);
    }
    void load().catch((reason: unknown) => {
      if (!signal.aborted) setError(errorMessage(reason));
    });
    return () => controller.abort();
  }, [url, revision]);
  return { page, apps, error };
}

const pageStatuses = [
  "All",
  "Failed",
  "Running",
  "Pending",
  "Succeeded",
  "Unknown",
  "Unavailable",
] as const;
type PageStatus = (typeof pageStatuses)[number];

const mismatchDescription =
  "Airflow succeeded but Spark failed, or Airflow failed and Spark reported Pending, Running or Succeeded.";

function isMismatch(row: Attempt, app?: ConsoleApplication | null) {
  // A submit-only task can succeed before Spark starts. Never infer a
  // mismatch from a missing snapshot or a saved history identifier.
  if (app?.source !== "kubernetes") return false;
  return (
    (row.state === "success" && app.status === "Failed") ||
    (row.state === "failed" &&
      ["Pending", "Running", "Succeeded"].includes(app.status))
  );
}

type PageOrder = "newest" | "driver_cpu_request" | "driver_memory_request";
const decimalPowers: Record<string, number> = {
  n: -9,
  u: -6,
  m: -3,
  k: 3,
  M: 6,
  G: 9,
  T: 12,
  P: 15,
  E: 18,
};

// Compare Kubernetes quantities in nanounits without losing precision on
// large memory requests or changing the order of equivalent SI spellings.
function requestSize(value?: string | null): bigint | null {
  if (!value || value.length > 64) return null;
  const match =
    /^\+?(\d+(?:\.\d*)?|\.\d+)([numkMGTPE]|[KMGTPE]i|[eE][+-]?\d+)?$/.exec(
      value,
    );
  if (!match) return null;
  const [, amount, suffix = ""] = match;
  const [whole, fraction = ""] = amount.split(".");
  let units = BigInt(whole + fraction);
  let scale = 9 - fraction.length;
  if (suffix.endsWith("i")) {
    units *= 1024n ** BigInt("KMGTPE".indexOf(suffix[0]) + 1);
  } else if (suffix) {
    scale += decimalPowers[suffix] ?? Number(suffix.slice(1));
  }
  // Avoid exponent expansion for values outside the supported range.
  if (Math.abs(scale) > 64) return null;
  const factor = 10n ** BigInt(Math.abs(scale));
  if (scale < 0 && units % factor !== 0n) return null;
  const result = scale < 0 ? units / factor : units * factor;
  return result <= (2n ** 63n - 1n) * 1_000_000_000n ? result : null;
}

function orderPage(
  rows: Attempt[],
  apps: Record<string, ConsoleApplication | null>,
  order: PageOrder,
) {
  const unranked = new Set<string>();
  if (order === "newest") return { sorted: rows, unranked };
  const ranked = rows.map((row) => {
    const size = requestSize(apps[row.id]?.[order]);
    if (size === null) unranked.add(row.id);
    return { row, size };
  });
  // A stable sort preserves newest-first order for ties and missing values.
  ranked.sort(({ size: a }, { size: b }) => {
    if (a === b) return 0;
    if (a === null) return 1;
    return b === null || a > b ? -1 : 1;
  });
  return {
    sorted: ranked.map(({ row }) => row),
    unranked,
  };
}

function filterPage(
  rows: Attempt[],
  apps: Record<string, ConsoleApplication | null>,
  text: string,
  status: PageStatus,
  mismatchesOnly: boolean,
) {
  const search = text.trim().toLowerCase();
  const counts = new Map<string, number>();
  let checking = 0;
  let mismatches = 0;
  const visible: Attempt[] = [];
  for (const row of rows) {
    const app = apps[row.id];
    // Undefined means a lookup is outstanding. Only a completed lookup can
    // contribute to a Spark state or the Unavailable count.
    if (app === undefined) checking++;
    if (
      search &&
      ![
        row.dag_id,
        taskName(row),
        row.run_id,
        row.region_id,
        app?.name,
        app?.app_id,
        app?.namespace,
        app?.driver_pod,
      ].some((value) => value?.toLowerCase().includes(search))
    )
      continue;
    const current = app === null ? "Unavailable" : app?.status;
    const matchesStatus = status === "All" || status === current;
    const mismatch = isMismatch(row, app);
    if (mismatch && matchesStatus) mismatches++;
    if (mismatchesOnly && !mismatch) continue;
    counts.set("All", (counts.get("All") ?? 0) + 1);
    if (current) counts.set(current, (counts.get(current) ?? 0) + 1);
    if (matchesStatus) visible.push(row);
  }
  return { visible, counts, checking, mismatches };
}

function SparkState({ app }: { app: ConsoleApplication | null | undefined }) {
  if (app === undefined) return <span className="muted">Checking…</span>;
  if (!app) return <span className="muted">Unavailable</span>;
  return (
    <>
      <StatusBadge status={app.status} />
      <span className="task-meta">
        {app.source === "history" ? "Saved ID · " : ""}
        {app.name || app.app_id}
      </span>
    </>
  );
}

function DriverRequests({ app }: { app?: ConsoleApplication | null }) {
  if (!app?.driver_cpu_request && !app?.driver_memory_request)
    return <span className="muted">—</span>;
  return (
    <>
      {app.driver_cpu_request && <span>{app.driver_cpu_request} CPU</span>}
      {app.driver_memory_request && (
        <span className="task-meta">{app.driver_memory_request} memory</span>
      )}
    </>
  );
}

export function AirflowDashboard({
  base,
  renderTask,
}: {
  base: URL;
  renderTask: (query: string, label: string) => ReactNode;
}) {
  const [selected, setSelected] = useState<Attempt>();
  const [draft, setDraft] = useState("");
  const [dag, setDag] = useState("");
  const [state, setState] = useState("");
  const searchInput = useRef<HTMLInputElement>(null);
  const [search, setSearch] = useState("");
  const [status, setStatus] = useState<PageStatus>("All");
  const [mismatchesOnly, setMismatchesOnly] = useState(false);
  const [order, setOrder] = useState<PageOrder>("newest");
  const [revision, setRevision] = useState(0);
  const [cursors, setCursors] = useState<string[]>([]);
  const endpoint = new URL("api/dashboard", base);
  endpoint.search = cursors.at(-1) ?? "";
  if (dag) endpoint.searchParams.set("dag_id", dag);
  if (state) endpoint.searchParams.set("state", state);
  const { page, apps, error } = useAttempts(
    selected ? "" : endpoint.href,
    revision,
  );

  if (selected)
    return (
      <>
        <div className="spark-console console-embedded task-return">
          <button
            className="button button-secondary"
            onClick={() => setSelected(undefined)}
          >
            <Icon name="back" /> Spark applications
          </button>
        </div>
        {renderTask(
          taskQuery(selected),
          `${selected.dag_id} / ${taskName(selected)} · Try ${selected.try_number}`,
        )}
      </>
    );
  const { visible, counts, checking, mismatches } = filterPage(
    page?.items ?? [],
    apps,
    search,
    status,
    mismatchesOnly,
  );
  // Avoid reshuffling Open buttons as individual snapshot reads complete.
  const { sorted, unranked } = orderPage(
    visible,
    apps,
    checking ? "newest" : order,
  );

  function resetPageFilters() {
    setMismatchesOnly(false);
    setOrder("newest");
    setStatus("All");
    setSearch("");
  }

  function nextPage() {
    const last = page?.items.at(-1);
    if (!last) return;
    const cursor = new URLSearchParams({
      before: last.start_date,
      before_id: last.id,
    });
    setCursors([...cursors, cursor.toString()]);
  }

  return (
    <div className="spark-console console-embedded task-dashboard">
      <div className="console-content">
        <header className="page-heading">
          <div>
            <p className="eyebrow">AIRFLOW</p>
            <h1>Spark applications</h1>
            <p className="page-description">
              Latest attempt per task instance, newest starts first. Open a task
              for diagnostics, logs and history.
            </p>
          </div>
          <button
            className="button button-secondary"
            onClick={() => setRevision((value) => value + 1)}
          >
            <Icon name="refresh" /> Refresh
          </button>
        </header>
        <form
          className="task-filters"
          onSubmit={(event) => {
            event.preventDefault();
            setDag(draft.trim());
            setCursors([]);
          }}
        >
          <input
            aria-label="Exact DAG ID"
            maxLength={250}
            placeholder="Exact DAG ID"
            value={draft}
            onChange={(event) => setDraft(event.target.value)}
          />
          <button type="submit" className="button button-secondary">
            <Icon name="search" /> Find DAG
          </button>
          <select
            aria-label="Airflow state"
            value={state}
            onChange={(event) => {
              setState(event.target.value);
              setCursors([]);
            }}
          >
            <option value="">All Airflow states</option>
            <option value="active">Active tasks</option>
            <option value="failed">Failed or retrying</option>
          </select>
          {(dag || state) && (
            <button
              type="button"
              className="button button-secondary"
              onClick={() => {
                resetPageFilters();
                setDraft("");
                setDag("");
                setState("");
                setCursors([]);
              }}
            >
              Clear filters
            </button>
          )}
        </form>
        {page && page.items.length > 0 && (
          <section aria-label="Page filters" className="task-page-filters">
            <div className="task-page-tools">
              <strong>On this page</strong>
              <label className="task-search">
                <Icon name="search" />
                <input
                  ref={searchInput}
                  type="search"
                  aria-label="Search this page"
                  placeholder="Task, run, app or driver"
                  value={search}
                  autoComplete="off"
                  spellCheck={false}
                  onChange={(event) => setSearch(event.target.value)}
                />
              </label>
              <select
                aria-label="Sort this page"
                value={order}
                onChange={(event) => setOrder(event.target.value as PageOrder)}
              >
                <option value="newest">Newest first</option>
                <option value="driver_cpu_request">Largest CPU request</option>
                <option value="driver_memory_request">
                  Largest memory request
                </option>
              </select>
              <span role="status" className="muted">
                Showing {visible.length} of {page.items.length}
                {checking > 0 && ` · Checking ${checking}`}
              </span>
              {(search ||
                status !== "All" ||
                mismatchesOnly ||
                order !== "newest") && (
                <button
                  type="button"
                  className="button button-small button-secondary"
                  onClick={() => {
                    resetPageFilters();
                    searchInput.current?.focus();
                  }}
                >
                  Reset page filters
                </button>
              )}
            </div>
            <div
              className="task-statuses"
              role="group"
              aria-label="Spark status on this page"
            >
              <span className="muted">Spark status</span>
              {pageStatuses.map((choice) => (
                <button
                  key={choice}
                  className={`button button-small ${choice === status ? "button-active" : "button-secondary"}`}
                  type="button"
                  aria-pressed={choice === status}
                  onClick={() => setStatus(choice)}
                >
                  {choice}
                  <span>{counts.get(choice) ?? 0}</span>
                </button>
              ))}
              <label className="task-mismatch" title={mismatchDescription}>
                <input
                  type="checkbox"
                  checked={mismatchesOnly}
                  aria-description={mismatchDescription}
                  onChange={(event) => setMismatchesOnly(event.target.checked)}
                />
                Mismatches only ({mismatches})
              </label>
            </div>
            {mismatchesOnly && (
              <p className="task-filter-note">{mismatchDescription}</p>
            )}
            {order !== "newest" && checking > 0 && (
              <p className="task-filter-note">
                Sorting after all driver checks finish.
              </p>
            )}
            {unranked.size > 0 && (
              <p className="task-filter-note">
                {unranked.size} missing or unrecognized · shown last.
              </p>
            )}
          </section>
        )}
        {error ? (
          <p role="alert">{error}</p>
        ) : !page ? (
          <p role="status">Loading Spark tasks…</p>
        ) : !page.items.length ? (
          <p role="status">
            No Spark attempts found{dag ? ` for ${dag}` : ""}.
          </p>
        ) : !visible.length ? (
          <p className="task-no-match">
            {checking
              ? "Checking remaining drivers for matches…"
              : "No matches on this page."}
          </p>
        ) : (
          <ol className="task-list" aria-label="Spark attempts">
            {sorted.map((row) => {
              const app = apps[row.id];
              return (
                <li key={row.id}>
                  <div className="task-identity">
                    <strong>{row.dag_id}</strong>
                    <span>
                      {taskName(row)} · Try {row.try_number}
                    </span>
                    <span className="task-meta mono">{row.run_id}</span>
                  </div>
                  <div>
                    <span className="task-label">Airflow</span>
                    <strong
                      className={
                        row.state === "failed" || row.state === "up_for_retry"
                          ? "task-failed"
                          : ""
                      }
                    >
                      {row.state?.replaceAll("_", " ") ?? "Unknown"}
                    </strong>
                    <time className="task-meta" dateTime={row.start_date}>
                      {new Date(row.start_date).toLocaleString()}
                    </time>
                  </div>
                  <div>
                    <span className="task-label">Spark</span>
                    <SparkState app={app} />
                  </div>
                  <div>
                    <span className="task-label">Driver requests</span>
                    <DriverRequests app={app} />
                    {order !== "newest" && unranked.has(row.id) && (
                      <span className="task-meta">
                        {order === "driver_cpu_request" ? "CPU" : "Memory"}{" "}
                        {app?.[order] ? "unrecognized" : "unavailable"}
                      </span>
                    )}
                  </div>
                  <button
                    type="button"
                    className="button button-secondary"
                    aria-label={`Open ${row.dag_id} / ${taskName(row)} / ${row.run_id}`}
                    onClick={() => setSelected(row)}
                  >
                    Open <Icon name="arrow" />
                  </button>
                </li>
              );
            })}
          </ol>
        )}
        <nav aria-label="Attempt pages" className="task-pagination">
          <button
            className="button button-secondary"
            disabled={!cursors.length}
            onClick={() => setCursors(cursors.slice(0, -1))}
          >
            Newer
          </button>
          <span className="muted">Page {cursors.length + 1}</span>
          <button
            className="button button-secondary"
            disabled={!page?.has_more}
            onClick={nextPage}
          >
            Older
          </button>
        </nav>
      </div>
    </div>
  );
}
