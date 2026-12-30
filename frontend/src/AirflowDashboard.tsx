import { useEffect, useState, type ReactNode } from "react";
import { StatusBadge } from "./Applications";
import { checkResponse, errorMessage } from "./client";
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
          signal,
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
        {error ? (
          <p role="alert">{error}</p>
        ) : !page ? (
          <p role="status">Loading Spark tasks…</p>
        ) : !page.items.length ? (
          <p role="status">
            No Spark attempts found{dag ? ` for ${dag}` : ""}.
          </p>
        ) : (
          <ol className="task-list" aria-label="Spark attempts">
            {page.items.map((row) => {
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
