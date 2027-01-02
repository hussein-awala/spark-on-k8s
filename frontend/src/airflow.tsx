import { useEffect, useMemo, useRef, useState } from "react";
import { AirflowDashboard } from "./AirflowDashboard";
import { SparkConsole } from "./SparkConsole";
import {
  checkResponse,
  driverHeaders,
  errorMessage,
  readDiagnosis,
  snapshotSignal,
} from "./client";
import type { ConsoleApplication, ConsoleTransport } from "./types";
import "./styles.css";

interface AirflowProps {
  dagId?: string;
  runId?: string;
  taskId?: string;
  mapIndex?: string | number;
  taskInstance?: {
    try_number: number;
    region_id?: string | null;
    region_index?: number | null;
  };
}
interface Capabilities {
  namespace: string;
  can_kill: boolean;
  can_delete: boolean;
  partial_submission?: boolean;
  spark_ui_url: string | null;
  spark_history_url: string | null;
}

function taskQuery(props: AirflowProps): string | null {
  const { dagId, runId, taskId, taskInstance, mapIndex } = props;
  if (
    !dagId ||
    !runId ||
    !taskId ||
    !taskInstance ||
    taskInstance.try_number < 1
  )
    return null;
  const query = new URLSearchParams({
    dag_id: dagId,
    run_id: runId,
    task_id: taskId,
    try_number: String(taskInstance.try_number),
  });
  if (taskInstance.region_id && taskInstance.region_index != null) {
    query.set("region_id", taskInstance.region_id);
    query.set("region_index", String(taskInstance.region_index));
  } else {
    query.set("map_index", String(mapIndex ?? -1));
  }
  return query.toString();
}

function pluginBase(): URL {
  return new URL("spark-on-k8s/", document.baseURI);
}

function safeLink(value: string | null): string | null {
  if (!value) return null;
  try {
    const url = new URL(value);
    return ["https:", "http:"].includes(url.protocol) ? url.href : null;
  } catch {
    return null;
  }
}

function TaskConsole({ query, label }: { query: string; label: string }) {
  const [capabilities, setCapabilities] = useState<Capabilities | null>(null);
  const capabilitiesRef = useRef<Capabilities | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [attempt, setAttempt] = useState(0);
  const adapter = useMemo(() => {
    const endpoint = (path: string) => {
      const url = new URL(`api/${path}`, pluginBase());
      url.search = query;
      return url;
    };
    async function request(path: string, options: RequestInit = {}) {
      return checkResponse(
        await fetch(endpoint(path), {
          ...options,
          credentials: "same-origin",
        }),
      );
    }
    async function refreshCapabilities(signal?: AbortSignal) {
      const response = await request("capabilities", {
        signal: snapshotSignal(signal),
        cache: "no-store",
      });
      const next = (await response.json()) as Capabilities;
      if (!signal?.aborted) {
        capabilitiesRef.current = next;
        setCapabilities(next);
      }
      return next;
    }
    const transport: ConsoleTransport = {
      async diagnoseApp(app, signal) {
        const response = await request("diagnostics", {
          signal,
          headers: driverHeaders(app.driver_uid),
          cache: "no-store",
        });
        return readDiagnosis(response, app);
      },
      async listApps({ signal }) {
        const [response] = await Promise.all([
          request("application", {
            signal: snapshotSignal(signal),
            cache: "no-store",
          }),
          refreshCapabilities(signal),
        ]);
        const application = (await response.json()) as ConsoleApplication;
        return { items: [application], next_cursor: null };
      },
      async listHistory({ signal }) {
        const response = await request("history", {
          signal: snapshotSignal(signal),
          cache: "no-store",
        });
        return ((await response.json()) as { items: ConsoleApplication[] })
          .items;
      },
      async killApp(_namespace, _appId, driverUid) {
        await request("kill", {
          method: "POST",
          headers: {
            "X-Spark-On-K8s-Action": "true",
            ...driverHeaders(driverUid),
          },
        });
      },
      async deleteApp(_namespace, _appId, driverUid) {
        await request("application", {
          method: "DELETE",
          headers: {
            "X-Spark-On-K8s-Action": "true",
            ...driverHeaders(driverUid),
          },
        });
      },
      openLogs(_namespace, _appId, tail, driverUid) {
        const url = endpoint("logs");
        url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
        url.searchParams.set("tail", String(tail));
        if (driverUid != null) url.searchParams.set("driver_uid", driverUid);
        return new WebSocket(url);
      },
      sparkUiUrl: () => safeLink(capabilitiesRef.current?.spark_ui_url ?? null),
      historyUrl: () =>
        safeLink(capabilitiesRef.current?.spark_history_url ?? null),
    };
    return { transport, refreshCapabilities };
  }, [query]);

  useEffect(() => {
    const controller = new AbortController();
    setError(null);
    void adapter
      .refreshCapabilities(controller.signal)
      .catch((reason: unknown) => {
        if (!controller.signal.aborted) setError(errorMessage(reason));
      });
    return () => controller.abort();
  }, [adapter, attempt]);

  if (error)
    return (
      <div className="spark-console console-embedded">
        <div className="console-content">
          <p role="alert">{error}</p>
          <button
            className="button button-secondary"
            onClick={() => setAttempt((value) => value + 1)}
          >
            Retry
          </button>
        </div>
      </div>
    );
  if (!capabilities)
    return (
      <div className="spark-console console-embedded">
        <p role="status">Loading Spark task…</p>
      </div>
    );
  return (
    <SparkConsole
      transport={adapter.transport}
      config={{
        basePath: "",
        namespace: capabilities.namespace,
        refreshInterval: 10,
        // A task attempt's application does not restart once it has finished.
        stopRefreshWhenFinished: true,
        allowKill: capabilities.can_kill,
        allowDelete: capabilities.can_delete,
        historyEnabled: Boolean(capabilities.spark_history_url),
        version: "",
        view: "apps",
        embedded: true,
        namespaceEditable: false,
        contextLabel: label,
        partialSubmission: capabilities.partial_submission === true,
      }}
    />
  );
}

function useTaskStyles() {
  useEffect(() => {
    const href = new URL("static/console.css", pluginBase()).href;
    if (!document.querySelector("link[data-spark-task-styles]")) {
      const link = document.createElement("link");
      link.rel = "stylesheet";
      link.href = href;
      link.dataset.sparkTaskStyles = "true";
      document.head.append(link);
    }
  }, []);
}

function AirflowSparkDashboard() {
  useTaskStyles();
  return (
    <AirflowDashboard
      base={pluginBase()}
      renderTask={(query, label) => (
        <TaskConsole key={query} query={query} label={label} />
      )}
    />
  );
}

export function AirflowSparkConsole(props: AirflowProps) {
  useTaskStyles();
  const query = taskQuery(props);
  if (!query)
    return (
      <div className="spark-console console-embedded">
        <p role="status">Open a task attempt to view its Spark application.</p>
      </div>
    );
  return (
    <TaskConsole
      key={query}
      query={query}
      label={`${props.dagId} / ${props.taskId}`}
    />
  );
}

// Airflow mounts components by their registered plugin name in its React tree.
const components = globalThis as unknown as Record<string, unknown>;
components["Spark on Kubernetes"] = AirflowSparkConsole;
components["Spark applications"] = AirflowSparkDashboard;
