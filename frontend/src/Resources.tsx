import { useEffect, useState } from "react";
import { checkResponse, consolePath, errorMessage } from "./client";
import type { ConsoleApplication, ConsoleConfig } from "./types";
import "./resources.css";

type Quantities = { cpu_cores: number | null; memory_mib: number | null };
interface Container {
  name: string;
  requests: Quantities;
  limits: Quantities;
  usage: Quantities | null;
  attempt_hours: number | null;
}
interface Pod {
  name: string;
  uid: string;
  role: "driver" | "executor";
  phase: string;
  node: string | null;
  reasons: string[];
  restarts: number | null;
  containers: Container[];
  sampled_at: string | null;
  window_seconds: number | null;
}
interface Snapshot {
  observed_at: string;
  namespace: string;
  pods: Pod[];
  incomplete: boolean;
}

const number = new Intl.NumberFormat(undefined, {
  maximumSignificantDigits: 4,
});

function hours(containers: Container[], key: keyof Quantities, scale = 1) {
  let total = 0;
  let count = 0;
  for (const { requests, attempt_hours } of containers) {
    const value = requests[key];
    if (value !== null && attempt_hours !== null) {
      total += (value * attempt_hours) / scale;
      count++;
    }
  }
  return {
    amount: count ? total : null,
    complete: count === containers.length,
    label: count
      ? `${number.format(total)} (${count}/${containers.length})`
      : "Unavailable",
  };
}

function rate(text: string) {
  const value = text.trim();
  if (!value) return null;
  return value.length <= 24 && /^(?:\d+(?:\.\d*)?|\.\d+)$/.test(value)
    ? Number(value)
    : NaN;
}

function Cost({
  cpu,
  memory,
  partial,
}: {
  cpu: ReturnType<typeof hours>;
  memory: ReturnType<typeof hours>;
  partial: boolean;
}) {
  const [cpuText, setCpu] = useState("");
  const [memoryText, setMemory] = useState("");
  const cpuRate = rate(cpuText);
  const memoryRate = rate(memoryText);
  const cpuCost =
    cpuRate != null && cpu.amount != null ? cpuRate * cpu.amount : null;
  const memoryCost =
    memoryRate != null && memory.amount != null
      ? memoryRate * memory.amount
      : null;
  const incomplete =
    partial ||
    !cpu.complete ||
    !memory.complete ||
    cpuCost == null ||
    memoryCost == null;
  return (
    <details className="resource-cost">
      <summary>Estimate cost</summary>
      <p>
        Use the same currency or unit for both rates. Blank rates are excluded.
        Rates stay in this panel until you refresh or close it.
      </p>
      <div className="resource-grid">
        <label>
          Rate per CPU core-hour
          <input
            inputMode="decimal"
            autoComplete="off"
            aria-invalid={Number.isNaN(cpuRate)}
            value={cpuText}
            onChange={(event) => setCpu(event.target.value)}
          />
        </label>
        <label>
          Rate per GiB-hour
          <input
            inputMode="decimal"
            autoComplete="off"
            aria-invalid={Number.isNaN(memoryRate)}
            value={memoryText}
            onChange={(event) => setMemory(event.target.value)}
          />
        </label>
      </div>
      {Number.isNaN(cpuRate) || Number.isNaN(memoryRate) ? (
        <p role="alert">
          Use nonnegative rates with a decimal point, up to 24 characters.
        </p>
      ) : (
        (cpuRate != null || memoryRate != null) && (
          <output>
            {cpuCost == null && memoryCost == null ? (
              "Cost unavailable for the selected rates."
            ) : (
              <>
                <strong>
                  {incomplete ? "Partial cost estimate" : "Estimated cost"} ·{" "}
                  {number.format((cpuCost ?? 0) + (memoryCost ?? 0))}
                </strong>
                <span>
                  CPU {cpuCost == null ? "excluded" : number.format(cpuCost)} ·
                  Memory{" "}
                  {memoryCost == null ? "excluded" : number.format(memoryCost)}
                </span>
              </>
            )}
          </output>
        )
      )}
    </details>
  );
}

function memoryPressure(pod: Pod) {
  let highest: { fraction: number; name: string } | null = null;
  for (const { usage, limits, name } of pod.containers) {
    if (usage?.memory_mib == null || !limits.memory_mib) continue;
    const fraction = usage.memory_mib / limits.memory_mib;
    if (!highest || fraction > highest.fraction) highest = { fraction, name };
  }
  return highest;
}

function usedCores(pod: Pod) {
  let total = 0;
  for (const { usage } of pod.containers) {
    if (usage?.cpu_cores == null) return null;
    total += usage.cpu_cores;
  }
  return pod.containers.length ? total : null;
}

function nearMemoryLimit(pod: Pod) {
  const high = memoryPressure(pod);
  return high != null && high.fraction >= 0.9;
}

function memoryKill(pod: Pod) {
  return pod.reasons.some((reason) => reason.includes("OOMKilled"));
}

function overCpuRequest(pod: Pod) {
  return pod.containers.some(
    ({ usage, requests }) =>
      usage?.cpu_cores != null &&
      !!requests.cpu_cores &&
      usage.cpu_cores > requests.cpu_cores,
  );
}

function Sizing({ pods, incomplete }: Pick<Snapshot, "pods" | "incomplete">) {
  const containers = pods.flatMap((pod) => pod.containers);
  const cpu = hours(containers, "cpu_cores");
  const memory = hours(containers, "memory_mib", 1024);
  const oom = pods.some(memoryKill);
  const nearLimit = pods.some(nearMemoryLimit);
  const exceedsCpu = pods.some(overCpuRequest);
  const low = containers.some(
    ({ usage, requests }) =>
      usage?.cpu_cores != null &&
      !!requests.cpu_cores &&
      usage.cpu_cores < requests.cpu_cores * 0.25,
  );
  return (
    <div className="resource-summary">
      <strong>
        Estimated requests · Driver + {pods.length - 1}{" "}
        {pods.length === 2 ? "executor" : "executors"}
      </strong>
      <div className="resource-grid">
        <div>
          CPU core-hours<strong>{cpu.label}</strong>
        </div>
        <div>
          GiB-hours<strong>{memory.label}</strong>
        </div>
      </div>
      <p className="muted">
        Containers counted / inspected. Latest attempts only. Deleted pods and
        earlier attempts are excluded.
      </p>
      <Cost
        cpu={cpu}
        memory={memory}
        partial={incomplete || pods.some((pod) => pod.restarts !== 0)}
      />
      {oom ? (
        <p>
          Memory kill recorded. Check container limits, heap and Spark memory
          overhead before resizing.
        </p>
      ) : (
        nearLimit && (
          <p>
            Memory reached 90% of a limit. Check peak usage and Spark memory
            overhead.
          </p>
        )
      )}
      {exceedsCpu && (
        <p>
          CPU exceeds a request. Check for sustained demand and throttling
          during busy stages.
        </p>
      )}
      {low && (
        <p>
          CPU is below 25% of a request. Check task parallelism and skew across
          busy stages before reducing cores.
        </p>
      )}
      <p className="muted">
        Compare several representative samples before changing requests. Missing
        or stale metrics appear as —.
      </p>
    </div>
  );
}

function Comparison({
  container,
  metric,
}: {
  container: Container;
  metric: keyof Quantities;
}) {
  const usage = container.usage?.[metric];
  const request = container.requests[metric];
  const limit = container.limits[metric];
  const percent = usage != null && request ? (usage / request) * 100 : null;
  return (
    <div>
      <span>{metric === "cpu_cores" ? "CPU cores" : "Memory MiB"}</span>
      <strong>
        {usage == null ? "—" : number.format(usage)} /{" "}
        {request == null ? "—" : number.format(request)}
      </strong>
      <div className="resource-track" aria-hidden="true">
        {percent !== null && (
          <span
            className={percent > 100 ? "over-request" : ""}
            style={{ width: `${Math.min(percent, 100)}%` }}
          />
        )}
      </div>
      <span className="muted">
        {percent == null ? "" : `${number.format(percent)}% of request · `}Limit{" "}
        {limit == null ? "—" : number.format(limit)}
      </span>
    </div>
  );
}

const podFilters = [
  { label: "All pods", matches: () => true },
  { label: "Memory ≥ 90% of limit", matches: nearMemoryLimit },
  { label: "Memory kills", matches: memoryKill },
  { label: "CPU over request", matches: overCpuRequest },
  {
    label: "Awaiting a node",
    matches: (pod: Pod) => pod.phase === "Pending" && !pod.node,
    hint: "These pending pods have no assigned node. Check Diagnostics for scheduler events.",
  },
  {
    label: "Restarted",
    matches: (pod: Pod) => pod.restarts != null && pod.restarts > 0,
    hint: "Check previous exit reasons and container logs for repeated failures.",
  },
  { label: "Failed", matches: (pod: Pod) => pod.phase === "Failed" },
  {
    label: "Missing usage",
    matches: (pod: Pod) =>
      pod.phase === "Running" &&
      pod.containers.some(
        ({ usage }) => usage?.cpu_cores == null || usage.memory_mib == null,
      ),
    hint: "Running pods with missing CPU or memory samples. Check metrics access or retry after the next sampling interval.",
  },
];

type Order = "snapshot" | "memory" | "cpu" | "restarts";

function rank(pod: Pod, order: Order) {
  if (order === "cpu") {
    const cores = usedCores(pod);
    return {
      value: cores,
      label:
        cores == null
          ? "Total CPU unavailable"
          : `Total CPU · ${number.format(cores)} ${cores === 1 ? "core" : "cores"}`,
    };
  }
  const high = memoryPressure(pod);
  const pressure = high
    ? `Highest measured pressure · ${high.name} · ${number.format(high.fraction * 100)}% of memory limit`
    : "Memory pressure unavailable";
  if (order === "memory")
    return { value: high?.fraction ?? null, label: pressure };
  return {
    value: order === "restarts" ? pod.restarts : null,
    label: high && high.fraction >= 0.9 ? pressure : null,
  };
}

function PodDetails({
  pod,
  highlight,
}: {
  pod: Pod;
  highlight: string | null;
}) {
  return (
    <article className="resource-pod">
      <h4>
        {pod.role === "driver" ? "Driver" : "Executor"} · {pod.name}
      </h4>
      <p>
        {pod.phase} · {pod.node ?? "No node assigned"} · Restarts{" "}
        {pod.restarts ?? "—"}
      </p>
      {highlight && <strong className="resource-highlight">{highlight}</strong>}
      {pod.reasons.map((reason, i) => (
        <p className="resource-reason" key={i}>
          {reason}
        </p>
      ))}
      <p className="muted">
        {pod.sampled_at
          ? `Sample ${new Date(pod.sampled_at).toLocaleString()} · ${pod.window_seconds}s window`
          : "Usage unavailable"}
      </p>
      {pod.containers.map((container) => (
        <div key={container.name}>
          <div className="muted">{container.name} · Usage / request</div>
          <div className="resource-grid">
            <Comparison container={container} metric="cpu_cores" />
            <Comparison container={container} metric="memory_mib" />
          </div>
        </div>
      ))}
    </article>
  );
}

function PodList({ pods }: { pods: Pod[] }) {
  const [filter, setFilter] = useState("");
  const [issue, setIssue] = useState(podFilters[0]);
  const [order, setOrder] = useState<Order>("snapshot");
  const query = filter.trim().toLowerCase();
  const matches = pods
    .filter(
      (pod) =>
        issue.matches(pod) &&
        [pod.name, pod.role, pod.node, pod.phase, ...pod.reasons].some(
          (value) => value?.toLowerCase().includes(query),
        ),
    )
    .map((pod) => ({ pod, ...rank(pod, order) }));
  // Stable sort leaves ties in snapshot order. All measured values are nonnegative.
  if (order !== "snapshot")
    matches.sort((a, b) => (b.value ?? -1) - (a.value ?? -1));
  return (
    <>
      {pods.length > 1 && (
        <div className="resource-controls">
          <input
            type="search"
            aria-label="Filter pod details"
            placeholder="Pod, role, node, phase or reason"
            value={filter}
            onChange={(event) => setFilter(event.target.value)}
          />
          <label>
            Pod filter
            <select
              value={issue.label}
              onChange={(event) =>
                setIssue(podFilters[event.target.selectedIndex])
              }
            >
              {podFilters.map((option) => (
                <option key={option.label} value={option.label}>
                  {option.label} ({pods.filter(option.matches).length})
                </option>
              ))}
            </select>
          </label>
          <label>
            Sort pods
            <select
              value={order}
              onChange={(event) => setOrder(event.target.value as Order)}
            >
              <option value="snapshot">Snapshot order</option>
              <option value="memory">Memory pressure ↓</option>
              <option value="cpu">CPU usage in cores ↓</option>
              <option value="restarts">Restarts ↓</option>
            </select>
          </label>
        </div>
      )}
      {(query || issue !== podFilters[0] || order !== "snapshot") && (
        <div className="muted" role="status">
          <p>
            {matches.length} of {pods.length} pods match. Estimates include all
            inspected pods.
          </p>
          {matches.length > 0 && issue.hint && <p>{issue.hint}</p>}
          {order !== "snapshot" && (
            <p>Highest first. Unavailable values appear last.</p>
          )}
        </div>
      )}
      {matches.map(({ pod, label }) => (
        <PodDetails key={pod.uid} pod={pod} highlight={label} />
      ))}
    </>
  );
}

function Panel({ url, app }: { url: string; app: ConsoleApplication }) {
  const [attempt, setAttempt] = useState(0);
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [error, setError] = useState<string | null>(null);
  const { namespace, driver_pod, driver_uid } = app;
  useEffect(() => {
    if (!attempt) return;
    const controller = new AbortController();
    // Leave room for two five-second pod reads and four seconds of metrics.
    const deadline = window.setTimeout(() => {
      controller.abort();
      setError("Resource snapshot timed out. Please try again.");
    }, 20_000);
    async function read() {
      const response = await checkResponse(
        await fetch(url, {
          signal: controller.signal,
          credentials: "same-origin",
          cache: "no-store",
        }),
      );
      const result: Snapshot = await response.json();
      const driver = result?.pods?.[0];
      if (
        result?.namespace !== namespace ||
        driver?.role !== "driver" ||
        driver.uid !== driver_uid ||
        driver.name !== driver_pod
      )
        throw new Error(
          "Driver identity changed. Refresh the application snapshot.",
        );
      if (!controller.signal.aborted) setSnapshot(result);
    }
    read()
      .catch((failure) => {
        if (!controller.signal.aborted) setError(errorMessage(failure));
      })
      .finally(() => window.clearTimeout(deadline));
    return () => {
      window.clearTimeout(deadline);
      controller.abort();
    };
  }, [attempt, url, namespace, driver_pod, driver_uid]);

  const loading = !!attempt && !snapshot && !error;
  function change(next: number) {
    setSnapshot(null);
    setError(null);
    setAttempt(next);
  }
  return (
    <section className="resource-panel" aria-label="Resources and executors">
      <div className="resource-actions">
        <button
          className="button button-secondary"
          aria-expanded={!!attempt}
          onClick={() => change(attempt ? 0 : 1)}
        >
          {attempt ? "Hide resources" : "Resources and executors"}
        </button>
        {!!attempt && (
          <button
            className="button button-secondary"
            aria-disabled={loading}
            onClick={() => !loading && change(attempt + 1)}
          >
            {error ? "Retry resources" : "Refresh resources"}
          </button>
        )}
      </div>
      {loading && <p role="status">Reading pod requests and usage…</p>}
      {error && (
        <p className="notice notice-error" role="alert">
          {error}
        </p>
      )}
      {snapshot && (
        <>
          <p className="muted">
            Snapshot · {new Date(snapshot.observed_at).toLocaleString()}
          </p>
          {snapshot.incomplete && (
            <p className="notice" role="status">
              Partial snapshot. Some executors could not be verified, read or
              included within the 20-pod executor limit.
            </p>
          )}
          <Sizing pods={snapshot.pods} incomplete={snapshot.incomplete} />
          <PodList pods={snapshot.pods} />
        </>
      )}
    </section>
  );
}

export function Resources({
  config,
  app,
}: {
  config: ConsoleConfig;
  app: ConsoleApplication;
}) {
  if (
    config.embedded ||
    app.source !== "kubernetes" ||
    !app.namespace ||
    !app.driver_pod ||
    !app.driver_uid
  )
    return null;
  const query = new URLSearchParams({ driver_uid: app.driver_uid });
  const url = consolePath(
    config.basePath,
    `/webserver/api/apps/${encodeURIComponent(app.namespace)}/pods/${encodeURIComponent(app.driver_pod)}/resources?${query}`,
  );
  return <Panel key={url} url={url} app={app} />;
}
