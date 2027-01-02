import { useState } from "react";

const fields = [
  "driver_limit",
  "saturated_profiles",
  "starting_leases",
  "idle_drivers",
  "deleting_drivers",
  "quarantined_drivers",
  "submissions_1h",
  "warm_grants_1h",
  "busy_submissions_1h",
  "startup_timeouts_1h",
  "idle_driver_seconds_1h",
  "idle_cpu_core_seconds_1h",
  "idle_memory_gib_seconds_1h",
  "idle_unpriced_seconds_1h",
  "cleaned_drivers_1h",
  "cleanup_retries_1h",
  "unconfirmed_operations_1h",
] as const;
export type Signals = Record<(typeof fields)[number], number> & {
  ready_p95_seconds_1h: number | null;
  warm_ratio_1h: number | null;
};

const number = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });

function hours(seconds: number) {
  return number.format(seconds / 3600);
}

function IdleCost({ data }: { data: Signals }) {
  const [cpu, setCpu] = useState("");
  const [memory, setMemory] = useState("");
  const estimate =
    (data.idle_cpu_core_seconds_1h * Number(cpu) +
      data.idle_memory_gib_seconds_1h * Number(memory)) /
    3600;
  const valid =
    cpu &&
    memory &&
    Number(cpu) >= 0 &&
    Number(memory) >= 0 &&
    Number.isFinite(estimate);
  return (
    <div className="gw-price">
      <p>
        Idle drivers reserved {hours(data.idle_cpu_core_seconds_1h)} core-hours
        and {hours(data.idle_memory_gib_seconds_1h)} GiB-hours in the past hour.
        Use the same currency for both rates. This estimate excludes executors
        and service overhead.
      </p>
      {data.idle_unpriced_seconds_1h > 0 && (
        <p className="status-failed">
          Missing requests for {number.format(data.idle_unpriced_seconds_1h)}{" "}
          idle driver-seconds. The estimate covers only known requests.
        </p>
      )}
      <label>
        Per core-hour
        <input
          type="number"
          min="0"
          step="any"
          value={cpu}
          onChange={(e) => setCpu(e.target.value)}
        />
      </label>
      <label>
        Per GiB-hour
        <input
          type="number"
          min="0"
          step="any"
          value={memory}
          onChange={(e) => setMemory(e.target.value)}
        />
      </label>
      <output aria-label="Estimated idle cost">
        {valid
          ? "Estimated cost " + estimate.toFixed(4)
          : "Enter two nonnegative rates"}
      </output>
    </div>
  );
}

export function FleetSignals({
  data,
  drivers,
}: {
  data: Signals;
  drivers: number;
}) {
  const [showCost, setShowCost] = useState(false);
  const p95 = data.ready_p95_seconds_1h;
  const warm = data.warm_ratio_1h;
  if (
    !fields.every((key) => Number.isFinite(data[key]) && data[key] >= 0) ||
    (p95 !== null && !Number.isFinite(p95)) ||
    (warm !== null && !Number.isFinite(warm))
  )
    return <p className="notice notice-warning">Fleet metrics unavailable.</p>;
  return (
    <section className="gw-signals" aria-label="Capacity and reuse">
      <div className="gw-capacity">
        <strong>
          {drivers} / {data.driver_limit} driver slots
        </strong>
        <meter
          min={0}
          max={Math.max(1, data.driver_limit)}
          value={drivers}
          aria-label="Driver slots in use"
        />
        <span className={data.saturated_profiles ? "status-failed" : "muted"}>
          {data.saturated_profiles}{" "}
          {data.saturated_profiles === 1 ? "profile" : "profiles"} at capacity
        </span>
        <span>
          {data.idle_drivers} idle · {data.deleting_drivers} deleting ·{" "}
          {data.quarantined_drivers} quarantined
        </span>
      </div>
      <dl>
        <div>
          <dt>Warm reuse · 1h</dt>
          <dd>{warm === null ? "—" : number.format(100 * warm) + "%"}</dd>
          <dd>
            {data.warm_grants_1h} of {data.submissions_1h}{" "}
            {data.submissions_1h === 1 ? "submission" : "submissions"}
          </dd>
        </div>
        <div>
          <dt>Time to ready · 1h</dt>
          <dd>
            {p95 === null ? "—" : number.format(p95) + " s"} <small>p95</small>
          </dd>
          <dd>{data.starting_leases} starting now</dd>
        </div>
        <div>
          <dt>Capacity refusals · 1h</dt>
          <dd>{data.busy_submissions_1h}</dd>
          <dd>
            {data.startup_timeouts_1h} startup{" "}
            {data.startup_timeouts_1h === 1 ? "timeout" : "timeouts"}
          </dd>
        </div>
        <div>
          <dt>Idle driver-hours · 1h</dt>
          <dd>{hours(data.idle_driver_seconds_1h)}</dd>
          <dd>
            <button
              aria-expanded={showCost}
              onClick={() => setShowCost(!showCost)}
            >
              {showCost ? "Hide estimate" : "Estimate idle cost"}
            </button>
          </dd>
        </div>
        <div>
          <dt>Drivers cleaned up · 1h</dt>
          <dd>{data.cleaned_drivers_1h}</dd>
          <dd>
            {data.cleanup_retries_1h} cleanup{" "}
            {data.cleanup_retries_1h === 1 ? "retry" : "retries"}
          </dd>
        </div>
      </dl>
      {showCost && <IdleCost data={data} />}
      {data.unconfirmed_operations_1h > 0 && (
        <p className="notice notice-warning">
          Unconfirmed operations in the last hour ·{" "}
          {data.unconfirmed_operations_1h}. Check write outcomes before
          retrying.
        </p>
      )}
    </section>
  );
}
