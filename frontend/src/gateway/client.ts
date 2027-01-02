import type { Signals } from "./FleetSignals";

export interface Driver {
  id: string;
  profile: string;
  principal: string;
  state: string;
  app_id: string | null;
  driver_uid?: string | null;
  draining: boolean;
  recovery?: "retry_delete" | "verify_absence" | null;
  created_at: string;
  updated_at: string;
}

interface Lease {
  id: string;
  request_id: string;
  driver_id: string;
  app_id: string | null;
  driver_uid?: string | null;
  state: string;
  created_at?: string;
  ended_at?: string | null;
  expires_at: string;
  profile: string;
  principal: string;
  slots: number;
}

interface Session {
  id: string;
  lease_id: string;
  state: string;
  created_at: string;
}

export interface Overview {
  scheduler_enabled?: boolean;
  telemetry?: Signals | null;
  drivers: Driver[];
  leases: Lease[];
  sessions: Session[];
  counts: { drivers: number; leases: number; sessions: number };
}

export class AccessDenied extends Error {}

// Keep operator credentials on this origin. Never display an upstream error
// body (it could come from a proxy or contain private cluster information).
async function request(
  path: string,
  token: string,
  signal: AbortSignal,
  method: "GET" | "POST",
  body?: { action: "retry_delete" },
) {
  const response = await fetch(path, {
    method,
    headers: {
      Authorization: "Bearer " + token,
      ...(body && { "Content-Type": "application/json" }),
    },
    body: body && JSON.stringify(body),
    mode: "same-origin",
    redirect: "error",
    credentials: "omit",
    cache: "no-store",
    signal: AbortSignal.any([signal, AbortSignal.timeout(15000)]),
  });
  if (response.status === 401 || response.status === 403)
    throw new AccessDenied();
  if (!response.ok) throw new Error("Gateway request failed.");
  return response;
}

export async function overview(
  token: string,
  signal: AbortSignal,
): Promise<Overview> {
  const response = await request("/v1/overview", token, signal, "GET");
  const data: Overview = await response.json();
  if (
    !["drivers", "leases", "sessions"].every((key) => {
      const kind = key as keyof Overview["counts"];
      return (
        Number.isSafeInteger(data.counts[kind]) &&
        data.counts[kind] >= 0 &&
        Array.isArray(data[kind]) &&
        data[kind].every(
          (item) =>
            typeof item.id === "string" &&
            item.id &&
            typeof item.state === "string",
        )
      );
    }) ||
    !data.drivers.every(
      (driver) =>
        typeof driver.draining === "boolean" &&
        (driver.recovery == null ||
          driver.recovery === "retry_delete" ||
          driver.recovery === "verify_absence") &&
        (driver.driver_uid == null || typeof driver.driver_uid === "string") &&
        typeof driver.principal === "string" &&
        typeof driver.profile === "string" &&
        (driver.app_id === null || typeof driver.app_id === "string"),
    ) ||
    !data.leases.every(
      (lease) =>
        typeof lease.driver_id === "string" &&
        typeof lease.request_id === "string" &&
        (lease.driver_uid == null || typeof lease.driver_uid === "string") &&
        (lease.created_at == null || typeof lease.created_at === "string") &&
        (lease.ended_at == null || typeof lease.ended_at === "string") &&
        typeof lease.principal === "string" &&
        typeof lease.profile === "string" &&
        (lease.app_id === null || typeof lease.app_id === "string") &&
        Number.isSafeInteger(lease.slots),
    ) ||
    !data.sessions.every((session) => typeof session.lease_id === "string")
  )
    throw new Error("Invalid gateway snapshot.");
  return data;
}

export async function drain(token: string, id: string, signal: AbortSignal) {
  const result = await request(
    "/v1/drivers/" + encodeURIComponent(id) + "/drain",
    token,
    signal,
    "POST",
  );
  if (result.status !== 204) throw new Error("Drain unconfirmed.");
}

export async function retryCleanup(
  token: string,
  id: string,
  signal: AbortSignal,
) {
  const result = await request(
    "/v1/drivers/" + encodeURIComponent(id) + "/reconcile",
    token,
    signal,
    "POST",
    { action: "retry_delete" },
  );
  if (result.status !== 202) throw new Error("Cleanup retry unconfirmed.");
}

export interface Placement {
  driver_id: string;
  profile: string;
  revision: string;
  current_policy: boolean;
  isolation: string;
  team: string | null;
  draining: boolean;
  state: string;
  slot_limit: number | null;
  grant_floor: number | null;
  runtime_until: string | null;
  named_detach_seconds: number | null;
  members: {
    principal: string;
    lease_id: string;
    slots: number;
    expires_at: string;
    state: string;
    kind: string;
    attachment: string | null;
  }[];
}

export async function placement(
  token: string,
  id: string,
  signal: AbortSignal,
): Promise<Placement> {
  const result = await request(
    "/v1/drivers/" + encodeURIComponent(id) + "/placement",
    token,
    signal,
    "GET",
  );
  const data: Placement = await result.json();
  const text = (value: unknown) => typeof value === "string";
  if (
    data.driver_id !== id ||
    ![data.profile, data.revision, data.isolation, data.state].every(text) ||
    !(data.team === null || text(data.team)) ||
    !(data.runtime_until === null || text(data.runtime_until)) ||
    typeof data.draining !== "boolean" ||
    typeof data.current_policy !== "boolean" ||
    ![data.slot_limit, data.grant_floor, data.named_detach_seconds].every(
      (v) => v === null || Number.isSafeInteger(v),
    ) ||
    !Array.isArray(data.members) ||
    data.members.length > 256 ||
    !data.members.every(
      (m) =>
        [m.principal, m.state, m.kind, m.lease_id, m.expires_at].every(text) &&
        (m.attachment === null || text(m.attachment)) &&
        Number.isSafeInteger(m.slots),
    )
  )
    throw new Error("Invalid placement snapshot.");
  return data;
}

export type JobView = "unknown" | "active";

export interface Queue {
  observed_at: string;
  queued: number;
  scheduled: number;
  max_queued: number;
  active: number;
  unresolved: number;
  max_running: number;
  held_cpu_millis: number;
  held_memory_mib: number;
  cpu_millis: number;
  memory_mib: number;
  jobs: {
    id: string;
    state: string;
    since: string;
    cpu_millis: number;
    memory_mib: number;
  }[];
  next_after: string | null;
}

export async function inspectQueue(
  token: string,
  view: JobView,
  after: string,
  signal: AbortSignal,
) {
  const params = new URLSearchParams({ view });
  if (after) params.set("after", after);
  const response = await request(
    "/v1/operator/queue?" + params.toString(),
    token,
    signal,
    "GET",
  );
  const data: Queue = await response.json();
  const count = (n: number) => Number.isSafeInteger(n) && n >= 0;
  const id = (s: string) =>
    typeof s === "string" &&
    /^[a-f\d]{8}(-[a-f\d]{4}){3}-[a-f\d]{12}$/i.test(s);
  const timestamp = (s: string) =>
    typeof s === "string" && Number.isFinite(Date.parse(s));
  const states =
    view === "unknown" ? ["unknown"] : ["dispatching", "running", "cancelling"];
  if (
    !timestamp(data.observed_at) ||
    ![
      data.queued,
      data.scheduled,
      data.max_queued,
      data.active,
      data.unresolved,
      data.max_running,
      data.cpu_millis,
      data.memory_mib,
      data.held_cpu_millis,
      data.held_memory_mib,
    ].every(count) ||
    !(data.next_after === null || id(data.next_after)) ||
    !Array.isArray(data.jobs) ||
    data.jobs.length > 50 ||
    !data.jobs.every(
      (job) =>
        id(job.id) &&
        states.includes(job.state) &&
        timestamp(job.since) &&
        count(job.cpu_millis) &&
        count(job.memory_mib),
    )
  )
    throw new Error("Invalid queue snapshot.");
  return data;
}
