import type {
  ApplicationPage,
  ConsoleApplication,
  ConsoleConfig,
  ConsoleTransport,
  Diagnosis,
  RunHistoryConfig,
  RunIdentity,
  RunPage,
} from "./types";

function pathSegments(path: string, prefix: boolean): string[] {
  if (
    !path.startsWith("/") ||
    path.startsWith("//") ||
    /[\\\u0000-\u001f\u007f?#]/u.test(path)
  )
    throw new Error("Invalid console path");
  let end = path.length;
  while (prefix && end > 0 && path[end - 1] === "/") end -= 1;
  const pathname = path.slice(0, end);
  if (!pathname || pathname === "/") return [];
  return pathname
    .slice(1)
    .split("/")
    .map((segment) => {
      const decoded = decodeURIComponent(segment);
      if (
        (prefix && !segment) ||
        decoded === "." ||
        decoded === ".." ||
        /[\u0000-\u001f\u007f]/u.test(decoded) ||
        (prefix && /[/\\]/u.test(decoded))
      )
        throw new Error("Invalid console path");
      return encodeURIComponent(decoded);
    });
}

export function consolePath(basePath: string, path: string): string {
  const queryStart = path.indexOf("?");
  const pathname = queryStart < 0 ? path : path.slice(0, queryStart);
  const query = queryStart < 0 ? "" : path.slice(queryStart);
  if (/[#\u0000-\u001f\u007f]/u.test(query))
    throw new Error("Invalid console query");
  const prefix = basePath ? pathSegments(basePath, true) : [];
  const route = pathSegments(pathname, false);
  // Encode each component before adding separators: a normalized prefix must
  // never become a scheme or a network-path reference such as //other-host.
  const trailingSlash = pathname === "/" && prefix.length ? "/" : "";
  return `/${[...prefix, ...route].join("/")}${trailingSlash}${query}`;
}

export function appLogsPath(
  config: ConsoleConfig,
  app: ConsoleApplication,
): string {
  return consolePath(
    config.basePath,
    `/webserver/logs/${encodeURIComponent(app.namespace ?? "")}/${encodeURIComponent(app.app_id)}?tail=1000`,
  );
}

export function appUIPath(
  config: ConsoleConfig,
  app: ConsoleApplication,
): string {
  return consolePath(
    config.basePath,
    `/webserver/ui/${encodeURIComponent(app.namespace ?? "")}/${encodeURIComponent(app.app_id)}`,
  );
}

export function appHistoryPath(
  config: ConsoleConfig,
  app: ConsoleApplication,
): string {
  return consolePath(
    config.basePath,
    `/webserver/ui-history/history/${encodeURIComponent(app.app_id)}`,
  );
}

export function runPath(config: ConsoleConfig, run: RunIdentity): string {
  const { namespace, app_id, driver_pod, driver_uid } = run;
  const query = new URLSearchParams({
    namespace,
    app_id,
    driver_pod,
    driver_uid,
  });
  return consolePath(config.basePath, `/webserver/run?${query}`);
}

export function driverHeaders(
  driverUid?: string | null,
): Record<string, string> {
  return driverUid == null ? {} : { "X-Spark-Driver-Uid": driverUid };
}

export function errorMessage(error: unknown): string {
  return error instanceof Error
    ? error.message
    : "Something went wrong. Please try again.";
}

export class ConsoleRequestError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

export async function checkResponse(response: Response): Promise<Response> {
  if (response.ok) return response;
  let message = `The request failed (${response.status}). Please try again.`;
  const body = await response.text();
  try {
    const data = JSON.parse(body) as {
      detail?: string | { message?: string };
      message?: string;
      error?: { message?: string };
    };
    const detail =
      typeof data.detail === "string" ? data.detail : data.detail?.message;
    message = detail || data.message || data.error?.message || message;
  } catch {
    if (body && !body.trimStart().startsWith("<")) message = body.slice(0, 500);
  }
  throw new ConsoleRequestError(message, response.status);
}

export function createConsoleTransport(
  config: Pick<ConsoleConfig, "basePath">,
): ConsoleTransport {
  const url = (path: string) => consolePath(config.basePath, path);
  return {
    async runsConfig(signal): Promise<RunHistoryConfig> {
      const response = await checkResponse(
        await fetch(url("/runs/v1/config"), {
          signal,
          credentials: "same-origin",
        }),
      );
      return response.json() as Promise<RunHistoryConfig>;
    },
    async listRuns({
      namespace,
      status,
      presence,
      q,
      from,
      to,
      limit,
      cursor,
      signal,
    }): Promise<RunPage> {
      const query = new URLSearchParams({ namespace, limit: String(limit) });
      if (status) query.set("status", status);
      if (presence) query.set("presence", presence);
      if (q) query.set("q", q);
      if (from) query.set("from", from);
      if (to) query.set("to", to);
      if (cursor) query.set("cursor", cursor);
      const response = await checkResponse(
        await fetch(url(`/runs/v1?${query}`), {
          signal,
          credentials: "same-origin",
        }),
      );
      return response.json() as Promise<RunPage>;
    },
    async diagnoseApp(app, signal): Promise<Diagnosis> {
      const response = await checkResponse(
        await fetch(
          url(
            `/webserver/api/apps/${encodeURIComponent(app.namespace ?? "")}/pods/${encodeURIComponent(app.driver_pod ?? "")}/diagnostics`,
          ),
          { signal, credentials: "same-origin" },
        ),
      );
      return readDiagnosis(response, app);
    },
    async listApps({
      namespace,
      limit,
      cursor,
      signal,
    }): Promise<ApplicationPage> {
      const query = new URLSearchParams({ namespace, limit: String(limit) });
      if (cursor) query.set("continue_from", cursor);
      const response = await checkResponse(
        await fetch(url(`/webserver/api/apps?${query}`), {
          signal,
          credentials: "same-origin",
        }),
      );
      return response.json() as Promise<ApplicationPage>;
    },
    async listHistory({ signal }): Promise<ConsoleApplication[]> {
      const response = await checkResponse(
        await fetch(url("/webserver/api/history"), {
          signal,
          credentials: "same-origin",
        }),
      );
      const data = (await response.json()) as { items: ConsoleApplication[] };
      return data.items;
    },
    async killApp(namespace, appId, driverUid): Promise<void> {
      await checkResponse(
        await fetch(
          url(
            `/app/${encodeURIComponent(namespace)}/${encodeURIComponent(appId)}`,
          ),
          {
            method: "PATCH",
            headers: driverHeaders(driverUid),
            credentials: "same-origin",
          },
        ),
      );
    },
    async deleteApp(namespace, appId, driverUid): Promise<void> {
      await checkResponse(
        await fetch(
          url(
            `/app/${encodeURIComponent(namespace)}/${encodeURIComponent(appId)}`,
          ),
          {
            method: "DELETE",
            headers: driverHeaders(driverUid),
            credentials: "same-origin",
          },
        ),
      );
    },
    openLogs(namespace, appId, tail): WebSocket {
      const target = new URL(
        url(
          `/webserver/ws/logs/${encodeURIComponent(namespace)}/${encodeURIComponent(appId)}?tail=${tail}`,
        ),
        window.location.origin,
      );
      target.protocol = target.protocol === "https:" ? "wss:" : "ws:";
      return new WebSocket(target);
    },
  };
}

export async function readDiagnosis(
  response: Response,
  app: ConsoleApplication,
): Promise<Diagnosis> {
  const { application, diagnosis } = (await response.json()) as {
    application: ConsoleApplication;
    diagnosis: Diagnosis;
  };
  // With only spark-app-selector, the list uses the pod name and the report
  // uses the selector. Still verify the pod and its creation time on reuse.
  const usesPodName = !app.driver_logs && app.app_id === app.driver_pod;
  if (
    application?.source !== "kubernetes" ||
    (app.driver_uid && application.driver_uid !== app.driver_uid) ||
    application.created_at !== app.created_at ||
    application.app_id !== app.app_id ||
    application.driver_logs !== app.driver_logs ||
    application.namespace !== app.namespace ||
    application.driver_pod !== app.driver_pod ||
    !diagnosis?.app_id ||
    (!usesPodName && diagnosis.app_id !== app.app_id) ||
    diagnosis.namespace !== app.namespace ||
    diagnosis.driver_pod !== app.driver_pod
  )
    throw new Error(
      "Diagnostics belong to a different driver. Refresh the application snapshot and try again.",
    );
  return diagnosis;
}

export function mergeApplications(
  live: ConsoleApplication[],
  history: ConsoleApplication[],
): ConsoleApplication[] {
  const applications = new Map(live.map((app) => [app.app_id, app]));
  for (const archive of history) {
    const existing = applications.get(archive.app_id);
    applications.set(
      archive.app_id,
      existing
        ? { ...existing, spark_history_proxy: true }
        : {
            ...archive,
            source: "history",
            namespace: null,
            driver_logs: false,
            spark_ui_proxy: false,
          },
    );
  }
  return [...applications.values()];
}

export function canManage(app: ConsoleApplication): boolean {
  return (
    app.source === "kubernetes" && app.driver_logs && Boolean(app.namespace)
  );
}
