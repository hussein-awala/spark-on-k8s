import { readFile } from "node:fs/promises";
import {
  expect,
  test,
  type Page,
  type Request,
  type Route,
  type WebSocketRoute,
} from "@playwright/test";
import { application, incident } from "./data";
import type { TaskProps } from "./airflow-fixture";

const bundle = new URL(
  "../../spark_on_k8s/airflow/ui/static/airflow.js",
  import.meta.url,
);
const stylesheet = new URL(
  "../../spark_on_k8s/airflow/ui/static/console.css",
  import.meta.url,
);
const capabilities = {
  namespace: "analytics",
  can_kill: false,
  can_delete: false,
  spark_ui_url: "https://spark.example.test/webserver/ui/analytics/report-1",
  spark_history_url:
    "https://spark.example.test/webserver/ui-history/history/report-1",
};

async function builtPlugin(page: Page) {
  // Exercise the shipped IIFE against the host's React, not a source-only test build.
  const [javascript, css] = await Promise.all([
    readFile(bundle),
    readFile(stylesheet),
  ]);
  await page.route("**/spark-on-k8s/static/airflow.js", (route) =>
    route.fulfill({ contentType: "text/javascript", body: javascript }),
  );
  await page.route("**/spark-on-k8s/static/console.css", (route) =>
    route.fulfill({ contentType: "text/css", body: css }),
  );
}

async function api(
  page: Page,
  overrides: {
    capabilities?: typeof capabilities;
    handle?: (route: Route) => Promise<boolean>;
  } = {},
) {
  const requests: Request[] = [];
  await page.route("**/spark-on-k8s/api/**", async (route) => {
    requests.push(route.request());
    if (await overrides.handle?.(route)) return;
    const pathname = new URL(route.request().url()).pathname;
    if (pathname.endsWith("/capabilities"))
      return route.fulfill({ json: overrides.capabilities || capabilities });
    if (pathname.endsWith("/history"))
      return route.fulfill({
        json: {
          items: [
            application({
              source: "history",
              status: "Succeeded",
              spark_history_proxy: true,
            }),
          ],
        },
      });
    if (pathname.endsWith("/application"))
      return route.fulfill({ json: application() });
    await route.fulfill({
      status: 404,
      json: { detail: "Unexpected plugin endpoint" },
    });
  });
  return requests;
}

function queryOf(request: Request) {
  return Object.fromEntries(new URL(request.url()).searchParams);
}

test.beforeEach(async ({ page }) => {
  await builtPlugin(page);
});

for (const [label, base] of [
  ["absolute URL", "https://untrusted.example/"],
  ["protocol-relative URL", "//untrusted.example/"],
  ["backslash authority", String.raw`/\\untrusted.example/`],
  ["JavaScript URL", "javascript:void(0)"],
  ["data URL", "data:text/html,fixture"],
  ["unknown path", "/unsupported/"],
]) {
  test(`host fixture rejects ${label} before loading the plugin`, async ({
    page,
  }) => {
    const errors: string[] = [];
    const pluginScripts: string[] = [];
    page.on("pageerror", (error) => errors.push(error.message));
    page.on("request", (request) => {
      if (request.url().includes("spark-on-k8s/static/airflow.js"))
        pluginScripts.push(request.url());
    });
    const requests = await api(page);
    await page.goto(
      `/tests/airflow-fixture.html?${new URLSearchParams({ base })}`,
    );
    await expect
      .poll(() => errors)
      .toContain("Unsupported Airflow fixture base path");
    await expect(page.locator("base")).toHaveCount(0);
    expect(pluginScripts).toEqual([]);
    expect(requests).toEqual([]);
  });
}

test("warns about a partial submission only on the affected attempt", async ({
  page,
}) => {
  await api(page, {
    handle: async (route) => {
      const url = new URL(route.request().url());
      if (
        !url.pathname.endsWith("/capabilities") ||
        url.searchParams.get("try_number") !== "2"
      )
        return false;
      await route.fulfill({
        json: { ...capabilities, partial_submission: true },
      });
      return true;
    },
  });
  await page.goto("/tests/airflow-fixture.html");
  const warning = page.getByText("Submission failed after driver creation.");
  await expect(warning).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
  await page.evaluate(() =>
    window.airflowFixture.render({
      dagId: "daily_sales",
      runId: "scheduled__2026-11-07T09:00:00+00:00",
      taskId: "aggregate",
      taskInstance: { try_number: 3 },
    }),
  );
  await expect(warning).toHaveCount(0);
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
});

test("native bundle shares host React and binds every request to the task under an Airflow prefix", async ({
  page,
}) => {
  const errors: string[] = [];
  page.on("pageerror", (error) => errors.push(error.message));
  const requests = await api(page);
  const params = new URLSearchParams({
    base: "/teams/production/airflow/",
    dagId: "sales/daily & regional",
    runId: "manual__2026-11-07T09:00:00+00:00",
    taskId: "group.aggregate?part=1",
    mapIndex: "3",
    tryNumber: "4",
  });
  await page.goto(`/tests/airflow-fixture.html?${params}`);
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
  await expect(page.getByRole("complementary")).toHaveCount(0);
  await expect(
    page.getByRole("textbox", { name: "Namespace", exact: true }),
  ).toHaveCount(0);
  await expect(
    page.getByText("Showing 1 of 1 loaded applications"),
  ).toBeVisible();
  await expect(
    page.getByRole("link", { name: /^Spark UI for / }),
  ).toHaveAttribute("href", capabilities.spark_ui_url);
  await expect(
    page.getByRole("link", { name: /^History for / }),
  ).toHaveAttribute("href", capabilities.spark_history_url);
  expect(requests.length).toBeGreaterThanOrEqual(3);
  for (const request of requests) {
    expect(new URL(request.url()).pathname).toMatch(
      /^\/teams\/production\/airflow\/spark-on-k8s\/api\//,
    );
    expect(queryOf(request)).toEqual({
      dag_id: "sales/daily & regional",
      run_id: "manual__2026-11-07T09:00:00+00:00",
      task_id: "group.aggregate?part=1",
      map_index: "3",
      try_number: "4",
    });
  }
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  await expect(
    page
      .getByRole("dialog")
      .getByRole("button", { name: /Stop application|Delete application/ }),
  ).toHaveCount(0);
  expect(errors).toEqual([]);
});

test("region-aware Airflow tasks use region coordinates instead of a conflicting map index", async ({
  page,
}) => {
  const requests = await api(page);
  await page.goto(
    "/tests/airflow-fixture.html?regionId=task-group%2Fbranch&regionIndex=7&mapIndex=99",
  );
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
  expect(requests.length).toBeGreaterThanOrEqual(2);
  for (const request of requests) {
    expect(queryOf(request)).toMatchObject({
      region_id: "task-group/branch",
      region_index: "7",
    });
    expect(new URL(request.url()).searchParams.has("map_index")).toBe(false);
  }
});

test("missing task context makes no backend calls and capability failures can be retried", async ({
  page,
}) => {
  let failures = 1;
  const requests = await api(page, {
    handle: async (route) => {
      if (
        new URL(route.request().url()).pathname.endsWith("/capabilities") &&
        failures-- > 0
      ) {
        await route.fulfill({
          status: 403,
          json: { detail: "You cannot view this task attempt" },
        });
        return true;
      }
      return false;
    },
  });
  await page.goto("/tests/airflow-fixture.html?missingContext=true");
  await expect(
    page.getByText("Open a task attempt to view its Spark application."),
  ).toBeVisible();
  expect(requests).toHaveLength(0);
  await page.evaluate(() =>
    window.airflowFixture.render({
      dagId: "daily_sales",
      runId: "run-1",
      taskId: "aggregate",
      mapIndex: -1,
      taskInstance: { try_number: 2 },
    }),
  );
  await expect(
    page.getByText("You cannot view this task attempt", { exact: false }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Retry", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
});

test("authorized stop and delete retain task coordinates and require confirmed action headers", async ({
  page,
}) => {
  const actions: Request[] = [];
  let deletionAttempts = 0;
  await api(page, {
    capabilities: { ...capabilities, can_kill: true, can_delete: true },
    handle: async (route) => {
      if (
        route.request().method() === "GET" &&
        new URL(route.request().url()).pathname.endsWith("/application")
      ) {
        await route.fulfill({ json: application({ driver_uid: "original" }) });
        return true;
      }
      if (!["POST", "DELETE"].includes(route.request().method())) return false;
      actions.push(route.request());
      if (route.request().method() === "DELETE" && ++deletionAttempts === 1)
        await route.fulfill({
          status: 403,
          json: { detail: "Task deletion was denied" },
        });
      else await route.fulfill({ status: 204, body: "" });
      return true;
    },
  });
  await page.goto("/tests/airflow-fixture.html");
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Stop application", exact: true })
    .click();
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  expect(actions).toHaveLength(0);
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Stop application", exact: true })
    .click();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Stop application", exact: true })
    .click();
  await expect(
    page.getByText("Stop requested for Daily revenue report."),
  ).toBeVisible();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Delete application", exact: true })
    .click();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Delete application", exact: true })
    .click();
  await expect(page.getByRole("alert")).toContainText(
    "Task deletion was denied",
  );
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Delete application", exact: true })
    .click();
  await expect(
    page.getByText("Deletion requested for Daily revenue report."),
  ).toBeVisible();
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
  expect(actions.map((request) => request.method())).toEqual([
    "POST",
    "DELETE",
    "DELETE",
  ]);
  expect(new URL(actions[0].url()).pathname).toBe(
    "/airflow/spark-on-k8s/api/kill",
  );
  for (const request of actions) {
    expect(request.headers()["x-spark-on-k8s-action"]).toBe("true");
    expect(request.headers()["x-spark-driver-uid"]).toBe("original");
    expect(queryOf(request)).toEqual({
      dag_id: "daily_sales",
      run_id: "scheduled__2026-11-07T09:00:00+00:00",
      task_id: "aggregate",
      map_index: "-1",
      try_number: "2",
    });
  }
});

test("task changes close old log streams and task-bound logs stay literal", async ({
  page,
}) => {
  const sockets: WebSocketRoute[] = [];
  let closed = 0;
  await api(page);
  await page.routeWebSocket("**/spark-on-k8s/api/logs?*", (route) => {
    sockets.push(route);
    route.onClose(() => {
      closed += 1;
    });
  });
  await page.goto(
    "/tests/airflow-fixture.html?base=%2Fairflow%2F&dagId=sales%2Fdaily",
  );
  await page.getByRole("button", { name: /^Logs for / }).click();
  await expect.poll(() => sockets.length).toBe(1);
  const logQuery = new URL(sockets[0].url()).searchParams;
  expect(logQuery.get("dag_id")).toBe("sales/daily");
  expect(logQuery.get("tail")).toBe("1000");
  expect(logQuery.has("namespace")).toBe(false);
  expect(logQuery.has("app_id")).toBe(false);
  const literal = '<img src=x onerror="window.pluginLogExecuted=true">';
  sockets[0].send(literal);
  await expect(page.getByTestId("log-text")).toHaveText(literal);
  await expect(page.locator(".log-viewport img")).toHaveCount(0);
  const next: TaskProps = {
    dagId: "next_dag",
    runId: "next_run",
    taskId: "next_task",
    mapIndex: -1,
    taskInstance: { try_number: 1 },
  };
  await page.evaluate((props) => window.airflowFixture.render(props), next);
  await expect.poll(() => closed).toBe(1);
  await expect(
    page.getByRole("heading", { name: "Applications." }),
  ).toBeVisible();
  await page.getByRole("button", { name: /^Logs for / }).click();
  await expect.poll(() => sockets.length).toBe(2);
  expect(Object.fromEntries(new URL(sockets[1].url()).searchParams)).toEqual({
    dag_id: "next_dag",
    run_id: "next_run",
    task_id: "next_task",
    map_index: "-1",
    try_number: "1",
    tail: "1000",
  });
  await expect(page.getByTestId("log-text")).toHaveCount(0);
  await page.evaluate(() => window.airflowFixture.unmount());
  await expect.poll(() => closed).toBe(2);
});

test("a slow previous task cannot replace the selected task after host navigation", async ({
  page,
}) => {
  let release: () => void = () => {};
  const held = new Promise<void>((resolve) => {
    release = resolve;
  });
  let started = false;
  await api(page, {
    capabilities: { ...capabilities, spark_history_url: "" },
    handle: async (route) => {
      const url = new URL(route.request().url());
      if (!url.pathname.endsWith("/application")) return false;
      const old = url.searchParams.get("task_id") === "aggregate";
      if (old) {
        started = true;
        await held;
      }
      await route
        .fulfill({
          json: application({
            app_id: old ? "old-app" : "new-app",
            name: old ? "Old task application" : "New task application",
          }),
        })
        .catch(() => {});
      return true;
    },
  });
  await page.goto("/tests/airflow-fixture.html");
  await expect.poll(() => started).toBe(true);
  await page.evaluate(() =>
    window.airflowFixture.render({
      dagId: "daily_sales",
      runId: "run-2",
      taskId: "next",
      mapIndex: -1,
      taskInstance: { try_number: 1 },
    }),
  );
  await expect(
    page.getByRole("button", { name: "New task application", exact: true }),
  ).toBeVisible();
  release();
  await expect(
    page.getByRole("button", { name: "Old task application", exact: true }),
  ).toHaveCount(0);
});

test("refresh applies revoked management permissions and application errors can be retried", async ({
  page,
}) => {
  let canManage = true;
  let missing = true;
  await api(page, {
    handle: async (route) => {
      const path = new URL(route.request().url()).pathname;
      if (path.endsWith("/capabilities")) {
        await route.fulfill({
          json: { ...capabilities, can_kill: canManage, can_delete: canManage },
        });
        return true;
      }
      if (path.endsWith("/application") && missing) {
        await route.fulfill({
          status: 404,
          json: {
            detail: {
              code: "driver_not_found",
              message: "The task driver is no longer available",
            },
          },
        });
        return true;
      }
      return false;
    },
  });
  await page.goto("/tests/airflow-fixture.html");
  await expect(page.getByRole("alert")).toContainText(
    "The task driver is no longer available",
  );
  missing = false;
  await page.getByRole("button", { name: "Try again", exact: true }).click();
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  await expect(
    page
      .getByRole("dialog")
      .getByRole("button", { name: "Stop application", exact: true }),
  ).toBeVisible();
  await page.keyboard.press("Escape");
  canManage = false;
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Refresh", exact: true }),
  ).toBeEnabled();
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  await expect(
    page
      .getByRole("dialog")
      .getByRole("button", { name: /Stop application|Delete application/ }),
  ).toHaveCount(0);
});

test("a removed driver preserves task namespace and history without exposing live actions", async ({
  page,
}) => {
  await api(page, {
    capabilities: { ...capabilities, can_kill: true, can_delete: true },
    handle: async (route) => {
      const path = new URL(route.request().url()).pathname;
      if (path.endsWith("/application")) {
        await route.fulfill({
          json: application({
            source: "history",
            status: "Unknown",
            namespace: "analytics",
            driver_pod: "report-1-driver",
            driver_logs: false,
            spark_ui_proxy: false,
            spark_history_proxy: true,
          }),
        });
        return true;
      }
      if (path.endsWith("/history")) {
        await route.fulfill({ json: { items: [] } });
        return true;
      }
      return false;
    },
  });
  await page.goto("/tests/airflow-fixture.html");
  await expect(
    page.getByText("Driver removed · task reference", { exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("Archived · namespace unknown", { exact: true }),
  ).toHaveCount(0);
  await expect(page.getByRole("button", { name: /^Logs for / })).toHaveCount(0);
  await expect(page.getByRole("link", { name: /^Spark UI for / })).toHaveCount(
    0,
  );
  await expect(
    page.getByRole("link", { name: /^History for / }),
  ).toHaveAttribute("href", capabilities.spark_history_url);
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  const dialog = page.getByRole("dialog");
  await expect(
    dialog.getByText("Driver removed · task reference", { exact: true }),
  ).toBeVisible();
  await expect(
    dialog
      .locator(".detail-grid > div")
      .filter({ has: page.getByText("Namespace", { exact: true }) }),
  ).toContainText("analytics");
  await expect(
    dialog.getByRole("button", {
      name: /Stop application|Delete application|Logs/,
    }),
  ).toHaveCount(0);
  await expect(
    dialog.getByRole("link", { name: /^History for / }),
  ).toHaveAttribute("href", capabilities.spark_history_url);
});

test("native task details use the shared diagnostics view with task coordinates", async ({
  page,
}) => {
  const driver = application({ driver_uid: "original" });
  const requests = await api(page, {
    handle: async (route) => {
      if (new URL(route.request().url()).pathname.endsWith("/application")) {
        await route.fulfill({ json: driver });
        return true;
      }
      if (!new URL(route.request().url()).pathname.endsWith("/diagnostics"))
        return false;
      await route.fulfill({
        json: {
          application: driver,
          incident,
          diagnosis: {
            collected_at: incident.captured_at,
            schema_version: 1,
            namespace: "analytics",
            app_id: "report-1",
            driver_pod: "report-1-driver",
            inspected_pods: 1,
            inspected_events: 1,
            incomplete: false,
            findings: [
              {
                code: "oom_killed",
                severity: "error",
                resource: "report-1-driver",
                container: "driver",
                summary: "Container was OOMKilled",
                evidence: "Observed OOMKilled",
                remediation: "Inspect memory usage.",
              },
            ],
          },
        },
      });
      return true;
    },
  });
  await page.goto(
    "/tests/airflow-fixture.html?base=/airflow/&dagId=dag&runId=run&taskId=task&mapIndex=2&tryNumber=1",
  );
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  await expect(
    page
      .getByRole("region", { name: "Application diagnostics" })
      .getByText("Container was OOMKilled"),
  ).toBeVisible();
  const request = requests.find((request) =>
    new URL(request.url()).pathname.endsWith("/diagnostics"),
  )!;
  expect(new URL(request.url()).pathname).toBe(
    "/airflow/spark-on-k8s/api/diagnostics",
  );
  expect(request.headers()["x-spark-driver-uid"]).toBe("original");
  await page.getByRole("button", { name: "Preview incident report" }).click();
  expect(
    JSON.parse(
      await page
        .getByRole("textbox", { name: "Incident report JSON" })
        .inputValue(),
    ),
  ).toEqual(incident);
  expect(queryOf(request)).toEqual({
    dag_id: "dag",
    run_id: "run",
    task_id: "task",
    map_index: "2",
    try_number: "1",
  });
});

test("native task details wait for the new driver snapshot before showing its diagnostics", async ({
  page,
}) => {
  const replacement = application({ created_at: "2026-11-07T10:12:00Z" });
  let current = application();
  await api(page, {
    handle: async (route) => {
      const path = new URL(route.request().url()).pathname;
      if (path.endsWith("/application")) {
        await route.fulfill({ json: current });
      } else if (path.endsWith("/diagnostics")) {
        await route.fulfill({
          json: {
            application: replacement,
            diagnosis: {
              schema_version: 1,
              namespace: replacement.namespace,
              app_id: replacement.app_id,
              driver_pod: replacement.driver_pod,
              inspected_pods: 1,
              inspected_events: 0,
              incomplete: false,
              findings: [],
            },
          },
        });
      } else return false;
      return true;
    },
  });
  await page.goto("/tests/airflow-fixture.html");
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  const section = page.getByRole("region", { name: "Application diagnostics" });
  const result = section.getByText(
    "No specific problems observed in this snapshot.",
  );
  await expect(section.getByRole("alert")).toContainText(
    "Refresh the application snapshot",
  );
  await expect(result).toHaveCount(0);
  current = replacement;
  await page
    .getByRole("button", { name: "Refresh application snapshot" })
    .click();
  await expect(result).toBeVisible();
  await expect(section.getByRole("alert")).toHaveCount(0);
});

test("a finished task application ends live refresh and keeps manual refresh", async ({
  page,
}) => {
  await page.clock.install();
  let status = "Running";
  const requests = await api(page, {
    handle: async (route) => {
      if (!new URL(route.request().url()).pathname.endsWith("/application"))
        return false;
      await route.fulfill({ json: application({ status }) });
      return true;
    },
  });
  const lookups = () =>
    requests.filter((request) =>
      new URL(request.url()).pathname.endsWith("/application"),
    ).length;
  await page.goto("/tests/airflow-fixture.html");
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
  // The archived history record for the same application does not end live refresh.
  await expect(page.getByLabel("Auto-refresh")).toHaveValue("10");
  const running = lookups();
  await page.clock.fastForward(10_000);
  await expect.poll(lookups).toBe(running + 1);

  status = "Succeeded";
  await page.clock.fastForward(10_000);
  await expect(page.getByText("Live refresh ended.")).toBeVisible();
  await expect(
    page.getByText("Auto-refresh ended", { exact: true }),
  ).toBeVisible();
  await expect(page.getByLabel("Auto-refresh")).toHaveCount(0);
  // Each automatic refresh reads the application with capabilities and history.
  await page.clock.fastForward(60_000);
  await expect(
    page.getByText(/^Application list fetched 6\ds ago\.$/),
  ).toBeVisible();
  expect(lookups()).toBe(running + 2);

  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect.poll(lookups).toBe(running + 3);
  await expect(page.getByText("Live refresh ended.")).toBeVisible();
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  await expect(
    page
      .getByRole("dialog")
      .getByText(/Auto-refresh ended because the application finished/),
  ).toBeVisible();
});

test("an uncertain application status keeps live refresh running", async ({
  page,
}) => {
  await page.clock.install();
  const requests = await api(page, {
    handle: async (route) => {
      if (!new URL(route.request().url()).pathname.endsWith("/application"))
        return false;
      await route.fulfill({ json: application({ status: "Unknown" }) });
      return true;
    },
  });
  await page.goto("/tests/airflow-fixture.html");
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
  const before = requests.length;
  await page.clock.fastForward(10_000);
  await expect.poll(() => requests.length).toBeGreaterThan(before);
  await expect(page.getByText("Live refresh ended.")).toHaveCount(0);
  await expect(page.getByLabel("Auto-refresh")).toHaveValue("10");
});

test("a finished driver's log stream ends cleanly without reconnecting", async ({
  page,
}) => {
  const sockets: WebSocketRoute[] = [];
  await api(page, {
    handle: async (route) => {
      if (!new URL(route.request().url()).pathname.endsWith("/application"))
        return false;
      await route.fulfill({ json: application({ status: "Succeeded" }) });
      return true;
    },
  });
  await page.routeWebSocket("**/spark-on-k8s/api/logs?*", (route) => {
    sockets.push(route);
  });
  await page.goto("/tests/airflow-fixture.html");
  await page.getByRole("button", { name: /^Logs for / }).click();
  await expect.poll(() => sockets.length).toBe(1);
  sockets[0].send("job completed\n");
  await sockets[0].close({ code: 1000 });
  await expect(page.getByText("Stream ended", { exact: true })).toBeVisible();
  await expect(page.getByText(/The log stream has ended\./)).toBeVisible();
  await expect(page.getByTestId("log-text")).toHaveText("job completed");
  expect(sockets).toHaveLength(1);
});

const attempt = {
  id: "00000000-0000-0000-0000-000000000123",
  dag_id: "daily_sales",
  task_id: "group.aggregate",
  map_index: 2,
  region_id: "00000000-0000-0000-0000-000000000321",
  region_index: 7,
  run_id: "manual__2026-11-07T09:00:00+00:00",
  try_number: 3,
  start_date: "2026-11-07T09:00:00.012345Z",
  state: "failed",
};

test("dashboard loads task-scoped drivers, keeps Airflow history on failure and opens the exact region", async ({
  page,
}) => {
  const requests = await api(page, {
    handle: async (route) => {
      const url = new URL(route.request().url());
      if (url.pathname.endsWith("/dashboard")) {
        await route.fulfill({
          json: {
            items: [
              attempt,
              { ...attempt, id: "2", dag_id: "no_driver", state: "deferred" },
              { ...attempt, id: "3", dag_id: "archive", state: "success" },
            ],
            has_more: false,
          },
        });
      } else if (url.pathname.endsWith("/application")) {
        const dag = url.searchParams.get("dag_id");
        if (dag === "no_driver")
          await route.fulfill({
            status: 403,
            json: { detail: "untrusted service detail" },
          });
        else if (dag === "archive")
          await route.fulfill({
            json: application({
              name: "old-id",
              source: "history",
              status: "Unknown",
            }),
          });
        else
          await route.fulfill({
            json: application({
              driver_cpu_request: "750m",
              driver_memory_request: "3Gi",
              status: "Failed",
            }),
          });
      } else return false;
      return true;
    },
  });
  await page.goto(
    "/tests/airflow-fixture.html?dashboard&base=/teams/production/airflow/",
  );
  await expect(
    page.getByRole("heading", { name: "Spark applications" }),
  ).toBeVisible();
  const rows = page.getByRole("listitem");
  await expect(rows).toHaveCount(3);
  await expect(rows.first()).toContainText("Region …00000321 [7]");
  await expect(rows.first()).toContainText("750m CPU");
  await expect(rows.first()).toContainText("3Gi memory");
  await expect(rows.first()).toContainText("Failed");
  await expect(rows.nth(1)).toContainText("Unavailable");
  await expect(rows.nth(1)).toContainText("deferred");
  await expect(page.getByText("untrusted service detail")).toHaveCount(0);
  await expect(rows.last()).toContainText("Saved ID · old-id");
  await expect(rows.last()).toContainText("Unknown");
  await expect(page.getByRole("button", { name: "Older" })).toBeDisabled();
  await page.getByRole("button", { name: /Open daily_sales/ }).click();
  await expect(page.getByRole("link", { name: /^History for / })).toBeVisible();
  await expect(page.getByText(/Region …00000321/)).toBeVisible();
  const detail = requests.find((request) =>
    request.url().includes("/api/capabilities"),
  )!;
  expect(queryOf(detail)).toEqual({
    dag_id: attempt.dag_id,
    task_id: attempt.task_id,
    run_id: attempt.run_id,
    region_id: attempt.region_id,
    region_index: "7",
    try_number: "3",
  });
  expect(
    requests.every((request) =>
      request.url().includes("/teams/production/airflow/spark-on-k8s/api/"),
    ),
  ).toBe(true);
  await page.getByRole("button", { name: "Spark applications" }).click();
  await expect(rows).toHaveCount(3);
  await page.setViewportSize({ width: 375, height: 720 });
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(375);
});

test("dashboard retries, filters task history and pages with a precise cursor", async ({
  page,
}) => {
  let unavailable = true;
  const params: Record<string, string>[] = [];
  await api(page, {
    handle: async (route) => {
      const url = new URL(route.request().url());
      if (!url.pathname.endsWith("/dashboard")) return false;
      params.push(queryOf(route.request()));
      if (unavailable)
        await route.fulfill({ status: 503, json: { detail: "Try later" } });
      else if (url.searchParams.has("before"))
        await route.fulfill({ json: { items: [], has_more: false } });
      else await route.fulfill({ json: { items: [attempt], has_more: true } });
      return true;
    },
  });
  await page.goto("/tests/airflow-fixture.html?dashboard");
  await expect(page.getByRole("alert")).toHaveText("Try later");
  unavailable = false;
  await page.getByRole("button", { name: "Refresh" }).click();
  await expect(page.getByText("Daily revenue report")).toBeVisible();
  await page
    .getByRole("combobox", { name: "Airflow state" })
    .selectOption("failed");
  await expect.poll(() => params.at(-1)).toEqual({ state: "failed" });
  await page.getByRole("textbox", { name: "Exact DAG ID" }).fill("daily_sales");
  await page.getByRole("button", { name: "Find DAG" }).click();
  await expect
    .poll(() => params.at(-1))
    .toEqual({ dag_id: "daily_sales", state: "failed" });
  await page.getByRole("button", { name: "Older" }).click();
  await expect(page.getByRole("status")).toContainText(
    "No Spark attempts found for daily_sales",
  );
  expect(params.at(-1)).toEqual({
    dag_id: "daily_sales",
    state: "failed",
    before: attempt.start_date,
    before_id: attempt.id,
  });
  await page.getByRole("button", { name: "Newer" }).click();
  await expect(page.getByText("Daily revenue report")).toBeVisible();
  await page.getByRole("button", { name: "Clear filters" }).click();
  await expect.poll(() => params.at(-1)).toEqual({});
});

test("dashboard filters Spark status and partial identifiers locally, independently of Airflow", async ({
  page,
}) => {
  const items = [
    { ...attempt, task_id: "batch.finalize", state: "success" },
    {
      ...attempt,
      id: "2",
      dag_id: "regional_sales",
      task_id: "ingest",
      state: "failed",
    },
    { ...attempt, id: "3", dag_id: "archive", state: "success" },
    { ...attempt, id: "4", dag_id: "lookup_error", state: "failed" },
  ];
  const apps = new Map([
    [
      "daily_sales",
      application({
        status: "Failed",
        app_id: "spark-5c49",
        driver_pod: "daily-1-driver",
      }),
    ],
    ["regional_sales", application({ name: "Regional report" })],
    [
      "archive",
      application({ source: "history", status: "Unknown", name: "saved-app" }),
    ],
  ]);
  const requests = await api(page, {
    handle: async (route) => {
      const url = new URL(route.request().url());
      if (url.pathname.endsWith("/dashboard")) {
        await route.fulfill({ json: { items, has_more: true } });
      } else if (url.pathname.endsWith("/application")) {
        const app = apps.get(url.searchParams.get("dag_id")!);
        if (app) await route.fulfill({ json: app });
        else await route.fulfill({ status: 404, json: { detail: "Missing" } });
      } else return false;
      return true;
    },
  });
  await page.goto("/tests/airflow-fixture.html?dashboard");
  const filters = page.getByRole("group", {
    name: "Spark status on this page",
  });
  const rows = page.getByRole("listitem");
  const search = page.getByRole("searchbox", { name: "Search this page" });
  await expect(page.getByRole("status")).toHaveText("Showing 4 of 4");
  await expect(
    filters.getByRole("button", { name: "Unknown 1" }),
  ).toBeVisible();
  await filters.getByRole("button", { name: "Unavailable 1" }).click();
  await expect(rows).toHaveCount(1);
  await expect(rows).toContainText("lookup_error");
  await filters.getByRole("button", { name: "Unknown 1" }).click();
  await expect(rows).toHaveCount(1);
  await expect(rows).toContainText("saved-app");
  const failed = filters.getByRole("button", { name: "Failed 1" });
  await failed.press("Enter");
  await expect(failed).toHaveAttribute("aria-pressed", "true");
  await expect(rows).toHaveCount(1);
  await expect(rows).toContainText("daily_sales");
  await expect(rows).toContainText("success");
  await search.fill("ingeST");
  await expect(page.getByText("No matches on this page.")).toBeVisible();
  await expect(page.getByRole("button", { name: "Older" })).toBeEnabled();
  await filters.getByRole("button", { name: "All 1" }).click();
  await expect(rows).toContainText("regional_sales");
  for (const fragment of [
    "  DAILY_Sal  ",
    "5C49",
    "revenue",
    "daily-1-driver",
    "finalize",
  ]) {
    await search.fill(fragment);
    await expect(rows).toHaveCount(1);
    await expect(rows).toContainText("daily_sales");
  }
  await search.fill("2026-11-07");
  await expect(rows).toHaveCount(4);
  await failed.click();
  await expect(rows).toHaveCount(1);
  // One metadata page and the four original snapshots. Local filters never load extra data.
  expect(requests).toHaveLength(5);
  await rows.getByRole("button", { name: /Open daily_sales/ }).click();
  await expect(
    page.getByRole("button", { name: "Spark applications" }),
  ).toBeVisible();
  await page.getByRole("button", { name: "Spark applications" }).click();
  await expect(search).toHaveValue("2026-11-07");
  await expect(failed).toHaveAttribute("aria-pressed", "true");
  await expect(rows).toHaveCount(1);
  await page.getByRole("button", { name: "Reset page filters" }).click();
  await expect(search).toHaveValue("");
  await expect(search).toBeFocused();
  await expect(rows).toHaveCount(4);
});

test("dashboard compares confirmed driver states with final Airflow outcomes", async ({
  page,
}) => {
  const cases = [
    ["success", "Failed"],
    ["failed", "Pending"],
    ["failed", "Running"],
    ["failed", "Succeeded"],
    ["success", "Running"],
    ["failed", "Unknown"],
    ["failed", "Unavailable"],
    ["failed", "Failed"],
    ["up_for_retry", "Running"],
    ["success", "Succeeded"],
  ];
  const items = cases.map(([state], index) => ({
    ...attempt,
    state,
    id: String(index),
    task_id: `task-${index}`,
  }));
  const requests = await api(page, {
    handle: async (route) => {
      const url = new URL(route.request().url());
      if (url.pathname.endsWith("/dashboard")) {
        await route.fulfill({ json: { items, has_more: false } });
      } else if (url.pathname.endsWith("/application")) {
        const index = Number(url.searchParams.get("task_id")!.slice(5));
        const status = cases[index][1];
        if (status === "Unavailable") await route.fulfill({ status: 404 });
        else
          await route.fulfill({
            json: application({
              status,
              source: status === "Unknown" ? "history" : "kubernetes",
            }),
          });
      } else return false;
      return true;
    },
  });
  await page.goto("/tests/airflow-fixture.html?dashboard");
  await expect(page.getByRole("status")).toHaveText("Showing 10 of 10");
  const checkbox = page.getByRole("checkbox", { name: /Mismatches only/ });
  await expect(checkbox).not.toBeChecked();
  await expect(page.getByText("Mismatches only (4)")).toBeVisible();
  await checkbox.press("Space");
  await expect(
    page.getByText(/Airflow succeeded but Spark failed/),
  ).toBeVisible();
  const rows = page.getByRole("listitem");
  await expect(rows).toHaveCount(4);
  await expect(rows).toContainText(["task-0", "task-1", "task-2", "task-3"]);
  await page.getByRole("button", { name: "Running 1" }).click();
  await expect(rows).toHaveCount(1);
  await expect(rows).toContainText("task-2");
  await page.getByRole("button", { name: "Reset page filters" }).click();
  await expect(checkbox).not.toBeChecked();
  await expect(rows).toHaveCount(10);
  expect(requests).toHaveLength(11);
});

test("dashboard ranks requested capacity on this page and preserves the server cursor", async ({
  page,
}) => {
  const quantities = [
    ["750m", "1024Mi"],
    ["1e-1", "1G"],
    ["1", "1Gi"],
    ["-1", "-1"],
    ["invalid", "2GiB"],
    [null, null],
    ["0", "0"],
    ["2", "1.5Gi"],
    ["1e9999", "8Ei"],
    ["1000m", "1073741824"],
  ];
  const items = quantities.map((_, index) => ({
    ...attempt,
    id: String(index),
    task_id: `task-${index}`,
  }));
  const requests = await api(page, {
    handle: async (route) => {
      const url = new URL(route.request().url());
      if (url.pathname.endsWith("/dashboard")) {
        const older = url.searchParams.has("before");
        await route.fulfill({
          json: { items: older ? [] : items, has_more: !older },
        });
      } else if (url.pathname.endsWith("/application")) {
        const index = Number(url.searchParams.get("task_id")!.slice(5));
        const [driver_cpu_request, driver_memory_request] = quantities[index];
        await route.fulfill({
          json: application({ driver_cpu_request, driver_memory_request }),
        });
      } else return false;
      return true;
    },
  });
  await page.goto("/tests/airflow-fixture.html?dashboard");
  await expect(page.getByRole("status")).toHaveText("Showing 10 of 10");
  const order = page.getByRole("combobox", { name: "Sort this page" });
  const rows = page.getByRole("listitem");
  const names = (...indices: number[]) =>
    indices.map((index) => `task-${index}`);
  await order.selectOption({ label: "Largest CPU request" });
  await expect(page.getByText(/4 missing or unrecognized/)).toBeVisible();
  await expect(rows).toContainText(names(7, 2, 9, 0, 1, 6, 3, 4, 5, 8));
  await expect(rows.nth(6)).toContainText("CPU unrecognized");
  await expect(rows.nth(8)).toContainText("CPU unavailable");
  await order.selectOption({ label: "Largest memory request" });
  await expect(rows).toContainText(names(7, 0, 2, 9, 1, 6, 3, 4, 5, 8));
  await page.getByRole("button", { name: "Reset page filters" }).click();
  await expect(order).toHaveValue("newest");
  await expect(rows).toContainText(names(0, 1, 2, 3, 4, 5, 6, 7, 8, 9));
  await order.selectOption({ label: "Largest CPU request" });
  expect(requests).toHaveLength(11);
  await page.getByRole("button", { name: "Older" }).click();
  await expect(page.getByRole("status")).toContainText(
    "No Spark attempts found",
  );
  expect(queryOf(requests.at(-1)!)).toEqual({
    before: attempt.start_date,
    before_id: "9",
  });
});

test("dashboard keeps in-flight lookups separate from unknown and unavailable results", async ({
  page,
}) => {
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  await api(page, {
    handle: async (route) => {
      if (new URL(route.request().url()).pathname.endsWith("/dashboard")) {
        await route.fulfill({ json: { items: [attempt], has_more: false } });
        return true;
      }
      await gate;
      return false;
    },
  });
  await page.goto("/tests/airflow-fixture.html?dashboard");
  await expect(page.getByRole("status")).toContainText("Checking 1");
  await expect(page.getByRole("button", { name: "Unknown 0" })).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Unavailable 0" }),
  ).toBeVisible();
  await expect(
    page.getByRole("checkbox", { name: "Mismatches only (0)" }),
  ).toBeVisible();
  await page
    .getByRole("combobox", { name: "Sort this page" })
    .selectOption({ label: "Largest CPU request" });
  await expect(
    page.getByText("Sorting after all driver checks finish."),
  ).toBeVisible();
  await page.getByRole("button", { name: "Running 0" }).click();
  await expect(
    page.getByText("Checking remaining drivers for matches…"),
  ).toBeVisible();
  release();
  await expect(page.getByRole("button", { name: "Running 1" })).toHaveAttribute(
    "aria-pressed",
    "true",
  );
  await expect(page.getByRole("listitem")).toContainText(
    "Daily revenue report",
  );
  await expect(page.getByRole("status")).toHaveText("Showing 1 of 1");
});

test("stalled driver reads free dashboard workers for later attempts", async ({
  page,
}) => {
  await page.addInitScript(() => {
    const timeout = AbortSignal.timeout.bind(AbortSignal);
    // Expire only the three initial driver requests, after the dashboard list.
    let reads = 0;
    AbortSignal.timeout = (ms) => {
      if (ms !== 20_000) return timeout(ms);
      reads++;
      return timeout(reads >= 2 && reads <= 4 ? 100 : ms);
    };
  });
  const items = Array.from({ length: 4 }, (_, i) => ({
    ...attempt,
    id: String(i),
    task_id: `job-${i}`,
  }));
  await api(page, {
    handle: async (route) => {
      const url = new URL(route.request().url());
      if (url.pathname.endsWith("/dashboard")) {
        await route.fulfill({ json: { items, has_more: false } });
        return true;
      }
      // Leave the first three routes unresolved until the browser aborts them.
      return url.searchParams.get("task_id") !== "job-3";
    },
  });
  await page.goto("/tests/airflow-fixture.html?dashboard");
  await expect(
    page.getByRole("button", { name: "Unavailable 3" }),
  ).toBeVisible();
  await expect(page.getByRole("button", { name: "Running 1" })).toBeVisible();
  await expect(page.getByRole("listitem").last()).toContainText(
    "Daily revenue report",
  );
});

test("dashboard limits concurrent snapshots and cancels outstanding work on navigation", async ({
  page,
}) => {
  const calls: string[] = [];
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  await api(page, {
    handle: async (route) => {
      const url = new URL(route.request().url());
      if (url.pathname.endsWith("/dashboard")) {
        await route.fulfill({
          json: {
            items: Array.from({ length: 10 }, (_, i) => ({
              ...attempt,
              id: String(i),
              task_id: `job-${i}`,
            })),
            has_more: false,
          },
        });
        return true;
      }
      calls.push(url.searchParams.get("task_id")!);
      await gate;
      return false;
    },
  });
  await page.goto("/tests/airflow-fixture.html?dashboard");
  await expect(page.getByText("Checking…")).toHaveCount(10);
  await expect.poll(() => calls.length).toBe(3);
  await page.evaluate(() => window.airflowFixture.unmount());
  await expect(page.getByRole("listitem")).toHaveCount(0);
  release();
  expect(calls.sort()).toEqual(["job-0", "job-1", "job-2"]);
});

test("Airflow sends the selected UID with task coordinates on log requests", async ({
  page,
}) => {
  await api(page, {
    handle: async (route) => {
      if (!new URL(route.request().url()).pathname.endsWith("/application"))
        return false;
      await route.fulfill({
        json: application({ driver_uid: "selected+uid" }),
      });
      return true;
    },
  });
  const sockets: WebSocketRoute[] = [];
  await page.routeWebSocket("**/spark-on-k8s/api/logs?*", (route) => {
    sockets.push(route);
  });
  await page.goto("/tests/airflow-fixture.html");
  await page.getByRole("button", { name: /^Logs for / }).click();
  await expect.poll(() => sockets.length).toBe(1);
  const query = new URL(sockets[0].url()).searchParams;
  expect(query.getAll("driver_uid")).toEqual(["selected+uid"]);
  expect(query.has("app_id")).toBe(false);
  expect(query.has("task_id")).toBe(true);
});
