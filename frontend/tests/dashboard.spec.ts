import { expect, test, type Page, type Route } from "@playwright/test";
import { application, archiveApp, demoApps } from "./data";

async function history(page: Page, items = [archiveApp]) {
  await page.route("**/webserver/api/history", (route) =>
    route.fulfill({ json: { items } }),
  );
}

test("merges history while retaining live status, links, and safe archive actions", async ({
  page,
}) => {
  const live = application();
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({ json: { items: [live], next_cursor: null } }),
  );
  await history(page, [
    application({
      status: "Succeeded",
      source: "history",
      spark_history_proxy: true,
    }),
    archiveApp,
  ]);
  await page.goto("/tests/fixture.html");
  const liveRow = page.getByRole("row").filter({
    has: page.getByRole("button", { name: live.name!, exact: true }),
  });
  await expect(liveRow.getByText("Running", { exact: true })).toBeVisible();
  await expect(
    liveRow.getByRole("link", { name: /^Logs for / }),
  ).toHaveAttribute(
    "href",
    "/nested/spark/webserver/logs/analytics/report-1?tail=1000",
  );
  await expect(
    liveRow.getByRole("link", { name: /^History for / }),
  ).toHaveAttribute(
    "href",
    "/nested/spark/webserver/ui-history/history/report-1",
  );
  await expect(
    page.getByText("Showing 2 of 2 loaded applications"),
  ).toBeVisible();
  const archive = page.getByRole("row").filter({
    has: page.getByRole("button", { name: "Weekly archive", exact: true }),
  });
  await expect(archive.getByText("Archived · namespace unknown")).toBeVisible();
  await expect(archive.getByRole("link", { name: /^Logs for / })).toHaveCount(
    0,
  );
  await archive
    .getByRole("button", { name: "Weekly archive", exact: true })
    .click();
  await expect(
    page
      .getByRole("dialog")
      .getByRole("button", { name: /Stop application|Delete application/ }),
  ).toHaveCount(0);
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
});

test("pagination and refresh preserve the loaded scope, search, and status filter", async ({
  page,
}) => {
  const firstPage = Array.from({ length: 50 }, (_, index) =>
    application({ app_id: `app-${index}`, name: `Workload ${index}` }),
  );
  const last = application({
    app_id: "late-job",
    name: "Late failed job",
    status: "Failed",
  });
  const requested: (string | null)[] = [];
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    const query = new URL(route.request().url()).searchParams;
    expect(query.get("limit")).toBe("50");
    requested.push(query.get("continue_from"));
    return route.fulfill({
      json: query.has("continue_from")
        ? { items: [last], next_cursor: null }
        : { items: firstPage, next_cursor: "page-two" },
    });
  });
  await page.goto("/tests/fixture.html?history=false");
  await page.getByRole("button", { name: "Load more", exact: true }).click();
  await expect(
    page.getByText("Showing 51 of 51 loaded applications"),
  ).toBeVisible();
  await page
    .getByRole("searchbox", { name: "Search loaded applications" })
    .fill("late");
  await page
    .getByRole("combobox", { name: "Filter by status" })
    .selectOption("Failed");
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Late failed job", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("searchbox", { name: "Search loaded applications" }),
  ).toHaveValue("late");
  await expect(
    page.getByRole("combobox", { name: "Filter by status" }),
  ).toHaveValue("Failed");
  await expect(
    page.getByText("Showing 1 of 51 loaded applications"),
  ).toBeVisible();
  await expect
    .poll(() => requested)
    .toEqual([null, "page-two", null, "page-two"]);
});

for (const [status, restart] of [
  [429, false],
  [502, false],
  [400, true],
  [410, true],
] as const) {
  test(`retry after page error ${status} ${restart ? "restarts the listing" : "reuses the continuation"}`, async ({
    page,
  }) => {
    const firstPage = Array.from({ length: 50 }, (_, index) =>
      application({ app_id: `app-${index}`, name: `Workload ${index}` }),
    );
    const requests: (string | null)[] = [];
    await page.route(/\/webserver\/api\/apps\?/, (route) => {
      const cursor = new URL(route.request().url()).searchParams.get(
        "continue_from",
      );
      requests.push(cursor);
      if (requests.length === 2)
        return route.fulfill({
          status,
          json: {
            schema_version: 1,
            error: {
              code: status === 400 ? "invalid_request" : "kubernetes_error",
              message: "Page unavailable",
            },
          },
        });
      return route.fulfill({
        json: cursor
          ? { items: [application()], next_cursor: null }
          : {
              items: firstPage,
              next_cursor: requests.length === 1 ? "next" : "new",
            },
      });
    });
    await page.goto("/tests/fixture.html?history=false");
    const more = page.getByRole("button", { name: "Load more" });
    await more.click();
    const alert = page.getByRole("alert");
    await expect(alert).toContainText("Page unavailable");
    await expect(
      page.getByText("Showing 50 of 50 loaded applications"),
    ).toBeVisible();
    if (restart) await expect(more).toHaveCount(0);
    await alert.getByRole("button", { name: "Try again" }).click();
    await expect
      .poll(() => requests)
      .toEqual([null, "next", restart ? null : "next"]);
    if (restart) {
      await more.click();
      await expect.poll(() => requests.at(-1)).toBe("new");
    }
    await expect(
      page.getByText("Showing 51 of 51 loaded applications"),
    ).toBeVisible();
    await expect(alert).toHaveCount(0);
  });
}

test("a failed page during full refresh retries the full listing without mixing snapshots", async ({
  page,
}) => {
  const requests: (string | null)[] = [];
  let generation = 0;
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    const cursor = new URL(route.request().url()).searchParams.get(
      "continue_from",
    );
    requests.push(cursor);
    if (!cursor) generation++;
    if (generation === 2 && cursor)
      return route.fulfill({
        status: 503,
        json: { detail: "Page unavailable" },
      });
    return route.fulfill({
      json: cursor
        ? { items: [application()], next_cursor: null }
        : {
            items: Array.from({ length: 50 }, (_, i) =>
              application({
                app_id: `app-${i}`,
                name: `Generation ${generation} job ${i}`,
              }),
            ),
            next_cursor: `page-${generation}`,
          },
    });
  });
  await page.goto("/tests/fixture.html?history=false");
  await page.getByRole("button", { name: "Load more" }).click();
  await expect(
    page.getByText("Showing 51 of 51 loaded applications"),
  ).toBeVisible();
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  const alert = page.getByRole("alert");
  await expect(alert).toContainText("Page unavailable");
  await expect(
    page.getByText("Generation 1 job 0", { exact: true }),
  ).toBeVisible();
  await alert.getByRole("button", { name: "Try again" }).click();
  await expect(
    page.getByText("Generation 3 job 0", { exact: true }),
  ).toBeVisible();
  expect(requests).toEqual([null, "page-1", null, "page-2", null, "page-3"]);
});

test("live errors can be retried and history errors do not hide live workloads", async ({
  page,
}) => {
  let appAttempts = 0;
  let historyAttempts = 0;
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    appAttempts += 1;
    return appAttempts === 1
      ? route.fulfill({
          status: 503,
          json: {
            detail: {
              code: "unavailable",
              message: "Kubernetes is temporarily unavailable",
            },
          },
        })
      : route.fulfill({ json: { items: [application()], next_cursor: null } });
  });
  await page.route("**/webserver/api/history", (route) => {
    historyAttempts += 1;
    return historyAttempts === 1
      ? route.fulfill({
          status: 502,
          json: {
            detail: { code: "upstream", message: "History server timed out" },
          },
        })
      : route.fulfill({ json: { items: [archiveApp] } });
  });
  await page.goto("/tests/fixture.html");
  await expect(page.getByRole("alert")).toContainText(
    "Kubernetes is temporarily unavailable",
  );
  await page.getByRole("button", { name: "Try again", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("History server timed out", { exact: false }),
  ).toBeVisible();
  await page
    .getByRole("button", { name: "Retry history", exact: true })
    .click();
  await expect(
    page.getByRole("button", { name: "Weekly archive", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByText("History server timed out", { exact: false }),
  ).toHaveCount(0);
});

test("a history listing slower than the refresh interval still completes", async ({
  page,
}) => {
  await page.clock.install();
  let appRequests = 0;
  const held: Route[] = [];
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    appRequests += 1;
    return route.fulfill({
      json: { items: [application()], next_cursor: null },
    });
  });
  await page.route("**/webserver/api/history", (route) => {
    held.push(route);
  });
  await page.goto("/tests/fixture.html?refresh=1");
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
  await expect.poll(() => held.length).toBe(1);
  // An automatic refresh happens while the first listing is still in flight.
  const before = appRequests;
  await page.clock.fastForward(1000);
  await expect.poll(() => appRequests).toBeGreaterThan(before);
  await held[0].fulfill({ json: { items: [archiveApp] } }).catch(() => {});
  await expect(
    page.getByRole("button", { name: "Weekly archive", exact: true }),
  ).toBeVisible();
});

test("a server namespace scope offers only its namespaces", async ({
  page,
}) => {
  const requested: (string | null)[] = [];
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    const namespace = new URL(route.request().url()).searchParams.get(
      "namespace",
    );
    requested.push(namespace);
    return route.fulfill({
      json: {
        items: [
          application({
            app_id: namespace!,
            name: `${namespace} workload`,
            namespace,
          }),
        ],
        next_cursor: null,
      },
    });
  });
  await page.goto(
    "/tests/fixture.html?history=false&namespaces=analytics,batch",
  );
  const picker = page.getByRole("combobox", { name: "Namespace", exact: true });
  await expect(picker).toHaveValue("analytics");
  await expect(picker.locator("option")).toHaveText(["analytics", "batch"]);
  await expect(
    page.getByRole("textbox", { name: "Namespace", exact: true }),
  ).toHaveCount(0);
  await picker.selectOption("batch");
  await expect(
    page.getByRole("button", { name: "batch workload", exact: true }),
  ).toBeVisible();
  await expect(page).toHaveURL(/namespace=batch/);
  expect(requested).toContain("batch");
});

test("namespace changes keep URL and sidebar consistent and reject stale responses", async ({
  page,
}) => {
  let release: () => void = () => {};
  const firstRequest = new Promise<void>((resolve) => {
    release = resolve;
  });
  let firstStarted = false;
  await page.route(/\/webserver\/api\/apps\?/, async (route) => {
    const namespace = new URL(route.request().url()).searchParams.get(
      "namespace",
    );
    if (namespace === "analytics") {
      firstStarted = true;
      await firstRequest;
    }
    await route
      .fulfill({
        json: {
          items: [
            application({
              app_id: namespace!,
              name: `${namespace} workload`,
              namespace,
            }),
          ],
          next_cursor: null,
        },
      })
      .catch(() => {});
  });
  await page.goto("/tests/fixture.html?history=false&keep=this");
  await expect.poll(() => firstStarted).toBe(true);
  await page
    .getByRole("textbox", { name: "Namespace", exact: true })
    .fill("warehouse");
  await page.getByRole("button", { name: "Apply", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "warehouse workload", exact: true }),
  ).toBeVisible();
  release();
  await expect(page).toHaveURL(/keep=this.*namespace=warehouse/);
  await expect(
    page
      .getByRole("navigation")
      .getByRole("link", { name: "Applications", exact: true }),
  ).toHaveAttribute("href", "/nested/spark/webserver/apps?namespace=warehouse");
  await expect(
    page.getByRole("button", { name: "analytics workload", exact: true }),
  ).toHaveCount(0);
});

test("destructive actions confirm requests without claiming delayed deletion has completed", async ({
  page,
}) => {
  let deleted = false;
  let listRequests = 0;
  let attempts = 0;
  let release: () => void = () => {};
  const pending = new Promise<void>((resolve) => {
    release = resolve;
  });
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    listRequests += 1;
    return route.fulfill({
      json: { items: deleted ? [] : [application()], next_cursor: null },
    });
  });
  await page.route("**/app/analytics/report-1", async (route) => {
    expect(route.request().method()).toBe("DELETE");
    attempts += 1;
    if (attempts === 1)
      return route.fulfill({
        status: 403,
        json: {
          detail: { code: "forbidden", message: "Deletion is not permitted" },
        },
      });
    await pending;
    await route.fulfill({ status: 204, body: "" });
  });
  await page.goto("/tests/fixture.html?history=false");
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Delete application", exact: true })
    .click();
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  expect(attempts).toBe(0);
  await expect(
    page.getByRole("dialog", { name: "Daily revenue report", exact: true }),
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
    "Deletion is not permitted",
  );
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Delete application", exact: true })
    .click();
  await expect(
    page.getByRole("button", { name: "Working…", exact: true }),
  ).toBeDisabled();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toBeVisible();
  expect(attempts).toBe(2);
  release();
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(
    page.getByText("Deletion requested for Daily revenue report."),
  ).toBeVisible();
  await expect.poll(() => listRequests).toBe(2);
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
  expect(attempts).toBe(2);
  // Kubernetes can still list a driver after accepting its deletion.
  // Only a later authoritative refresh establishes that it has disappeared.
  deleted = true;
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(
    page.getByRole("button", { name: "Daily revenue report", exact: true }),
  ).toHaveCount(0);
});

async function openPendingConfirmation(page: Page, action: string) {
  const firstPage = [
    application(),
    ...Array.from({ length: 49 }, (_, index) =>
      application({ app_id: `other-${index}`, name: `Other ${index}` }),
    ),
  ];
  let pending: Route | undefined;
  let loads = 0;
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    if (new URL(route.request().url()).searchParams.has("continue_from"))
      return route.fulfill({
        json: {
          items: [
            application({ app_id: "extra", name: "Additional workload" }),
          ],
          next_cursor: null,
        },
      });
    if (++loads === 2) {
      pending = route;
      return;
    }
    return route.fulfill({ json: { items: firstPage, next_cursor: "second" } });
  });
  const changes: string[] = [];
  await page.route("**/app/analytics/report-1", (route) => {
    changes.push(route.request().method());
    return route.fulfill({ status: 204, body: "" });
  });
  await page.goto("/tests/fixture.html?history=false");
  const row = page.getByRole("button", {
    name: "Daily revenue report",
    exact: true,
  });
  await row.click();
  const dialog = page.getByRole("dialog");
  const refresh = dialog.getByRole("button", {
    name: "Refresh application snapshot",
  });
  const change = dialog.getByRole("button", {
    name: `${action} application`,
    exact: true,
  });
  const cancel = dialog.getByRole("button", { name: "Cancel" });
  await refresh.click();
  await expect.poll(() => Boolean(pending)).toBe(true);
  await change.click();
  await expect(cancel).toBeVisible();
  await expect(change).toBeDisabled();
  return { pending: pending!, row, dialog, change, cancel, refresh, changes };
}

for (const action of ["Stop", "Delete"]) {
  test(`stale ${action} confirmation cannot act on a recreated driver`, async ({
    page,
  }) => {
    const { pending, dialog, change, cancel, changes } =
      await openPendingConfirmation(page, action);
    await pending.fulfill({
      json: {
        items: [
          application({
            created_at: "2026-11-07T10:20:00Z",
            name: "Replacement driver",
          }),
        ],
        next_cursor: null,
      },
    });
    await expect(dialog.getByRole("alert")).toContainText(
      "Review the current application",
    );
    await expect(change).toBeDisabled();
    await cancel.click();
    await expect(
      dialog.getByRole("heading", { name: "Replacement driver" }),
    ).toBeVisible();
    await change.click();
    await expect(change).toBeEnabled();
    expect(changes).toEqual([]);
  });

  test(`failed snapshot refresh blocks ${action} until a successful live refresh`, async ({
    page,
  }) => {
    const { pending, row, dialog, change, cancel, refresh, changes } =
      await openPendingConfirmation(page, action);
    await pending.fulfill({
      status: 503,
      json: { detail: "Failed to reload current driver" },
    });
    await expect(
      page.getByText("Applications could not be refreshed.", { exact: true }),
    ).toBeAttached();
    await expect(change).toBeDisabled();
    await expect(dialog.getByRole("alert")).toContainText(
      "Failed to reload current driver",
    );
    await cancel.click();
    await dialog.getByRole("button", { name: "Close dialog" }).click();

    // Appending another page cannot validate the original driver.
    await page.getByRole("button", { name: "Load more" }).click();
    await expect(
      page.getByRole("button", { name: "Additional workload", exact: true }),
    ).toBeVisible();
    await row.click();
    await change.click();
    await expect(dialog.getByRole("alert")).toContainText(
      "Snapshot refresh failed",
    );
    await expect(change).toBeDisabled();
    expect(changes).toEqual([]);

    await cancel.click();
    await refresh.click();
    await expect(refresh).toBeEnabled();
    await change.click();
    await expect(cancel).toBeVisible();
    await expect(change).toBeEnabled();
    await change.click();
    await expect
      .poll(() => changes)
      .toEqual([action === "Stop" ? "PATCH" : "DELETE"]);
  });
}

test("Stop stays disabled when a refresh finds a finished driver", async ({
  page,
}) => {
  const { pending, dialog, change, cancel, changes } =
    await openPendingConfirmation(page, "Stop");
  await pending.fulfill({
    json: { items: [application({ status: "Succeeded" })], next_cursor: null },
  });
  await expect(dialog.getByRole("alert")).toContainText(
    "Review the current application",
  );
  await expect(change).toBeDisabled();
  await cancel.click();
  await expect(change).toHaveCount(0);
  expect(changes).toEqual([]);
});

test("a repeated Escape cannot hide a pending confirmation or its failure", async ({
  page,
}) => {
  let release: () => void = () => {};
  const pending = new Promise<void>((resolve) => {
    release = resolve;
  });
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({ json: { items: [application()], next_cursor: null } }),
  );
  await page.route("**/app/analytics/report-1", async (route) => {
    await pending;
    await route.fulfill({
      status: 403,
      json: {
        schema_version: 1,
        error: { code: "forbidden", message: "Deletion is not permitted" },
      },
    });
  });
  await page.goto("/tests/fixture.html?history=false");
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Delete application", exact: true })
    .click();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Delete application", exact: true })
    .click();
  await expect(
    page.getByRole("button", { name: "Working…", exact: true }),
  ).toBeDisabled();
  // No assertion between the presses: a Playwright evaluation counts as a user
  // gesture, and Chromium closes a modal dialog without a cancelable event only
  // when Escape repeats with no other interaction in between.
  await page.keyboard.press("Escape");
  await page.keyboard.press("Escape");
  await expect(
    page.getByRole("dialog", { name: "Delete this application?", exact: true }),
  ).toBeVisible();
  release();
  await expect(page.getByRole("alert")).toContainText(
    "Deletion is not permitted",
  );
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  await expect(
    page.getByRole("dialog", { name: "Daily revenue report", exact: true }),
  ).toBeVisible();
});

test("unidentified pods and read-only configuration never expose management controls", async ({
  page,
}) => {
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({
      json: {
        items: [
          application({
            name: "Unidentified driver",
            driver_logs: false,
            spark_ui_proxy: false,
          }),
        ],
        next_cursor: null,
      },
    }),
  );
  await page.goto("/tests/fixture.html?history=false");
  await page
    .getByRole("button", { name: "Unidentified driver", exact: true })
    .click();
  await expect(
    page
      .getByRole("dialog")
      .getByRole("button", { name: /Stop application|Delete application/ }),
  ).toHaveCount(0);
  await page.unroute(/\/webserver\/api\/apps\?/);
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({ json: { items: [application()], next_cursor: null } }),
  );
  await page.goto(
    "/tests/fixture.html?history=false&allowKill=false&allowDelete=false",
  );
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  await expect(
    page
      .getByRole("dialog")
      .getByRole("button", { name: /Stop application|Delete application/ }),
  ).toHaveCount(0);
});

test("embedded mode uses authorized links and internal log navigation", async ({
  page,
}) => {
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({
      json: {
        items: [application({ spark_history_proxy: true })],
        next_cursor: null,
      },
    }),
  );
  await page.routeWebSocket("**/webserver/ws/logs/**", () => {});
  await page.goto(
    "/tests/fixture.html?history=false&embedded=true&namespaceEditable=false&authorizedLinks=true&contextLabel=Daily%20sales",
  );
  await expect(page.getByRole("complementary")).toHaveCount(0);
  await expect(
    page.getByRole("textbox", { name: "Namespace", exact: true }),
  ).toHaveCount(0);
  await expect(page.getByText("Daily sales", { exact: true })).toBeVisible();
  await expect(
    page.getByRole("link", { name: /^Spark UI for / }),
  ).toHaveAttribute("href", "/authorized/spark-ui?task=aggregate");
  await expect(
    page.getByRole("link", { name: /^History for / }),
  ).toHaveAttribute("href", "/authorized/history?task=aggregate");
  await page.getByRole("button", { name: /^Logs for / }).click();
  await expect(
    page.getByRole("heading", { name: "Application logs." }),
  ).toBeVisible();
  await expect(page).toHaveURL(/tests\/fixture.html/);
  await page.getByRole("button", { name: "Applications", exact: true }).click();
  await expect(
    page.getByRole("heading", { name: "Applications." }),
  ).toBeVisible();
});

test("dashboard stays usable on narrow screens and exposes keyboard dialog controls", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({ json: { items: demoApps, next_cursor: null } }),
  );
  await history(page);
  await page.goto("/tests/fixture.html");
  const name = page.getByRole("button", {
    name: "customer-daily-rollup",
    exact: true,
  });
  await expect(name).toBeVisible();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth,
    ),
  ).toBe(true);
  await name.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("dialog")).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(name).toBeFocused();
});

test("empty and filtered lists remain actionable and stopping a driver refreshes its state", async ({
  page,
}) => {
  let items: ReturnType<typeof application>[] = [];
  let stopped = false;
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({ json: { items, next_cursor: null } }),
  );
  await page.route("**/app/analytics/report-1", (route) => {
    expect(route.request().method()).toBe("PATCH");
    stopped = true;
    items = [application({ status: "Failed", spark_ui_proxy: false })];
    return route.fulfill({ status: 204, body: "" });
  });
  await page.goto("/tests/fixture.html?history=false");
  await expect(
    page.getByText("No applications have been found in analytics."),
  ).toBeVisible();
  items = [application()];
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await page
    .getByRole("searchbox", { name: "Search loaded applications" })
    .fill("missing-job");
  await expect(
    page.getByRole("heading", { name: "No matching applications" }),
  ).toBeVisible();
  await page
    .getByRole("button", { name: "Clear filters", exact: true })
    .click();
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Stop application", exact: true })
    .click();
  expect(stopped).toBe(false);
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Stop application", exact: true })
    .click();
  await expect(
    page.getByText("Stop requested for Daily revenue report."),
  ).toBeVisible();
  await expect(
    page.getByRole("dialog").getByText("Failed", { exact: true }),
  ).toBeVisible();
  await expect(
    page
      .getByRole("dialog")
      .getByRole("button", { name: "Stop application", exact: true }),
  ).toHaveCount(0);
});

test("all console navigation items fit when a log page resizes to a narrow screen", async ({
  page,
}) => {
  await page.goto("/tests/fixture.html?view=logs&runs=true&demo=true");
  await expect(page.getByTestId("log-text")).toContainText("SparkContext");
  await page
    .getByRole("button", { name: "Prepare excerpt", exact: true })
    .click();
  await page.keyboard.press("Escape");
  const navigation = page.getByRole("navigation");
  for (const width of [390, 320, 600, 768]) {
    await page.setViewportSize({ width, height: 844 });
    expect(
      await page.evaluate(() => document.documentElement.scrollWidth),
    ).toBeLessThanOrEqual(width);
    for (const name of ["Applications", "Recorded runs"]) {
      const link = navigation.getByRole("link", { name, exact: true });
      await expect(link).toBeInViewport();
      const bounds = (await link.boundingBox())!;
      expect(bounds.x).toBeGreaterThanOrEqual(0);
      expect(bounds.x + bounds.width).toBeLessThanOrEqual(width);
      await link.focus();
      await expect(link).toBeFocused();
    }
    const current = navigation.getByText("Driver logs", { exact: true });
    await expect(current).toBeInViewport();
    const bounds = (await current.boundingBox())!;
    expect(bounds.x + bounds.width).toBeLessThanOrEqual(width);
    expect(await page.evaluate(() => window.scrollX)).toBe(0);
  }
});
