import { expect, test, type Page } from "@playwright/test";

const fixture = "/tests/fixture.html?view=connect&connect=true";
const base = "/nested/spark/webserver/api/connect";
const listing = "**" + base + "?*";
const server = {
  namespace: "analytics",
  name: "Shared analytics",
  app_id: "analytics-01",
  driver_pod: "analytics-01-driver",
  driver_uid: "abc",
  status: "running",
  driver_phase: "Running",
  image: "spark:4.3.0",
  spark_version: "4.3.0",
  age_seconds: 82800,
  max_runtime: 86400,
  remaining_seconds: 602,
};
const target = "**" + base + "/analytics/analytics-01";
const receipt = {
  schema_version: 1,
  server: {
    run: {
      namespace: server.namespace,
      app_id: server.app_id,
      driver_pod: server.driver_pod,
      driver_uid: server.driver_uid,
    },
    port: 15002,
    service_uid: "service",
    driver_service_uid: "driver",
    service_name: "analytics-01-connect",
  },
};
const observation = {
  status: "running",
  endpoint: "sc://analytics-01-connect.analytics.svc:15002",
  missing: [],
  activity: { active_sessions: 3, active_operations: 0 },
};

async function upload(page: Page, contents = JSON.stringify(receipt)) {
  await page.getByLabel("Server receipt").setInputFiles({
    name: "connect.json",
    mimeType: "application/json",
    buffer: Buffer.from(contents),
  });
}

async function open(page: Page, allow = true, query = "") {
  await page.route(listing, (route) =>
    route.fulfill({
      json: { items: [server], allow_delete: allow, next_cursor: null },
    }),
  );
  await page.goto(fixture + query);
  await page.getByRole("button", { name: "Inspect analytics-01" }).click();
}

test("scope, paging and deadline states use the mounted API without probing servers", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 740 });
  const requests: string[] = [];
  await page.route("**" + base + "**", (route) => {
    const query = new URL(route.request().url()).searchParams;
    requests.push(query.toString());
    if (query.get("namespace") === "other")
      return route.fulfill({ json: { items: [], next_cursor: null } });
    if (!query.has("continue_from"))
      return route.fulfill({ json: { items: [server], next_cursor: "a/b" } });
    return route.fulfill({
      json: {
        items: [
          {
            ...server,
            app_id: "queued",
            driver_uid: "q",
            status: "starting",
            driver_phase: "Pending",
            remaining_seconds: null,
          },
          { ...server, app_id: "past", driver_uid: "p", remaining_seconds: 0 },
          { ...server, app_id: "infinite", driver_uid: "i", max_runtime: null },
        ],
        next_cursor: null,
      },
    });
  });
  await page.goto(fixture + "&namespaces=analytics,other");
  await expect(page.getByText("10m left")).toBeVisible();
  await expect(page.getByText(/Age 23h/)).toBeVisible();
  await page.getByRole("button", { name: "Load more" }).click();
  await expect(page.getByText(/Deadline unknown/)).toBeVisible();
  await expect(page.getByText("Deadline reached")).toBeVisible();
  await expect(page.getByText("No runtime limit")).toBeVisible();
  await expect(page.getByRole("article")).toHaveCount(4);
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(375);
  await page.getByLabel("Namespace").selectOption("other");
  await expect(
    page.getByText("No Connect drivers found in other."),
  ).toBeVisible();
  await expect(page.getByRole("article")).toHaveCount(0);
  expect(requests).toEqual([
    "namespace=analytics",
    "namespace=analytics&continue_from=a%2Fb",
    "namespace=other",
  ]);
});

test("searches only loaded pages and retains filters across paging and refresh", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 680 });
  const requests: string[] = [];
  await page.route("**" + base + "**", (route) => {
    const query = new URL(route.request().url()).searchParams;
    requests.push(query.toString());
    const namespace = query.get("namespace");
    if (query.has("continue_from"))
      return route.fulfill({
        json: {
          items: [
            {
              ...server,
              app_id: "product-12",
              driver_uid: "product",
              name: null,
              driver_phase: "Failed",
              status: "terminated",
            },
          ],
          next_cursor: null,
        },
      });
    return route.fulfill({
      json: { items: [{ ...server, namespace }], next_cursor: "next/token" },
    });
  });
  await page.goto(fixture + "&namespaces=analytics,other");
  const search = page.getByRole("searchbox", {
    name: "Search loaded Connect servers",
  });
  const status = page.getByLabel("Filter by driver status");
  const count = page
    .getByRole("region", { name: "Connect servers" })
    .getByRole("status");
  await search.fill(" Shared ");
  await expect(count).toHaveText("1 of 1 loaded · More available");
  await status.selectOption("Failed");
  await search.fill("PRODUCT-12");
  await expect(
    page.getByText("No matching servers on loaded pages"),
  ).toBeVisible();
  await expect(count).toHaveText("0 of 1 loaded · More available");
  await expect(
    page.getByText("No Connect drivers found in analytics."),
  ).toHaveCount(0);
  expect(requests).toEqual(["namespace=analytics"]);
  await page.getByRole("button", { name: "Load more" }).click();
  await expect(count).toHaveText("1 of 2 loaded");
  await expect(
    page.getByRole("button", { name: "Inspect product-12" }),
  ).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Inspect analytics-01" }),
  ).toHaveCount(0);
  await page.getByRole("button", { name: "Refresh" }).click();
  await expect(count).toHaveText("0 of 1 loaded · More available");
  await expect(search).toHaveValue("PRODUCT-12");
  await expect(status).toHaveValue("Failed");
  for (const width of [320, 601, 901]) {
    await page.setViewportSize({ width, height: 680 });
    expect(
      await page.evaluate(() => document.documentElement.scrollWidth),
    ).toBeLessThanOrEqual(width);
    expect(
      await page
        .locator(".connect-list")
        .evaluate((el) => el.scrollWidth - el.clientWidth),
    ).toBeLessThanOrEqual(1);
  }
  await page.getByLabel("Namespace").selectOption("other");
  await expect(count).toHaveText("1 loaded · More available");
  await expect(search).toHaveValue("");
  await expect(status).toHaveValue("all");
  expect(requests).toEqual([
    "namespace=analytics",
    "namespace=analytics&continue_from=next%2Ftoken",
    "namespace=analytics",
    "namespace=other",
  ]);
});

test("deadline priority respects each page's clock and excludes inactive and unknown deadlines", async ({
  page,
}) => {
  await page.clock.install({ time: new Date("2026-12-29T08:00:00Z") });
  await page.clock.pauseAt(new Date("2026-12-29T08:00:30Z"));
  let requests = 0;
  const row = (
    id: string,
    fields:
      | Partial<typeof server>
      | { remaining_seconds: null }
      | { max_runtime: null },
  ) => ({ ...server, app_id: id, driver_uid: id, ...fields });
  await page.route("**" + base + "**", (route) => {
    requests++;
    if (new URL(route.request().url()).searchParams.has("continue_from"))
      return route.fulfill({
        json: {
          items: [
            row("later", { remaining_seconds: 880 }),
            row("overdue", { remaining_seconds: 0 }),
          ],
          next_cursor: null,
        },
      });
    return route.fulfill({
      json: {
        items: [
          row("pending", { remaining_seconds: null }),
          row("unlimited", { max_runtime: null }),
          row("exited", { status: "terminated", driver_phase: "Succeeded" }),
          row("deleting", { status: "deleting" }),
          row("first", { remaining_seconds: 910 }),
        ],
        next_cursor: "p2",
      },
    });
  });
  await page.goto(fixture);
  const expiring = page.getByRole("button", { name: /15 min left or less/ });
  const rows = page.getByRole("article").locator(".mono");
  await expect(rows).toHaveCount(5);
  await expect(expiring).toContainText("0 loaded");
  await expiring.click();
  await expect(expiring).toHaveAttribute("aria-pressed", "true");
  await expect(rows).toHaveCount(0);
  await page.clock.fastForward(10_000);
  await expect(rows).toHaveText(["first"]);
  await expect(expiring).toContainText("1 loaded");
  await page.clock.fastForward(90_000);
  await page.getByRole("button", { name: "Load more" }).click();
  await expect(rows).toHaveText(["first", "later", "overdue"]);
  await page.getByLabel("Sort loaded Connect servers").selectOption("deadline");
  await expect(rows).toHaveText(["overdue", "first", "later"]);
  await page.getByLabel("Filter by driver status").selectOption("Deleting");
  await expect(rows).toHaveCount(0);
  await expect(expiring).toContainText("3 loaded");
  await expiring.click();
  await expect(rows).toHaveText(["deleting"]);
  await page.getByRole("searchbox").fill("nothing matches");
  await page.getByRole("button", { name: "Clear filters" }).click();
  await expect(rows).toHaveText([
    "overdue",
    "first",
    "later",
    "pending",
    "unlimited",
    "exited",
    "deleting",
  ]);
  await page.getByLabel("Sort loaded Connect servers").selectOption("default");
  await expect(rows.first()).toHaveText("pending");
  expect(requests).toBe(2);
});

test("rechecking updates activity, clears typed confirmations and links to the verified run", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 720 });
  let checks = 0;
  const contents = JSON.stringify(receipt, null, 2);
  await page.route(target + "/status", (route) => {
    expect(route.request().method()).toBe("POST");
    expect(route.request().headers()["x-spark-driver-uid"]).toBe(
      server.driver_uid,
    );
    expect(route.request().postData()).toBe(contents);
    return route.fulfill({
      json:
        ++checks === 1
          ? observation
          : {
              ...observation,
              activity: { active_sessions: 8, active_operations: 1 },
            },
    });
  });
  await open(page);
  const dialog = page.getByRole("dialog");
  const view = dialog.getByRole("link", { name: "View this run" });
  const check = dialog.getByRole("button", { name: "Recheck receipt" });
  await expect(view).toHaveCount(0);
  await expect(check).toHaveCount(0);
  await upload(page, contents);
  await expect(view).toHaveAttribute(
    "href",
    "/nested/spark/webserver/run?namespace=analytics&app_id=analytics-01&driver_pod=analytics-01-driver&driver_uid=abc",
  );
  await expect(dialog.getByText("3", { exact: true })).toBeVisible();
  await expect(dialog.getByText(/Status fetched/)).toBeVisible();
  expect(
    await dialog.evaluate((el) => el.scrollWidth - el.clientWidth),
  ).toBeLessThanOrEqual(1);
  const remove = dialog.getByRole("button", { name: "Delete server" });
  const confirm = dialog.getByRole("button", { name: "Confirm deletion" });
  await remove.click();
  await dialog.getByRole("textbox").fill(server.app_id);
  await expect(confirm).toBeEnabled();
  await check.click();
  await expect(dialog.getByText("8", { exact: true })).toBeVisible();
  await expect(dialog.getByText("3", { exact: true })).toHaveCount(0);
  await expect(confirm).toHaveCount(0);
  await remove.click();
  await expect(confirm).toBeDisabled();
  await expect(dialog.getByRole("textbox")).toHaveValue("");
  expect(checks).toBe(2);
});

test("a failed recheck removes old actions and closing a pending recheck discards the receipt", async ({
  page,
}) => {
  let checks = 0;
  await page.route(target + "/status", (route) => {
    checks++;
    if (checks === 1) return route.fulfill({ json: observation });
    if (checks === 2)
      return route.fulfill({
        status: 409,
        json: { error: { message: "Driver changed." } },
      });
    // Keep this verification in flight until the dialog closes.
  });
  await open(page);
  await upload(page);
  const dialog = page.getByRole("dialog");
  const link = dialog.getByRole("link", { name: "View this run" });
  const check = dialog.getByRole("button", { name: "Recheck receipt" });
  await expect(link).toBeVisible();
  await check.click();
  await expect(dialog.getByRole("alert")).toHaveText("Driver changed.");
  await expect(link).toHaveCount(0);
  await expect(dialog.getByText(observation.endpoint)).toHaveCount(0);
  await expect(
    dialog.getByRole("button", { name: "Delete server" }),
  ).toHaveCount(0);
  const request = page.waitForRequest(target + "/status");
  await check.click();
  const pending = await request;
  await expect(check).toBeDisabled();
  await expect(dialog.getByText("Verifying receipt…")).toBeVisible();
  const aborted = page.waitForEvent("requestfailed", (req) => req === pending);
  await dialog.getByRole("button", { name: "Close dialog" }).click();
  await aborted;
  await page.getByRole("button", { name: "Inspect analytics-01" }).click();
  await expect(check).toHaveCount(0);
  await expect(link).toHaveCount(0);
  expect(checks).toBe(3);
});

test("only complete live observations offer a run link and a different receipt clears the selection", async ({
  page,
}) => {
  const states = [
    { status: "starting", missing: [] },
    { status: "missing", missing: ["connect_service"] },
    { status: "terminated", missing: [] },
    { status: "missing", missing: ["driver"] },
    { status: "running", missing: ["driver_service"] },
    { status: "running", missing: [] },
  ];
  let checks = 0;
  await page.route(target + "/status", (route) =>
    route.fulfill({
      json: {
        ...observation,
        activity: null,
        ...states[checks++],
      },
    }),
  );
  await open(page);
  await upload(page);
  const dialog = page.getByRole("dialog");
  const link = dialog.getByRole("link", { name: "View this run" });
  const check = dialog.getByRole("button", { name: "Recheck receipt" });
  const remove = dialog.getByRole("button", { name: "Delete server" });
  await expect(link).toBeVisible();
  await check.click();
  await expect(
    dialog.getByText("Missing resources · connect_service"),
  ).toBeVisible();
  await expect(remove).toBeVisible();
  await expect(link).toHaveCount(0);
  await check.click();
  await expect(dialog.getByText(/verified · terminated/)).toBeVisible();
  await expect(link).toHaveCount(0);
  await check.click();
  await expect(dialog.getByText("Missing resources · driver")).toBeVisible();
  await expect(link).toHaveCount(0);
  await expect(remove).toHaveCount(0);
  await check.click();
  await expect(dialog.getByRole("alert")).toContainText(
    "Invalid server status",
  );
  await expect(link).toHaveCount(0);
  await expect(remove).toHaveCount(0);
  await check.click();
  await expect(link).toBeVisible();
  await upload(page, JSON.stringify(receipt).replace('"analytics"', '"other"'));
  await expect(dialog.getByRole("alert")).toContainText("original receipt");
  await expect(check).toHaveCount(0);
  await expect(remove).toHaveCount(0);
  await expect(link).toHaveCount(0);
  expect(checks).toBe(states.length);
});

test("receipt identity, activity, explicit confirmation and asynchronous deletion", async ({
  page,
}) => {
  let checks = 0;
  let deletes = 0;
  await page.route(target + "/status", (route) => {
    checks++;
    expect(route.request().method()).toBe("POST");
    expect(route.request().postDataJSON()).toEqual(receipt);
    expect(route.request().headers()["x-spark-driver-uid"]).toBe("abc");
    return route.fulfill({ json: observation });
  });
  await page.route(target, (route) => {
    deletes++;
    expect(route.request().method()).toBe("DELETE");
    expect(route.request().postDataJSON()).toEqual(receipt);
    expect(route.request().headers()["x-spark-confirm-delete"]).toBe(
      server.app_id,
    );
    return route.fulfill({ json: { status: "deletion_requested" } });
  });
  await open(page);
  await upload(page, JSON.stringify(receipt).replace('"abc"', '"replacement"'));
  await expect(page.getByRole("alert")).toContainText("original receipt");
  expect(checks).toBe(0);
  await upload(page);
  const dialog = page.getByRole("dialog");
  await expect(dialog.getByText("3", { exact: true })).toBeVisible();
  await expect(dialog.getByText("0", { exact: true })).toBeVisible();
  await expect(dialog.getByText(observation.endpoint)).toBeVisible();
  await dialog.getByRole("button", { name: "Delete server" }).click();
  await dialog.getByRole("button", { name: "Cancel" }).click();
  expect(deletes).toBe(0);
  await dialog.getByRole("button", { name: "Delete server" }).click();
  const confirm = dialog.getByRole("button", { name: "Confirm deletion" });
  await dialog.getByRole("textbox").fill("wrong");
  await expect(confirm).toBeDisabled();
  await dialog.getByRole("textbox").fill(server.app_id);
  await confirm.click();
  await expect(page.getByText(/Deletion requested/)).toBeVisible();
  expect(deletes).toBe(1);
});

for (const allow of [false, true])
  test(`either permission gate prevents delete, activity unknown (server allowed ${allow})`, async ({
    page,
  }) => {
    await page.route(target + "/status", (route) =>
      route.fulfill({ json: { ...observation, activity: null } }),
    );
    await open(page, allow, allow ? "&allowDelete=false" : "");
    await upload(page);
    await expect(
      page.getByRole("dialog").getByText("Unknown", { exact: true }),
    ).toHaveCount(2);
    await expect(
      page.getByRole("button", { name: "Delete server" }),
    ).toHaveCount(0);
    await page.keyboard.press("Escape");
    await expect(page.getByRole("dialog")).toHaveCount(0);
  });

test("a stale receipt and a partial delete cannot silently retry", async ({
  page,
}) => {
  let attempts = 0;
  await page.route(target + "/status", (route) =>
    attempts++
      ? route.fulfill({ json: observation })
      : route.fulfill({
          status: 409,
          json: { error: { message: "Driver changed." } },
        }),
  );
  await page.route(target, (route) =>
    route.fulfill({
      status: 502,
      json: { error: { message: "Deletion may be partial." } },
    }),
  );
  await open(page);
  await upload(page);
  await expect(page.getByRole("alert")).toHaveText("Driver changed.");
  await upload(page);
  await page.getByRole("button", { name: "Delete server" }).click();
  await page.getByRole("dialog").getByRole("textbox").fill(server.app_id);
  await page.getByRole("button", { name: "Confirm deletion" }).click();
  await expect(page.getByRole("alert")).toContainText(
    "Deletion may be partial",
  );
  await expect(
    page.getByRole("button", { name: /Delete server|Confirm deletion/ }),
  ).toHaveCount(0);
  expect(attempts).toBe(2);
});

test("invalid observations and missing drivers never enable deletion", async ({
  page,
}) => {
  let checks = 0;
  await page.route(target + "/status", (route) =>
    route.fulfill({
      json: checks++
        ? {
            ...observation,
            missing: ["driver"],
            status: "missing",
            activity: null,
          }
        : { status: "running" },
    }),
  );
  await open(page);
  await upload(page);
  await expect(page.getByRole("alert")).toContainText("Invalid server status");
  await upload(page);
  await expect(page.getByText("Missing resources · driver")).toBeVisible();
  await expect(page.getByRole("button", { name: "Delete server" })).toHaveCount(
    0,
  );
});

test("rejects foreign namespace rows even when the response grants delete", async ({
  page,
}) => {
  await page.route(listing, (route) =>
    route.fulfill({
      json: {
        items: [{ ...server, namespace: "outside" }],
        allow_delete: true,
      },
    }),
  );
  await page.goto(fixture);
  await expect(page.getByRole("alert")).toContainText("Invalid server list");
  await expect(page.getByRole("article")).toHaveCount(0);
});
