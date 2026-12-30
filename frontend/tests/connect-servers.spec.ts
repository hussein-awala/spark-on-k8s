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
