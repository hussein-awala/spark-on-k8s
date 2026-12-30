import { expect, test } from "@playwright/test";
import { application } from "./data";

const driver = application({ driver_uid: "original" });
const fixture = "/tests/fixture.html?view=run";
const pod = "**/nested/spark/webserver/api/apps/analytics/pods/report-1-driver";
const target =
  "/nested/spark/webserver/run?namespace=analytics&app_id=report-1&driver_pod=report-1-driver&driver_uid=original";

test("a run link reads one driver, pauses at completion and never loads namespace-wide data", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.clock.install();
  let reads = 0;
  let listings = 0;
  await page.route(/\/webserver\/api\/(apps\?|history)/, (route) => {
    listings++;
    return route.abort();
  });
  await page.route(pod, (route) =>
    route.fulfill({
      json: { ...driver, status: ++reads === 1 ? "Running" : "Succeeded" },
    }),
  );
  await page.route("**/diagnostics", (route) =>
    route.fulfill({ status: 503, body: "Unavailable" }),
  );
  await page.goto(fixture + "&refresh=10");
  await expect(page.getByRole("heading", { name: driver.name! })).toBeVisible();
  await expect(page.getByText("Running", { exact: true })).toBeVisible();
  await expect(
    page.getByRole("button", { name: "Resources and executors" }),
  ).toBeVisible();
  await expect(
    page.getByRole("button", { name: /Stop application|Delete application/ }),
  ).toHaveCount(0);
  await page.clock.fastForward(11000);
  await expect(page.getByText("Succeeded", { exact: true })).toBeVisible();
  await page.clock.fastForward(40000);
  expect(reads).toBe(2);
  expect(listings).toBe(0);
  await expect(
    page.getByRole("link", { name: /All applications/ }),
  ).toHaveAttribute("href", "/nested/spark/webserver/apps?namespace=analytics");
  expect(
    await page.evaluate(() => document.body.scrollWidth),
  ).toBeLessThanOrEqual(390);
});

for (const mismatch of [
  { driver_uid: "replacement" },
  { driver_uid: null },
  { app_id: "other" },
  { namespace: "other" },
  { driver_pod: "other" },
  { source: "history" },
  { driver_logs: false },
]) {
  test(`run link refuses conflicting identity ${JSON.stringify(mismatch)}`, async ({
    page,
  }) => {
    let probes = 0;
    await page.route(pod, (route) =>
      route.fulfill({
        json: { ...driver, name: "Replacement job", ...mismatch },
      }),
    );
    await page.route("**/diagnostics", (route) => {
      probes++;
      return route.abort();
    });
    await page.goto(fixture);
    await expect(page.getByRole("alert")).toContainText("does not match");
    await expect(page.getByText("Replacement job")).toHaveCount(0);
    await expect(
      page.getByRole("button", { name: "Resources and executors" }),
    ).toHaveCount(0);
    expect(probes).toBe(0);
  });
}

test("a missing or unverifiable driver clears previous data and supports manual retry", async ({
  page,
}) => {
  let status = 404;
  await page.route(pod, (route) => route.fulfill({ status, json: driver }));
  await page.route("**/diagnostics", (route) =>
    route.fulfill({ status: 403, body: "Denied" }),
  );
  await page.goto(fixture);
  await expect(page.getByRole("alert")).toContainText(
    "final status is unknown",
  );
  status = 200;
  const refresh = page.getByRole("button", { name: "Refresh", exact: true });
  await refresh.click();
  await expect(page.getByText("Running", { exact: true })).toBeVisible();
  status = 503;
  await refresh.click();
  await expect(page.getByText(/Unable to verify this driver/)).toBeVisible();
  await expect(page.getByText("Running", { exact: true })).toHaveCount(0);
});

for (const action of ["Stop", "Delete"]) {
  test(`${action} passes the selected UID and blocks retries after a stale response`, async ({
    page,
  }) => {
    const sent: string[] = [];
    await page.route(/\/webserver\/api\/apps\?/, (route) =>
      route.fulfill({ json: { items: [driver], next_cursor: null } }),
    );
    await page.route("**/diagnostics", (route) =>
      route.fulfill({ status: 403, body: "Denied" }),
    );
    await page.route("**/app/analytics/report-1", (route) => {
      const r = route.request();
      sent.push(r.method() + " " + r.headers()["x-spark-driver-uid"]);
      return route.fulfill({
        status: 409,
        json: { detail: "Driver changed." },
      });
    });
    await page.goto("/tests/fixture.html?history=false");
    await page.getByRole("button", { name: driver.name!, exact: true }).click();
    await expect(
      page.getByRole("link", { name: "View this run" }),
    ).toHaveAttribute("href", target);
    const dialog = page.getByRole("dialog");
    const button = dialog.getByRole("button", {
      name: action + " application",
      exact: true,
    });
    await button.click();
    await button.click();
    await expect(dialog.getByRole("alert")).toContainText("Cancel and refresh");
    await expect(button).toBeDisabled();
    expect(sent).toEqual([
      (action === "Stop" ? "PATCH" : "DELETE") + " original",
    ]);
  });
}

test("recorded driver links preserve UID and omit disappeared records", async ({
  page,
}) => {
  await page.route(/\/runs\/v1\?/, (route) =>
    route.fulfill({
      json: {
        schema_version: 1,
        items: [
          { ...driver, uid: "original", disappeared_at: null },
          {
            ...driver,
            name: "Earlier run",
            uid: "older",
            disappeared_at: "2026-10-01T10:00:00Z",
          },
        ],
        next_cursor: null,
      },
    }),
  );
  await page.goto("/tests/fixture.html?view=runs&runs=true");
  const check = page.getByRole("link", { name: "Check live driver" });
  await page.getByRole("button", { name: driver.name!, exact: true }).click();
  await expect(check).toHaveAttribute("href", target);
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "Earlier run", exact: true }).click();
  await expect(check).toHaveCount(0);
});

test("copy and download include only a verified identity, even behind a prefix", async ({
  page,
  context,
}) => {
  await context.grantPermissions(["clipboard-read", "clipboard-write"]);
  await page.setViewportSize({ width: 390, height: 844 });
  let current = driver;
  await page.route(pod, (route) => route.fulfill({ json: current }));
  await page.route("**/diagnostics", (route) => route.fulfill({ status: 403 }));
  await page.goto(fixture + "&unrelated=omit");
  const logs = page.getByRole("link", { name: "Driver logs" });
  await expect(logs).toHaveAttribute(
    "href",
    "/nested/spark/webserver/logs/analytics/report-1?tail=1000&driver_uid=original",
  );
  const copy = page.getByRole("button", { name: "Copy run link" });
  await copy.click();
  await expect(page.getByText("Run link copied.")).toBeVisible();
  expect(await page.evaluate(() => navigator.clipboard.readText())).toBe(
    new URL(target, page.url()).href,
  );
  const pending = page.waitForEvent("download");
  const download = page.getByRole("button", { name: "Download receipt" });
  await download.click();
  const file = await pending;
  expect(file.suggestedFilename()).toBe("report-1.json");
  const { readFile } = await import("node:fs/promises");
  expect(JSON.parse(await readFile(await file.path(), "utf8"))).toEqual({
    schema_version: 1,
    run: {
      namespace: "analytics",
      app_id: "report-1",
      driver_pod: "report-1-driver",
      driver_uid: "original",
    },
  });
  current = { ...driver, driver_uid: "replacement" };
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(logs).toHaveCount(0);
  await expect(copy).toHaveCount(0);
  await expect(download).toHaveCount(0);
});

test("automatic checks back off after a temporary failure and stop on a replacement", async ({
  page,
}) => {
  await page.clock.install();
  let calls = 0;
  await page.route(pod, (route) => {
    calls++;
    if (calls === 1 || calls === 3) return route.fulfill({ json: driver });
    if (calls === 2) return route.fulfill({ status: 503 });
    return route.fulfill({ json: { ...driver, driver_uid: "replacement" } });
  });
  await page.route("**/diagnostics", (route) => route.fulfill({ status: 403 }));
  await page.goto(fixture + "&refresh=10");
  const download = page.getByRole("button", { name: "Download receipt" });
  await expect(download).toBeVisible();
  await page.clock.fastForward(11000);
  await expect(
    page.getByText("Unable to verify this driver.", { exact: false }),
  ).toContainText("Retrying in 10s");
  await expect(download).toHaveCount(0);
  await page.clock.fastForward(11000);
  await expect(download).toBeVisible();
  await page.clock.fastForward(11000);
  await expect(page.getByRole("alert")).toContainText("does not match");
  await page.clock.fastForward(80000);
  expect(calls).toBe(4);
});

test("automatic retries are bounded, and do not retry an access denial", async ({
  page,
}) => {
  await page.clock.install();
  let calls = 0;
  await page.route(pod, (route) =>
    route.fulfill({ status: ++calls <= 4 ? 429 : 403 }),
  );
  await page.goto(fixture + "&refresh=10");
  for (const wait of [10, 20, 40]) {
    await expect(page.getByRole("alert")).toContainText(`Retrying in ${wait}s`);
    await page.clock.fastForward(wait * 1000 + 1000);
  }
  await expect(page.getByRole("alert")).toContainText("Check access");
  await page.clock.fastForward(100000);
  expect(calls).toBe(4);
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect.poll(() => calls).toBe(5);
  await expect(
    page.getByRole("button", { name: "Refresh", exact: true }),
  ).toBeEnabled();
  await page.clock.fastForward(100000);
  expect(calls).toBe(5);
});
