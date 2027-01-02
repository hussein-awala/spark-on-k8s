import { expect, test, type Page } from "@playwright/test";

const now = "2027-01-02T10:15:00Z";
const driver = {
  id: "4eece770-afa7-4107-8fa9-2b985db21848",
  app_id: "dbt-finance-1234567890abcdef1234567890abcdef",
  profile: "finance",
  principal: "nightly-ci",
  state: "active",
  draining: false,
  created_at: now,
  updated_at: now,
};
const lease = {
  id: "e67ec873-c7e6-433c-8961-58fda2bf45d5",
  request_id: "2eb01d82-c0b7-41aa-b43c-ec6ac1f264dc",
  driver_id: driver.id,
  app_id: driver.app_id,
  profile: driver.profile,
  principal: driver.principal,
  state: "ready",
  slots: 4,
  expires_at: "2027-01-02T10:19:00Z",
};
const snapshot = {
  counts: { drivers: 2, leases: 1, sessions: 1 },
  drivers: [
    driver,
    {
      ...driver,
      id: "4eece770-afa7-4107-8fa9-2b985db21849",
      app_id: null,
      state: "quarantined",
      principal: "sales-ci",
      profile: "sales",
    },
  ],
  leases: [lease],
  sessions: [
    {
      id: "bf946da4-62be-4450-95ea-f0cdb83bcd0a",
      lease_id: lease.id,
      state: "active",
      created_at: now,
    },
    {
      id: "4e8106e5-eb03-4a43-873a-b097ed980cdd",
      lease_id: "c85e7e27-8b5b-434e-9af7-b5cc38bc1023",
      state: "closed",
      created_at: now,
    },
  ],
};
const api = "**/v1/overview";
const token = "fixture-only";
const drainURL = "/v1/drivers/" + driver.id + "/drain";

async function open(page: Page) {
  await page.goto("/src/gateway/");
  await page.getByLabel("Operator token").fill(token);
  await page.getByRole("button", { name: "Connect", exact: true }).click();
}

test("operator access stays in memory and expires without revealing upstream errors", async ({
  page,
}) => {
  let status = 200;
  await page.route(api, (route) => {
    expect(route.request().headers().authorization).toBe("Bearer " + token);
    expect(route.request().url()).not.toContain(token);
    return route.fulfill({
      status,
      json: status === 200 ? snapshot : { detail: "private internal failure" },
    });
  });
  await open(page);
  await expect(page.getByText("Fleet overview")).toBeVisible();
  expect(
    await page.evaluate(() => [
      localStorage.length,
      sessionStorage.length,
      document.cookie,
    ]),
  ).toEqual([0, 0, ""]);
  expect(await page.content()).not.toContain(token);
  status = 403;
  await page.getByRole("button", { name: "Refresh" }).click();
  await expect(page.getByRole("alert")).toContainText("Access denied");
  await expect(page.getByText(driver.app_id)).toHaveCount(0);
  expect(await page.content()).not.toContain("private internal failure");
  await expect(page.getByLabel("Operator token")).toHaveValue("");
  status = 200;
  await open(page);
  await page.getByRole("button", { name: "Disconnect" }).click();
  await expect(page.getByLabel("Operator token")).toHaveValue("");
  await open(page);
  await expect(page.getByText("Fleet overview")).toBeVisible();
  await page.reload();
  await expect(page.getByLabel("Operator token")).toHaveValue("");
});

test("operator can trace a request from a driver to its sessions and back on mobile", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 680 });
  await page.route(api, (route) => route.fulfill({ json: snapshot }));
  await open(page);
  const input = page.getByRole("searchbox");
  await input.fill("sales");
  await page.getByText("sales-ci").click();
  await expect(page.getByText(/operator review required/i)).toBeVisible();
  await expect(page.getByRole("button", { name: "Drain driver" })).toHaveCount(
    0,
  );
  await input.fill("missing");
  await expect(page.getByText("No matches in this snapshot")).toBeVisible();
  await page.getByRole("button", { name: "Clear" }).click();
  await page.getByLabel("Filter by state").selectOption("active");
  await page.getByText(driver.app_id, { exact: true }).first().click();
  await page.getByRole("button", { name: "View leases" }).click();
  await expect(input).toHaveValue(driver.id);
  await page.getByText("4 session slots").click();
  await expect(page.getByText(lease.request_id)).toBeVisible();
  await page.getByRole("button", { name: "View sessions" }).click();
  await expect(page.getByText(/1 of 2 recent/)).toBeVisible();
  await page
    .getByText(snapshot.sessions[0].id, { exact: true })
    .first()
    .click();
  await expect(page.getByText(lease.request_id)).toBeVisible();
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(320);
  await page.getByRole("button", { name: "View lease", exact: true }).click();
  await page.getByText("4 session slots").click();
  await page.getByRole("button", { name: "View driver" }).click();
  await expect(
    page.getByText(driver.app_id, { exact: true }).first(),
  ).toBeVisible();
});

test("receipt Pod UID and lease times identify the same run across recent records", async ({
  page,
}) => {
  const uid = "66a93cd8-9d99-485e-a23d-c681296e7c37";
  const ended = "2027-01-02T10:17:23.441752+00:00";
  const finished = {
    ...lease,
    driver_uid: uid,
    created_at: now,
    ended_at: ended,
    state: "released",
  };
  const current = {
    ...lease,
    driver_uid: uid,
    id: "d70b38b6-9aa4-44be-bc48-3ee861f5627a",
    request_id: "306860cb-d75a-46e8-9c5e-e7b60fa2af72",
    created_at: "2027-01-02T10:18:00Z",
    ended_at: null,
  };
  await page.route(api, (route) =>
    route.fulfill({
      json: {
        ...snapshot,
        drivers: [
          { ...driver, driver_uid: uid },
          { ...snapshot.drivers[1], driver_uid: null },
        ],
        leases: [current, finished],
        sessions: [
          { ...snapshot.sessions[0], state: "closed" },
          { ...snapshot.sessions[1], lease_id: current.id, state: "active" },
        ],
      },
    }),
  );
  await open(page);
  const search = page.getByRole("searchbox");
  await search.fill(uid);
  await expect(page.locator("summary")).toHaveCount(1);
  await page.locator("summary").click();
  await expect(page.getByText("Driver Pod UID")).toBeVisible();
  await expect(page.getByText(uid)).toBeVisible();
  await page.getByRole("button", { name: "View leases" }).click();
  await search.fill(uid);
  await expect(page.locator("summary")).toHaveCount(2);
  await search.fill(current.id);
  await page.locator("summary").click();
  await expect(page.getByText("In progress")).toBeVisible();
  await search.fill(ended);
  await page.locator("summary").click();
  await expect(page.getByText(now)).toBeVisible();
  await expect(page.getByText(uid)).toBeVisible();
  await page.getByRole("button", { name: "View sessions" }).click();
  await search.fill(now);
  await page.locator("summary").click();
  await expect(page.getByText(ended)).toBeVisible();
  await expect(page.getByText(uid)).toBeVisible();
  await expect(page.getByText(finished.request_id)).toBeVisible();
});

test("drain requires confirmation, targets the exact driver and refreshes the snapshot", async ({
  page,
}) => {
  let drains = 0;
  await page.route(api, (route) =>
    route.fulfill({
      json: { ...snapshot, drivers: [{ ...driver, draining: !!drains }] },
    }),
  );
  await page.route("**/drain", (route) => {
    expect(new URL(route.request().url()).pathname).toBe(drainURL);
    expect(route.request().method()).toBe("POST");
    expect(route.request().headers().authorization).toBe("Bearer " + token);
    drains++;
    return route.fulfill({ status: 204 });
  });
  await open(page);
  await page.getByText(driver.app_id, { exact: true }).first().click();
  const drain = page.getByRole("button", { name: "Drain driver" });
  await drain.click();
  const dialog = page.getByRole("dialog");
  await expect(dialog.getByText(driver.id)).toBeVisible();
  await dialog.getByRole("button", { name: "Cancel" }).click();
  expect(drains).toBe(0);
  await drain.click();
  await dialog.getByRole("button", { name: "Confirm drain" }).click();
  await expect(page.getByText(/Drain requested/)).toBeVisible();
  await expect(
    page.getByRole("group").getByText("draining", { exact: true }),
  ).toBeVisible();
  await expect(drain).toHaveCount(0);
  expect(drains).toBe(1);
});

test("a stale snapshot blocks drain, an uncertain response is never retried", async ({
  page,
}) => {
  let reads = 0;
  let drains = 0;
  await page.clock.install();
  await page.route(api, (route) => {
    if (++reads === 2)
      return route.fulfill({ status: 503, body: "private backend detail" });
    return route.fulfill({ json: snapshot });
  });
  await page.route("**/drain", (route) => {
    drains++;
    return route.abort();
  });
  await open(page);
  await page.getByText(driver.app_id, { exact: true }).first().click();
  const button = page.getByRole("button", { name: "Drain driver" });
  await page.clock.fastForward(16000);
  await expect(page.getByRole("alert")).toContainText(
    "Showing the last snapshot",
  );
  await expect(button).toBeDisabled();
  await page.getByLabel("Auto-refresh").selectOption("0");
  await page.getByRole("button", { name: "Refresh" }).click();
  await expect(button).toBeEnabled();
  await button.click();
  await page.getByRole("button", { name: "Confirm drain" }).click();
  await expect(page.getByText(/Drain unconfirmed/)).toBeVisible();
  await page.clock.fastForward(31000);
  expect(reads).toBe(4);
  expect(drains).toBe(1);
});

const quarantined = {
  ...driver,
  state: "quarantined",
  draining: true,
  recovery: "retry_delete",
};

test("a confirmed cleanup retry queues a UID check and awaits deletion", async ({
  page,
}) => {
  let retries = 0;
  await page.route(api, (route) =>
    route.fulfill({
      json: {
        ...snapshot,
        drivers: [
          retries
            ? { ...quarantined, state: "deleting", recovery: null }
            : quarantined,
        ],
      },
    }),
  );
  await page.route("**/reconcile", (route) => {
    const request = route.request();
    expect(new URL(request.url()).pathname).toBe(
      "/v1/drivers/" + driver.id + "/reconcile",
    );
    expect(request.method()).toBe("POST");
    expect(request.headers().authorization).toBe("Bearer " + token);
    expect(request.headers()["content-type"]).toBe("application/json");
    expect(request.postDataJSON()).toEqual({ action: "retry_delete" });
    retries++;
    return route.fulfill({ status: 202 });
  });
  await open(page);
  await page.locator("summary").click();
  await expect(page.getByRole("button", { name: "Drain driver" })).toHaveCount(
    0,
  );
  const retry = page.getByRole("button", { name: "Retry cleanup" });
  await retry.click();
  const dialog = page.getByRole("dialog");
  await expect(dialog.getByText(driver.id)).toBeVisible();
  await expect(dialog).toContainText("still counts against capacity");
  await dialog.getByRole("button", { name: "Cancel" }).click();
  expect(retries).toBe(0);
  await retry.click();
  await dialog.getByRole("button", { name: "Confirm retry" }).click();
  await expect(page.getByText(/Cleanup retry requested/)).toBeVisible();
  await expect(page.locator("summary").getByText("deleting")).toBeVisible();
  await expect(retry).toHaveCount(0);
  expect(retries).toBe(1);
});

test("quarantine without a receipt directs operators to the runbook and offers no mutation", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 680 });
  await page.route(api, (route) =>
    route.fulfill({
      json: {
        ...snapshot,
        drivers: [{ ...quarantined, recovery: "verify_absence", app_id: null }],
      },
    }),
  );
  await open(page);
  await page.locator("summary").click();
  await expect(page.getByText(/verify absence through the API/)).toBeVisible();
  await expect(page.locator("details").getByRole("button")).toHaveCount(1);
  await expect(page.getByRole("button", { name: "View leases" })).toBeVisible();
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(320);
});

test("a failed refresh disables cleanup and an unexpected response never triggers automatic retries", async ({
  page,
}) => {
  await page.clock.install();
  let reads = 0;
  let retries = 0;
  await page.route(api, (route) =>
    ++reads === 2
      ? route.fulfill({ status: 503 })
      : route.fulfill({ json: { ...snapshot, drivers: [quarantined] } }),
  );
  await page.route("**/reconcile", (route) => {
    retries++;
    return route.fulfill({ status: 200, body: "private backend detail" });
  });
  await open(page);
  await page.locator("summary").click();
  const retry = page.getByRole("button", { name: "Retry cleanup" });
  await page.clock.fastForward(16000);
  await expect(page.getByRole("alert")).toContainText(
    "Driver actions are disabled",
  );
  await expect(retry).toBeDisabled();
  await page.getByRole("button", { name: "Refresh" }).click();
  await retry.click();
  await page.getByRole("button", { name: "Confirm retry" }).click();
  await expect(page.getByText(/Cleanup retry unconfirmed/)).toBeVisible();
  await page.clock.fastForward(31000);
  expect(await page.content()).not.toContain("private backend detail");
  expect(retries).toBe(1);
});
test("fleet signals cover refused submissions and estimate idle resource cost locally", async ({
  page,
}) => {
  const telemetry = {
    driver_limit: 2,
    saturated_profiles: 1,
    starting_leases: 0,
    idle_drivers: 1,
    deleting_drivers: 0,
    quarantined_drivers: 1,
    submissions_1h: 8,
    warm_grants_1h: 2,
    busy_submissions_1h: 3,
    startup_timeouts_1h: 1,
    idle_driver_seconds_1h: 1800,
    idle_cpu_core_seconds_1h: 7200,
    idle_memory_gib_seconds_1h: 14400,
    idle_unpriced_seconds_1h: 90,
    cleaned_drivers_1h: 3,
    cleanup_retries_1h: 1,
    unconfirmed_operations_1h: 1,
    warm_ratio_1h: 0.25,
    ready_p95_seconds_1h: 12.4,
  };
  await page.route(api, (route) =>
    route.fulfill({ json: { ...snapshot, telemetry } }),
  );
  await open(page);
  const region = page.getByRole("region", { name: "Capacity and reuse" });
  await expect(region).toContainText("25%");
  await expect(region).toContainText("2 of 8 submissions");
  await expect(region).toContainText("12.4 s");
  await expect(region).toContainText("Check write outcomes");
  await region.getByRole("button", { name: "Estimate idle cost" }).click();
  await expect(region).toContainText("Missing requests");
  await region.getByLabel("Per core-hour").fill("0.13");
  await region.getByLabel("Per GiB-hour").fill("0.02");
  await expect(region.getByLabel("Estimated idle cost")).toHaveText(
    "Estimated cost 0.3400",
  );
  await region.getByLabel("Per core-hour").fill("-1");
  await expect(region.getByLabel("Estimated idle cost")).toContainText(
    "nonnegative",
  );
  await page.setViewportSize({ width: 320, height: 680 });
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(320);
  await page.getByRole("button", { name: "Disconnect" }).click();
  await expect(region).toHaveCount(0);
});

test("placement fetches driver membership only on demand and disconnects on revocation", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 680 });
  let calls = 0;
  await page.route(api, (route) => route.fulfill({ json: snapshot }));
  await page.route("**/v1/drivers/" + driver.id + "/placement", (route) => {
    expect(route.request().headers().authorization).toBe("Bearer " + token);
    expect(route.request().method()).toBe("GET");
    if (++calls > 1)
      return route.fulfill({ status: 403, body: "internal details" });
    return route.fulfill({
      json: {
        driver_id: driver.id,
        profile: driver.profile,
        revision: "v3",
        current_policy: true,
        isolation: "team",
        team: "north",
        state: "active",
        draining: false,
        slot_limit: 8,
        grant_floor: 1800,
        runtime_until: now,
        named_detach_seconds: 90,
        members: [
          { ...lease, lease_id: lease.id, kind: "reserved", attachment: null },
          {
            ...lease,
            lease_id: "member-2",
            principal: "oncall",
            kind: "named",
            slots: 1,
            attachment: "detached",
            named_name: "private-alias",
          },
        ],
      },
    });
  });
  await open(page);
  await page.getByText(driver.app_id, { exact: true }).first().click();
  expect(calls).toBe(0);
  const inspect = page.getByRole("button", { name: "Inspect placement" });
  await inspect.click();
  const modal = page.getByRole("dialog", { name: "Driver placement" });
  await expect(modal).toContainText("team isolation · north");
  await expect(modal).toContainText("5 / 8");
  await expect(modal).toContainText("90 s");
  await expect(modal).toContainText("oncall");
  await expect(modal).toContainText("named · ready · detached");
  await expect(modal).not.toContainText("private-alias");
  expect(
    await modal.evaluate((e) => e.scrollWidth - e.clientWidth),
  ).toBeLessThan(2);
  await page.keyboard.press("Escape");
  await inspect.click();
  await expect(page.getByLabel("Operator token")).toHaveValue("");
  await expect(page.getByRole("alert")).toContainText("Access denied");
  expect(await page.content()).not.toContain("internal details");
  expect(calls).toBe(2);
});

test("batch scheduler requires opt-in and keeps unresolved job review read-only on mobile", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 680 });
  let enabled = false;
  let count = 0;
  let revoked = false;
  await page.route(api, (route) =>
    route.fulfill({ json: { ...snapshot, scheduler_enabled: enabled } }),
  );
  await page.route("**/v1/operator/**", (route) => {
    count++;
    expect(route.request().method()).toBe("GET");
    expect(route.request().headers().authorization).toBe("Bearer " + token);
    if (revoked) return route.fulfill({ status: 403, body: "private failure" });
    const params = new URL(route.request().url()).searchParams;
    const active = params.get("view") === "active";
    const next = params.has("after");
    if (next) expect(params.get("after")).toBe(driver.id);
    return route.fulfill({
      json: {
        observed_at: now,
        queued: 10,
        scheduled: 2,
        max_queued: 12,
        active: 1,
        unresolved: 1,
        max_running: 2,
        cpu_millis: 6000,
        memory_mib: 12288,
        held_cpu_millis: 4000,
        held_memory_mib: 8192,
        jobs: next
          ? []
          : [
              {
                id: active ? lease.id : driver.id,
                since: now,
                state: active ? "running" : "unknown",
                cpu_millis: 2000,
                memory_mib: 4096,
                principal: "private owner",
              },
            ],
        next_after: active || next ? null : driver.id,
      },
    });
  });
  await open(page);
  await expect(page.getByText("Fleet overview")).toBeVisible();
  const button = page.getByRole("button", { name: "Batch scheduler" });
  await expect(button).toHaveCount(0);
  enabled = true;
  await page.getByRole("button", { name: "Refresh" }).click();
  await expect(button).toBeVisible();
  expect(count).toBe(0);
  await button.click();
  const modal = page.getByRole("dialog");
  await expect(modal).toContainText("Fence the original worker");
  await expect(modal).toContainText(
    "spark-on-k8s.io/scheduler-job=" + driver.id,
  );
  await expect(modal).toContainText("4000 / 6000");
  await expect(modal).not.toContainText("private owner");
  expect(
    await modal.evaluate((e) => e.scrollWidth - e.clientWidth),
  ).toBeLessThan(2);
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(
    320,
  );
  await modal.getByText("Next jobs").click();
  await expect(modal).toContainText("No more jobs.");
  await modal.getByText("Active (1)").click();
  await expect(modal).toContainText("running");
  revoked = true;
  await modal.getByText("Refresh list").click();
  await expect(page.getByRole("alert")).toContainText("Access denied");
  expect(await page.content()).not.toContain("private failure");
  expect(count).toBe(4);
});
