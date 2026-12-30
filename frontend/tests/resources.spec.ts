import { expect, test, type Page } from "@playwright/test";
import { application } from "./data";

const driver = application({ driver_uid: "driver-uid" });
const container = {
  name: "spark",
  requests: { cpu_cores: 2, memory_mib: 1024 },
  limits: { cpu_cores: 4, memory_mib: 2048 },
  usage: { cpu_cores: 2.5, memory_mib: 1900 },
  attempt_hours: 1.5,
};
const pod = {
  role: "driver",
  name: driver.driver_pod,
  uid: driver.driver_uid,
  phase: "Running",
  node: "worker-1",
  reasons: [],
  restarts: 0,
  sampled_at: "2026-11-07T10:42:00Z",
  window_seconds: 15,
  containers: [container],
};
const snapshot = {
  namespace: driver.namespace,
  observed_at: "2026-11-07T10:42:05Z",
  incomplete: true,
  pods: [
    pod,
    {
      ...pod,
      role: "executor",
      name: "sales-exec-1",
      uid: "executor-uid",
      phase: "Failed",
      reasons: ["spark · OOMKilled (exit 137)"],
      restarts: 1,
      sampled_at: null,
      window_seconds: null,
      containers: [{ ...container, attempt_hours: null, usage: null }],
    },
  ],
};
const endpoint = /\/pods\/report-1-driver\/resources\?/;

async function showDetails(page: Page, embedded = false) {
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({ json: { items: [driver], next_cursor: null } }),
  );
  await page.route("**/diagnostics", (route) =>
    route.fulfill({ status: 503, json: { detail: "Diagnostics unavailable" } }),
  );
  await page.goto(`/tests/fixture.html?history=false&embedded=${embedded}`);
  await page
    .getByRole("button", { name: "Daily revenue report", exact: true })
    .click();
  return page.getByRole("region", { name: "Resources and executors" });
}

test("resource reads are opt-in, scoped, and show observed requests and partial estimates on mobile", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 760 });
  let requests = 0;
  await page.route(endpoint, (route) => {
    requests++;
    const url = new URL(route.request().url());
    expect(url.pathname).toBe(
      "/nested/spark/webserver/api/apps/analytics/pods/report-1-driver/resources",
    );
    expect(url.searchParams.get("driver_uid")).toBe("driver-uid");
    return route.fulfill({ json: snapshot });
  });
  const panel = await showDetails(page);
  await expect(panel).toBeVisible();
  expect(requests).toBe(0);
  await panel.getByRole("button", { name: "Resources and executors" }).click();
  await expect(panel.getByText(/Partial snapshot/)).toBeVisible();
  await expect(panel.getByText("3 (1/2)")).toBeVisible();
  await expect(panel.getByText("1.5 (1/2)")).toBeVisible();
  await expect(panel.getByText("2.5 / 2")).toBeVisible();
  await expect(panel.getByText("125% · Limit 4")).toBeVisible();
  await expect(panel.getByText(/15s window/)).toBeVisible();
  await expect(panel.getByText("Executor · sales-exec-1")).toBeVisible();
  await expect(panel.getByText("spark · OOMKilled (exit 137)")).toBeVisible();
  await expect(panel.getByText("Usage unavailable")).toBeVisible();
  await expect(panel.getByText("— / 2")).toBeVisible();
  await expect(
    panel.getByText(/Spark memory overhead before resizing/),
  ).toBeVisible();
  expect(await panel.evaluate((el) => el.scrollWidth <= el.clientWidth)).toBe(
    true,
  );
  const filter = panel.getByRole("searchbox", { name: "Filter pod details" });
  await filter.fill("oomkilled");
  await expect(panel.getByRole("article")).toHaveCount(1);
  await expect(panel.getByText("Executor · sales-exec-1")).toBeVisible();
  await filter.fill("pending");
  await expect(panel.getByText(/0 of 2 pods match/)).toBeVisible();
  await expect(panel.getByText("3 (1/2)")).toBeVisible();
  await filter.clear();
  await expect(panel.getByRole("article")).toHaveCount(2);
  await panel.getByRole("button", { name: "Hide resources" }).click();
  await expect(panel.getByRole("article")).toHaveCount(0);
  expect(requests).toBe(1);
});

test("refresh clears stale usage, displays errors and rejects a different driver", async ({
  page,
}) => {
  let requests = 0;
  await page.route(endpoint, (route) => {
    requests++;
    if (requests === 2)
      return route.fulfill({
        status: 502,
        json: { error: { message: "Unable to read driver" } },
      });
    return route.fulfill({
      json: {
        ...snapshot,
        incomplete: false,
        pods: [
          {
            ...pod,
            uid: requests === 3 ? "other" : pod.uid,
            containers: [
              { ...container, usage: { ...container.usage, cpu_cores: 0 } },
            ],
          },
        ],
      },
    });
  });
  const panel = await showDetails(page);
  await panel.getByRole("button", { name: "Resources and executors" }).click();
  await expect(panel.getByText("0 / 2")).toBeVisible();
  await expect(panel.getByText(/CPU is below/)).toBeVisible();
  await expect(panel.getByText(/Memory reached/)).toBeVisible();
  await panel.getByRole("button", { name: "Refresh resources" }).click();
  await expect(panel.getByRole("alert")).toHaveText("Unable to read driver");
  await expect(panel.getByRole("article")).toHaveCount(0);
  await panel.getByRole("button", { name: "Retry resources" }).click();
  await expect(panel.getByRole("alert")).toContainText(
    "Driver identity changed",
  );
  await expect(panel.getByRole("article")).toHaveCount(0);
  await panel.getByRole("button", { name: "Retry resources" }).click();
  await expect(panel.getByText("0 / 2")).toBeVisible();
});

test("a stalled resource read times out and can be retried", async ({
  page,
}) => {
  await page.clock.install();
  let release!: () => void;
  const pending = new Promise<void>((resolve) => {
    release = resolve;
  });
  let requests = 0;
  await page.route(endpoint, async (route) => {
    if (++requests === 1) {
      await pending;
      return route.abort().catch(() => {});
    }
    return route.fulfill({ json: snapshot });
  });
  const panel = await showDetails(page);
  const started = page.waitForRequest(endpoint);
  await panel.getByRole("button", { name: "Resources and executors" }).click();
  await started;
  await page.clock.fastForward(21_000);
  await expect(panel.getByRole("alert")).toContainText("timed out");
  release();
  await panel.getByRole("button", { name: "Retry resources" }).click();
  await expect(panel.getByText("2.5 / 2")).toBeVisible();
  await page.clock.fastForward(21_000);
  await expect(panel.getByRole("alert")).toHaveCount(0);
});

test("embedded details omit the standalone resources view", async ({
  page,
}) => {
  const panel = await showDetails(page, true);
  await expect(page.getByRole("dialog")).toBeVisible();
  await expect(panel).toHaveCount(0);
});

test("cost estimates use explicit local rates and distinguish blank, invalid and free", async ({
  page,
}) => {
  let reads = 0;
  await page.route(endpoint, (route) => {
    reads++;
    return route.fulfill({
      json: { ...snapshot, incomplete: false, pods: [pod] },
    });
  });
  const panel = await showDetails(page);
  await panel.getByRole("button", { name: "Resources and executors" }).click();
  await panel.getByText("Estimate cost", { exact: true }).click();
  const cpu = panel.getByLabel("Rate per CPU core-hour");
  const memory = panel.getByLabel("Rate per GiB-hour");
  const estimate = panel.locator("output");
  await expect(cpu).toHaveValue("");
  await expect(memory).toHaveValue("");
  await expect(estimate).toHaveCount(0);
  await cpu.fill("0.04");
  await expect(estimate).toContainText("Partial cost estimate · 0.12");
  await expect(estimate).toContainText("Memory excluded");
  await memory.fill("0");
  await expect(estimate).toContainText("Estimated cost · 0.12");
  for (const invalid of ["-1", "1e9", "NaN", "1.2.3", "1".repeat(25)]) {
    await memory.fill(invalid);
    await expect(memory).toHaveAttribute("aria-invalid", "true");
    await expect(panel.getByRole("alert")).toContainText("nonnegative rates");
    await expect(estimate).toHaveCount(0);
  }
  await memory.fill("0.01");
  await expect(estimate).toContainText("Estimated cost · 0.135");
  await expect(estimate).toContainText("CPU 0.12 · Memory 0.015");
  expect(reads).toBe(1);
  await panel.getByRole("button", { name: "Refresh resources" }).click();
  await panel.getByText("Estimate cost", { exact: true }).click();
  await expect(cpu).toHaveValue("");
  await expect(memory).toHaveValue("");
});

test("incomplete or unavailable request-hours never imply a zero bill", async ({
  page,
}) => {
  let reads = 0;
  await page.route(endpoint, (route) =>
    route.fulfill({
      json:
        ++reads === 1
          ? snapshot
          : {
              ...snapshot,
              pods: [
                { ...pod, containers: [{ ...container, attempt_hours: null }] },
              ],
            },
    }),
  );
  const panel = await showDetails(page);
  await panel.getByRole("button", { name: "Resources and executors" }).click();
  await panel.getByText("Estimate cost", { exact: true }).click();
  await panel.getByLabel("Rate per CPU core-hour").fill("1");
  await panel.getByLabel("Rate per GiB-hour").fill("2");
  await expect(panel.locator("output")).toContainText(
    "Partial cost estimate · 6",
  );
  await panel.getByRole("button", { name: "Refresh resources" }).click();
  await panel.getByText("Estimate cost", { exact: true }).click();
  await panel.getByLabel("Rate per CPU core-hour").fill("1");
  await expect(panel.locator("output")).toHaveText(
    "Cost unavailable for the selected rates.",
  );
});
