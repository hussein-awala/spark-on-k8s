import { expect, test } from "@playwright/test";
import { application, archiveApp } from "./data";

test("status cards and the dropdown share one filter without clearing search", async ({
  page,
}) => {
  await page.goto("/tests/fixture.html?demo=true");
  const cards = page.getByRole("region", { name: "Loaded application counts" });
  const running = cards.getByRole("button", { name: /^Running/ });
  const pending = cards.getByRole("button", { name: /^Pending/ });
  const all = cards.getByRole("button", { name: /^Loaded applications/ });
  const status = page.getByRole("combobox", { name: "Filter by status" });
  await expect(all).toHaveAttribute("aria-pressed", "true");
  await running.press("Enter");
  await expect(status).toHaveValue("Running");
  await expect(
    page.getByText("Showing 2 of 6 loaded applications"),
  ).toBeVisible();
  await status.selectOption("Pending");
  await expect(running).toHaveAttribute("aria-pressed", "false");
  await expect(pending).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator(".application-name")).toHaveText([
    "session-enrichment",
  ]);
  await pending.click();
  await expect(status).toHaveValue("all");
  await page.getByRole("searchbox").fill("backfill");
  await running.click();
  await expect(page.getByText("No matching applications")).toBeVisible();
  await all.click();
  await expect(page.locator(".application-name")).toHaveText([
    "feature-backfill",
  ]);
});

test("sorts merged applications locally, keeps missing values last and restores source order", async ({
  page,
}) => {
  const items = [
    application({ app_id: "unnamed", name: null, created_at: null }),
    application({
      app_id: "two",
      name: "Job 2",
      created_at: "2026-03-01T10:00:00+02:00",
    }),
    application({
      app_id: "ten",
      name: "Job 10",
      created_at: "2026-03-01T09:00:00Z",
    }),
  ];
  let requests = 0;
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    requests++;
    return route.fulfill({ json: { items, next_cursor: null } });
  });
  await page.route("**/webserver/api/history", (route) =>
    route.fulfill({
      json: {
        items: [{ ...archiveApp, name: "Archive", created_at: "invalid" }],
      },
    }),
  );
  await page.goto("/tests/fixture.html");
  const names = page.locator(".application-name");
  const order = page.getByRole("combobox", {
    name: "Sort loaded applications",
  });
  const original = ["unnamed", "Job 2", "Job 10", "Archive"];
  await expect(names).toHaveText(original);
  await order.selectOption("name-asc");
  await expect(names).toHaveText(["Archive", "Job 2", "Job 10", "unnamed"]);
  await expect(page.locator("[aria-sort]")).toHaveText("Application");
  await order.selectOption("name-desc");
  await expect(names).toHaveText(["Job 10", "Job 2", "Archive", "unnamed"]);
  await order.selectOption("newest");
  await expect(names).toHaveText(["Job 10", "Job 2", "unnamed", "Archive"]);
  await expect(page.locator("[aria-sort]")).toHaveAttribute(
    "aria-sort",
    "descending",
  );
  await order.selectOption("oldest");
  await expect(names).toHaveText(["Job 2", "Job 10", "unnamed", "Archive"]);
  expect(requests).toBe(1);
  items[1].created_at = "2026-03-02T00:00:00Z";
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(names).toHaveText(["Job 10", "Job 2", "unnamed", "Archive"]);
  await order.selectOption("default");
  await expect(names).toHaveText(original);
  await expect(page.locator("[aria-sort]")).toHaveCount(0);
});

test("workload controls fit narrow screens even when the Created column is hidden", async ({
  page,
}) => {
  await page.goto("/tests/fixture.html?demo=true");
  const controls = page.locator(".application-controls");
  const sort = page.getByRole("combobox", { name: "Sort loaded applications" });
  for (const width of [901, 900, 601, 360]) {
    await page.setViewportSize({ width, height: 800 });
    await expect(sort).toBeVisible();
    expect(
      await controls.evaluate((el) => el.scrollWidth <= el.clientWidth),
    ).toBe(true);
  }
  await sort.selectOption("oldest");
  await expect(page.locator(".application-name").first()).toHaveText(
    "feature-backfill",
  );
});

test("searches a specific driver field locally and clears field and status together", async ({
  page,
}) => {
  let requests = 0;
  const items = [
    application({
      name: "First",
      driver_uid: "unique-xyz",
      node_name: "node-17",
      spark_version: "4.3.0",
    }),
    application({
      name: "Second",
      app_id: "node-17",
      driver_uid: "unique-abc",
      node_name: "worker-05",
    }),
  ];
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    requests++;
    return route.fulfill({ json: { items, next_cursor: null } });
  });
  await page.goto("/tests/fixture.html?history=false");
  const field = page.getByRole("combobox", { name: "Search field" });
  const query = page.getByRole("searchbox");
  const names = page.locator(".application-name");
  await query.fill("NODE-17");
  await expect(names).toHaveText(["First", "Second"]);
  await field.selectOption("node_name");
  await expect(names).toHaveText(["First"]);
  await field.selectOption("app_id");
  await expect(names).toHaveText(["Second"]);
  await field.selectOption("spark_version");
  await query.fill("4.3");
  await expect(names).toHaveText(["First"]);
  await field.selectOption("driver_uid");
  await query.fill("abc");
  await expect(names).toHaveText(["Second"]);
  await page.getByLabel("Filter by status").selectOption("Failed");
  await page
    .getByRole("button", { name: "Clear filters", exact: true })
    .click();
  await expect(field).toHaveValue("all");
  await expect(names).toHaveText(["First", "Second"]);
  expect(requests).toBe(1);
});

test("compares live and finished runtimes with unavailable values last on mobile", async ({
  page,
}) => {
  await page.setViewportSize({ width: 375, height: 720 });
  await page.clock.setFixedTime(new Date("2026-03-05T00:02:00Z"));
  const started_at = "2026-03-05T00:00:00Z";
  const items = [
    application({
      name: "Pending",
      app_id: "pending",
      status: "Pending",
      started_at,
    }),
    application({
      name: "Short",
      app_id: "a",
      started_at,
      finished_at: "2026-03-05T00:01:00Z",
      status: "Failed",
    }),
    application({ name: "Active", app_id: "b", started_at }),
    application({
      name: "Clock skew",
      app_id: "c",
      started_at: "2026-03-05T00:09:00Z",
    }),
    application({
      name: "Long",
      app_id: "d",
      started_at,
      finished_at: "2026-03-05T00:03:00Z",
      status: "Succeeded",
    }),
    application({ name: "Invalid", app_id: "e", started_at: "missing" }),
  ];
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({ json: { items, next_cursor: null } }),
  );
  await page.goto("/tests/fixture.html?history=false");
  const order = page.getByRole("combobox", {
    name: "Sort loaded applications",
  });
  const names = page.locator(".application-name");
  await order.selectOption("longest");
  await expect(names).toHaveText([
    "Long",
    "Active",
    "Short",
    "Pending",
    "Clock skew",
    "Invalid",
  ]);
  await expect(page.getByText("2m 0s elapsed")).toBeVisible();
  await expect(page.getByText("3m 0s runtime")).toBeVisible();
  await order.selectOption("shortest");
  await expect(names).toHaveText([
    "Short",
    "Active",
    "Long",
    "Pending",
    "Clock skew",
    "Invalid",
  ]);
  await expect(page.locator("[aria-sort]")).toHaveAttribute(
    "aria-sort",
    "ascending",
  );
  await page.clock.setFixedTime(new Date("2026-03-05T00:04:00Z"));
  await page.getByRole("button", { name: "Refresh", exact: true }).click();
  await expect(names).toHaveText([
    "Short",
    "Long",
    "Active",
    "Pending",
    "Clock skew",
    "Invalid",
  ]);
});
