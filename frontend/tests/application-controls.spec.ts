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
