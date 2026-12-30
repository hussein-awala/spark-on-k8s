import { expect, test, type Route } from "@playwright/test";
import { application, archiveApp } from "./data";

const first = application({ driver_uid: "original" });
const second = application({
  driver_uid: "another",
  driver_pod: "alternate-driver",
  name: "Alternate report",
  spark_history_proxy: true,
});

test("shared IDs keep separate drivers across pages and hide ambiguous links even under a filter", async ({
  page,
}) => {
  const others = Array.from({ length: 49 }, (_, index) =>
    application({
      app_id: "other-" + index,
      driver_pod: "other-" + index + "-driver",
      name: "Other job " + index,
    }),
  );
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({
      json: new URL(route.request().url()).searchParams.has("continue_from")
        ? { items: [first, second], next_cursor: null }
        : { items: [first, ...others], next_cursor: "more" },
    }),
  );
  await page.route("**/webserver/api/history", (route) =>
    route.fulfill({
      json: { items: [{ ...archiveApp, app_id: first.app_id }] },
    }),
  );
  await page.route("**/pods/alternate-driver/diagnostics", (route) =>
    route.fulfill({
      json: {
        application: second,
        diagnosis: {
          schema_version: 1,
          app_id: second.app_id,
          driver_pod: second.driver_pod,
          namespace: second.namespace,
          inspected_pods: 1,
          inspected_events: 0,
          incomplete: false,
          findings: [],
        },
      },
    }),
  );
  await page.goto("/tests/fixture.html");
  const table = page.getByRole("table");
  await expect(table.getByRole("link", { name: /^History for/ })).toBeVisible();
  await page.getByRole("button", { name: "Load more" }).click();
  await expect(table.getByText("Shared application ID")).toHaveCount(2);
  await expect(
    table
      .getByRole("row")
      .filter({ hasText: "Shared application ID" })
      .getByRole("link"),
  ).toHaveCount(0);
  await page.getByRole("searchbox").fill(second.driver_pod!);
  await expect(
    page.getByText("Showing 1 of 51 loaded applications"),
  ).toBeVisible();
  await table.getByRole("button", { name: second.name!, exact: true }).click();
  const dialog = page.getByRole("dialog");
  await expect(dialog.getByText(/Multiple drivers share/)).toBeVisible();
  await expect(
    dialog.getByText(second.driver_pod!, { exact: true }),
  ).toBeVisible();
  await expect(
    dialog.getByRole("button", { name: /Stop application|Delete application/ }),
  ).toHaveCount(0);
  await expect(dialog.getByRole("link")).toHaveCount(1);
  await expect(
    dialog.getByRole("link", { name: "View this run" }),
  ).toHaveAttribute("href", /driver_pod=alternate-driver&driver_uid=another$/);
  await expect(
    dialog.getByRole("button", { name: "Resources and executors" }),
  ).toBeVisible();
  await expect(dialog.getByText(/No specific problems observed/)).toBeVisible();
});

test("a second driver arriving during confirmation blocks deletion until the ID is unique", async ({
  page,
}) => {
  let pending: Route | undefined;
  let loads = 0;
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    if (++loads === 2) {
      pending = route;
      return;
    }
    return route.fulfill({ json: { items: [first], next_cursor: null } });
  });
  await page.route("**/diagnostics", (route) =>
    route.fulfill({ status: 503, body: "Unavailable" }),
  );
  await page.goto("/tests/fixture.html?history=false");
  await page.getByRole("button", { name: first.name!, exact: true }).click();
  const dialog = page.getByRole("dialog");
  const refresh = dialog.getByRole("button", {
    name: "Refresh application snapshot",
  });
  const remove = dialog.getByRole("button", {
    name: "Delete application",
    exact: true,
  });
  await refresh.click();
  await expect.poll(() => Boolean(pending)).toBe(true);
  await remove.click();
  await pending!.fulfill({
    json: { items: [second, first], next_cursor: null },
  });
  await expect(dialog.getByRole("alert")).toContainText(
    "Review the current application",
  );
  await expect(remove).toBeDisabled();
  await dialog.getByRole("button", { name: "Cancel" }).click();
  await expect(
    dialog.getByRole("heading", { name: first.name! }),
  ).toBeVisible();
  await expect(remove).toHaveCount(0);
  await refresh.click();
  await expect(remove).toBeEnabled();
});

test("driver selection closes when the same pod name has a new UID", async ({
  page,
}) => {
  let driver = first;
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({ json: { items: [driver, second], next_cursor: null } }),
  );
  await page.route("**/diagnostics", (route) =>
    route.fulfill({ status: 503, body: "Unavailable" }),
  );
  await page.goto("/tests/fixture.html?history=false");
  await page.getByRole("button", { name: first.name!, exact: true }).click();
  driver = { ...first, driver_uid: "replacement" };
  await page
    .getByRole("button", { name: "Refresh application snapshot" })
    .click();
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(page.getByText(/Its details were closed/)).toBeVisible();
});
