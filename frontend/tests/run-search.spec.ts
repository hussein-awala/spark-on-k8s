import { expect, test } from "@playwright/test";

const fixture = "/tests/fixture.html?view=runs&runs=true";

test("searches all recorded pages and resets filters without changing namespace", async ({
  page,
}) => {
  const requests: URLSearchParams[] = [];
  await page.route(/\/runs\/v1\?/, (route) => {
    const query = new URL(route.request().url()).searchParams;
    requests.push(query);
    const uid = query.get("cursor") ? "second" : "first";
    return route.fulfill({
      json: {
        schema_version: 1,
        items: [
          {
            uid,
            name: query.get("q") || "Unfiltered",
            namespace: "analytics",
            app_id: uid,
            status: "Failed",
            first_seen: "2026-03-08T00:01:00Z",
            last_seen: "2026-03-08T00:02:00Z",
            disappeared_at: "2026-03-09T08:00:00Z",
          },
        ],
        next_cursor: uid === "first" ? "more" : null,
      },
    });
  });
  await page.goto(fixture);
  await page
    .getByRole("combobox", { name: "Last status" })
    .selectOption("Failed");
  await page
    .getByRole("combobox", { name: "Pod observation" })
    .selectOption("missing");
  await expect(page.getByText("Unfiltered")).toBeVisible();
  const search = page.getByRole("searchbox", {
    name: "Application ID or name",
  });
  await search.fill(" daily + 5%_ ");
  await page.getByLabel("First seen from").fill("2026-03-08");
  await page.getByLabel("First seen through").fill("2026-03-08");
  await expect(page.getByText("Select Search to apply changes.")).toBeVisible();
  expect(requests.at(-1)?.get("q")).toBeNull();
  await search.press("Enter");
  await expect(page.getByText("daily + 5%_")).toBeVisible();
  await expect(page.getByText("2026-03-08 00:01:00 UTC")).toBeVisible();
  await page.getByRole("button", { name: "Load more" }).click();
  await expect(page.getByText("2 recorded runs loaded")).toBeVisible();
  const params = {
    namespace: "analytics",
    limit: "50",
    q: "daily + 5%_",
    from: "2026-03-08",
    to: "2026-03-08",
    status: "Failed",
    presence: "missing",
  };
  expect(Object.fromEntries(requests.at(-2)!)).toEqual(params);
  expect(Object.fromEntries(requests.at(-1)!)).toEqual({
    ...params,
    cursor: "more",
  });
  await search.fill("weekly");
  await page.getByRole("button", { name: "Search", exact: true }).click();
  await expect(page.getByText("weekly")).toBeVisible();
  expect(Object.fromEntries(requests.at(-1)!)).toEqual({
    ...params,
    q: "weekly",
  });
  await page.getByRole("button", { name: "Reset filters" }).click();
  await expect(page.getByText("Unfiltered")).toBeVisible();
  expect(Object.fromEntries(requests.at(-1)!)).toEqual({
    namespace: "analytics",
    limit: "50",
    presence: "all",
  });
  await expect(search).toHaveValue("");
  await expect(page.getByLabel("First seen from")).toHaveValue("");
  await expect(page.getByLabel("First seen through")).toHaveValue("");
});

test("prevents reversed dates on narrow screens and allows either date by itself", async ({
  page,
}) => {
  await page.setViewportSize({ width: 360, height: 800 });
  const requests: URLSearchParams[] = [];
  await page.route(/\/runs\/v1\?/, (route) => {
    requests.push(new URL(route.request().url()).searchParams);
    return route.fulfill({
      json: { schema_version: 1, items: [], next_cursor: null },
    });
  });
  await page.goto(fixture);
  await expect(page.getByText("No recorded runs")).toBeVisible();
  const start = page.getByLabel("First seen from");
  const end = page.getByLabel("First seen through");
  const submit = page.getByRole("button", { name: "Search", exact: true });
  await start.fill("2026-03-10");
  await end.fill("2026-03-08");
  await expect(page.getByRole("alert")).toContainText("end date");
  await expect(submit).toBeDisabled();
  expect(requests.some((query) => query.has("from") || query.has("to"))).toBe(
    false,
  );
  await start.fill("");
  await expect(page.getByRole("alert")).toHaveCount(0);
  await submit.click();
  await expect.poll(() => requests.at(-1)?.get("to")).toBe("2026-03-08");
  expect(requests.at(-1)?.has("from")).toBe(false);
  await start.fill("2026-03-10");
  await end.fill("");
  await submit.click();
  await expect.poll(() => requests.at(-1)?.get("from")).toBe("2026-03-10");
  expect(requests.at(-1)?.has("to")).toBe(false);
  expect(
    await page
      .getByRole("search")
      .evaluate((form) => form.scrollWidth <= form.clientWidth),
  ).toBe(true);
});
