import { expect, test } from "@playwright/test";
import { application } from "./data";

test("driver elapsed time ticks without refetching and stops at termination", async ({
  page,
}) => {
  const started_at = "2026-11-07T12:00:00Z";
  const finished_at = "2026-11-07T13:02:03Z";
  await page.clock.install({ time: new Date("2026-11-07T12:00:02Z") });
  await page.clock.pauseAt(new Date("2026-11-07T12:00:10Z"));
  let calls = 0;
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    calls++;
    return route.fulfill({
      json: {
        items: [
          application({ started_at }),
          application({
            app_id: "done",
            name: "Completed driver",
            status: "Succeeded",
            started_at,
            finished_at,
          }),
        ],
        next_cursor: null,
      },
    });
  });
  await page.goto("/tests/fixture.html?history=false&submit=true&connect=true");
  await expect(page.getByText("10s elapsed")).toBeVisible();
  await page.clock.fastForward(5000);
  await expect(page.getByText("15s elapsed")).toBeVisible();
  await expect(page.getByText("1h 2m 3s runtime")).toBeVisible();
  await page
    .getByRole("button", { name: "Completed driver", exact: true })
    .click();
  await expect(
    page.getByRole("dialog").getByText("1h 2m 3s", { exact: true }),
  ).toBeVisible();
  expect(calls).toBe(1);
});

test("standalone navigation respects the deployment prefix and namespace", async ({
  page,
}) => {
  await page.goto(
    "/tests/fixture.html?demo=true&submit=true&connect=true&runs=true",
  );
  for (const [label, path] of [
    ["Submit job", "submit"],
    ["Spark Connect", "connect"],
  ]) {
    await expect(page.getByRole("link", { name: label })).toHaveAttribute(
      "href",
      `/nested/spark/webserver/${path}?namespace=analytics`,
    );
  }
  await page.goto(
    "/tests/fixture.html?demo=true&submit=true&connect=true&embedded=true",
  );
  await expect(page.getByRole("navigation")).toHaveCount(0);
});
