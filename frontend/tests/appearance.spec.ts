import { expect, test } from "@playwright/test";

test("the console and dialogs follow browser theme changes without resetting the view", async ({
  page,
}) => {
  await page.emulateMedia({ colorScheme: "light" });
  await page.goto("/tests/fixture.html?demo=true&embedded=true");
  const search = page.getByRole("searchbox");
  await search.fill("rollup");
  await page
    .getByRole("button", { name: "customer-daily-rollup", exact: true })
    .click();
  const dialog = page.getByRole("dialog");
  await expect(dialog).toHaveCSS("color-scheme", "light");
  const light = await dialog.evaluate(
    (el) => getComputedStyle(el).backgroundColor,
  );
  await page.emulateMedia({ colorScheme: "dark" });
  await expect(dialog).toHaveCSS("color-scheme", "dark");
  await expect(dialog).not.toHaveCSS("background-color", light);
  await page.keyboard.press("Escape");
  await expect(search).toHaveValue("rollup");
  await expect(search).toHaveCSS("color-scheme", "dark");
});

test("mobile rows fit their container with quick links and details", async ({
  page,
}) => {
  await page.goto("/tests/fixture.html?demo=true");
  const table = page.getByRole("table");
  await expect(
    table.getByRole("link", { name: /Logs for customer/ }),
  ).toBeVisible();
  for (const width of [390, 320]) {
    await page.setViewportSize({ width, height: 844 });
    expect(
      await page.locator(".table-scroll").evaluate((el) => el.scrollWidth),
    ).toBeLessThanOrEqual(
      await table.evaluate((el) => el.parentElement!.clientWidth),
    );
    await expect(
      table.getByRole("button", { name: /View details for customer/ }),
    ).toBeInViewport();
  }
});
