import { readFile } from "node:fs/promises";
import { expect, test, type Page, type WebSocketRoute } from "@playwright/test";

async function openLogs(page: Page) {
  let socket: WebSocketRoute | undefined;
  await page.routeWebSocket("**/webserver/ws/logs/**", (route) => {
    socket = route;
  });
  await page.goto("/tests/fixture.html?view=logs&history=false");
  await expect(page.getByText("Live stream", { exact: true })).toBeVisible();
  return {
    send: (text: string) => socket!.send(text),
    search: page.getByRole("searchbox", { name: "Search logs" }),
    context: page.getByLabel("Show 2 lines before and after"),
    output: page.getByTestId("log-text"),
    marked: page.getByTestId("log-text").locator("mark"),
    next: page.getByRole("button", { name: "Next match" }),
    previous: page.getByRole("button", { name: "Previous match" }),
  };
}

test("context merges overlapping ranges and follows frozen copy and excerpt selection", async ({
  page,
  context,
}) => {
  await context.grantPermissions(["clipboard-read", "clipboard-write"]);
  const logs = await openLogs(page);
  const raw = [
    "ERROR first",
    "one",
    "",
    "error second",
    "four",
    "five",
    "hidden",
    "seven",
    "eight",
    "Error last",
  ];
  logs.send(raw.join("\n"));
  await expect(logs.output).toContainText("Error last");
  await page.getByRole("button", { name: "Freeze reading view" }).click();
  await logs.search.fill("error");
  await expect(logs.output).toHaveText("ERROR first\nerror second\nError last");
  await logs.context.check();
  const visible = raw.filter((line) => line !== "hidden").join("\n");
  expect(await logs.output.textContent()).toBe(visible);
  expect(await page.locator(".log-numbers").textContent()).toBe(
    "1\n2\n3\n4\n5\n6\n8\n9\n10",
  );
  await expect(page.locator(".log-footer")).toContainText(
    "3 matching + 6 context / 10 snapshot lines",
  );
  logs.send("later output");
  await expect(page.getByText(/1 new lines received/)).toBeVisible();
  await logs.previous.click();
  await expect(logs.marked).toHaveText("Error last");
  await page.getByRole("button", { name: "Copy visible" }).click();
  await expect
    .poll(() => page.evaluate(() => navigator.clipboard.readText()))
    .toBe(visible);
  await page.getByRole("button", { name: "Prepare excerpt" }).click();
  await expect(page.getByLabel("Excerpt preview")).toHaveValue(visible);
  await page.keyboard.press("Escape");
  const downloading = page.waitForEvent("download");
  await page.getByRole("button", { name: "Download live buffer" }).click();
  const download = await downloading;
  expect(await readFile((await download.path())!, "utf-8")).toBe(
    raw.join("\n") + "\nlater output",
  );
  await page.getByRole("button", { name: "Return to live output" }).click();
  await expect(logs.marked).toHaveCount(0);
  await expect(logs.output).toContainText("later output");
  await expect(page.locator(".log-footer")).toContainText("Following output");
});

test("keyboard and button navigation wrap across chunks and preserve literal output", async ({
  page,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const logs = await openLogs(page);
  const lines = Array.from({ length: 500 }, (_, i) => `task ${i + 1}`);
  lines[127] = "task <img src=x>";
  lines[128] = "task " + "long output ".repeat(20);
  logs.send(lines.join("\n"));
  await logs.search.fill("task");
  await expect(logs.next).toBeEnabled();
  await logs.search.press("Shift+Enter");
  await expect(logs.marked).toHaveText("task 500");
  await expect(logs.search).toBeFocused();
  await logs.search.press("Enter");
  await expect(logs.marked).toHaveText("task 1");
  await expect(page.locator(".log-footer")).toContainText("Auto-scroll paused");
  const inViewport = () =>
    logs.marked.evaluate((mark) => {
      const box = mark.getBoundingClientRect();
      const view = mark.closest(".log-viewport")!.getBoundingClientRect();
      return box.top >= view.top && box.bottom <= view.bottom;
    });
  expect(await inViewport()).toBe(true);
  await logs.next.click();
  await expect(logs.marked).toHaveText("task 2");
  await logs.previous.click();
  await logs.previous.click();
  await expect(logs.marked).toHaveText("task 500");
  expect(await inViewport()).toBe(true);
  expect(await logs.output.textContent()).toBe(lines.join("\n"));
  await logs.search.fill("task <");
  await expect(logs.marked).toHaveCount(0);
  await logs.context.check();
  await logs.next.click();
  await expect(logs.marked).toHaveText("task <img src=x>");
  await expect(logs.output.locator("img")).toHaveCount(0);
  await expect(page.getByText("1 of 1 · Line 128")).toBeVisible();
  expect(await logs.output.textContent()).toBe(
    lines.slice(125, 130).join("\n"),
  );
  await logs.previous.click();
  await expect(logs.marked).toHaveText("task <img src=x>");
  await logs.search.fill("no matches");
  await expect(logs.previous).toBeDisabled();
  await expect(logs.next).toBeDisabled();
  await expect(page.getByText("No matching log lines")).toBeVisible();
  await logs.search.clear();
  await expect(logs.next).toHaveCount(0);
  expect(await logs.output.textContent()).toBe(lines.join("\n"));
});

test("navigation tracks the original line until eviction and resets on clear", async ({
  page,
}) => {
  const logs = await openLogs(page);
  logs.send("error 1\nerror 2\nerror 3");
  await logs.search.fill("error");
  await logs.next.click();
  await logs.next.click();
  await expect(logs.marked).toHaveText("error 2");
  logs.send("info\n".repeat(9998));
  await expect(page.getByText("1 of 2 · Line 2")).toBeVisible();
  await expect(logs.marked).toHaveText("error 2");
  logs.send("error 4");
  await expect(logs.marked).toHaveCount(0);
  await logs.next.click();
  await expect(logs.marked).toHaveText("error 3");
  await page.getByRole("button", { name: "Resume auto-scroll" }).click();
  await expect(logs.marked).toHaveCount(0);
  await logs.next.click();
  await page.getByRole("button", { name: "Clear", exact: true }).click();
  logs.send("error a\nerror b\nerror c");
  await expect(logs.output).toContainText("error c");
  await expect(logs.marked).toHaveCount(0);
});

test("jumping through wrapped frozen logs preserves the live follow setting", async ({
  page,
}) => {
  const logs = await openLogs(page);
  logs.send(
    Array.from(
      { length: 400 },
      (_, i) => `task ${i} ${"output ".repeat(24)}`,
    ).join("\n"),
  );
  await expect(logs.output).toContainText("task 399");
  await page.getByRole("button", { name: "Freeze reading view" }).click();
  await logs.search.fill("task");
  await logs.next.click();
  await page.getByLabel("Wrap lines").check();
  await expect(logs.marked).toContainText("task 0");
  logs.send("task 400");
  await expect(page.getByText(/1 new lines received/)).toBeVisible();
  await page.getByRole("button", { name: "Return to live output" }).click();
  await expect(logs.output).toContainText("task 400");
  await expect(page.locator(".log-footer")).toContainText("Following output");
  expect(
    await page
      .getByLabel("Log output")
      .evaluate(
        (view) => view.scrollHeight - view.scrollTop - view.clientHeight,
      ),
  ).toBeLessThanOrEqual(1);
});
