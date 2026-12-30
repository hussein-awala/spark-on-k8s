import { expect, test, type WebSocketRoute } from "@playwright/test";

test("log bursts wrap repeatedly without changing a frozen reading view", async ({
  page,
}) => {
  let socket: WebSocketRoute | undefined;
  await page.routeWebSocket("**/webserver/ws/logs/**", (route) => {
    socket = route;
  });
  await page.goto("/tests/fixture.html?view=logs&history=false");
  await expect.poll(() => socket !== undefined).toBe(true);

  const output = page.getByTestId("log-text");
  const numbers = page.locator(".log-numbers");
  socket!.send("first\nsecond\n");
  await expect(output).toHaveText("first\nsecond");
  await page.getByRole("button", { name: "Freeze reading view" }).click();

  // Fill the buffer exactly, then wrap it twice and close during the last burst.
  const send = (start: number, count: number) =>
    socket!.send(
      Array.from({ length: count }, (_, i) => `line-${start + i}\r\n`).join(""),
    );
  send(3, 9998);
  await expect(page.getByText(/9,998 new lines received/)).toBeVisible();
  send(10001, 8000);
  send(18001, 2003);
  await socket!.close({ code: 1000 });
  await expect(page.getByText("Stream ended", { exact: true })).toBeVisible();
  await expect(output).toHaveText("first\nsecond");
  await expect(numbers).toHaveText("1\n2");
  await expect(page.getByText(/20,001 new lines received/)).toContainText(
    "10,003 live-buffer lines discarded since freezing",
  );

  await page.getByRole("button", { name: "Return to live output" }).click();
  const expected = Array.from({ length: 10000 }, (_, i) => i + 10004);
  expect(await output.textContent()).toBe(
    expected.map((i) => `line-${i}`).join("\n"),
  );
  expect(await numbers.textContent()).toBe(expected.join("\n"));
  await page.getByRole("searchbox", { name: "Search logs" }).fill("LINE-2000");
  await expect(numbers).toHaveText("20000\n20001\n20002\n20003");
});

test("evicting a line keeps selected text intact in the middle of a full buffer", async ({
  page,
}) => {
  let socket: WebSocketRoute | undefined;
  await page.routeWebSocket("**/webserver/ws/logs/**", (route) => {
    socket = route;
  });
  await page.goto("/tests/fixture.html?view=logs&history=false");
  await expect.poll(() => socket !== undefined).toBe(true);

  const output = page.getByTestId("log-text");
  const lines = Array.from({ length: 10_000 }, (_, i) =>
    i === 127 || i === 128 ? "" : `stage ${i + 1} - completed`,
  );
  socket!.send(lines.join("\n"));
  await expect(output).toContainText("stage 10000");
  const selected = await output.evaluate((element) => {
    const selection = window.getSelection()!;
    selection.selectAllChildren(element);
    const all = selection.toString();
    const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
    const phrase = "stage 5000 - completed";
    for (let node = walker.nextNode(); node; node = walker.nextNode()) {
      const start = node.textContent!.indexOf(phrase);
      if (start >= 0) {
        selection.setBaseAndExtent(node, start, node, start + phrase.length);
        break;
      }
    }
    return all;
  });
  expect(selected).toBe(lines.join("\n"));
  socket!.send("stage 10001 - completed");
  await expect(output).toContainText("stage 10001");
  expect(await page.evaluate(() => window.getSelection()!.toString())).toBe(
    "stage 5000 - completed",
  );
  await page.getByRole("checkbox", { name: "Wrap lines", exact: true }).check();
  socket!.send("last ".repeat(600));
  await expect(output).toContainText("last last");
  const viewport = page.getByLabel("Log output", { exact: true });
  expect(
    await viewport.evaluate(
      (view) => view.scrollHeight - view.scrollTop - view.clientHeight,
    ),
  ).toBeLessThanOrEqual(1);
  await page.getByRole("searchbox", { name: "Search logs" }).fill("stage 50");
  expect(await output.textContent()).toBe(
    lines.filter((line) => line.startsWith("stage 50")).join("\n"),
  );
});
