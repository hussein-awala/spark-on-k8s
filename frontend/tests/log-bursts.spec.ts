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
