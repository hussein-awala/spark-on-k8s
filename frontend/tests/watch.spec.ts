import { expect, test, type Page } from "@playwright/test";
import { application } from "./data";

const driver = application({ driver_uid: "driver-uid" });
const fixture = "/tests/fixture.html?history=false&watch=true&refresh=5";

interface Stream extends EventTarget {
  url: string;
  closed: boolean;
  onmessage: (event: MessageEvent) => void;
}

declare global {
  interface Window {
    testStreams: Stream[];
  }
}

async function setup(page: Page, next_cursor: string | null = null) {
  let lists = 0;
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    const namespace = new URL(route.request().url()).searchParams.get(
      "namespace",
    );
    ++lists;
    return route.fulfill({
      json: {
        items: next_cursor
          ? Array.from({ length: 50 }, (_, i) => ({
              ...driver,
              namespace,
              app_id: "job-" + i,
              driver_uid: "uid-" + i,
              driver_pod: "driver-" + i,
            }))
          : [{ ...driver, namespace }],
        next_cursor,
        resource_version: `rev/${lists}+=`,
      },
    });
  });
  await page.addInitScript(() => {
    window.testStreams = [];
    class StreamMock extends EventTarget {
      closed = false;
      url: string;
      onmessage = (_event: MessageEvent) => {};
      constructor(url: string) {
        super();
        this.url = url;
        window.testStreams.push(this);
      }
      close() {
        this.closed = true;
      }
    }
    Object.defineProperty(window, "EventSource", { value: StreamMock });
  });
  return () => lists;
}

async function streams(page: Page) {
  return page.evaluate(() => window.testStreams.map((source) => source.closed));
}

async function send(page: Page, type: string, app: typeof driver, index = 0) {
  await page.evaluate(
    ({ type, app, index }) => {
      window.testStreams[index].onmessage(
        new MessageEvent("message", {
          data: JSON.stringify({ type, app }),
        }),
      );
    },
    { type, app, index },
  );
}

test("complete snapshots apply driver deltas without polling and renew from a fresh list", async ({
  page,
}) => {
  await page.clock.install();
  const lists = await setup(page);
  await page.goto(fixture);
  await expect.poll(() => streams(page)).toEqual([false]);
  expect(await page.evaluate(() => window.testStreams[0].url)).toBe(
    "/nested/spark/webserver/api/apps/watch?namespace=analytics&resource_version=rev%2F1%2B%3D",
  );
  const added = application({
    name: "Second job",
    app_id: "job-2",
    driver_uid: "uid-2",
    driver_pod: "driver-2",
  });
  await send(page, "ADDED", added);
  await send(page, "MODIFIED", { ...driver, status: "Failed" });
  await expect(
    page.getByRole("button", { name: "Second job", exact: true }),
  ).toBeVisible();
  await expect(
    page.getByRole("row").filter({ hasText: driver.name! }),
  ).toContainText("Failed");
  await send(page, "DELETED", added);
  await expect(
    page.getByRole("button", { name: "Second job", exact: true }),
  ).toHaveCount(0);
  await page.clock.fastForward(12_000);
  expect(lists()).toBe(1);
  await page.evaluate(() =>
    window.testStreams[0].dispatchEvent(new Event("reset")),
  );
  await expect.poll(() => streams(page)).toEqual([true, false]);
  expect(lists()).toBe(2);
  await expect(
    page.getByRole("row").filter({ hasText: driver.name! }),
  ).toContainText("Running");
});

test("inconsistent driver identities discard the watch and fall back to polling", async ({
  page,
}) => {
  await page.clock.install();
  const lists = await setup(page);
  await page.goto(fixture);
  await expect.poll(() => streams(page)).toEqual([false]);
  await send(page, "MODIFIED", {
    ...driver,
    driver_uid: "replacement",
    name: "Unrelated",
  });
  await expect.poll(lists).toBe(2);
  await expect.poll(() => streams(page)).toEqual([true]);
  await page.clock.fastForward(6000);
  await expect.poll(lists).toBe(3);
  expect(await streams(page)).toEqual([true]);
  await expect(page.getByText("Unrelated")).toHaveCount(0);
});

test("a changed watch snapshot disables confirmation until the dialog closes", async ({
  page,
}) => {
  const lists = await setup(page);
  await page.goto(fixture);
  await expect.poll(() => streams(page)).toEqual([false]);
  await page.getByRole("button", { name: driver.name!, exact: true }).click();
  const stop = page
    .getByRole("dialog")
    .getByRole("button", { name: "Stop application", exact: true });
  await stop.click();
  await expect(stop).toBeEnabled();
  await send(page, "DELETED", driver);
  await expect(stop).toBeDisabled();
  expect(lists()).toBe(1);
  await page.keyboard.press("Escape");
  await page.keyboard.press("Escape");
  await expect.poll(lists).toBe(2);
});

test("hidden tabs resume with a fresh snapshot and namespace changes discard late events", async ({
  page,
}) => {
  const lists = await setup(page);
  await page.goto(fixture + "&namespaces=analytics,batch");
  await expect.poll(() => streams(page)).toEqual([false]);
  const hide = (hidden: boolean) =>
    page.evaluate((hidden) => {
      Object.defineProperty(document, "hidden", {
        configurable: true,
        value: hidden,
      });
      document.dispatchEvent(new Event("visibilitychange"));
    }, hidden);
  await hide(true);
  await expect.poll(() => streams(page)).toEqual([true]);
  expect(lists()).toBe(1);
  await hide(false);
  await expect.poll(() => streams(page)).toEqual([true, false]);
  await page
    .getByRole("combobox", { name: "Namespace", exact: true })
    .selectOption("batch");
  await expect.poll(() => streams(page)).toEqual([true, true, false]);
  await send(page, "MODIFIED", { ...driver, name: "Stale" }, 1);
  await send(
    page,
    "MODIFIED",
    { ...driver, namespace: "batch", name: "Batch job" },
    2,
  );
  await expect(
    page.getByRole("button", { name: "Batch job", exact: true }),
  ).toBeVisible();
  await expect(page.getByText("Stale")).toHaveCount(0);
  expect(lists()).toBe(3);
});

test("partial lists never start a watch", async ({ page }) => {
  await setup(page, "more");
  await page.goto(fixture);
  await expect(
    page.getByRole("button", { name: "Load more", exact: true }),
  ).toBeVisible();
  expect(await streams(page)).toHaveLength(0);
});

test("disabled refresh and embedded consoles keep their existing transport", async ({
  page,
}) => {
  await setup(page);
  for (const address of [
    fixture.replace("refresh=5", "refresh=0"),
    fixture + "&embedded=true",
    fixture.replace("watch=true", "watch=false"),
  ]) {
    await page.goto(address);
    await expect(
      page.getByRole("button", { name: driver.name!, exact: true }),
    ).toBeVisible();
    expect(await streams(page)).toHaveLength(0);
  }
});

test("real EventSource handles an unavailable watch without a reconnect loop", async ({
  page,
}) => {
  let watches = 0,
    lists = 0;
  await page.route(/\/webserver\/api\/apps\?/, (route) => {
    ++lists;
    return route.fulfill({
      json: { items: [driver], next_cursor: null, resource_version: "123" },
    });
  });
  await page.route(/\/webserver\/api\/apps\/watch\?/, (route) => {
    ++watches;
    return route.fulfill({
      contentType: "text/event-stream",
      body: "event: fallback\ndata: {}\n\n",
    });
  });
  await page.goto(fixture);
  await expect.poll(() => lists).toBe(2);
  expect(watches).toBe(1);
  await expect(
    page.getByRole("button", { name: driver.name!, exact: true }),
  ).toBeVisible();
});

test("stalled streams reconcile, poll and retry with a new list version", async ({
  page,
}) => {
  await page.clock.install();
  const lists = await setup(page);
  await page.goto(fixture);
  await expect.poll(() => streams(page)).toEqual([false]);
  await page.clock.fastForward(71_000);
  await expect.poll(() => streams(page)).toEqual([true]);
  await expect.poll(lists).toBe(2);
  await expect(
    page.getByRole("button", { name: "Refresh", exact: true }),
  ).toBeEnabled();
  await page.clock.fastForward(65_000);
  await expect.poll(() => streams(page)).toEqual([true, false]);
  expect(lists()).toBe(3);
  expect(await page.evaluate(() => window.testStreams[1].url)).toContain(
    "resource_version=rev%2F3",
  );
});
