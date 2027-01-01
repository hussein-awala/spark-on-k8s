import { readFile } from "node:fs/promises";
import { expect, test, type Page } from "@playwright/test";
import { application, incident } from "./data";

const driver = application();
const finding = {
  code: "oom_killed",
  severity: "error",
  resource: driver.driver_pod,
  container: "private-container",
  summary: "Private summary",
  evidence: "Bearer private-token",
  remediation: "Private instructions",
  extra: "private field",
};
const diagnosis = {
  schema_version: 1,
  namespace: driver.namespace,
  app_id: driver.app_id,
  driver_pod: driver.driver_pod,
  incomplete: true,
  inspected_pods: 4,
  inspected_events: 9,
  findings: [
    finding,
    { ...finding, resource: "private-executor" },
    { ...finding, severity: "warning" },
    { ...finding, code: "private-code", severity: "private-severity" },
  ],
};

async function openDiagnostics(page: Page, embedded = false) {
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({ json: { items: [driver], next_cursor: null } }),
  );
  await page.goto(`/tests/fixture.html?history=false&embedded=${embedded}`);
  await page.getByRole("button", { name: driver.name!, exact: true }).click();
  return page.getByRole("region", { name: "Application diagnostics" });
}

for (const embedded of [false, true]) {
  test(`${embedded ? "embedded" : "standalone"} diagnostics download only the redacted preview`, async ({
    page,
  }) => {
    let lookups = 0;
    await page.route("**/diagnostics", (route) => {
      lookups++;
      return route.fulfill({
        json: {
          application: driver,
          diagnosis:
            lookups === 1
              ? diagnosis
              : {
                  ...diagnosis,
                  incomplete: false,
                  inspected_pods: 1,
                  inspected_events: 0,
                  findings: [],
                },
        },
      });
    });
    const region = await openDiagnostics(page, embedded);
    const preview = region.getByRole("button", {
      name: "Preview redacted report",
    });
    const json = region.getByRole("textbox", {
      name: "Redacted diagnostic JSON",
    });
    const save = region.getByRole("button", {
      name: "Download redacted report",
    });
    await preview.click();
    await expect(region.getByRole("combobox")).toHaveCount(0);
    const text = await json.inputValue();
    expect(JSON.parse(text)).toEqual({
      incomplete: true,
      inspected_pods: 4,
      inspected_events: 9,
      findings: [
        { code: "oom_killed", severity: "error", count: 2 },
        { code: "oom_killed", severity: "warning", count: 1 },
        { code: "unknown", severity: "unknown", count: 1 },
      ],
    });
    const downloading = page.waitForEvent("download");
    await save.click();
    const download = await downloading;
    expect(download.suggestedFilename()).toBe(
      "spark-diagnostics-redacted.json",
    );
    expect(await readFile(await download.path(), "utf-8")).toBe(text);
    expect(lookups).toBe(1);

    await region.getByRole("button", { name: "Refresh diagnostics" }).click();
    await expect(
      region.getByText(/No specific problems observed/),
    ).toBeVisible();
    await expect(save).toHaveCount(0);
    await preview.click();
    expect(JSON.parse(await json.inputValue())).toEqual({
      incomplete: false,
      inspected_pods: 1,
      inspected_events: 0,
      findings: [],
    });
  });
}

test("large reports page and filter locally while downloads cover every finding", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 720 });
  const findings = Array.from({ length: 53 }, (_, i) => ({
    ...finding,
    summary: `Finding ${i + 1}`,
    severity: i < 27 ? "error" : "warning",
  }));
  // An unrecognized severity must remain visible in the unfiltered report.
  findings[1].severity = "";
  let requests = 0;
  await page.route("**/diagnostics", (route) => {
    requests++;
    return route.fulfill({
      json: {
        application: driver,
        diagnosis: {
          ...diagnosis,
          findings: requests === 1 ? findings : findings.slice(0, 26),
        },
      },
    });
  });
  const region = await openDiagnostics(page, true);
  const filter = region.getByRole("combobox", {
    name: "Filter findings by severity",
  });
  const cards = region.getByRole("article");
  const next = region.getByRole("button", { name: "Next findings" });
  const previous = region.getByRole("button", { name: "Previous findings" });
  await expect(cards).toHaveCount(25);
  await expect(cards.nth(1)).toContainText("Finding 2");
  await expect(region.getByText("1–25 of 53 findings")).toBeVisible();
  await expect(previous).toBeDisabled();
  expect(
    await page
      .getByRole("dialog")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBe(true);
  await next.click();
  await expect(cards.first()).toContainText("Finding 26");
  await filter.selectOption("warning");
  await expect(cards.first()).toContainText("Finding 28");
  await expect(region.getByText("1–25 of 26 findings")).toBeVisible();
  await next.click();
  await expect(cards).toHaveCount(1);
  await expect(cards).toContainText("Finding 53");
  await expect(next).toBeDisabled();
  await previous.click();
  await expect(cards).toHaveCount(25);
  await region.getByRole("button", { name: "Preview redacted report" }).click();
  await expect(region.getByText(/include all findings/)).toBeVisible();
  const downloading = page.waitForEvent("download");
  await region
    .getByRole("button", { name: "Download redacted report" })
    .click();
  const file = await downloading;
  expect(
    JSON.parse(await readFile(await file.path(), "utf-8")).findings,
  ).toEqual([
    { code: "oom_killed", severity: "error", count: 26 },
    { code: "oom_killed", severity: "unknown", count: 1 },
    { code: "oom_killed", severity: "warning", count: 26 },
  ]);
  expect(requests).toBe(1);
  await next.click();
  await region.getByRole("button", { name: "Refresh diagnostics" }).click();
  await expect(filter).toHaveValue("");
  await expect(cards.first()).toContainText("Finding 1");
  await expect(cards).toHaveCount(25);
});

test("a stalled refresh preserves the snapshot and retry clears the timeout", async ({
  page,
}) => {
  await page.clock.install();
  let requests = 0;
  let release!: () => void;
  const pending = new Promise<void>((resolve) => {
    release = resolve;
  });
  await page.route("**/diagnostics", async (route) => {
    if (++requests === 2) {
      await pending;
      return route.abort().catch(() => {});
    }
    return route.fulfill({
      json: {
        application: driver,
        diagnosis:
          requests === 1
            ? diagnosis
            : {
                ...diagnosis,
                incomplete: false,
                findings: [],
              },
      },
    });
  });
  const region = await openDiagnostics(page);
  await expect(region.getByRole("article")).toHaveCount(4);
  const started = page.waitForRequest("**/diagnostics");
  await region.getByRole("button", { name: "Refresh diagnostics" }).click();
  await started;
  await page.clock.fastForward(21_000);
  await expect(region.getByRole("alert")).toContainText("timed out");
  await expect(region.getByRole("alert")).toContainText(
    "Previous diagnostic snapshot",
  );
  await expect(region.getByRole("article")).toHaveCount(4);
  release();
  await region.getByRole("button", { name: "Retry diagnostics" }).click();
  await expect(region.getByText(/No specific problems observed/)).toBeVisible();
  await page.clock.fastForward(21_000);
  await expect(region.getByRole("alert")).toHaveCount(0);
  expect(requests).toBe(3);
});

const snapshot = {
  ...diagnosis,
  collected_at: incident.captured_at,
  inspected_pods: 1,
  inspected_events: 1,
  incomplete: false,
  findings: [finding],
};

test("a run preview downloads only approved incident fields and closes on driver replacement", async ({
  page,
}) => {
  const run = application({ driver_uid: "original" });
  const region = page.getByRole("region", { name: "Application diagnostics" });
  const preview = region.getByRole("button", {
    name: "Preview incident report",
  });
  const save = region.getByRole("button", { name: "Download incident report" });
  const json = region.getByRole("textbox", { name: "Incident report JSON" });
  let requests = 0;
  await page.route(
    "**/webserver/api/apps/analytics/pods/report-1-driver",
    // The driver can transition from Pending to Running by the time the
    // diagnostics load. Use the phase from the diagnostics response.
    (route) => route.fulfill({ json: { ...run, status: "Pending" } }),
  );
  await page.route("**/diagnostics", (route) => {
    expect(route.request().headers()["x-spark-driver-uid"]).toBe("original");
    return route.fulfill({
      json: {
        application: ++requests === 1 ? run : { ...run, driver_uid: "changed" },
        diagnosis: snapshot,
        incident: {
          ...incident,
          command: "private command",
          coverage: { ...incident.coverage, namespace: "private namespace" },
          findings: [{ ...incident.findings[0], evidence: "private evidence" }],
        },
      },
    });
  });
  await page.goto("/tests/fixture.html?view=run");
  await expect(save).toHaveCount(0);
  await preview.click();
  expect(JSON.parse(await json.inputValue())).toEqual(incident);
  await region.getByRole("checkbox", { name: "Omit capture time" }).check();
  const text = await json.inputValue();
  expect(JSON.parse(text)).toEqual({ ...incident, captured_at: null });
  const downloading = page.waitForEvent("download");
  await save.click();
  const download = await downloading;
  expect(download.suggestedFilename()).toBe("spark-incident.json");
  expect(await readFile(await download.path(), "utf8")).toBe(text);
  expect(requests).toBe(1);
  await region.getByRole("button", { name: "Refresh diagnostics" }).click();
  await expect(region.getByRole("alert")).toContainText("different driver");
  await expect(save).toHaveCount(0);
  await expect(json).toHaveCount(0);
  await expect(preview).toHaveCount(0);
});

test("a missing UID or an unsupported incident cannot become a download", async ({
  page,
}) => {
  let selected = driver;
  let payload: unknown = incident;
  await page.route("**/diagnostics", (route) =>
    route.fulfill({
      json: {
        application: selected,
        diagnosis: snapshot,
        incident: payload,
      },
    }),
  );
  const region = await openDiagnostics(page);
  const old = region.getByRole("button", { name: "Preview redacted report" });
  const preview = region.getByRole("button", {
    name: "Preview incident report",
  });
  await expect(old).toBeVisible();
  await expect(preview).toHaveCount(0);
  selected = application({ driver_uid: "original" });
  await page.route(/\/webserver\/api\/apps\?/, (route) =>
    route.fulfill({ json: { items: [selected], next_cursor: null } }),
  );
  for (const invalid of [
    null,
    { ...incident, driver_phase: "Failed" },
    {
      ...incident,
      findings: [{ ...incident.findings[0], code: "crash_loop" }],
    },
    {
      ...incident,
      findings: [{ ...incident.findings[0], severity: "warning" }],
    },
    { ...incident, captured_at: "private" },
    { ...incident, next_checks: ["private"] },
    {
      ...incident,
      findings: [{ ...incident.findings[0], pod_role: "private" }],
    },
    { ...incident, findings: [{ ...incident.findings[0], count: 2 }] },
  ]) {
    payload = invalid;
    await page.reload();
    await page
      .getByRole("button", { name: selected.name!, exact: true })
      .click();
    await expect(region.getByRole("article")).toContainText(finding.summary);
    await expect(preview).toHaveCount(0);
    await old.click();
    await expect(
      region.getByRole("button", { name: "Download redacted report" }),
    ).toBeVisible();
  }
});

test("an incident can split normalized diagnostic categories across roles and attempts", async ({
  page,
}) => {
  const run = application({ driver_uid: "original" });
  const group = incident.findings[0];
  const grouped = {
    ...incident,
    findings: [
      group,
      { ...group, pod_role: "executor", attempt: "current", count: 2 },
      { ...group, code: "unknown", severity: "unknown" },
    ],
  };
  await page.route(
    "**/webserver/api/apps/analytics/pods/report-1-driver",
    (route) => route.fulfill({ json: run }),
  );
  await page.route("**/diagnostics", (route) =>
    route.fulfill({
      json: {
        application: run,
        diagnosis: {
          ...snapshot,
          findings: [
            finding,
            finding,
            finding,
            { ...finding, code: "private-code", severity: "private-severity" },
          ],
        },
        incident: grouped,
      },
    }),
  );
  await page.goto("/tests/fixture.html?view=run");
  await page.getByRole("button", { name: "Preview incident report" }).click();
  const json = page.getByRole("textbox", { name: "Incident report JSON" });
  expect(JSON.parse(await json.inputValue())).toEqual(grouped);
});
