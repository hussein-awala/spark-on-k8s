import { readFile } from "node:fs/promises";
import { expect, test } from "@playwright/test";
import { application } from "./data";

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

for (const embedded of [false, true]) {
  test(`${embedded ? "embedded" : "standalone"} diagnostics download only the redacted preview`, async ({
    page,
  }) => {
    let lookups = 0;
    await page.route(/\/webserver\/api\/apps\?/, (route) =>
      route.fulfill({ json: { items: [driver], next_cursor: null } }),
    );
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
    await page.goto(`/tests/fixture.html?history=false&embedded=${embedded}`);
    await page.getByRole("button", { name: driver.name!, exact: true }).click();
    const region = page.getByRole("region", {
      name: "Application diagnostics",
    });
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
