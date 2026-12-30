import { expect, test, type Page, type Route } from "@playwright/test";
import { readFile } from "node:fs/promises";

const fixture = "/tests/fixture.html?view=submit&submit=true";
const base = "/nested/spark/jobs/v1/";
const image = "registry.example.com/report:1.0";
const receipt = {
  namespace: "analytics",
  app_id: "report-01",
  driver_pod: "report-01-driver",
  driver_uid: "123",
};
const plan = {
  schema_version: 1,
  operation: "plan",
  error: null,
  plan: {
    schema_version: 1,
    preview: true,
    namespace: "analytics",
    app_id: "report-preview",
    driver_pod: "report-preview-driver",
    resources: [
      {
        kind: "Pod",
        metadata: { name: "report-preview-driver", namespace: "analytics" },
        spec: { serviceAccountName: "spark", containers: [{ image }] },
      },
    ],
    capacity: {
      total_requests: { maximum: { cpu_cores: 3, memory_mib: 4608 } },
    },
  },
};
const denied = {
  status: 403,
  json: {
    schema_version: 1,
    error: { code: "policy_denied", message: "Image is not approved." },
  },
};

async function fill(page: Page) {
  await page.getByLabel("Job name").fill("daily-report");
  await page.getByLabel("Container image").fill(image);
  await page.getByLabel("Application path").fill("local:///opt/jobs/report.py");
}
async function download(page: Page, name: string) {
  const pending = page.waitForEvent("download");
  await page.getByRole("button", { name, exact: true }).click();
  const file = await pending;
  return readFile(await file.path(), "utf8");
}

test("plans before submission, requires a new plan after edits and sends identical bytes once", async ({
  page,
}) => {
  const plans: string[] = [];
  const submitted: string[] = [];
  await page.route(base + "plan", async (route) => {
    expect(route.request().method()).toBe("POST");
    expect(route.request().headers().authorization).toBeUndefined();
    plans.push(route.request().postData()!);
    await route.fulfill({ json: plan });
  });
  await page.route(base + "submit", async (route) => {
    submitted.push(route.request().postData()!);
    await route.fulfill({
      status: 201,
      headers: { "X-Request-ID": "job-1" },
      json: {
        schema_version: 1,
        operation: "submit",
        run: receipt,
        error: null,
        status: null,
      },
    });
  });
  await page.goto(fixture);
  await fill(page);
  await page.getByRole("button", { name: "Plan job" }).click();
  await expect(page.getByRole("dialog")).toContainText("3 cores · 4608 MiB");
  await page.getByRole("button", { name: "Back to edit" }).click();
  await page.getByLabel("Driver deadline").fill("3600");
  await page.getByRole("button", { name: "Plan job" }).click();
  const dialog = page.getByRole("dialog");
  await dialog.getByText("Review exact job JSON").click();
  await expect(dialog).toContainText('"max_runtime": 3600');
  expect(submitted).toHaveLength(0);
  await dialog
    .getByRole("button", { name: "Submit job" })
    .evaluate((el: HTMLButtonElement) => {
      el.click();
      el.click();
    });
  await expect(page.getByRole("status")).toContainText("job-1");
  expect(plans).toHaveLength(2);
  expect(submitted).toEqual([plans[1]]);
  expect(JSON.parse(await download(page, "Download receipt"))).toEqual({
    schema_version: 1,
    run: receipt,
  });
  await expect(
    page.getByRole("link", { name: "View this run" }),
  ).toHaveAttribute(
    "href",
    "/nested/spark/webserver/run?namespace=analytics&app_id=report-01&driver_pod=report-01-driver&driver_uid=123",
  );
  await expect(
    page.getByRole("link", { name: "View applications" }),
  ).toHaveAttribute("href", "/nested/spark/webserver/apps?namespace=analytics");
});

test("mobile form estimates dynamic peak, validates and reuses portable templates offline", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 750 });
  await page.emulateMedia({ colorScheme: "dark" });
  await page.route(base + "**", () => {
    throw new Error("Unexpected request");
  });
  await page.goto(fixture + "&namespaces=analytics,team");
  await fill(page);
  await page.getByRole("combobox", { name: "Namespace" }).selectOption("team");
  await page.getByLabel("Allocation").selectOption("dynamic");
  await page.getByLabel("Maximum executors").fill("1");
  await page.getByRole("button", { name: "Plan job" }).click();
  await expect(page.getByRole("alert")).toContainText("between");
  await page.getByLabel("Maximum executors").fill("4");
  await page.getByLabel("Driver Overhead").fill("0");
  await expect(page.getByText("7,168", { exact: true })).toBeVisible();
  await page
    .getByLabel("Arguments", { exact: true })
    .fill('["01", "a: b", "yes"]');
  await page
    .getByLabel("Spark configuration")
    .fill('{"spark.sql.shuffle.partitions": 16}');
  const json = await download(page, "JSON template");
  expect(JSON.parse(json).spec).toMatchObject({
    executor_instances: { initial: 2, min: 0, max: 4 },
    namespace: "team",
    driver_resources: { memory_overhead: 0 },
    spark_conf: { "spark.sql.shuffle.partitions": 16 },
  });
  expect(await download(page, "YAML")).toContain(
    '  app_arguments: ["01","a: b","yes"]',
  );
  await page.reload();
  const upload = (data: string) =>
    page.locator('input[type="file"]').setInputFiles({
      name: "job.json",
      mimeType: "application/json",
      buffer: Buffer.from(data),
    });
  await upload(json.replace('"team"', '"forbidden"'));
  await expect(page.getByRole("alert")).toContainText("scope");
  await upload(json.replace('"image":', '"image":"wrong","image":'));
  await expect(page.getByRole("alert")).toContainText("unique keys");
  await upload(json.replace('"spec":', '"kubernetes": {}, "spec":'));
  await expect(page.getByRole("alert")).toContainText("Unsupported");
  await upload(json.replace("daily-report", "x".repeat(64)));
  await expect(page.getByRole("alert")).toContainText("63 characters");
  await upload(json.replace('partitions": 16', 'partitions": 0.25'));
  await expect(page.getByRole("alert")).toContainText("integer");
  await upload(json);
  await expect(page.getByLabel("Maximum executors")).toHaveValue("4");
  expect(await download(page, "JSON template")).toEqual(json);
  expect(
    await page.evaluate(() => document.documentElement.scrollWidth),
  ).toBeLessThanOrEqual(320);
});

test("policy denials and unrelated plans never authorize submission", async ({
  page,
}) => {
  await page.goto(fixture);
  await fill(page);
  await page.route(base + "plan", (route) => route.fulfill(denied));
  await page.getByRole("button", { name: "Plan job" }).click();
  await expect(page.getByRole("alert")).toContainText("Image is not approved.");
  await page.route(base + "plan", (route) =>
    route.fulfill({
      json: { ...plan, plan: { ...plan.plan, namespace: "other" } },
    }),
  );
  await page.getByRole("button", { name: "Plan job" }).click();
  await expect(page.getByRole("alert")).toContainText("Could not verify");
  await expect(page.getByRole("dialog")).toHaveCount(0);
});

for (const [label, respond] of Object.entries({
  disconnect: (route: Route) => route.abort(),
  conflict: (route: Route) =>
    route.fulfill({
      status: 409,
      json: {
        schema_version: 1,
        error: { code: "submission_error", message: "Partial" },
      },
    }),
  "wrong namespace": (route: Route) =>
    route.fulfill({
      status: 201,
      json: {
        schema_version: 1,
        operation: "submit",
        run: { ...receipt, namespace: "other" },
        error: null,
      },
    }),
}))
  test(`an ambiguous submission locks the form after ${label}`, async ({
    page,
  }) => {
    let count = 0;
    await page.route(base + "plan", (route) => route.fulfill({ json: plan }));
    await page.route(base + "submit", (route) => {
      count++;
      return respond(route);
    });
    await page.goto(fixture);
    await fill(page);
    await page.getByRole("button", { name: "Plan job" }).click();
    await page.getByRole("button", { name: "Submit job" }).click();
    await expect(page.getByRole("alert")).toContainText(
      "Submission outcome unknown",
    );
    await expect(
      page.getByRole("button", { name: /Plan job|Submit job/ }),
    ).toHaveCount(0);
    expect(count).toBe(1);
  });

test("policy changes after review return to editing and require another plan", async ({
  page,
}) => {
  await page.route(base + "plan", (route) => route.fulfill({ json: plan }));
  await page.route(base + "submit", (route) => route.fulfill(denied));
  await page.goto(fixture + "&namespaceEditable=false");
  await expect(
    page.getByRole("combobox", { name: "Namespace" }),
  ).toBeDisabled();
  await fill(page);
  await page.getByRole("button", { name: "Plan job" }).click();
  await page.getByRole("button", { name: "Submit job" }).click();
  await expect(page.getByRole("alert")).toContainText("Image is not approved.");
  await expect(page.getByRole("dialog")).toHaveCount(0);
  await expect(page.getByRole("button", { name: "Plan job" })).toBeEnabled();
});

test("submission controls are unavailable in embedded or disabled consoles", async ({
  page,
}) => {
  for (const url of [
    fixture + "&embedded=true",
    "/tests/fixture.html?view=submit",
  ]) {
    await page.goto(url + "&demo=true");
    await expect(page.getByRole("table")).toBeVisible();
    await expect(page.getByRole("link", { name: "Submit job" })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Plan job" })).toHaveCount(0);
  }
});

test("submission without a driver UID cannot produce an unusable receipt or run link", async ({
  page,
}) => {
  await page.route(base + "plan", (route) => route.fulfill({ json: plan }));
  await page.route(base + "submit", (route) =>
    route.fulfill({
      status: 201,
      json: {
        schema_version: 1,
        operation: "submit",
        run: { ...receipt, driver_uid: undefined },
        error: null,
        status: null,
      },
    }),
  );
  await page.goto(fixture);
  await fill(page);
  await page.getByRole("button", { name: "Plan job" }).click();
  await page
    .getByRole("dialog")
    .getByRole("button", { name: "Submit job" })
    .click();
  await expect(page.getByRole("status")).toContainText(
    "did not return a driver UID",
  );
  await expect(
    page.getByRole("button", { name: "Download receipt" }),
  ).toHaveCount(0);
  await expect(page.getByRole("link", { name: "View this run" })).toHaveCount(
    0,
  );
  await expect(
    page.getByRole("link", { name: "View applications" }),
  ).toBeVisible();
});
