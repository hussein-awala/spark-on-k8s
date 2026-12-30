import { useRef, useState } from "react";
import { consolePath, errorMessage, runPath } from "./client";
import { Dialog } from "./Dialog";
import { Icon } from "./icons";
import { downloadText } from "./LogExcerpt";
import {
  buildJob,
  emptyJob,
  importJob,
  jobYaml,
  JobRejected,
  maxBytes,
  postJob,
  pullPolicies,
  type Draft,
  type Job,
  type Preview,
  type Receipt,
} from "./submitJob";
import type { ConsoleConfig } from "./types";
import "./submit.css";

const secondary = "button button-secondary";
const primary = "button submit-primary";
const dnsLabel = "[a-z0-9]([a-z0-9\\-]*[a-z0-9])?";
const numeric = {
  type: "number",
  required: true,
  min: 0,
  max: Number.MAX_SAFE_INTEGER,
};
const dns = {
  required: true,
  maxLength: 63,
  pattern: dnsLabel,
  title: "Use lowercase letters, digits and internal hyphens.",
};

function Estimate({ draft }: { draft: Draft }) {
  const {
    driver_resources: driver,
    executor_resources: executor,
    initial,
    min,
    max,
    dynamic,
  } = draft;
  const count = +(dynamic ? max : initial);
  const cpu = +driver.cpu + count * +executor.cpu;
  const memory =
    +driver.memory +
    +driver.memory_overhead +
    count * (+executor.memory + +executor.memory_overhead);
  const valid =
    [driver, executor].every(
      (r) =>
        +r.cpu >= 1 &&
        +r.memory >= 1 &&
        r.memory_overhead &&
        +r.memory_overhead >= 0,
    ) &&
    initial &&
    +initial >= 0 &&
    (!dynamic ||
      (min && max && +min >= 0 && +min <= +initial && +initial <= +max)) &&
    [
      cpu,
      memory,
      count,
      +initial,
      ...(dynamic ? [+min] : []),
      ...Object.values(driver).map(Number),
      ...Object.values(executor).map(Number),
    ].every(Number.isSafeInteger);
  return (
    <section className="submit-card submit-estimate">
      <h2>
        <Icon name="layers" />
        Estimated peak
      </h2>
      <dl>
        <div>
          <dt>CPU cores</dt>
          <dd>{valid ? cpu.toLocaleString() : "—"}</dd>
        </div>
        <div>
          <dt>Memory · MiB</dt>
          <dd>{valid ? memory.toLocaleString() : "—"}</dd>
        </div>
        <div>
          <dt>Executors</dt>
          <dd>{valid ? count.toLocaleString() : "—"}</dd>
        </div>
      </dl>
      <p>
        Includes the driver, {dynamic ? "maximum" : "fixed"} executor count and
        memory overhead. Quota availability is unknown.
      </p>
    </section>
  );
}

export function Submit({ config }: { config: ConsoleConfig }) {
  if (config.embedded || !config.submissionEnabled) return null;
  return (
    <JobForm
      key={JSON.stringify([
        config.basePath,
        config.namespace,
        config.namespaceEditable,
        config.namespaces,
      ])}
      config={config}
    />
  );
}

function JobForm({ config }: { config: ConsoleConfig }) {
  const [draft, setDraft] = useState(() => emptyJob(config.namespace));
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const locked = useRef(false);
  const [review, setReview] = useState<{ request: Job; preview: Preview }>();
  const [result, setResult] = useState<Receipt | "unknown">();
  const [requestId, setRequestId] = useState<string | null>(null);
  const upload = useRef<HTMLInputElement>(null);
  const form = useRef<HTMLFormElement>(null);
  const alert = useRef<HTMLDivElement>(null);
  const scope =
    config.namespaceEditable === false ? [config.namespace] : config.namespaces;

  function update(patch: Partial<Draft>) {
    if (locked.current) return;
    setReview(undefined);
    setError("");
    setRequestId(null);
    setDraft({ ...draft, ...patch });
  }
  function field(
    key: keyof Omit<
      Draft,
      "driver_resources" | "executor_resources" | "dynamic"
    >,
  ) {
    return {
      value: draft[key],
      onChange: ({ target }: { target: { value: string } }) =>
        update({ [key]: target.value }),
    };
  }

  async function perform(action: File | "plan" | "submit" | "json" | "yaml") {
    if (locked.current || (action === "submit" && !review)) return;
    if (
      (action === "json" || action === "yaml") &&
      !form.current?.reportValidity()
    )
      return;
    locked.current = true;
    setBusy(true);
    setError("");
    setRequestId(null);
    let sent = false;
    let terminal = false;
    try {
      if (action instanceof File) {
        if (action.size > maxBytes)
          throw new Error("Choose a JSON template up to 1 MiB.");
        setDraft(importJob(await action.text(), config));
        return;
      }
      const request = review?.request ?? buildJob(draft);
      if (action === "json" || action === "yaml") {
        downloadText(
          action === "json" ? request.json : jobYaml(request.job),
          `${draft.name}.${action}`,
        );
        return;
      }
      sent = true;
      const response = await postJob(config, request, action, setRequestId);
      if ("resources" in response) setReview({ request, preview: response });
      else {
        terminal = true;
        setResult(response);
      }
    } catch (reason) {
      setReview(undefined);
      if (action === "submit" && !(reason instanceof JobRejected)) {
        terminal = true;
        setResult("unknown");
      } else {
        const failedPlan = sent && !(reason instanceof JobRejected);
        setError(
          failedPlan
            ? "Could not verify the plan. Check your gateway connection and access."
            : errorMessage(reason),
        );
        requestAnimationFrame(() => alert.current?.focus());
      }
    } finally {
      setBusy(false);
      // Keep the lock until the result replaces the form, even before React renders.
      locked.current = terminal;
    }
  }

  const trace = requestId && <p className="mono">Request ID · {requestId}</p>;
  if (result) {
    const unknown = result === "unknown";
    return (
      <section
        className="submit-card submit-result"
        role={unknown ? "alert" : "status"}
      >
        <div className="eyebrow">
          {draft.namespace} / {draft.name}
        </div>
        <h1>{unknown ? "Submission outcome unknown" : "Job submitted"}</h1>
        {unknown ? (
          <p>
            The job may already be running. Inspect existing applications and
            ask an operator to check for partial resources before retrying.
          </p>
        ) : (
          <>
            <p>
              Application ID · <strong>{result.app_id}</strong>
            </p>
            <p>Driver pod · {result.driver_pod}</p>
          </>
        )}
        {trace}
        {!unknown && !result.driver_uid && (
          <p>
            The server did not return a driver UID. A verified receipt is
            unavailable.
          </p>
        )}
        <div className="submit-buttons">
          {!unknown && result.driver_uid && (
            <a
              className={primary}
              href={runPath(config, {
                ...result,
                driver_uid: result.driver_uid,
              })}
            >
              View this run <Icon name="arrow" />
            </a>
          )}
          <a
            className={!unknown && result.driver_uid ? secondary : primary}
            href={consolePath(
              config.basePath,
              `/webserver/apps?namespace=${encodeURIComponent(draft.namespace)}`,
            )}
          >
            View applications <Icon name="arrow" />
          </a>
          {!unknown && result.driver_uid && (
            <button
              className={secondary}
              onClick={() =>
                downloadText(
                  JSON.stringify({ schema_version: 1, run: result }, null, 2) +
                    "\n",
                  `${result.app_id}.json`,
                )
              }
            >
              <Icon name="download" />
              Download receipt
            </button>
          )}
        </div>
      </section>
    );
  }

  return (
    <>
      <header className="page-heading submit-heading">
        <div>
          <div className="eyebrow">SPARK JOBS</div>
          <h1>
            Submit a job<span className="heading-dot">.</span>
          </h1>
          <p className="page-description">
            Build a SparkJob and review the server plan before starting a run.
          </p>
        </div>
        <button
          className={secondary}
          disabled={busy}
          onClick={() => upload.current?.click()}
        >
          <Icon name="logs" />
          Import JSON template
        </button>
        <input
          hidden
          ref={upload}
          type="file"
          accept=".json,application/json"
          aria-label="JSON template"
          onChange={(event) => {
            const file = event.target.files?.[0];
            event.target.value = "";
            if (file) void perform(file);
          }}
        />
      </header>
      <form
        className="submit-layout"
        ref={form}
        autoComplete="off"
        onSubmit={(event) => {
          event.preventDefault();
          void perform("plan");
        }}
      >
        <fieldset disabled={busy || !!review} className="submit-fields">
          <section className="submit-card">
            <h2>
              <Icon name="grid" />
              Application
            </h2>
            <div className="submit-grid">
              <label className="submit-span">
                Job name
                <input
                  {...field("name")}
                  {...dns}
                  pattern={"[a-z]([a-z0-9\\-]*[a-z0-9])?"}
                  title="Start with a lowercase letter. Use lowercase letters, digits and internal hyphens."
                  placeholder="daily-report"
                />
              </label>
              <label>
                Namespace
                {scope ? (
                  <select
                    {...field("namespace")}
                    disabled={scope.length === 1}
                    required
                  >
                    {scope.map((ns) => (
                      <option key={ns}>{ns}</option>
                    ))}
                  </select>
                ) : (
                  <input {...field("namespace")} {...dns} />
                )}
              </label>
              <label>
                Service account
                <input {...field("service_account")} {...dns} />
              </label>
              <label className="submit-span">
                Container image
                <input
                  {...field("image")}
                  required
                  pattern="\S+"
                  placeholder="registry.example.com/data/report:1.0"
                />
              </label>
              <label className="submit-span">
                Application path
                <input
                  {...field("app_path")}
                  required
                  pattern="local:///.+"
                  placeholder="local:///opt/jobs/report.py"
                  title="Use a local:/// path inside the image."
                />
              </label>
              <label>
                Java class (optional)
                <input
                  {...field("class_name")}
                  placeholder="com.example.Report"
                />
              </label>
              <label>
                Image pull policy
                <select {...field("image_pull_policy")}>
                  {pullPolicies.map((value) => (
                    <option key={value}>{value}</option>
                  ))}
                </select>
              </label>
            </div>
          </section>
          <section className="submit-card">
            <h2>
              <Icon name="layers" />
              Resources
            </h2>
            {(["driver_resources", "executor_resources"] as const).map(
              (role) => {
                const title =
                  role === "driver_resources" ? "Driver" : "Per executor";
                return (
                  <div key={role} className="submit-grid submit-resources">
                    <strong>{title}</strong>
                    {(["cpu", "memory", "memory_overhead"] as const).map(
                      (key, i) => {
                        const label = [
                          "Cores",
                          "Memory (MiB)",
                          "Overhead (MiB)",
                        ][i];
                        return (
                          <label key={key}>
                            {label}
                            <input
                              {...numeric}
                              min={i === 2 ? 0 : 1}
                              aria-label={title + " " + label}
                              value={draft[role][key]}
                              onChange={(event) =>
                                update({
                                  [role]: {
                                    ...draft[role],
                                    [key]: event.target.value,
                                  },
                                })
                              }
                            />
                          </label>
                        );
                      },
                    )}
                  </div>
                );
              },
            )}
            <div className="submit-grid">
              <label>
                Allocation
                <select
                  value={draft.dynamic ? "dynamic" : "fixed"}
                  onChange={(event) =>
                    update({ dynamic: event.target.value === "dynamic" })
                  }
                >
                  <option value="fixed">Fixed</option>
                  <option value="dynamic">Dynamic</option>
                </select>
              </label>
              <label>
                {draft.dynamic ? "Initial executors" : "Executors"}
                <input {...numeric} {...field("initial")} />
              </label>
              {draft.dynamic && (
                <>
                  <label>
                    Minimum executors
                    <input {...numeric} {...field("min")} />
                  </label>
                  <label>
                    Maximum executors
                    <input {...numeric} {...field("max")} />
                  </label>
                </>
              )}
              <label className="submit-span">
                Driver deadline (seconds, optional)
                <input
                  type="number"
                  min={1}
                  max={2592000}
                  {...field("max_runtime")}
                  placeholder="No deadline"
                />
              </label>
            </div>
          </section>
          <section className="submit-card">
            <h2>
              <Icon name="terminal" />
              Arguments and settings
            </h2>
            <p>
              Optional JSON values must match the server policy. Keep
              credentials and secrets out of the job and its downloads.
            </p>
            <label>
              Arguments
              <textarea
                rows={2}
                {...field("app_arguments")}
                placeholder='["--date", "2026-04-15"]'
              />
            </label>
            <label>
              Spark configuration
              <textarea
                rows={2}
                {...field("spark_conf")}
                placeholder='{"spark.sql.shuffle.partitions": 16}'
              />
            </label>
            <label>
              Required driver labels
              <textarea
                rows={2}
                {...field("driver_labels")}
                placeholder='{"cost-center": "cc-1001"}'
              />
            </label>
          </section>
        </fieldset>
        <aside className="submit-aside">
          <Estimate draft={draft} />
          <section className="submit-card">
            <button
              type="submit"
              className={primary}
              disabled={busy || !!review}
            >
              {busy && !review ? "Working…" : "Plan job"} <Icon name="arrow" />
            </button>
            <p>
              Checks the job against policy without creating Kubernetes
              resources.
            </p>
            {error && (
              <div role="alert" ref={alert} tabIndex={-1}>
                {error}
                {trace}
              </div>
            )}
            <div className="submit-buttons">
              <button
                type="button"
                className={secondary}
                disabled={busy}
                onClick={() => perform("json")}
              >
                <Icon name="download" />
                JSON template
              </button>
              <button
                type="button"
                className={secondary}
                disabled={busy}
                onClick={() => perform("yaml")}
              >
                <Icon name="download" />
                YAML
              </button>
            </div>
          </section>
        </aside>
      </form>
      {review && (
        <Dialog
          title="Review job plan"
          className="submit-review"
          onClose={() => {
            if (!locked.current) setReview(undefined);
          }}
        >
          <p>
            Policy checks passed. Submission starts a new run with its own
            application ID.
          </p>
          <dl>
            <dt>Job</dt>
            <dd>{draft.name}</dd>
            <dt>Namespace</dt>
            <dd>{draft.namespace}</dd>
            <dt>Service account</dt>
            <dd>{draft.service_account}</dd>
            <dt>Image</dt>
            <dd>{draft.image}</dd>
            <dt>Application</dt>
            <dd>{draft.app_path}</dd>
            <dt>Server peak</dt>
            <dd>
              {review.preview.peak
                ? `${review.preview.peak.cpu_cores} cores · ${review.preview.peak.memory_mib} MiB`
                : "Unavailable"}
            </dd>
          </dl>
          <details>
            <summary>Review exact job JSON</summary>
            <pre>{review.request.json}</pre>
          </details>
          <details>
            <summary>Planned Kubernetes resources</summary>
            <pre>{JSON.stringify(review.preview.resources, null, 2)}</pre>
          </details>
          <div className="dialog-actions">
            <button
              className={secondary}
              disabled={busy}
              onClick={() => setReview(undefined)}
            >
              Back to edit
            </button>
            <button
              className={primary}
              disabled={busy}
              onClick={() => perform("submit")}
            >
              <Icon name="play" />
              {busy ? "Submitting…" : "Submit job"}
            </button>
          </div>
        </Dialog>
      )}
    </>
  );
}
