import { consolePath } from "./client";
import type { ConsoleConfig } from "./types";

export const maxBytes = 1024 * 1024;
const apiVersion = "spark-on-k8s/v1";
const kind = "SparkJob";
const defaults = { cpu: "1", memory: "1024", memory_overhead: "512" };
export const pullPolicies = ["IfNotPresent", "Always", "Never"];

export function emptyJob(namespace: string) {
  return {
    name: "",
    namespace,
    service_account: "spark",
    image: "",
    app_path: "",
    image_pull_policy: pullPolicies[0],
    class_name: "",
    max_runtime: "",
    driver_resources: defaults,
    executor_resources: defaults,
    dynamic: false,
    initial: "2",
    min: "0",
    max: "4",
    app_arguments: "",
    driver_labels: "",
    spark_conf: "",
  };
}
export type Draft = ReturnType<typeof emptyJob>;

function requireJob(
  condition: unknown,
  message = "Use a SparkJob JSON template with supported fields.",
): asserts condition {
  if (!condition) throw new Error(message);
}

function parse(text: string, field: string): unknown {
  // JSON.parse alone silently keeps the last value of a duplicate key.
  let keys = 0;
  let value: unknown;
  try {
    value = JSON.parse(text, (_, entry) => {
      if (entry && typeof entry === "object" && !Array.isArray(entry))
        keys += Object.keys(entry).length;
      return entry;
    });
  } catch {
    throw new Error(`${field} must be valid JSON.`);
  }
  for (const token of text.matchAll(/"(?:[^"\\]|\\.)*"(\s*:)?/g))
    if (token[1]) keys--;
  requireJob(keys === 0, `${field} must have unique keys.`);
  return value;
}

function object(value: unknown, fields?: string[]): Record<string, unknown> {
  requireJob(value && typeof value === "object" && !Array.isArray(value));
  if (fields)
    requireJob(
      Object.keys(value).every((key) => fields.includes(key)),
      "Unsupported template fields. Use the remote CLI for jobs with advanced allocation settings.",
    );
  return value as Record<string, unknown>;
}

function text(value: unknown, fallback?: string) {
  if (value === undefined && fallback !== undefined) return fallback;
  requireJob(
    typeof value === "string" && value.trim() && !/[\r\n]/.test(value),
  );
  return value;
}

function integer(value: unknown, minimum = 0) {
  requireJob(
    typeof value === "number" &&
      Number.isSafeInteger(value) &&
      value >= minimum,
    `Enter a whole number of at least ${minimum} for each resource or count.`,
  );
  return String(value);
}

function resources(input: unknown = {}) {
  const values = object(input, Object.keys(defaults));
  return {
    cpu: values.cpu === undefined ? defaults.cpu : integer(values.cpu, 1),
    memory:
      values.memory === undefined ? defaults.memory : integer(values.memory, 1),
    memory_overhead:
      values.memory_overhead === undefined
        ? defaults.memory_overhead
        : integer(values.memory_overhead),
  };
}

// Match the API's tunable properties. Only the server knows the allowed values.
const tuningKeys = [
  "spark.sql.shuffle.partitions",
  "spark.default.parallelism",
  "spark.sql.adaptive.enabled",
  "spark.sql.adaptive.coalescePartitions.enabled",
  "spark.sql.autoBroadcastJoinThreshold",
  "spark.sql.broadcastTimeout",
  "spark.sql.session.timeZone",
];

function options(spec: Record<string, unknown>) {
  const args = spec.app_arguments === undefined ? [] : spec.app_arguments;
  requireJob(
    Array.isArray(args) && args.every((arg) => typeof arg === "string"),
    'Arguments must be a JSON list of strings, such as ["--date", "2026-04-15"].',
  );
  const conf = object(spec.spark_conf === undefined ? {} : spec.spark_conf);
  requireJob(
    Object.entries(conf).every(
      ([key, value]) =>
        tuningKeys.includes(key) &&
        (typeof value === "string" ||
          typeof value === "boolean" ||
          Number.isSafeInteger(value)),
    ),
    "Use supported Spark tuning keys with string, integer or boolean values.",
  );
  const labels = object(
    spec.driver_labels === undefined ? {} : spec.driver_labels,
  );
  requireJob(
    Object.values(labels).every((value) => typeof value === "string"),
    "Label values must be strings.",
  );
  return {
    ...(args.length && { app_arguments: args }),
    ...(Object.keys(conf).length && { spark_conf: conf }),
    ...(Object.keys(labels).length && { driver_labels: labels }),
  };
}

export function importJob(source: string, config: ConsoleConfig): Draft {
  const job = object(parse(source, "Template"), [
    "apiVersion",
    "kind",
    "metadata",
    "spec",
  ]);
  requireJob(job.apiVersion === apiVersion && job.kind === kind);
  const name = text(object(job.metadata, ["name"]).name);
  const spec = object(job.spec, [
    "image",
    "app_path",
    "namespace",
    "service_account",
    "class_name",
    "image_pull_policy",
    "max_runtime",
    "app_arguments",
    "spark_conf",
    "driver_labels",
    "driver_resources",
    "executor_resources",
    "executor_instances",
  ]);
  const namespace = text(spec.namespace, "default");
  requireJob(
    (!config.namespaces || config.namespaces.includes(namespace)) &&
      (config.namespaceEditable !== false || namespace === config.namespace),
    "This template uses a namespace outside the current console scope.",
  );
  const service_account = text(spec.service_account, "spark");
  requireJob(
    [name, namespace, service_account].every((label) => label.length <= 63),
    "Job name, namespace and service account must each be at most 63 characters.",
  );
  const pull = text(spec.image_pull_policy, pullPolicies[0]);
  requireJob(pullPolicies.includes(pull));
  const counts = object(
    spec.executor_instances === undefined ? {} : spec.executor_instances,
    ["initial", "min", "max"],
  );
  const dynamic = counts.max !== undefined || counts.min !== undefined;
  const min = counts.min === undefined ? "0" : integer(counts.min);
  requireJob(
    !dynamic || counts.max !== undefined,
    "Dynamic allocation requires a maximum executor count.",
  );
  const extras = options(spec);
  return {
    name,
    namespace,
    image: text(spec.image),
    app_path: text(spec.app_path),
    service_account,
    class_name: text(spec.class_name, ""),
    image_pull_policy: pull,
    max_runtime:
      spec.max_runtime === undefined ? "" : integer(spec.max_runtime, 1),
    driver_resources: resources(spec.driver_resources),
    executor_resources: resources(spec.executor_resources),
    dynamic,
    min,
    max: dynamic ? integer(counts.max) : "4",
    initial:
      counts.initial === undefined
        ? dynamic
          ? min
          : "2"
        : integer(counts.initial),
    app_arguments: JSON.stringify(extras.app_arguments) ?? "",
    spark_conf: JSON.stringify(extras.spark_conf) ?? "",
    driver_labels: JSON.stringify(extras.driver_labels) ?? "",
  };
}

function numeric(resources: typeof defaults) {
  return {
    cpu: +resources.cpu,
    memory: +resources.memory,
    memory_overhead: +resources.memory_overhead,
  };
}

export function buildJob(draft: Draft) {
  const {
    name,
    namespace,
    image,
    app_path,
    service_account,
    class_name,
    image_pull_policy,
    max_runtime,
    initial,
    dynamic,
    min,
    max,
    app_arguments,
    spark_conf,
    driver_labels,
  } = draft;
  requireJob(
    !dynamic || (+min <= +initial && +initial <= +max),
    "Initial executors must fall between the minimum and maximum.",
  );
  const spec = {
    namespace,
    service_account,
    image,
    app_path,
    image_pull_policy,
    ...(class_name && { class_name }),
    ...(max_runtime && { max_runtime: +max_runtime }),
    driver_resources: numeric(draft.driver_resources),
    executor_resources: numeric(draft.executor_resources),
    executor_instances: {
      initial: +initial,
      ...(dynamic && { min: +min, max: +max }),
    },
    ...options({
      app_arguments: parse(app_arguments || "[]", "Arguments"),
      spark_conf: parse(spark_conf || "{}", "Spark configuration"),
      driver_labels: parse(driver_labels || "{}", "Driver labels"),
    }),
  };
  const job = { apiVersion, kind, metadata: { name }, spec };
  const json = JSON.stringify(job, null, 2) + "\n";
  requireJob(
    new Blob([json]).size <= maxBytes,
    "The job exceeds the 1 MiB request limit.",
  );
  return { json, job };
}

// The field names are fixed. Use YAML flow collections for arbitrary user keys
// and strings, quoting YAML 1.1 line breaks that JSON.stringify leaves literal.
export function jobYaml(job: ReturnType<typeof buildJob>["job"]) {
  const flow = (value: unknown) =>
    JSON.stringify(value).replace(
      /[\u007f-\u009f\u2028\u2029\ufffe\uffff]/g,
      (char) => "\\u" + char.charCodeAt(0).toString(16).padStart(4, "0"),
    );
  return [
    `apiVersion: ${apiVersion}`,
    `kind: ${kind}`,
    "metadata:",
    `  name: ${flow(job.metadata.name)}`,
    "spec:",
    ...Object.entries(job.spec).map(
      ([field, value]) => `  ${field}: ${flow(value)}`,
    ),
    "",
  ].join("\n");
}

export type Job = ReturnType<typeof buildJob>;
export type Receipt = {
  namespace: string;
  app_id: string;
  driver_pod: string;
  driver_uid?: string;
};
type Requests = { cpu_cores: number; memory_mib: number };
export type Preview = { peak?: Requests; resources: unknown[] };
export class JobRejected extends Error {}

export async function postJob(
  config: ConsoleConfig,
  request: Job,
  operation: "plan" | "submit",
  onRequest: (id: string | null) => void,
): Promise<Receipt | Preview> {
  const response = await fetch(
    consolePath(config.basePath, "/jobs/v1/" + operation),
    {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: request.json,
      signal: AbortSignal.timeout(30000),
      credentials: "same-origin",
      mode: "same-origin",
      redirect: "error",
    },
  );
  onRequest(response.headers.get("X-Request-ID"));
  const body = await response.json();
  if (body.schema_version !== 1) throw new Error();
  if (
    ((response.status === 403 && body.error?.code === "policy_denied") ||
      (response.status === 422 && body.error?.code === "invalid_job")) &&
    typeof body.error.message === "string" &&
    body.error.message
  )
    throw new JobRejected(body.error.message);

  const plan = operation === "plan";
  const identity = plan ? body.plan : body.run;
  const { spec } = request.job;
  if (
    response.status !== (plan ? 200 : 201) ||
    body.operation !== operation ||
    body.error !== null ||
    identity?.namespace !== spec.namespace ||
    typeof identity.app_id !== "string" ||
    !/^[a-z][a-z0-9-]{0,54}[a-z0-9]$/.test(identity.app_id) ||
    identity.driver_pod !== identity.app_id + "-driver"
  )
    throw new Error();
  if (!plan) {
    const { namespace, app_id, driver_pod, driver_uid } = identity;
    if (
      driver_uid !== undefined &&
      (typeof driver_uid !== "string" || !driver_uid.trim())
    )
      throw new Error();
    return { namespace, app_id, driver_pod, driver_uid };
  }
  const { resources, capacity } = identity;
  const pods = Array.isArray(resources)
    ? resources.filter((resource) => resource.kind === "Pod")
    : [];
  const pod = pods[0];
  if (
    identity.schema_version !== 1 ||
    identity.preview !== true ||
    pods.length !== 1 ||
    pod.metadata.namespace !== spec.namespace ||
    pod.metadata.name !== identity.driver_pod ||
    pod.spec.serviceAccountName !== spec.service_account ||
    pod.spec.containers[0].image !== spec.image
  )
    throw new Error();
  const peak = capacity?.total_requests?.maximum;
  return {
    resources,
    peak:
      Number.isFinite(peak?.cpu_cores) && Number.isFinite(peak?.memory_mib)
        ? peak
        : undefined,
  };
}
