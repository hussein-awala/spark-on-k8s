import type { Diagnosis } from "./types";

// Mirror diagnostic codes in spark_on_k8s/diagnostics.py. Only known values
// may cross into the download, including when a newer server adds fields.
const codes = new Set([
  "cause_unknown",
  "collection_incomplete",
  "container_failed",
  "crash_loop",
  "deadline_exceeded",
  "image_pull_failed",
  "insufficient_resources",
  "oom_killed",
  "permission_denied",
  "pvc_missing",
  "taint_mismatch",
  "unschedulable",
]);
const severities = new Set(["info", "warning", "error"]);

function count(value: number) {
  return Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function findingCounts(report: Diagnosis) {
  const groups = new Map<
    string,
    { code: string; severity: string; count: number }
  >();
  for (const finding of report.findings) {
    const code = codes.has(finding.code) ? finding.code : "unknown";
    const severity = severities.has(finding.severity)
      ? finding.severity
      : "unknown";
    const key = `${code}/${severity}`;
    const group = groups.get(key);
    if (group) group.count++;
    else groups.set(key, { code, severity, count: 1 });
  }
  return groups;
}

export function redactedReport(report: Diagnosis): string {
  return JSON.stringify(
    {
      incomplete: report.incomplete !== false,
      inspected_pods: count(report.inspected_pods),
      inspected_events: count(report.inspected_events),
      findings: Array.from(findingCounts(report).values()),
    },
    null,
    2,
  );
}

const phases = new Set([
  "Pending",
  "Running",
  "Failed",
  "Succeeded",
  "Unknown",
]);
const gaps = new Set([
  "events_denied",
  "events_unavailable",
  "events_limit",
  "executors_denied",
  "executors_unavailable",
  "executors_limit",
  "executor_ownership",
  "unknown",
]);
const checks = new Set([
  "verify_image_access",
  "check_scheduler",
  "check_permissions",
  "check_volume",
  "check_memory",
  "check_runtime",
  "inspect_termination",
  "check_coverage",
  "collect_evidence",
]);
const roles = new Set(["driver", "executor", "unknown"]);
const classes = new Set(["main", "init", "other", "unknown"]);
const attempts = new Set(["current", "previous", "unknown"]);
const timestamp = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?\+00:00$/;

function record(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function allowed(values: unknown, choices: Set<string>): values is string[] {
  return (
    Array.isArray(values) &&
    values.length <= choices.size &&
    values.every((value) => choices.has(value))
  );
}

// Explicitly project even a verified server response. Unknown fields in a
// newer service or a host's custom transport must never become file contents.
export function incidentReport(report: Diagnosis) {
  const snapshot = report.incident;
  if (!record(snapshot) || !record(snapshot.coverage)) return null;
  const { captured_at, driver_phase, coverage, findings, next_checks } =
    snapshot;
  const { pods, events, incomplete } = coverage;
  if (
    snapshot.schema_version !== 1 ||
    snapshot.operation !== "run_inspect" ||
    snapshot.error !== null ||
    snapshot.output_verification !== "unknown" ||
    typeof captured_at !== "string" ||
    !timestamp.test(captured_at) ||
    !Number.isFinite(Date.parse(captured_at)) ||
    captured_at !== report.collected_at ||
    typeof driver_phase !== "string" ||
    !phases.has(driver_phase) ||
    pods !== count(report.inspected_pods) ||
    events !== count(report.inspected_events) ||
    typeof incomplete !== "boolean" ||
    incomplete !== report.incomplete ||
    !allowed(coverage.gaps, gaps) ||
    !!coverage.gaps.length !== incomplete ||
    !allowed(next_checks, checks) ||
    !Array.isArray(findings)
  )
    return null;
  const groups = [];
  // Each displayed category can split across roles, containers and attempts.
  const remaining = findingCounts(report);
  for (const item of findings) {
    if (
      !item ||
      !(codes.has(item.code) || item.code === "unknown") ||
      !(severities.has(item.severity) || item.severity === "unknown") ||
      !roles.has(item.pod_role) ||
      !classes.has(item.container_class) ||
      !attempts.has(item.attempt) ||
      !count(item.count)
    )
      return null;
    const {
      code,
      severity,
      pod_role,
      container_class,
      attempt,
      count: n,
    } = item;
    const key = `${code}/${severity}`;
    const group = remaining.get(key);
    if (!group || n > group.count) return null;
    group.count -= n;
    if (group.count === 0) remaining.delete(key);
    groups.push({
      code,
      severity,
      pod_role,
      container_class,
      attempt,
      count: n,
    });
  }
  if (remaining.size) return null;
  return {
    schema_version: 1,
    operation: "run_inspect",
    error: null,
    captured_at,
    driver_phase,
    output_verification: "unknown",
    coverage: { pods, events, incomplete, gaps: coverage.gaps },
    findings: groups,
    next_checks,
  };
}
