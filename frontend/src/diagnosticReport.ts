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

export function redactedReport(report: Diagnosis): string {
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
  return JSON.stringify(
    {
      incomplete: report.incomplete !== false,
      inspected_pods: count(report.inspected_pods),
      inspected_events: count(report.inspected_events),
      findings: Array.from(groups.values()),
    },
    null,
    2,
  );
}
