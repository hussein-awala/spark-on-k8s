import { useLayoutEffect, useMemo, useRef, useState } from "react";
import { downloadText } from "./LogExcerpt";
import { SnapshotAge } from "./SnapshotAge";
import { errorMessage } from "./client";
import { redactedReport } from "./diagnosticReport";
import type { ConsoleApplication, ConsoleTransport, Diagnosis } from "./types";
import "./diagnostics.css";

const pageSize = 25;
const firstPage = { severity: "", start: 0 };
const severityLabels = { error: "Errors", warning: "Warnings", info: "Info" };

export function Diagnostics({
  app,
  transport,
}: {
  app: ConsoleApplication;
  transport: ConsoleTransport;
}) {
  const [report, setReport] = useState<Diagnosis | null>(null);
  const [{ severity, start }, setPage] = useState(firstPage);
  const list = useRef<HTMLDivElement>(null);
  const [preview, setPreview] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [attempt, setAttempt] = useState(0);
  const [fetchedAt, setFetchedAt] = useState<Date | null>(null);
  const [refreshing, setRefreshing] = useState(false);
  const identity = useRef("");
  const supported =
    app.source === "kubernetes" &&
    !!app.driver_pod &&
    !!app.namespace &&
    !!transport.diagnoseApp;
  useLayoutEffect(() => {
    setPreview(null);
    const key = `${app.namespace}/${app.app_id}/${app.driver_pod}/${app.driver_uid}/${app.created_at}/${app.driver_logs}/${app.source}`;
    if (identity.current !== key) {
      setReport(null);
      setFetchedAt(null);
      identity.current = key;
    }
    setError(null);
    setRefreshing(supported);
    if (!supported) return;
    const controller = new AbortController();
    // Allow five seconds for the driver lookup, ten for collection and time for the gateway.
    const deadline = window.setTimeout(() => {
      controller.abort();
      setRefreshing(false);
      setError(
        "Diagnostics timed out after 20 seconds. Retry to check the latest pod states and events.",
      );
    }, 20_000);
    transport.diagnoseApp!(app, controller.signal).then(
      (result) => {
        window.clearTimeout(deadline);
        if (controller.signal.aborted) return;
        setReport(result);
        setPage(firstPage);
        setFetchedAt(new Date());
        setRefreshing(false);
      },
      (failure) => {
        window.clearTimeout(deadline);
        if (controller.signal.aborted) return;
        setError(errorMessage(failure));
        setRefreshing(false);
      },
    );
    return () => {
      window.clearTimeout(deadline);
      controller.abort();
    };
  }, [
    app.app_id,
    app.created_at,
    app.driver_logs,
    app.driver_pod,
    app.driver_uid,
    app.namespace,
    app.source,
    supported,
    transport,
    attempt,
  ]);
  const groups = useMemo(() => {
    const groups = new Map<string, Diagnosis["findings"]>();
    if (report && report.findings.length > pageSize) {
      for (const item of report.findings) {
        if (!Object.hasOwn(severityLabels, item.severity)) continue;
        const group = groups.get(item.severity);
        if (group) group.push(item);
        else groups.set(item.severity, [item]);
      }
    }
    return groups;
  }, [report]);
  if (!supported) return null;
  const all = report?.findings ?? [];
  const filtered = groups.get(severity) ?? all;
  const large = all.length > pageSize;
  const end = Math.min(start + pageSize, filtered.length);
  function showPage(offset: number, filter = severity) {
    setPage({ start: offset, severity: filter });
    list.current?.scrollIntoView({ block: "start" });
  }
  return (
    <section className="diagnostics" aria-label="Application diagnostics">
      <h3>Diagnostics</h3>
      <p className="muted">
        <SnapshotAge fetchedAt={fetchedAt} label="Diagnostic snapshot" />
      </p>
      {report && (
        <div className="app-links">
          <button
            className="button button-secondary"
            aria-disabled={refreshing}
            onClick={() => {
              if (!refreshing) setAttempt((value) => value + 1);
            }}
          >
            Refresh diagnostics
          </button>
          <button
            className="button button-secondary"
            disabled={refreshing}
            aria-expanded={preview !== null}
            onClick={() => setPreview(preview ? null : redactedReport(report))}
          >
            {preview ? "Hide preview" : "Preview redacted report"}
          </button>
        </div>
      )}
      {!report && !error && (
        <p role="status">Checking pod states and events…</p>
      )}
      {error && (
        <div className="notice notice-error" role="alert">
          <p>{error}</p>
          {report && <p>Previous diagnostic snapshot is still shown.</p>}
          <button
            className="button button-secondary"
            onClick={() => setAttempt((value) => value + 1)}
          >
            Retry diagnostics
          </button>
        </div>
      )}
      {report && (
        <>
          <p className="muted">
            {report.inspected_pods} pods · {report.inspected_events} events
            inspected
          </p>
          {report.incomplete && (
            <p className="notice" role="status">
              Some evidence was unavailable or exceeded collection limits.
            </p>
          )}
          {preview && (
            <>
              <label className="excerpt-label">
                Redacted diagnostic JSON
                <textarea rows={10} value={preview} readOnly />
              </label>
              <p className="muted">
                Review before sharing. This file includes only counts,
                collection completeness, finding codes and severities. Names,
                identifiers and event text stay out of the file.
                {large &&
                  " Counts include all findings across pages and filters."}
              </p>
              <button
                className="button button-secondary"
                onClick={() =>
                  downloadText(preview, "spark-diagnostics-redacted.json")
                }
              >
                Download redacted report
              </button>
            </>
          )}
          {report.findings.length === 0 && (
            <p>No specific problems observed in this snapshot.</p>
          )}
          <div ref={list}>
            {large && (
              <div className="diagnostic-controls">
                <select
                  aria-label="Filter findings by severity"
                  value={severity}
                  onChange={(event) => showPage(0, event.target.value)}
                >
                  <option value="">All severities ({all.length})</option>
                  {Object.entries(severityLabels).map(([value, label]) => {
                    const count = groups.get(value)?.length;
                    if (!count) return null;
                    return (
                      <option key={value} value={value}>
                        {label} ({count})
                      </option>
                    );
                  })}
                </select>
                <span className="muted" role="status">
                  {filtered.length === 1
                    ? "1 finding"
                    : `${start + 1}–${end} of ${filtered.length} findings`}
                </span>
                {filtered.length > pageSize && (
                  <div className="app-links">
                    <button
                      className="button button-secondary button-small"
                      disabled={start === 0}
                      onClick={() => showPage(start - pageSize)}
                    >
                      Previous findings
                    </button>
                    <button
                      className="button button-secondary button-small"
                      disabled={end === filtered.length}
                      onClick={() => showPage(end)}
                    >
                      Next findings
                    </button>
                  </div>
                )}
              </div>
            )}
            {filtered.slice(start, end).map((finding, index) => (
              <article
                className="diagnostic-finding"
                key={`${finding.code}-${finding.resource}-${finding.container ?? ""}-${index}`}
              >
                <h4>{finding.summary}</h4>
                <p className="muted">
                  {finding.severity} · {finding.resource}
                  {finding.container && ` / ${finding.container}`}
                </p>
                <p>{finding.evidence}</p>
                <p>
                  <strong>Next step:</strong> {finding.remediation}
                </p>
              </article>
            ))}
          </div>
        </>
      )}
    </section>
  );
}
