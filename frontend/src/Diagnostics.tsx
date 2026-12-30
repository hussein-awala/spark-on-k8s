import { useLayoutEffect, useRef, useState } from "react";
import { downloadText } from "./LogExcerpt";
import { SnapshotAge } from "./SnapshotAge";
import { errorMessage } from "./client";
import { redactedReport } from "./diagnosticReport";
import type { ConsoleApplication, ConsoleTransport, Diagnosis } from "./types";

export function Diagnostics({
  app,
  transport,
}: {
  app: ConsoleApplication;
  transport: ConsoleTransport;
}) {
  const [report, setReport] = useState<Diagnosis | null>(null);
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
    const controller = new AbortController();
    setPreview(null);
    const key = `${app.namespace}/${app.app_id}/${app.driver_pod}/${app.driver_uid}/${app.created_at}/${app.driver_logs}/${app.source}`;
    if (identity.current !== key) {
      setReport(null);
      setFetchedAt(null);
      identity.current = key;
    }
    setError(null);
    setRefreshing(supported);
    if (supported) {
      transport.diagnoseApp!(app, controller.signal).then(
        (result) => {
          if (!controller.signal.aborted) {
            setReport(result);
            setFetchedAt(new Date());
            setRefreshing(false);
          }
        },
        (failure) => {
          if (!controller.signal.aborted) {
            setError(errorMessage(failure));
            setRefreshing(false);
          }
        },
      );
    }
    return () => controller.abort();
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
  if (!supported) return null;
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
          {report.findings.map((finding, index) => (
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
        </>
      )}
    </section>
  );
}
