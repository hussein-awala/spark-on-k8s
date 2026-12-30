import { useEffect, useState } from "react";
import { DriverDetails, StatusBadge } from "./Applications";
import {
  appLogsPath,
  checkResponse,
  ConsoleRequestError,
  consolePath,
  runPath,
} from "./client";
import { Diagnostics } from "./Diagnostics";
import { Icon } from "./icons";
import { Resources } from "./Resources";
import { RunReceipt } from "./RunReceipt";
import { SnapshotAge } from "./SnapshotAge";
import type {
  ConsoleApplication,
  ConsoleConfig,
  ConsoleTransport,
  RunIdentity,
} from "./types";
import "./runView.css";

function useDriver(basePath: string, run: RunIdentity, interval: number) {
  const [snapshot, setSnapshot] = useState<{
    app: ConsoleApplication;
    at: Date;
  }>();
  const [error, setError] = useState("");
  const [loading, setLoading] = useState(false);
  const [revision, setRevision] = useState(0);
  useEffect(() => {
    let timer: number | undefined;
    let retries = 0;
    const controller = new AbortController();
    async function fetchDriver() {
      setLoading(true);
      let delay = 0;
      try {
        const response = await checkResponse(
          await fetch(
            consolePath(
              basePath,
              `/webserver/api/apps/${encodeURIComponent(run.namespace)}/pods/${encodeURIComponent(run.driver_pod)}`,
            ),
            {
              cache: "no-store",
              credentials: "same-origin",
              signal: AbortSignal.any([
                controller.signal,
                AbortSignal.timeout(15000),
              ]),
            },
          ),
        );
        const app: ConsoleApplication = await response.json();
        if (controller.signal.aborted) return;
        if (
          app.source !== "kubernetes" ||
          app.namespace !== run.namespace ||
          app.app_id !== run.app_id ||
          app.driver_pod !== run.driver_pod ||
          !app.driver_uid ||
          app.driver_uid !== run.driver_uid ||
          !app.driver_logs
        ) {
          setSnapshot(undefined);
          setError(
            "The live driver does not match this run. No replacement data is shown.",
          );
          return;
        }
        setError("");
        setSnapshot({ app, at: new Date() });
        retries = 0;
        if (!["Succeeded", "Failed"].includes(app.status)) delay = interval;
      } catch (failure) {
        if (controller.signal.aborted) return;
        setSnapshot(undefined);
        const status =
          failure instanceof ConsoleRequestError ? failure.status : null;
        const transient =
          status === 429 ||
          (status !== null && status >= 500) ||
          failure instanceof TypeError ||
          (failure instanceof DOMException && failure.name === "TimeoutError");
        if (transient && interval > 0 && retries < 3) {
          delay = interval * 2 ** retries++;
          setError(`Unable to verify this driver. Retrying in ${delay}s.`);
        } else {
          setError(
            status === 404
              ? "The driver was not found. Its final status is unknown."
              : "Unable to verify this driver. Check access and refresh to try again.",
          );
        }
      } finally {
        if (!controller.signal.aborted) {
          setLoading(false);
          if (delay > 0) timer = window.setTimeout(schedule, delay * 1000);
        }
      }
    }
    function schedule() {
      if (document.hidden)
        document.addEventListener("visibilitychange", schedule, {
          once: true,
          signal: controller.signal,
        });
      else void fetchDriver();
    }
    schedule();
    return () => {
      controller.abort();
      window.clearTimeout(timer);
    };
  }, [basePath, run, interval, revision]);
  return {
    snapshot,
    error,
    loading,
    refresh: () => setRevision((value) => value + 1),
  };
}

export function RunView({
  config,
  transport,
}: {
  config: ConsoleConfig;
  transport: ConsoleTransport;
}) {
  if (
    !config.run ||
    config.run.namespace !== config.namespace ||
    config.embedded
  )
    return <p role="alert">This run link is incomplete.</p>;
  return (
    <RunContent
      key={runPath(config, config.run)}
      config={config}
      run={config.run}
      transport={transport}
    />
  );
}

function RunActions({
  app,
  config,
  run,
}: {
  app: ConsoleApplication;
  config: ConsoleConfig;
  run: RunIdentity;
}) {
  const [feedback, setFeedback] = useState("");
  async function copyLink() {
    const link = new URL(runPath(config, run), window.location.origin).href;
    try {
      await navigator.clipboard.writeText(link);
      setFeedback("Run link copied.");
    } catch {
      setFeedback(
        "Copy unavailable. Bookmark this page or download the receipt.",
      );
    }
  }
  return (
    <div className="run-actions">
      <a className="button button-secondary" href={appLogsPath(config, app)}>
        <Icon name="logs" /> Driver logs
      </a>
      <button className="button button-secondary" onClick={copyLink}>
        <Icon name="copy" /> Copy run link
      </button>
      <RunReceipt run={run} />
      <span className="muted" role="status">
        {feedback}
      </span>
    </div>
  );
}

function RunContent({
  config,
  run,
  transport,
}: {
  config: ConsoleConfig;
  run: RunIdentity;
  transport: ConsoleTransport;
}) {
  const { snapshot, error, loading, refresh } = useDriver(
    config.basePath,
    run,
    config.refreshInterval,
  );
  const app = snapshot?.app;
  const finished = app && ["Succeeded", "Failed"].includes(app.status);
  return (
    <section className="run-view">
      <header className="page-heading">
        <div>
          <div className="eyebrow">{run.namespace} / DRIVER</div>
          <h1>{app?.name || run.app_id}</h1>
          <p className="page-description">
            Run identity · <span className="mono">{run.driver_uid}</span>
          </p>
        </div>
        <button
          className="button button-secondary refresh-button"
          disabled={loading}
          onClick={refresh}
        >
          <Icon name="refresh" className={loading ? "spinning" : ""} /> Refresh
        </button>
      </header>
      {error ? (
        <div role="alert" className="notice notice-error">
          {error}
        </div>
      ) : !app ? (
        <p role="status">Verifying driver…</p>
      ) : (
        <div className="run-card">
          <div className="run-state">
            <StatusBadge status={app.status} />
            <span className="muted">
              <SnapshotAge label="Driver" fetchedAt={snapshot.at} />{" "}
              {finished
                ? "Live refresh ended."
                : config.refreshInterval > 0
                  ? `Updates every ${config.refreshInterval}s.`
                  : "Auto-refresh is off."}
            </span>
          </div>
          <RunActions app={app} config={config} run={run} />
          <DriverDetails selected={app} />
          <Resources config={config} app={app} />
          <Diagnostics key={app.status} app={app} transport={transport} />
        </div>
      )}
      <a
        className="text-link"
        href={consolePath(
          config.basePath,
          `/webserver/apps?namespace=${encodeURIComponent(run.namespace)}`,
        )}
      >
        <Icon name="back" /> All applications in {run.namespace}
      </a>
    </section>
  );
}
