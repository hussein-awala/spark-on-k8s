import { useEffect, useState } from "react";
import { Dialog } from "../Dialog";
import { AccessDenied, inspectQueue, type JobView, type Queue } from "./client";

function Capacity({ data }: { data: Queue }) {
  return (
    <>
      <small>Snapshot · {new Date(data.observed_at).toLocaleString()}</small>
      <dl>
        <dt>Queue slots</dt>
        <dd>
          {data.queued} / {data.max_queued}
        </dd>
        <dt>Scheduled for later</dt>
        <dd>{data.scheduled}</dd>
        <dt>Run slots held</dt>
        <dd>
          {data.active + data.unresolved} / {data.max_running}
        </dd>
        <dt>CPU held (mCPU)</dt>
        <dd>
          {data.held_cpu_millis} / {data.cpu_millis}
        </dd>
        <dt>Memory held (MiB)</dt>
        <dd>
          {data.held_memory_mib} / {data.memory_mib}
        </dd>
      </dl>
      <small>
        Queue slots include scheduled jobs. Run slots and planned resources
        include unresolved jobs.
      </small>
      {data.unresolved > 0 && (
        <div className="gw-uncertain">
          <strong>Unknown outcomes retain quota</strong>
          <p>
            Do not resubmit. Fence the original worker. Inspect the approved
            namespace using the job label below. Verify the receipt, dependent
            resources and write outcome independently.
          </p>
          Only follow the reconciliation runbook after confirming cleanup. A
          missing label cannot prove absence.
        </div>
      )}
    </>
  );
}

export function QueueDialog({
  token,
  onClose,
  onDenied,
}: {
  token: string;
  onClose: () => void;
  onDenied: (message: string) => void;
}) {
  const [page, setPage] = useState<{ view: JobView; after: string }>({
    view: "unknown",
    after: "",
  });
  const [data, setData] = useState<Queue>();
  const [failed, setFailed] = useState(false);
  const { view } = page;
  function load(next: JobView, after = "") {
    setData(undefined);
    setFailed(false);
    setPage({ view: next, after });
  }
  useEffect(() => {
    const controller = new AbortController();
    inspectQueue(token, page.view, page.after, controller.signal)
      .then((result) => {
        if (!controller.signal.aborted) setData(result);
      })
      .catch((reason) => {
        if (controller.signal.aborted) return;
        if (reason instanceof AccessDenied)
          onDenied("Access denied. Enter a valid operator token.");
        else setFailed(true);
      });
    return () => controller.abort();
  }, [page, token, onDenied]);
  return (
    <Dialog
      title="Batch scheduler"
      className="gw-placement gw-queue"
      onClose={onClose}
    >
      {data ? (
        <>
          <Capacity data={data} />
          <div className="gw-actions">
            <button
              className="button button-secondary"
              aria-pressed={view === "unknown"}
              onClick={() => load("unknown")}
            >
              Unresolved ({data.unresolved})
            </button>
            <button
              className="button button-secondary"
              aria-pressed={view === "active"}
              onClick={() => load("active")}
            >
              Active ({data.active})
            </button>
            <button
              className="button button-secondary"
              onClick={() => load(view)}
            >
              Refresh list
            </button>
          </div>
          {!data.jobs.length && (
            <p role="status">
              {page.after
                ? "No more jobs."
                : view === "unknown"
                  ? "No unresolved jobs."
                  : "No active jobs."}
            </p>
          )}
          {data.jobs.map((job) => (
            <div className="gw-member" key={job.id}>
              <strong>{job.state}</strong> · {job.cpu_millis} mCPU ·{" "}
              {job.memory_mib} MiB
              <br />
              <small>
                {view === "unknown" ? "Uncertain since" : "Dispatch began"} ·{" "}
                {new Date(job.since).toLocaleString()}
              </small>
              <br />
              <span className="mono">
                spark-on-k8s.io/scheduler-job={job.id}
              </span>
            </div>
          ))}
          {data.next_after && (
            <button
              className="button button-secondary"
              onClick={() => load(view, data.next_after!)}
            >
              Next jobs
            </button>
          )}
        </>
      ) : failed ? (
        <>
          <p role="alert">
            Scheduler unavailable. Check the service and policy rollout.
          </p>
          <button
            className="button button-secondary"
            onClick={() => load(view)}
          >
            Refresh list
          </button>
        </>
      ) : (
        <p role="status">Loading queue…</p>
      )}
    </Dialog>
  );
}
