# Inspect a run for an agent

Use one [submission receipt](automation.md#observe-a-saved-run) to investigate
a pending or failed driver before retrying. An operator with Kubernetes read
access collects a small JSON file. A reviewer can work offline, even if the
driver has since disappeared. This interface is **Experimental**.

## Capture before cleanup

Select the original cluster. Use a private, fresh directory for each attempt.
Keep the receipt and stderr with the operator.

```bash
umask 077
spark-on-k8s run inspect run.json --output json > incident.json
```

The CLI verifies namespace, name, UID, application ID and driver role. It
gets the phase from that same driver read, then checks executor ownership and
Pod events by UID. No log, Secret or Spark UI access is needed. The default
budget is 10 seconds (maximum 30), one page of up to 20 executors
(`--pod-limit`, 1–50) and up to 100 events **per Pod**
(`--event-limit`, 1–200). A timeout never cancels a driver.

In CI, capture the file in the failure handler while the driver still
exists. Preserve the original job exit code. Store the report only after
checking its schema and your disclosure policy. Keep the mapping to the
cluster, receipt, task attempt and capture window in restricted storage.
Only share the approved JSON. Counts, categories and times can still be
sensitive. Use `--omit-time` to set `captured_at` to `null`.

## Read the evidence

This example is one failed driver with a current main-container OOM.

```json
{
  "schema_version": 1,
  "operation": "run_inspect",
  "error": null,
  "captured_at": "2026-12-01T10:12:00+00:00",
  "driver_phase": "Failed",
  "output_verification": "unknown",
  "coverage": {"pods": 1, "events": 0, "incomplete": false, "gaps": []},
  "findings": [
    {"code": "oom_killed", "severity": "error", "pod_role": "driver",
     "container_class": "main", "attempt": "current", "count": 1}
  ],
  "next_checks": ["check_memory"]
}
```

Ask the operator to compare driver memory usage and limits at termination.
An OOM in an executor or sidecar calls for checking that container instead.
A previous OOM can coexist with a running driver. An exit code of 137 alone
does not establish an OOM. Never increase limits or resubmit from this file.

- `captured_at` is the UTC collection time recorded after the driver read.
  Subsequent reads span time. The report can become stale.
- `driver_phase` is `Pending`, `Running`, `Failed`, `Succeeded` or `Unknown`.
  Record orchestration and cleanup outcomes separately. A detached task
  can finish before Spark. Even `Succeeded` leaves `output_verification`
  `unknown` until a separate check verifies the intended data commit.
- `coverage` counts inspected Pods (including the driver) and matching
  events. A null count means unavailable. Gaps identify denied or unavailable
  reads (`events_denied`, `executors_unavailable` and their counterparts),
  page limits (`events_limit` or `executors_limit`), unverified executor
  ownership (`executor_ownership`) or `unknown`. An empty list cannot rule out
  deleted evidence.
- Findings group [diagnostic codes](diagnostics.md) by severity, Pod role
  (`driver` or `executor`), container class (`main`, `init` or `other`)
  and container attempt (`current` or `previous`). Attribution can be
  `unknown`, especially for events. The collector recognizes a single
  regular container, then a unique Spark role argument, then a unique
  conventional Spark name. Counts summarize classified findings. They do
  not measure restarts or individual log lines.
- `next_checks` contains suggestions for further observation. When coverage
  is incomplete, check access, collection limits and retention first. If
  evidence is insufficient, report the missing fact and stop.

### Errors

Exit 0 means the read succeeded, including partial reports and failed
drivers. Runtime failures produce only an error document, for example
`{"schema_version":1,"operation":"run_inspect","error":{"code":"identity_mismatch"}}`.

| Exit | Code | Interpretation |
| --- | --- | --- |
| 1 | `identity_mismatch` | Stop. The current Pod does not match the saved driver. |
| 1 | `api_error`, `operation_error` | Check access, input and configuration privately. |
| 2 | No JSON contract | Usage error, including a nonexistent receipt file. |
| 4 | `not_found` | The driver was missing at lookup. Its final state remains unknown. |
| 5, 130 | `timeout`, `interrupted` | No complete observation was returned. |

For an end-to-end example, follow the [CI failure handler](agents.md#preserve-evidence-on-a-ci-failure)
or try the [offline troubleshooting skill](agents.md#choose-a-skill).

## Collect from Python

```python
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.utils.run import RunHandle

client = SparkOnK8S()
run = RunHandle.from_receipt("run.json")
incident = client.inspect_run(run, include_time=False)
```

The SDK raises exceptions for lookup failures. Keep their messages private.
When you also need the full report, call `client.diagnose_run(run)` once
and use `diagnosis.incident_report()` on that result. The projection makes
no identity check or additional reads of its own. Existing diagnosis JSON
and `redacted_report()` retain their formats. Reloading old diagnosis JSON
cannot recover phase or attribution.

For a native `spark-submit` cluster-mode job, use the **driver UID recorded
by the launcher** on the same cluster. Never substitute a submitter Pod UID
or resolve the most recent Pod by name. If the launcher lacks this record,
stop the lookup.

```python
incident = client.inspect_driver(
    namespace=recorded_namespace,
    pod_name=recorded_driver_name,
    expected_uid=recorded_driver_uid,
)
```

This read requires the Spark driver role and an application ID or
`spark-app-selector`. It neither creates a receipt nor adopts the driver.
