# Investigate a slow Spark stage

When the driver starts but a job slows down, use the Spark UI to identify a suspect
stage and its attempt number. This **Experimental** command reads aggregate metrics
for those exact attempts from a trusted Spark History Server. The
[run recorder](run-history.md) stores Kubernetes metadata separately. If the driver
never started or there is no event log, start with [run inspection](run-inspection.md).

## Select the evidence

Use an operator-approved History Server for this workload and the original
[receipt](automation.md#observe-a-saved-run). For example, compare the first
and second attempts of stage 2.

```bash
spark-on-k8s run stages run.json \
  --history-url https://history.example.org/spark \
  --stage 2:0 --stage 2:1 --output json
```

- Supply 1–10 distinct `--stage ID:ATTEMPT` pairs. Both numbers are nonnegative
  32-bit signed integers. Only those stage attempts are requested.
- If Spark records multiple **application** attempts, select one with
  `--application-attempt-id`. Use the exact ID shown in History Server. This ID
  differs from the stage attempt number and the scheduler's task try number.
  The command stops if the match is ambiguous. A unique application attempt
  without an ID uses the application path directly.
- Choose the endpoint independently of the receipt. Use HTTPS with a trusted
  certificate or HTTP on loopback. A simple path prefix is allowed. Credentials,
  query strings, fragments, redirects and encoded paths are refused. No cookies,
  API bearer, kubeconfig or proxy credentials are forwarded. Use an authorized
  local tunnel if your deployment needs an authenticated gateway.

The response identifies the scope as `correlation: application_id` or
`application_attempt`. The client checks the application ID, selected attempt ID
and start time before and after the stage reads. It also checks each returned
stage ID and attempt. **History Server cannot verify the Kubernetes pod UID.**
The report always has `driver_uid_verified: false`. Before linking the metrics
to an incident, confirm the cluster, workload and time window independently.
If an application ID was reused and you cannot identify the original attempt,
stop. Possession of a receipt grants no permissions.

## Interpret the result

Exit 0 means the read returned a report. A failed stage or partially available
metrics can still produce exit 0. Check `application_phase`, `incomplete` and
each stage's `status` and `gaps` first.

- `completed` means both application snapshots reported completion. It says
  nothing about the driver exit status or data quality. Otherwise the application
  phase is `incomplete`.
- A missing stage has `status: UNKNOWN` and `stage_not_found`. Missing or
  malformed counters and quantiles are null, with `counters_missing` or
  `task_summary_missing`. Active, pending and unknown stages have
  `stage_unfinished_or_unknown`. Any gap makes the report incomplete.
- Coverage applies only to the selection. Spark may have retained a subset
  of the original tasks. Counters such as `executor_run_ms` and `gc_ms` sum
  task time across executors. These sums can exceed wall time. Compare
  `memory_spill_bytes` and `disk_spill_bytes` separately. Adding them can count
  the same spill twice.

For example, consider this excerpt from a completed stage with 40 completed
tasks and no failed or killed tasks.

```json
{
  "task_duration_ms": {"p50": 500, "p95": 1500, "max": 2300},
  "task_shuffle_read_bytes": {"p50": 1048576, "p95": 8388608, "max": 9437184},
  "hints": ["duration_tail", "possible_shuffle_read_skew"]
}
```

The slow end of the task distribution takes three times the median. High
shuffle reads also vary substantially. Check whether the same tasks have
both properties before changing the partitioning strategy. Separate
quantiles cannot establish that relationship.

| Hint | Trigger and next check |
| --- | --- |
| `stage_failed`, `stage_retry`, `task_failures` | Spark reports a failed stage, a positive stage attempt ID or failed tasks. Check what recovered in later attempts. |
| `spill` | Nonzero memory or disk spill. Compare input size and partition counts against a comparable successful run. |
| `gc_pressure` | GC totals at least 1,000 ms and at least 20% of positive executor run time. Inspect allocation and memory use. |
| `duration_tail` | A complete stage reports at least 20 completed tasks, no failures or kills, and a positive median. Its p95 duration is at least 1,000 ms and three times the median, or its maximum is at least 1,000 ms and five times the median. The maximum catches a single slow task in a large stage. |
| `possible_input_skew`, `possible_shuffle_read_skew` | A duration tail coincides with input or shuffle read sizes whose p95 is at least 8 MiB and three times the median, or whose maximum is at least 8 MiB and five times the median. One hot partition can trigger it. Check task-level data before concluding skew. |

These thresholds are investigation heuristics. A small or partial sample
can miss a real regression. The report excludes identifiers other than numeric
stage and attempt IDs, names, query text, exception messages and log content.
Review the remaining workload metrics before sharing them with an agent.

## Read the same report from Python

```python
from spark_on_k8s.stage_analysis import StageAnalysisError, analyze_stages
from spark_on_k8s.utils.run import RunHandle

run = RunHandle.from_receipt("run.json")
try:
    report = analyze_stages(
        run,
        history_url="https://history.example.org/spark",
        stages=[(2, 0), (2, 1)],
        timeout=10,
    )
except StageAnalysisError as error:
    print(error.code)
else:
    for stage in report["stages"]:
        print(stage["stage_id"], stage["attempt_id"], stage["gaps"], stage["hints"])
```

## Limits and failure handling

The [Spark monitoring REST API](https://spark.apache.org/docs/4.3.0/monitoring.html#rest-api)
supports summaries for individual stage attempts. The client requests
`details=false`, `withSummaries=true` and quantiles 0.5, 0.95 and 1.0.
It reads two application records and at most ten stage summaries. Each
JSON response is capped at 256 KiB. No application listing, full stage list,
task list, environment, event log or SQL plan is requested.

The shared timeout defaults to 10 seconds, with a maximum of 30 seconds.
The deadline interrupts slow HTTP reads. System name resolution, connection
attempts across multiple addresses and TLS setup may delay return. Use an
external process deadline if a strict wall-clock cutoff is required.

Runtime failures return only `schema_version`, `operation: run_stages` and
`error.code`. A missing application exits 4, timeout exits 5 and interruption
exits 130. Other runtime failures exit 1. For `ambiguous_attempt` or
`identity_mismatch`, verify the intended application and attempt with the
operator. For `access_denied`, `redirect_refused` or `invalid_history_url`,
check the approved endpoint and access path. A malformed or oversized response
discards the report. Usage errors exit 2 without a JSON contract.

## Let an agent read this selection

Install the [MCP adapter](agents.md) with the matching checkout SDK. Start a
dedicated process with a trusted endpoint and one receipt.

```bash
spark-on-k8s-mcp --history-url https://history.example.org/spark \
  --receipt run.json --stage 2:0 --stage 2:1
```

Set `--application-attempt-id` if the application has a named attempt.
The host can call `analyze_spark_stages` with no arguments. It cannot change
the selection, browse applications or use Kubernetes tools in this session.
The process accepts up to 60 reads, one at a time. A call times out after
10 seconds. If connection setup is still blocked, the next call is refused
until that worker finishes. Restart the process to change the selection.
