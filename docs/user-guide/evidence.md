# Capture a run and compare it offline

Save evidence before cleanup so you can compare a failed attempt with a
known-good run after both drivers disappear. This **Experimental** feature
records one observation on demand. It does not install a recorder, write to
[history](run-history.md) or reconstruct missing Pods.

## Capture each attempt

Use the original cluster and the [submission receipt](automation.md#observe-a-saved-run)
for that attempt. Keep the receipt and evidence in a restricted directory.
On the first attempt, run:

```bash
umask 077
mkdir -m 700 investigation
spark-on-k8s run capture first-receipt.json investigation/first.json
```

Record the second attempt separately, while its driver still exists.

```bash
spark-on-k8s run capture second-receipt.json investigation/second.json
```

The same read verifies namespace, name, application ID, driver role and UID,
then supplies the observed phase and driver facts. A replacement with the same
name fails the lookup. The collector reads at most one page of executors and
one page of events per inspected Pod. The read permissions, gaps, runtime
errors and limits match [run inspect](run-inspection.md). Defaults are
`--timeout 10`, `--pod-limit 20`, and `--event-limit 100`. The time budget
applies to Kubernetes observation. It never requests cancellation.

Capture writes a **private** version 1 JSON file, at most 128 KiB. Use a
trusted local filesystem with private file permissions and hard links.
The POSIX file starts with owner-only access and publication never replaces
an existing name. CLI stdout reports the capture time on success. Exit 0
includes failed drivers and incomplete coverage. A failed capture produces
no usable new observation. Keep stderr and exceptions private.

The error document contains only a code. These local problems exit 1. Fix them
and capture again while the driver still exists. Other codes match
[run inspect](run-inspection.md#errors).

| Code | Fix |
| --- | --- |
| `destination_exists` | Choose a new file name. |
| `destination_unavailable` | Use an existing, writable directory on a filesystem with hard links. |
| `invalid_receipt` | Supply the original run receipt, including its driver UID. |
| `invalid_output_check` | Correct the assertion file. Its fields or run identity do not match. |
| `output_check_rejected` | The driver finish time is unknown, or the check falls outside the allowed window. Omit the option to keep the Kubernetes evidence. |

Receipt and assertion file errors, an existing destination and a missing or
unwritable directory are found before the cluster is contacted. Publication
happens after the cluster reads. A filesystem without hard links, a full disk
or a file created at the destination during the capture fails at that point.

## Review and compare

These commands work offline, without a kubeconfig.

```bash
spark-on-k8s run review investigation/first.json
spark-on-k8s run compare investigation/first.json investigation/second.json
```

The comparison preserves the input order in `before` and `after`. Look at
their capture windows, driver phases, finding roles and coverage first.
A missing finding can reflect lost events or limited permissions.
`same_recorded_identity` compares the four receipt fields. Record the
cluster separately and confirm the two attempts belong to the same job.

- `changed_facts` lists fields with distinct known values. For example, a
  change in `driver_memory_limit_mib` alongside a driver OOM suggests checking
  that container's peak usage. It does not establish a cause.
- `unknown_facts` lists fields unavailable on either side. An empty change
  list cannot establish identical jobs or outputs.
- `facts` contains main driver container CPU requests and limits in cores,
  memory requests and limits in MiB, and the Pod deadline in seconds.
  Selected explicit Spark properties cover driver and executor memory
  (in MiB), executor counts and cores, dynamic allocation, adaptive query
  execution and shuffle partitions. These reflect recognized launcher
  arguments. Runtime overrides, total Pod capacity and usage are outside
  this snapshot.
- The private file includes SHA-256 fingerprints of the declared driver
  image, runtime image ID, application path and name when known. Only the
  fact names appear in comparison lists. Matching names, paths or mutable
  image tags do not establish matching contents.
- `provenance` records UTC start and completion times, page limits, and
  driver creation and current main-container finish times when available.
  `incident.captured_at` is the time recorded just after the driver read.

Keep the private file away from models. It contains the receipt identity
and linkable fingerprints. No raw image, environment, arguments, logs,
event messages or Secret data are saved. Review and comparison omit
identifiers and fingerprints, but counts, times and settings can still be
sensitive. Use only artifacts from trusted storage. Schema checks cannot
authenticate their origin or detect all edits.

## Attach a data owner's check

By default `output_check` is null. A successful driver leaves
`incident.output_verification` unknown. If the owner independently checked
the intended output for this exact run, they can supply a private assertion
with `--output-check owner-check.json` during capture. For example:

```json
{
  "schema_version": 1,
  "run": {
    "namespace": "demo",
    "app_id": "manifest-audit-1",
    "driver_pod": "manifest-audit-1-driver",
    "driver_uid": "recorded-driver-uid"
  },
  "source": "commit_manifest",
  "result": "passed",
  "checked_at": "2026-12-01T10:11:00+00:00"
}
```

Use the four exact receipt fields. Supply `commit_manifest`,
`catalog_transaction` or `dataset_validation` and `passed` or `failed`.
The example timestamp is historical. Use the actual UTC check time from
Python's `datetime.now(UTC).isoformat()` when the owner completes the check.

The driver must be terminal and the current main container's finish time
must be known. The check must fall between that finish and the start of
capture and be at most 15 minutes old when capture finishes. A mismatch,
stale assertion or missing required timestamp rejects the capture. To
preserve the Kubernetes evidence alone, omit the option. Offline review
keeps the original assertion and time separately. It never queries the
dataset or certifies that a previous result still holds.

## Python and MCP

```python
from spark_on_k8s.evidence import capture_run, compare_runs, load_bundle, review_run
from spark_on_k8s.utils.run import RunHandle

run = RunHandle.from_receipt("second-receipt.json")
second = capture_run(run, "investigation/fresh.json")
first = load_bundle("investigation/first.json")
summary = review_run(second)
comparison = compare_runs(first, second)
```

With a matching core and the [local MCP adapter](agents.md), select both
files at startup. Preview the projection before exposing it to an agent.

```bash
spark-on-k8s-mcp --before-bundle investigation/first.json \
  --after-bundle investigation/second.json --preview
```

Remove `--preview` to serve `compare_spark_runs` over stdio. The tool takes
no arguments and cannot choose paths or refresh the snapshots.
