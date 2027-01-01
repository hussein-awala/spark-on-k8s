# Automation and run identities

These features describe the current source. For shell scripts and CI, use
`--output json` instead of parsing human-readable progress messages.

## Submit and observe a run

```bash
spark-on-k8s app submit \
  --namespace spark \
  --image registry.example.com/team/job:version \
  --path local:///opt/spark/work-dir/job.py \
  --name daily-report \
  --wait --timeout 900 --output json > result.json
```

The command writes one JSON document to stdout. Progress and driver logs go to
stderr in JSON mode, so `--logs --output json > result.json 2> driver.log` keeps
both streams separate. `--logs` waits for a terminal application state after the
log stream ends; end-of-stream alone does not prove that a job succeeded.

A successful waiting submission has this shape:

```json
{
  "schema_version": 1,
  "operation": "submit",
  "namespace": "spark",
  "submission_phase": "resources_created",
  "error": null,
  "run": {
    "namespace": "spark",
    "app_id": "daily-report-20261107120000",
    "driver_pod": "daily-report-20261107120000-driver",
    "driver_uid": "5bdceeb0-7fa8-4f72-823b-80f26e6195c4"
  },
  "status": "Succeeded"
}
```

With no waiter flags, `app submit` uses `SPARK_ON_K8S_APP_WAITER` (default
`no_wait`). Use `--wait` to wait without streaming even when the setting is
`log`. Passing `--logs` always streams and waits, including when both flags
are present.

In `no_wait` mode, exit code 0 means the application resources were submitted,
and `status` is `null`. The workload can still fail.
The receipt identifies the actual generated application ID and driver pod.
It is retained in runtime error output if submission succeeded before waiting
failed, timed out, or was interrupted. An error during resource creation can leave partial resources. The client records
a confirmed driver UID immediately after receiving its creation response. Results
include `submission_phase` (`preparing`, `creating_resources`, `driver_created`,
`resources_created`) so a later owner-reference or Service failure can still return
the known driver identity. If creation itself has an ambiguous transport result,
no confirmed receipt is invented. Inspect the cluster before retrying.

When Kubernetes returns a driver UID at creation, waiting submissions in the
CLI and SDK check that UID on every status poll and before each log connection.
If the name now refers to another pod, the CLI keeps the original receipt,
reports `not_found` with `status: null` and exits 4. The SDK raises
`SparkAppDeletedError`. The original outcome remains unknown. Kubernetes
addresses streaming log requests by name, so replacement between the check
and the request remains possible.

If a ConfigMap request fails before the client requests a driver Pod, the client
rolls back earlier Secret and ConfigMap creations from that submission. It uses
the confirmed creation UIDs as deletion preconditions. A ConfigMap whose response
was lost may still exist. Once the client requests the driver, it rolls back only
on a definitive rejection (a 4xx response other than 408). Server errors, timeouts
and interruptions during driver creation leave the resources in place because
the driver may exist.

`--timeout` takes positive, finite seconds and requires a wait or log waiter on
submission. It limits observation after submission, including a running job and
a quiet log stream. It does not bound initial resource creation or an external
Kubernetes credential plugin. The default is unlimited observation. The existing
`SPARK_ON_K8S_STARTUP_TIMEOUT` remains a separate limit for a pending driver.
It also applies when you run `app wait` or `app logs` on an existing application.
Both commands exit with code 5 if startup times out. Set the value to `0` to
disable this limit.
Neither timeout nor interruption automatically kills or deletes the application.
The deadline is checked before each status or log request and each poll sleep. A
status returned by a request that started within the budget is reported: a final
`Succeeded` or `Failed` read at the deadline exits 0 or 3, not 5. A timeout result
has `status: null`.

To observe a previously submitted application:

```bash
spark-on-k8s app wait --namespace spark --app-id "$APP_ID" \
  --timeout 900 --output json
spark-on-k8s app status --namespace spark --app-id "$APP_ID" --output json
spark-on-k8s apps list --namespace spark --output json
```

Both `app status` and `app wait` look up the driver by application ID. They ignore
executor pods with that ID. If multiple drivers match, the command returns
`operation_error` (exit code 1) and leaves the outcome unknown.

A `status` or `wait` document contains `schema_version`, `operation`, `namespace`,
`app_id`, `status`, and `error`. A list document contains the same common fields
plus `items`, an array of `{ "app_id": "...", "namespace": "..." }` objects;
it does not contain `app_id` or `status` at the top level. On a list error,
`items` is `null`. Listing does not make a status request for each application.

Runtime errors use `error: { "code": "...", "message": "..." }` with codes
`api_error`, `operation_error`, `not_found`, `timeout`, or `interrupted`. A driver
that disappears while it is watched is `not_found` (exit code 4) with `status: null`:
its outcome is unknown, not finished. The SDK raises `SparkAppDeletedError` from
`wait_for_app` in that case.
JSON error messages exclude Kubernetes response bodies. Receipts do not contain submitted
configuration or secrets. Driver logs remain application-controlled data and may
contain sensitive information. Consumers should check `schema_version`, tolerate
additional fields, and avoid depending on object-key order or human messages.

Some results also contain `warnings`, an array of `{ "code": "...", "message": "..." }`
advisories. `connect check` and `connect server wait` use the `version_skew` code
when the Spark Connect client and server differ in major or minor version (see
[client and server versions](spark_connect.md#client-and-server-versions)). A warning
never changes `error` or the exit code; text output prints it on stderr. Tolerate
unknown warning codes, and test the array explicitly if a script must fail on one.
CLI argument errors are reported by Click on stderr before execution and do not
produce a JSON document. `--help` remains human-readable.

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Submission accepted, successful query, or waiting workload succeeded |
| `1` | Operation, configuration, or Kubernetes API failure |
| `2` | Invalid CLI arguments or options |
| `3` | Waiting workload ended in `Failed` |
| `4` | Requested application or Kubernetes resource was not found |
| `5` | Observation, startup, or transport timeout |
| `6` | Waiting workload outcome is unknown; success was not established |
| `130` | User interruption |

Workload outcome codes apply to `run wait`, `app wait` and `app submit --wait` / `--logs`.
Both `run status` and `app status` return 0 when the query succeeds, even if the reported status is
`Failed`. `app logs` remains a standalone streaming command; follow it with
`app wait` when a script needs the workload result.

Shells configured with `set -e` stop on a failed workload. To retain and inspect
failure output, explicitly capture the exit code:

```bash
exit_code=0
spark-on-k8s app wait -n spark --app-id "$APP_ID" --output json \
  > result.json || exit_code=$?
cat result.json
exit "$exit_code"
```

## Python run handles

Existing callers can continue using `submit_app(...)`, which returns the driver
pod name as a string. `submit_run(...)` accepts the same arguments and returns an
immutable `RunHandle` with `namespace`, `app_id`, `driver_pod`, and `driver_uid` fields:

```python
from spark_on_k8s.client import SparkOnK8S

client = SparkOnK8S()
run = client.submit_run(
    namespace="spark",
    image="registry.example.com/team/job:version",
    app_path="local:///opt/spark/work-dir/job.py",
    app_name="daily-report",
    app_waiter="no_wait",
)
run.save_receipt("run.json")
status = client.run_status(run, timeout=5)
print(status.value)
```

`run_status` reads one Pod by name and checks its namespace, name, UID,
application ID and driver role before reporting its phase. It needs only
`get` access to that Pod. The Kubernetes request timeout defaults to 10 seconds.
The result is a `SparkAppStatus` of `Pending`, `Running`, `Succeeded`, `Failed`
or `Unknown`. A missing or unrecognized phase on a verified driver yields
`Unknown`.

A handle without a UID or a replacement Pod with the same name raises
`ValueError`. Kubernetes errors such as 404 (missing) and 403 (denied) and
transport timeouts propagate to the caller. None establishes a final outcome.

To wait, fetch a log tail or investigate a failure in another process, load
the receipt and connect to the same cluster. The SDK reads and writes the
same [version 1 receipt](#observe-a-saved-run) as the CLI. You can also load a
receipt downloaded from the console.

`save_receipt` requires a driver UID and an existing parent directory. It
publishes a private file atomically and raises `FileExistsError` if the path
already exists. Both methods accept a string or `pathlib.Path`. Loading is
local and rejects duplicate JSON keys and files larger than 64 KiB. For an
in-memory identity, use `RunHandle(**run.to_dict())`.

```python
from spark_on_k8s.utils.run import RunHandle
from spark_on_k8s.utils.spark_app_status import SparkAppStatus

saved = RunHandle.from_receipt("run.json")
outcome = client.wait_run(saved, timeout=900, poll_interval=5)
if outcome is SparkAppStatus.Failed:
    report = client.diagnose_run(saved)
    tail = client.run_logs(saved, tail_lines=50)
```

`wait_run` checks the driver identity at every poll and returns only
`Succeeded` or `Failed`. It keeps polling through `Unknown`. The defaults
are a 300-second budget and a 2-second poll interval. Each read has at most
10 seconds within that budget. After five consecutive transport errors,
429 responses or server errors, the last error propagates. Missing or denied
reads and identity mismatches raise immediately. Expiry raises `TimeoutError`
and leaves the application running.

`run_logs` needs additional `get` access to `pods/log`. It returns an unredacted
UTF-8 text snapshot with invalid bytes replaced. Treat it as sensitive.
Choose 1–1,000 lines (default 100). A tail over 1 MiB raises `ValueError`.
Kubernetes addresses logs by Pod name, so the client checks the UID before
and after reading and discards the tail if either check fails. The checks
and log read share a timeout of 10 seconds by default.

`diagnose_run` uses the verified Pod to collect [diagnostics](diagnostics.md).
Check `report.incomplete` before drawing conclusions from missing evidence.

Both submission methods update `last_submitted_run`
and the existing `last_submitted_app_id`. A later attempt clears these properties
before validation, so a failed submission cannot return a previous run's identity.
Keep the returned handle when submitting multiple runs with one client. These
per-client convenience properties are not intended for concurrent submissions.

For SDK submission with `app_waiter="wait"` or `"log"`, the optional
`wait_timeout` sets an observation budget after resource creation. Managers also
accept `timeout` on `wait_for_app` and `stream_logs`; expiration raises
`TimeoutError`. `submit_run` does not support dry runs. A handle contains no
credentials, clients, or automatic reattachment behavior.

## Save identity before waiting

Add `--receipt-file run.json` to `app submit`, `job submit`, or `sql submit`.
The parent directory must exist and the destination must be new. A private file
(mode 0600) is published atomically after submission, before log streaming or
waiting. A timeout, interruption, or observer crash does not remove it. Existing
receipts are never overwritten. Stdout still contains a single final result.

```bash
spark-on-k8s job submit job.yaml --profile production \
  --receipt-file run.json --output json > result.json
```

The file contains `schema_version` (the JSON integer `1`) and `run` with namespace,
application ID, driver name and Kubernetes UID. Pass the file directly to
[`run wait`](#observe-a-saved-run) to resume observation from another process.
Receipts contain no credentials, kubeconfig or cluster endpoint. Select the
correct cluster explicitly; a receipt is an identity, not authorization.

A known driver receipt is also saved when a later resource-creation step fails.
If receipt persistence fails too, the original submission failure remains primary
and `receipt_error` describes the storage failure. A receipt cannot recover an
unknown submission response or make data writes
idempotent. If local publication fails after submission, the command fails and
its final JSON still contains the known run. Investigate that run before retrying.

The [remote submit command](remote-submission.md) also accepts
`--receipt-file`. It checks the destination before sending the job. A
`receipt_write_error` after acceptance exits 1 and preserves the confirmed run
in the JSON result. If the server cannot supply a usable UID, check existing
runs before retrying. Normal remote submission without a receipt still works
with older servers.

## Observe a saved run

Use the version 1 receipt from submission or a matching console download. The
`run` commands read the namespace from the receipt, so no `--namespace` or
`--app-id` option is needed. Point the CLI at the same Kubernetes cluster you
used for submission. For example, set `SPARK_ON_K8S_CONFIG_FILE` and
`SPARK_ON_K8S_CONTEXT` before running these commands.

```bash
spark-on-k8s run status run.json --output json
spark-on-k8s run logs run.json --tail-lines 50
spark-on-k8s run diagnose run.json --pod-limit 10 --output json
spark-on-k8s run wait run.json --timeout 900 --poll-interval 5 --output json
```

Each command checks the recorded Pod name, namespace, UID, application ID
and driver role through the [Python run handle](#python-run-handles).
A replacement Pod fails the check (exit 1). A missing Pod returns exit 4
for these four commands. Only [`run wait-deleted`](#confirm-driver-deletion)
treats a confirmed missing Pod as success.
Timeout (exit 5) or interruption (exit 130) leaves the driver untouched.
None of these conditions identifies a final workload outcome. These commands
use their own `--timeout` in positive, finite seconds, independently of
`SPARK_ON_K8S_STARTUP_TIMEOUT`.

| Command | Default timeout | What to expect |
| --- | --- | --- |
| `run status` | 10 seconds | The current phase. A successful read exits 0 even for `Failed` or `Unknown`. |
| `run wait` | 300 seconds | Poll every 2 seconds until `Succeeded` (exit 0) or `Failed` (exit 3). Set a positive, finite `--poll-interval` in seconds to change the cadence. |
| `run wait-deleted` | 60 seconds | Poll every second until the named driver is absent. Any replacement fails the identity check. |
| `run logs` | 10 seconds | A one-time snapshot of 1–1,000 lines (default 100), with a 1 MiB cap. The UID must still match after the log read. |
| `run diagnose` | 10 seconds, maximum 30 | A [diagnostic report](diagnostics.md) for the driver and its executors. `--pod-limit` defaults to 20 (1–50) and `--event-limit` to 100 (1–200). Check `diagnosis.incomplete` before interpreting missing findings. |

In JSON mode each command returns the common fields, the saved identity in
`run`, and an `operation` of `run_status`, `run_wait`, `run_wait_deleted`, `run_logs` or
`run_diagnose`. Status and wait add `status`, diagnosis adds `diagnosis`,
and logs add the requested `tail_lines`. A failed read leaves the phase
or diagnosis null. A malformed receipt returns exit 1 with `run: null`
and an empty namespace. A nonexistent file is a usage error (exit 2).

Driver logs may contain sensitive text. In text mode the snapshot goes to
stdout. In JSON mode the snapshot goes to stderr alongside any progress
messages. Keep it separate from the machine-readable result.

To share a smaller report with an agent, use the experimental
[`run inspect`](run-inspection.md) command. Its separate JSON format omits
run identifiers and free text, including on runtime errors.

```bash
spark-on-k8s run logs run.json --output json > log-result.json 2> driver.log
```

## Link a receipt to the console

Generate a read-only link locally. Supply the deployment base URL including
any path prefix, using `--api-url` or `SPARK_ON_K8S_API_URL`.

```bash
spark-on-k8s run link run.json --api-url https://example.org/platform/spark
```

In Python, call `run.console_url("https://example.org/platform/spark")` on
a `RunHandle` with a driver UID. Both methods encode only the four run
identifiers. Treat the URL as operational metadata and share it only with
authorized readers. Use HTTPS except for local loopback testing.

Generating the link needs no cluster connection, token or browser. Opening
it uses the reader's existing access to the console, which checks the live
driver identity before showing details. A generated link alone cannot tell
you whether the driver still exists. With `--output json`, the result includes
`operation: "run_link"`, `run` and `url`. On failure the URL is null.

## Cancel the recorded run

```bash
spark-on-k8s app cancel --receipt run.json --output json
```

Cancellation rejects duplicate JSON keys and blank identity fields before
contacting Kubernetes. It reads the current pod, verifies its UID, application label and
driver role, then sends a Kubernetes UID precondition with the deletion request.
A stale receipt cannot delete a replacement pod with the same name. Older
receipts without a UID cannot use this command. `accepted: true` means the API
accepted deletion; it does not establish that executors, volumes or finalizers
have finished cleanup. `--force` requests zero grace period and still preserves
the identity checks. No timeout automatically invokes cancellation.
An unreadable or invalid receipt is a runtime failure (exit 1): the JSON result has
`run: null`, an empty `namespace` and an `operation_error`. A receipt path that does
not exist is a CLI usage error (exit 2) without a JSON document.

## Confirm driver deletion

Request cancellation and confirm driver absence in separate steps. You can
also run the second step on its own after a timeout or interruption.

```bash
spark-on-k8s app cancel --receipt run.json --timeout 10 --output json
spark-on-k8s run wait-deleted run.json --timeout 60 --poll-interval 1 --output json
```

```python
client.cancel_run(run, timeout=10)
client.wait_run_deleted(run, timeout=60, poll_interval=1)
```

For cancellation, the optional timeout shares one budget across the driver
lookup and the UID-guarded deletion request. Omitting it keeps the original
behavior with no client deadline. A timeout (exit 5) or interruption (exit
130) can occur after Kubernetes receives the request. The client does not
resubmit it. Check the original receipt before deciding whether to retry.

`run wait-deleted` and `wait_run_deleted` use only Pod `get` access. They
check the namespace, name, UID, application label and driver role on every
successful read, including terminal or terminating Pods. Only a Kubernetes
404 for that Pod within the deadline confirms absence. The CLI then exits
0 with `operation: "run_wait_deleted"` and `status: "absent"`. Python
returns `None`. This confirms neither executor cleanup nor workload success.

The wait defaults to 60 seconds with a 1-second poll interval. Each read
uses at most 10 seconds of the remaining budget. All durations must be
positive, finite seconds. Replacement Pods, denied reads and server errors
fail immediately (exit 1). Expiry raises `TimeoutError` (exit 5). On
failure, JSON `status` stays null and the wait never requests cancellation.

## Limit how long a driver can run

For a submitting client, `--timeout` and `wait_timeout` only limit observation. To stop an application that
runs too long, including one whose submitting process, CI runner or Airflow worker
was killed, set a maximum driver lifetime in whole seconds:

```bash
spark-on-k8s app submit --namespace spark \
  --image registry.example.com/team/job:version \
  --path local:///opt/spark/work-dir/job.py \
  --max-runtime 7200 --wait --output json
```

The same setting is `max_runtime` in `submit_app`/`submit_run`, `spec.max_runtime`
in [job files](jobs.md), `--max-runtime` on `sql submit` and
[`connect server create`](spark_connect_server.md), `ConnectServerConfig.max_runtime`,
`compute.max_runtime` for [managed dbt](dbt.md) and the [Airflow operators'](airflow.md)
`max_runtime` argument. It is unset by default and has no environment-variable
default. Values range from 1 to 2592000 seconds (30 days); offline plans show it.

The client sets the driver pod's `spec.activeDeadlineSeconds`; no process needs to
keep running. Kubernetes counts the deadline from the pod's `startTime`, when the
kubelet accepts the scheduled pod (image pulls count; time spent unschedulable does
not, so keep `startup_timeout` for that). When it elapses, the kubelet stops the
driver containers with the pod's termination grace period and marks the pod `Failed`
with reason `DeadlineExceeded`. The driver is not restarted. Waiting commands report
`Failed` (exit code 3), and `app diagnose` reports a `deadline_exceeded` finding.
Unlike an observation timeout, this deliberately ends the application. It is a hard
stop rather than a drain: interrupted work can leave partial output, as with any
killed run. Choose a value well above the expected duration.

On that termination signal, Spark's driver shutdown normally deletes its executor
pods (unless `spark.kubernetes.executor.deleteOnTermination=false`); an executor that
loses its driver exits. The `Failed` driver pod itself remains, with its logs and the
objects it owns: the driver Service, ConfigMaps, Secret and any retained executor
pods. They request no further CPU or memory, but stay until the driver pod is
deleted, after which Kubernetes garbage collection removes them. Delete the run with
`app cancel --receipt` or `app delete`, or use `apps prune` below. With a [driver pod template](driver_pod_templates.md),
`max_runtime` replaces the template's `activeDeadlineSeconds`; when unset, a template
value is kept.

## List drivers by phase

`apps list --status` filters by the observed driver phase. It accepts
`Pending`, `Running`, `Succeeded`, `Failed` or `Unknown`, ignoring case.
Drivers without a reported phase count as `Unknown`. By default, text output
still prints one application ID per line. Use `--details` to distinguish
drivers that share an application ID.

```bash
spark-on-k8s apps list -n spark --status Running
spark-on-k8s apps list -n spark --status Failed --details --output json
```

With `--details`, each JSON item also includes `driver_pod`, `driver_uid`,
`phase` and the pod-level `reason` (null when unreported). These fields come
from the same list response. A successful query for failed drivers exits zero.

Both `apps list` and `apps prune` request up to 200 driver pods per Kubernetes
page. A failed or expired page, repeated continuation token, resource version
change or namespace mismatch aborts the selection. No partial list is printed
and `apps prune --delete` sends no deletion requests until selection completes.

## Prune finished or orphaned drivers

`apps prune` finds drivers submitted by spark-on-k8s in one namespace. It only
reports them unless you add `--delete`:

```bash
spark-on-k8s apps prune --namespace spark --older-than 86400 --output json
spark-on-k8s apps prune --namespace spark --older-than 86400 --delete --output json
```

A driver is selected only when it has the `spark-role=driver` and `spark-app-id`
labels and the pod name that this client derives from that application ID. This
covers drivers created by the SDK, CLI, remote API, Airflow operators, Connect server
helper and dbt adapter. Pods from other launchers, or that merely copy the labels,
are counted as `unverified` and never deleted. By default, only terminal (`Succeeded`
or `Failed`) drivers are selected, including those stopped by `max_runtime`.
`--older-than SECONDS` (default 0) sets a minimum age since pod creation, as shown by
`kubectl get pods`, not since completion. `--include-active` also selects `Pending`,
`Running` and `Unknown` drivers, and deleting them stops those applications; it
requires a positive `--older-than`. Pods already being deleted are skipped.

With `--delete`, each selected driver is checked and deleted like `app cancel`: the
current pod must still have the listed UID, application label and driver role, and
the request carries a UID precondition with foreground propagation. Kubernetes then
garbage-collects the executors, Services, ConfigMaps and Secret that the driver
owns. An accepted request is not completed cleanup. Objects that were never owned
by a driver, such as a Secret left by a submission interrupted before its driver
existed, are not selected; the command does not list or read Secrets. It needs
`list`, `get` and `delete` access to pods in the namespace. This is a one-time
command, not a controller. Python callers can use the same steps through
`SparkAppManager.find_prunable_drivers(...)` and `delete_prunable_driver(...)`.

The JSON document adds `dry_run`, `criteria` (`older_than`, `include_active`),
`items` and `excluded` to the common fields. Each item contains `app_id`,
`driver_pod`, `driver_uid`, `phase`, the pod's `reason` (for example
`DeadlineExceeded`) or `null`, `created_at`, `age_seconds`, `action` and `error`.
`action` is `would_delete` without `--delete`, otherwise `deletion_requested`,
`absent` (already gone), `replaced` (another pod now has that name; not deleted) or
`failed` with an item `error`. `excluded` counts other matching pods as `active`,
`recent`, `deleting` or `unverified`. If listing fails, `items` is `null`. If some
deletions fail, the remaining requests are still sent and the command exits 1 with
an `operation_error`; an interruption exits 130 and reports the requests made so far.

## Contract coverage and lifecycle ownership

| Command family | Structured success | Structured runtime failures | Completion meaning |
| --- | --- | --- | --- |
| app submit/wait, job submit, sql submit | `--output json` | Versioned result after CLI parsing | Inspect terminal `status`; detached submit means accepted |
| run link | `--output json` | Versioned result with the saved identity and URL | Offline link generation |
| run status, wait, wait-deleted, logs, diagnose | `--output json` | Versioned result with the saved identity when available | Only `run wait` reports the workload outcome via its exit code |
| app status, apps list, app cancel | `--output json` | Versioned result | Query/deletion request succeeded, not data correctness |
| apps prune | `--output json` | Versioned result with per-driver errors | Selection only, or deletion requests accepted; not completed cleanup |
| job validate | `--output json`, per-profile results | Versioned result; `error` repeats the first failing profile's error | Offline validation only |
| job plan | `--output json` | Load/build errors remain Click text | Redacted preview, no reservation |
| job assess-operator | `--output json` | Versioned result for unreadable input or draft write errors | Offline field accounting; unsupported fields still exit 0 ([migration](spark-operator-migration.md)) |
| [app diagnose, run diagnose](diagnostics.md#export-a-summary-from-the-cli-or-python) | `--output redacted-json` | No report on failure, errors on stderr | Standalone counts and categories without the run identity |
| app diagnose, doctor | `--output json` report | Click text error, exit 1 (including a missing application) | Observed evidence, not a health certification |
| connect check, connect server | `--output json` | Versioned result | Tiny query succeeded on existing server; server requests accepted; `server list` is a label-based observation |
| [connect server wait-deleted](spark_connect_server.md#confirm-resource-removal) | `--output json` | Versioned result with the last complete observation on timeout | Kubernetes reported the recorded driver and both Services absent in one poll |
| remote plan/submit | JSON by default | Versioned result, with the run on receipt write failure | Plan admitted or submission accepted. Check workload completion separately. |
| legacy kill/delete/log commands | Text | Text | Signal/deletion request or log observation |

CLI usage errors still follow Click's text/exit-code contract. Do not assume every
JSON-capable command serializes every failure.

## API error responses

Every JSON error from the REST API, including framework routing (`404`, `405`) and
request-validation (`422`) errors, uses the envelope of the remote `/jobs/v1` contract:

```json
{"schema_version": 1, "error": {"code": "not_found", "message": "Not Found"}}
```

Branch on the HTTP status and `error.code`; `message` is for people. Routes that know
the cause return a specific code, such as `history_not_configured`,
`application_not_found` or `policy_denied`. When Kubernetes refuses an application
identifier for stop or delete, or a `continue_from` token for listing, the API returns
400 `invalid_request` and changed nothing. A remote upload whose client disconnects
before the document arrives is recorded as 400 `client_disconnected`. Other errors use a code derived from the
status: `invalid_request` (400, 422), `unauthorized`, `forbidden`, `not_found`,
`method_not_allowed`, `request_timeout`, `conflict`, `not_configured` (412),
`body_too_large`, `invalid_content_type`, `too_many_requests`,
`upstream_unavailable` (502), `unavailable` (503) and `upstream_timeout` (504). An
unexpected failure returns `500` with `internal_error` and a reference that also
appears in the server log; its details are never returned. Kubernetes errors from
the Spark UI proxy still render an HTML error page, and the Airflow task tab, which
runs inside Airflow's web server, follows Airflow's own error format.

`SparkJob` is loaded by a client; it is not a Kubernetes custom resource or a
reconciled controller. The caller submits and decides whether to observe or retry.
Kubernetes runs the created workload after the client exits. Airflow owns scheduling
and task retry policy when its operator is used. SDK/CLI observation timeouts retain
the application; Airflow startup timeouts deliberately delete it, and an elapsed
`max_runtime` deliberately stops its driver.

`app kill` and the API's stop action wait up to ten seconds after connecting for
Kubernetes to confirm that the command succeeded. If the connection closes or
the deadline expires without confirmation, the driver might still have received
the signal. Check its status before trying again. Even a confirmed signal does
not establish that a streaming job drained or finished its checkpoint.

Disable caching for workflow submission steps. Reusing a cached receipt does not
establish that this workflow executed the data job. Observe the same run before
starting downstream consumers; retrying observation and resubmitting are different
actions. Use one active submission per `SparkOnK8S` instance: the compatibility
`last_submitted_*` attributes are mutable and shared-instance concurrent submission
is not supported. Persist the returned immutable run handle per operation.
