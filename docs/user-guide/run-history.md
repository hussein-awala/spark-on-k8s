# Run history, readiness and metrics

The optional run recorder keeps a small operational history after Kubernetes driver pods disappear.
It is separate from Spark History Server: it stores metadata, not Spark event logs, stages, executors'
logs or replayable job definitions. The console's **Recorded runs** page lets you search across all
retained runs in a namespace. It is read-only and does not offer kill, delete or replay controls for
retained records.

History is disabled by default. When disabled, the application creates no database or background
collector, and `/runs/v1` and `/webserver/runs` return 404.

## Enable persistent metadata

Provision a writable directory on a local or block-backed persistent filesystem.
Include every recorder namespace in the API's scope. By default the API serves only
its current namespace, so this two-namespace example sets both lists explicitly.

```bash
export SPARK_ON_K8S_API_NAMESPACES=analytics,batch
export SPARK_ON_K8S_RUN_HISTORY_ENABLED=true
export SPARK_ON_K8S_RUN_HISTORY_PATH=/var/lib/spark-on-k8s/runs.sqlite3
export SPARK_ON_K8S_RUN_HISTORY_NAMESPACES=analytics,batch
spark-on-k8s api start
```

The published API image runs as user and group `10001` and provides `/var/lib/spark-on-k8s` owned by
them. A volume mounted there must be writable by that user or group.

The API service account needs permission to list pods in each configured namespace. Wildcards are not
accepted; at most twenty namespaces can be configured. The recorder only requests pods labeled
`spark-role=driver` and uses the server's existing Kubernetes credentials.

Use one API pod with persistent block storage. Multiple API worker processes in that pod can share
one SQLite file: a database lease elects a collector, and a transaction checks its owner, generation
and expiry before committing. A stale worker cannot overwrite a newer worker's snapshot. Worker
shutdown cancels pending requests and releases the lease. After a crash, another worker can take over
once the lease expires.

SQLite WAL requires reliable local filesystem locking. **Do not use NFS, SMB or a database file copied
independently to multiple replicas.** This feature is intended for a small deployment, not distributed
HA storage. Back up the database with SQLite's backup facility or during a clean shutdown; copying
only the main file while WAL writes are active can omit committed records. Keep the directory private
to the API process and back up the database according to your operational needs.

The store initializes schema version 1 transactionally and refuses an unknown future version. A
version 1 database without the nullable collection failure-category column gains it on startup.
The store upgrades the namespace index for ordered pagination and adds indexes for retention and
present drivers. The recorder can then check for disappearances without revisiting every missing
driver and prune old runs without sorting the entire history. Allow extra disk space for the
indexes and time for their one-time build on larger databases.
Configuration objects and credential source fields are not collected into the database. A missing/unwritable directory or an
invalid configuration prevents recorder startup; the API does not silently fall back to ephemeral
storage.

## What is recorded

Each run is keyed by its Kubernetes pod UID. Reusing a pod name or Spark application ID creates a
separate record instead of overwriting the old run. Retained fields are:

- UID, namespace, application ID/name and driver pod name;
- driver image, Spark version and Kubernetes creation time;
- first and last observation times, last observed pod phase, and the time the pod was first absent.

Raw pod specifications, annotations, arguments, environment variables, SQL and logs are
not selected for storage. Names, image references and other retained identifiers are workload-controlled
and can themselves contain sensitive data; the fixed field list is not a content redaction guarantee. The collector selects the designated driver container when a pod also has sidecars.

Disappearance is independent of status. A running pod that disappears remains recorded as last seen
`Running`, with a disappearance time; disappearance does **not** imply failure or success. Previously
observed `Succeeded` and `Failed` phases remain terminal. A pod with the same UID that reappears clears
its disappearance marker. The recorder cannot recover pods created and deleted entirely between polls,
statuses it never observed, or runs that predate its first successful scan.

A namespace snapshot commits only after every Kubernetes page succeeds. Authentication failures,
expired/repeated cursors, page limits, malformed metadata, cancellation or timeouts do not mark unseen
pods missing and do not publish partial results. Other namespaces can still be collected while time
remains in the overall budget. The starting namespace rotates between cycles so one slow namespace
cannot continually prevent later namespaces from being collected.

Observation intervals are not execution duration or utilization. Retained status counts include
missing runs and are affected by polling and retention; they are not a success-rate denominator,
a cost report, lineage completion or a compliance audit trail.

## Bounds and retention

All settings below are optional environment variables with the `SPARK_ON_K8S_RUN_HISTORY_` prefix.

| Suffix | Default | Meaning |
| --- | ---: | --- |
| `INTERVAL` | 30 | Seconds between collection cycles, 5–3600. |
| `TIMEOUT` | 15 | Overall Kubernetes collection budget in seconds, 1–300. |
| `REQUEST_TIMEOUT` | 5 | Timeout per Kubernetes request in seconds, 1–30; the overall budget can interrupt it sooner. |
| `PAGE_SIZE` | 200 | Pods requested per page, 1–500. |
| `MAX_PAGES` | 20 | Maximum pages per namespace, 1–100. |
| `RETENTION_DAYS` | 30 | Delete records not observed for this many days, 1–3650. |
| `MAX_ROWS` | 10000 | Maximum retained records across namespaces, 1–1000000. |

SQLite lock waits are bounded to two seconds per transaction. The lease includes the collection budget,
poll interval and a safety margin. No new namespace scan starts after the collection budget expires.
Retention is enforced after both successful collections and recorded failures. After expired records
are removed, the row limit evicts runs by oldest last observation, breaking ties by oldest first
observation and then lowest UID. A small limit can discard useful
history, including records for still-present pods. SQLite reuses freed pages, so deleting rows need not
shrink the database file immediately. Logical retention is not physical erasure and does not expire
independent backups. Define backup access and expiry separately.

Restart API workers to change these settings. Increasing page limits may increase memory use and cluster
API traffic; use namespaces and quotas that match the deployment's scale.

## Find recorded runs

Choose **Last status** and **Pod observation** to narrow the list immediately. Enter part of an
application ID or name, set either or both **First seen** dates, then select **Search** or press
Enter in the search box. Both dates are inclusive. The console displays recorded times in UTC.

For a record with an application ID and a pod still present at the last
collection, open its details and choose **Check live driver**. The
[read-only run page](getting_started.md#follow-one-run) checks the current pod
against the recorded UID. It cannot change a driver or revive an old run.
The record stays available if that check fails.
A run first recorded before the start date is excluded even if it was still running that day.
**Reset filters** clears the search, dates, status and observation filters within the current namespace.

To compare two snapshots, choose **Pin** on one run and **Compare** on another.
For example, pin a successful run, filter for failures, and select a later run to
check for a change in Spark version or driver image. **Differences only** hides
matching fields. The two pod UIDs identify the runs even when their names match.
The pinned snapshot stays in the page while you search or load more results.
**Clear pin**, **Refresh** or switching namespaces clears it. Comparison uses
recorded metadata only. The first and last observations depend on polling and
cannot establish how long the job ran.

The server filters retained metadata before pagination. A text search can scan the matching
namespace and date range, so narrow the dates for large histories. No Kubernetes request is needed.

## Read-only HTTP API

`GET /runs/v1/config` returns enabled namespaces, retention settings and the
[collection status](#collection-status-and-logs) of each namespace. `GET /runs/v1` returns
`{schema_version: 1, items: [...], next_cursor: string | null}`. Each item contains:

```json
{
  "uid": "6fb31548-331f-4c94-bb51-b0af6b8cd263",
  "namespace": "analytics",
  "app_id": "daily-report",
  "name": "Daily report",
  "driver_pod": "daily-report-driver",
  "image": "registry.example.com/jobs/report:approved",
  "spark_version": "4.0.5",
  "status": "Succeeded",
  "created_at": "2026-11-07T12:00:00Z",
  "first_seen": "2026-11-07T12:00:15Z",
  "last_seen": "2026-11-07T12:04:15Z",
  "disappeared_at": "2026-11-07T12:04:45Z"
}
```

Creation time, image, Spark version and application ID can be null. Disappearance time is null for a
present pod. Combine any of the following query parameters.

| Parameter | Meaning |
| --- | --- |
| `namespace` | One recorded namespace. Required with `uid`. Otherwise omit to include all configured namespaces. |
| `uid` | Exact, case-sensitive Kubernetes driver pod UID. Use 1–128 printable ASCII characters without spaces or commas. Supply `namespace` and `uid` once each. |
| `q` | Literal substring of application ID or name, up to 256 characters. Surrounding whitespace is trimmed and ASCII letter case is ignored. `%` and `_` are literal characters. |
| `from`, `to` | Inclusive UTC calendar dates in `YYYY-MM-DD` format for `first_seen`. Omit either for an open-ended range. Invalid or reversed dates return HTTP 422. |
| `status` | Last observed phase, one of `Pending`, `Running`, `Succeeded`, `Failed`, `Unknown`. |
| `presence` | `all` (default), `present` or `missing`. |
| `limit` | Page size from 1 to 200, default 50. |

For example, find missing drivers with “report” in their application ID or name, first recorded in
November and last seen running.

```http
GET /runs/v1?namespace=analytics&q=report&from=2026-11-01&to=2026-11-30&status=Running&presence=missing
```

Pass `next_cursor` back as `cursor` with the same filters. Changing a filter requires starting a new
search without a cursor, otherwise the API returns HTTP 400.
Ordering uses immutable first-observed time and UID, so updating an existing run
does not move it between pages. Retention may remove rows between requests. Only currently configured
namespaces are exposed, even if the database contains older records from another namespace.

In [remote mode](remote-submission.md), history and metrics use the same operator bearer authorization
as other API routes. The recorder does not introduce tenant-specific permissions.

### Look up a saved run after cleanup

If [live inspection](automation.md#observe-a-saved-run) is unavailable, use the recorder for the
original cluster. Pass the receipt's `run.namespace` and `run.driver_uid` as URL-encoded query
parameters. For the example above, request both the collection state and the recorded attempt.

```http
GET /runs/v1/config
GET /runs/v1?namespace=analytics&uid=6fb31548-331f-4c94-bb51-b0af6b8cd263
```

An exact lookup returns zero or one item with `next_cursor: null`. A cursor returns HTTP 400.
Omitting the namespace returns HTTP 422. A namespace outside the recorder's scope returns HTTP 403.
Leave off other filters when investigating an attempt because they can hide a matching row.

For agents and scripts, verify the response before reporting an outcome.

1. Require one matching namespace and UID. Older servers may ignore `uid`, so reject a paged
   response or an unexpected identity. Never substitute another driver with the same name or app ID.
2. Read `fresh` and `last_success` for that namespace in `/runs/v1/config`. Report the row's
   `last_seen` separately. A fresh collector can still miss a short-lived run.
3. Keep the live lookup error separate from the last recorded phase. An empty result, disabled
   recorder or failed read leaves the outcome unknown. A driver last seen `Running` with a
   `disappeared_at` timestamp was absent at a later scan. Its final outcome is still unknown.
   A recorded `Succeeded` or `Failed` describes the driver. Check data writes independently before
   considering a retry.

To compare attempts, look up each receipt separately. A changed image or Spark version can suggest
what to investigate. The recorder cannot establish the cause of a failure, resource pressure or
execution time. Share only the necessary differences with an agent. Names and image references
can contain sensitive information.

## Health and Prometheus

`/health` remains a lightweight liveness probe. `GET` and `HEAD /ready` check actual pod-list access in
the configured namespaces, with a five-second overall deadline. Without history, readiness checks the
API's default namespace and fails when that listing fails.

With history, readiness also requires an initialized, readable recorder database. A namespace is
*fresh* when its last successful snapshot is within the freshness window: twice the poll interval plus
the collection timeout and ten seconds (85 seconds with the defaults). Set
`SPARK_ON_K8S_RUN_HISTORY_READINESS` to choose how stale namespaces affect readiness:

| Mode | `/ready` result |
| --- | --- |
| `degraded` (default) | 503 when the database is unavailable, pod listing fails in every configured namespace, or no namespace is fresh. Otherwise 200, reporting `degraded` while any namespace is stale. |
| `strict` | 503 unless pod listing succeeds and collection is fresh in every configured namespace. |

In `degraded` mode, one namespace that the recorder cannot collect, for example because its pod-list
permission was removed, the Kubernetes API throttles it, or it exceeds the page limit, no longer
removes the API from its Service. Submissions, application views and the other namespaces keep
working while the stale namespace is reported in logs, metrics and the console. A pod-list failure in
only some namespaces is tolerated until it makes their collection stale. With one configured namespace,
both modes behave the same. After startup, readiness is 503 until a snapshot succeeds in at least one
namespace (`degraded`) or in every namespace (`strict`). Use `strict` when the API should receive
traffic only while history is current for every namespace.

Both probes remain accessible without a bearer in remote mode, so their bodies are limited to
`{"status":"ready"}`, `{"status":"degraded"}` (both 200) or `{"status":"not_ready"}` (503). They do not
expose namespace, database or credential errors; the authorized configuration endpoint and logs below
identify stale namespaces. Failed readiness removes the pod from service traffic; liveness does not
restart it merely because Kubernetes is temporarily unavailable.

### Collection status and logs

`GET /runs/v1/config` also returns `readiness`, `freshness_seconds` and one `collection` entry for each
configured namespace:

```json
{
  "namespace": "batch",
  "fresh": false,
  "last_success": "2026-11-07T12:00:15Z",
  "last_attempt": "2026-11-07T12:09:45Z",
  "last_error": "forbidden"
}
```

`last_success` is null before the first successful collection and `last_attempt` before the first
attempt. `last_error` is null after a successful collection; otherwise it is a fixed category of the
latest failure: `unauthorized`,
`forbidden`, `not_found`, `throttled`, `server_error`, `api_error` (another Kubernetes status),
`timeout`, `connection`, `pagination` (an expired or repeated continuation token), `page_limit` (more
driver pods than `PAGE_SIZE` × `MAX_PAGES`), `invalid_metadata`, `store` or `unexpected`. Kubernetes
and database error messages are never stored, returned or logged. The console's **Recorded runs** page
shows a notice when the selected namespace is stale. Opened for a namespace that is not recorded, it
shows the first recorded namespace instead.

The worker that holds the collection lease logs a warning when a namespace becomes stale, with the age
of its last success and its last error category, and an info line when it is fresh again. The category
is `not_attempted` when the collection budget expired before the namespace was reached. Each API worker
also logs its own readiness changes with their reason, including the not-ready state it observes
before the first snapshot after startup. These lines are written once per transition, not on every
probe or collection:

```text
WARNING:  Run-history collection for namespace batch is stale: last success 412s ago; last error: forbidden
WARNING:  API is ready but degraded: run-history collection is stale in batch (last error: forbidden)
INFO:     Run-history collection for namespace batch is fresh again
INFO:     API readiness recovered
```

`spark-on-k8s api start` writes these records with the server's log format and `--log-level`
(`SPARK_ON_K8S_API_LOG_LEVEL`). The `warning` level omits the recovery lines.

### Prometheus metrics

Set `SPARK_ON_K8S_METRICS_ENABLED=true` to expose `/metrics` in Prometheus text format. It remains protected
by the remote operator bearer when remote mode is enabled. Configure the scraper's authorization
through its secret mechanism; do not place a token in a scrape URL. The endpoint also serves the API's
[operation counters](operations.md#operation-metrics). Run-history metrics include:

- `spark_on_k8s_history_enabled`;
- `spark_on_k8s_runs_recorded{namespace,status}`;
- `spark_on_k8s_collection_successes_total{namespace}` and `spark_on_k8s_collection_failures_total{namespace}`;
- `spark_on_k8s_collection_age_seconds{namespace}` (`-1` before any successful collection);
- `spark_on_k8s_collection_stale{namespace}` (`1` when the namespace has no successful collection within
  the freshness window, including before its first collection; otherwise `0`).

Labels contain only configured namespaces and five bounded status values. No application IDs, pod
names, images or exception text appear in metric labels. Counters persist with the SQLite database.
For example, alert on `spark_on_k8s_collection_stale == 1` to find a stale namespace while the
`degraded` readiness mode keeps the API in service.

## Helm configuration

The chart uses `/health` and `/ready` for liveness and readiness. To enable history, provision an existing
ReadWriteOnce block-backed claim and allow the API's filesystem user to write it:

```yaml
replicaCount: 1
autoscaling:
  enabled: false
namespaces: analytics,batch
runHistory:
  enabled: true
  namespaces: [analytics, batch]
  existingClaim: spark-run-metadata
  intervalSeconds: 30
  retentionDays: 30
  maxRows: 10000
metrics:
  enabled: true
```

The database is mounted at `/var/lib/spark-on-k8s/runs.sqlite3`. The chart requires a claim and explicit
namespaces, rejects multiple replicas/autoscaling, and uses a `Recreate` rollout so two API pods do not
compete for the claim. Its default `fsGroup: 10001` gives the non-root API write access on volume types
that support `fsGroup`; see [non-root deployment](chart-deployments.md#run-the-api-as-a-non-root-user)
for a claim written by an earlier root process. Existing environment overrides remain supported. Make
sure history namespaces also have the pod-list permissions configured by `namespaces` or an externally
managed service account. To require every history namespace to be fresh for readiness, set the mode
through `env`:

```yaml
env:
  - name: SPARK_ON_K8S_RUN_HISTORY_READINESS
    value: strict
```

The separately configured `sparkHistory` chart section still refers to Spark History Server event logs.
