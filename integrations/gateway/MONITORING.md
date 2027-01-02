# Monitor Spark driver capacity and reuse

Run `spark-on-k8s-gateway migrate` before updating the service. This adds
private observation tables and PL/pgSQL triggers on PostgreSQL 14 or newer.
Use the same database, profiles and revisions on every replica. Keep the
database search path restricted to schema owners you trust.

Open the operator console over HTTPS. The capacity bar compares all drivers
holding quota with the configured total. A profile can refuse a request while
another profile has room. A full profile can still serve a compatible warm
request. Check the idle, deleting and quarantined counts before adding drivers.
Select **Estimate idle cost** to apply your own rates in a single currency.
The browser keeps rates in memory while the estimate is open.

## Scrape the fleet

Use an operator bearer credential over verified TLS for `GET /metrics`.
The same signals are available under `telemetry` in `GET /v1/overview`.
The metrics contain no identity, profile, query or resource labels. Each edge
observes the entire registry, so scrape one target per deployment or deduplicate
replicas. Every series is a gauge prefixed with `spark_gateway_`. The
`_1h` series are rolling windows measured by PostgreSQL. Read their values
directly. Applying a counter rate or summing successive samples double counts
observations.

| Signal | Interpretation |
|---|---|
| `driver_limit`, `saturated_profiles`, `idle_drivers`, `starting_leases` | Driver limits, profiles at or above their limit, parked drivers and outstanding starts. Removed profiles may still hold drivers. |
| `submissions_1h`, `busy_submissions_1h`, `startup_timeouts_1h` | Distinct admission keys first seen in the last hour, keys refused driver capacity at least once, and leases expiring before readiness. Repeating a busy request with the same key counts once, even if later granted. Rejected credentials, malformed input, client disconnects before admission, per-stream concurrency limits and session-slot rejections are outside these numbers. |
| `warm_grants_1h`, `grants_1h`, `warm_ratio_1h` | Grants on an existing application, all ready grants, and warm grants divided by **all submissions** in that cohort, including refused, failed and pending attempts. |
| `ready_p50_seconds_1h`, `ready_p95_seconds_1h` | For grants in that cohort, seconds from the first registry admission attempt to ready, including same-key capacity waits. This excludes client setup, network time before admission and SQL execution. An empty sample yields null in JSON and no Prometheus sample. |
| `retire_idle_expiry_1h`, `retire_startup_1h`, `retire_verification_1h`, `retire_drain_1h`, `retire_other_1h` | Paths into deletion. A drain can be operator- or error-initiated. Verification paths include an operator drain during verification. These count transitions, not root causes. |
| `deleting_drivers`, `quarantined_drivers`, `cleanup_retries_1h`, `cleaned_drivers_1h` | Current backlog, current quarantines, subsequent deletion attempts and verified transitions from deleting to gone. An individual cleanup may take several attempts. |
| `unconfirmed_operations_1h` | Dispatch records discarded on session or lease retirement before recording completion. Includes control calls. This cannot identify all ambiguous writes. Check run history and catalog evidence before a retry. |

## Estimate the idle tail

The registry clips each idle interval to the last hour, including still-open
intervals. `idle_driver_seconds_1h` counts elapsed driver time from verified
idle entry to reassignment or departure from idle. `idle_cpu_core_seconds_1h`
and `idle_memory_gib_seconds_1h` multiply each interval by the **driver Pod
requests at creation**, including memory overhead. Divide each resource sum
by 3600 and multiply by the corresponding hourly rate. Drivers created
before migration lack request snapshots and contribute only to elapsed
time and `idle_unpriced_seconds_1h`. The cost estimate omits those requests.

Use infrastructure billing or monitoring for actual usage and charges,
including executors, Spark startup and verification, deletion delays, storage,
service replicas and PostgreSQL. Compare separate runs with the same real
workload. An idle estimate alone cannot establish savings.

Private admission observations contain principal and request keys for
deduplication. Each active controller periodically removes up to 4096 rows
per observation table older than two hours. Monitor storage if controllers
stop or churn exceeds pruning throughput. Lease, session and replay records
are separate and remain intact. Size the database for the active window and
measure percentile query time at expected peak load.

## Inspect one driver

Expand a live driver and select **Inspect placement**. The operator-only
`GET /v1/drivers/{driver_id}/placement` takes a fresh, read-only snapshot of
the stored placement policy, runtime budget and all starting or ready lease
members. The creator shown in the fleet can differ from current users.
Reserved slots include leases awaiting expiry cleanup. Slots do not measure
active RPCs. The named detach window comes from the current matching policy.
Attached means the registry has a holder, not necessarily a live connection.
The snapshot stays fixed while the dialog is open. Close and reopen to refresh.

Treat this endpoint like the operator overview. It includes principals and
lease IDs and does not expose session names, holder credentials, backend
addresses or receipts. Keep these records out of monitoring labels.
