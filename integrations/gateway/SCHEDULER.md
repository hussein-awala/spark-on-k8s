# Distributed Spark batch scheduler

Use this opt-in service for immediate, delayed and recurring batch jobs on
a trusted Kubernetes cluster. The gateway authenticates HTTPS requests. Independently replicated
scheduler workers launch and observe ordinary Spark applications. Durable
job IDs, queue limits and claims live in PostgreSQL, separate from Spark
Connect reservations and the console's optional run history. The scheduler
does not depend on a Connect driver or infer write success from its state.

## Install with Helm

Follow the [gateway install guide](chart/README.md) to prepare the database,
TLS and identity Secrets. The scheduler is disabled by default. Create a
third namespace for batch compute, separate from the gateway and Connect.
Prepare its Spark driver account with executor lifecycle permissions.

```sh
kubectl create namespace spark-batch
kubectl -n spark-batch create serviceaccount spark-batch-driver
kubectl -n spark-batch create role spark-batch-driver \
  --resource=pods,services,configmaps --verb=get,list,watch,create,delete,patch,update
kubectl -n spark-batch create rolebinding spark-batch-driver \
  --role=spark-batch-driver --serviceaccount=spark-batch:spark-batch-driver
```

Set the following in `scheduler-values.yaml`. Replace the image with an
approved immutable digest containing the application. Match the named
principal and profile to your identity directory. The chart injects the
batch namespace and driver service account into the job document.

```yaml
scheduler:
  enabled: true
  replicas: 2
  namespace: spark-batch
  serviceAccount: spark-batch-driver
  policy:
    templates:
      daily:
        profile: analytics
        principals: ["analytics"]
        revision: "v1"
        job:
          apiVersion: spark-on-k8s/v1
          kind: SparkJob
          metadata: {name: daily}
          spec:
            image: example.org/approved-spark:1
            app_path: local:///opt/job.py
            max_runtime: 1800
```

Install or upgrade from the repository root with your other reviewed values.

```sh
helm upgrade --install analytics integrations/gateway/chart -n spark-gateway \
  --set-string image="${GATEWAY_IMAGE:?}" -f scheduler-values.yaml \
  --wait --wait-for-jobs --timeout 10m
```

The migration Job runs `migrate` followed by `scheduler-configure`. The
server and workers verify the active configuration at startup. The two
workers have their own service account, host and zone spread preferences
and a disruption budget. They read the database and identity Secret without
TLS private keys and expose no listeners. Their Role in the batch namespace
permits Pod creation, lookup and deletion and Service creation. Pod creation
can confer access to other accounts and mounted Secrets in that namespace.
Apply admission policies, network controls and quotas to batch workloads.
Keep gateway credentials out of compute namespaces.

## Standalone operator setup

Start with the [gateway configuration](README.md) and a profile named
`batch`. Add this top-level key beside `profiles`. Replace the image with an approved immutable digest that
contains the application. Provision the namespace and Spark service account
before publishing the template.

```json
{
  "scheduler": {
    "max_running": 4,
    "max_per_principal": 2,
    "max_queued": 128,
    "max_queued_per_principal": 32,
    "cpu_millis": 12000,
    "memory_mib": 24576,
    "templates": {
      "daily": {
        "profile": "batch",
        "principals": ["analytics"],
        "revision": "v1",
        "job": {
          "apiVersion": "spark-on-k8s/v1",
          "kind": "SparkJob",
          "metadata": {"name": "daily"},
          "spec": {
            "namespace": "spark-batch",
            "service_account": "spark",
            "image": "example.org/approved-spark:1",
            "app_path": "local:///opt/job.py",
            "max_runtime": 1800
          }
        }
      }
    }
  }
}
```

Only operators supply job documents. Review all arguments, Spark settings,
images, dependency locations and privileges. Keep credentials outside job
documents. Require a positive driver `max_runtime` in seconds, a finite
maximum executor count and a calculable SDK resource plan. Use `no_wait`,
in-cluster credentials and the effective document without overlays or
custom Pod templates.
Clients cannot supply commands, templates, cluster settings or overrides.
Changing the document or its planned resource envelope requires a new
revision. Publish revisions even when the previous image tag is mutable.

Run the migrations in order, then start or roll the service processes.
Use the gateway image with separate Kubernetes Deployments. Supply the
same settings and database to each process. Keep a single writable database
authority for the cluster.

```sh
config=/etc/gateway/config.json
spark-on-k8s-gateway migrate --config "$config"
spark-on-k8s-gateway scheduler-configure --config "$config"
# Start these roles independently
spark-on-k8s-gateway serve --config "$config"
spark-on-k8s-gateway scheduler --config "$config"
```

Grant the scheduler service account only the permissions needed for the
approved SparkJob resources, driver reads and UID-guarded driver deletion
in the approved namespaces. Mount the identity directory for grant checks.
Keep the separate Spark driver identity and executor permissions under
cluster policy. Do not grant the HTTPS replicas Kubernetes credentials.
Use namespace quotas and admission controls to enforce physical limits.
Accounting uses planned maximum requests. Admission webhooks, orphaned
executors, retained completed Pods and other workloads can affect actual use.

When scheduling is enabled, the server and scheduler init containers run
`check --wait-scheduler`. They retry for up to 45 seconds while the migration
Job creates the registry and applies the matching scheduler policy. Kubernetes
can restart the init check if the policy is still unavailable. Controllers
can continue to retire Connect drivers independently of the batch migration.

Run `scheduler-configure` for every manifest change, then roll servers and
workers. This transaction fences old admission and marks queued jobs with
removed revisions or grants as blocked. Already dispatched jobs can finish.
During rollout, a server still using the previous policy returns 503 on
new scheduler admissions. Retry with the same request ID. The shared
gateway readiness probe remains independent of batch admission.
Removing scheduler settings from one server does not stop deployed workers.
Pause workers first to disable launches. Keep inspection available until
running jobs have finished or have been reconciled.

## Submit, schedule and observe

Authenticate with the same workload bearer as the HTTPS lease API. A caller
must have both the template's profile and an explicitly listed name.
`GET /v1/templates/daily` returns the revision, maximum CPU in millicores,
memory in MiB and driver runtime. Submit `POST /v1/jobs` with JSON.

```json
{
  "request_id": "f83dca3f-31c9-450d-969b-debe545b8987",
  "template": "daily",
  "revision": "v1",
  "run_at": "2030-01-03T08:00:00Z",
  "expires_at": "2030-01-03T08:30:00Z",
  "priority": 2,
  "depends_on": []
}
```

Omit `run_at` for immediate eligibility and `expires_at` for no admission
deadline. Use timestamp strings with timezone. A running job can continue
past its dispatch deadline. Before launch, the worker verifies an active
grant for that profile. A confirmed missing or expired grant blocks the job.
If the identity directory cannot be read or validated, the worker returns
the job to the queue for a fresh grant check after three seconds. Other
eligible jobs can proceed. The original schedule and expiry still apply.
Token rotation is allowed.

Each job can depend on up to sixteen existing job IDs from the same owner
and profile. Every parent must succeed. A failed, cancelled, blocked or
unknown parent blocks its descendants.

Store the returned `id`. Repeat the identical POST after a lost response,
including after a service restart. A changed intent under the same request
ID returns 409. A saturated queue returns 429. Use bounded backoff with
the same ID. The server stores request fingerprints and terminal records
indefinitely. Monitor table growth. Removing records can break replay
protection and dependencies.

- `GET /v1/jobs` returns the newest 100 jobs for the calling identity.
- `GET /v1/jobs/{id}` returns state, times, envelope, driver UID and application ID.
- `POST /v1/jobs/{id}/cancel` cancels queued jobs immediately. A request
  during creation remains pending. For a live driver the worker verifies
  its UID and requests deletion. Completion observed before a deletion
  request wins the race. Once the worker records Kubernetes' acknowledgement,
  it keeps quota until it observes absence or a terminal phase. Even a late
  Succeeded phase then counts as cancelled and blocks dependents.
  Cancellation never rolls back a write.

## Repeat a job on a fixed interval

Submit a finite series with `POST /v1/jobs/series`. Use a fresh request ID
for each series. This example schedules seven daily starts at 08:00 UTC.

```json
{
  "request_id": "c146e7a5-8917-4e88-b174-945907326b5f",
  "template": "daily",
  "revision": "v1",
  "run_at": "2030-01-03T08:00:00Z",
  "every_seconds": 86400,
  "occurrences": 7
}
```

Provide 2 to 16 occurrences and an interval of 60 to 604800 seconds. Each
occurrence takes one queue slot immediately. The request creates all jobs
in one transaction or none. The response includes `jobs` in schedule order
with deterministic per-occurrence request IDs. Repeat the identical POST
to inspect current states or recover after a lost reply. Each job requires
its predecessor to succeed and expires for dispatch at the next interval
boundary. A missed window, failure or cancellation blocks the remaining
chain. To stop the series, cancel the earliest pending job. Scheduled times
are fixed UTC instants and do not adjust for daylight saving time.

For independent daily runs, or recurring work beyond the finite series,
have an external trigger submit one `POST /v1/jobs` per scheduled instant
with a stable request UUID per occurrence and an appropriate expiry.

## Inspect queue pressure

With the scheduler enabled, open **Batch scheduler** in the operator
console. **Refresh list** takes a new snapshot and returns to the first
page. Queue slots include future starts and jobs still dispatching. A
dispatch reserves both a queue slot and a run slot until its grant and
launch checks finish. Jobs whose start time has arrived may still wait
for dependencies, their owner's turn or resource limits.
Run slots and resource totals include dispatching, running, cancelling and
unresolved jobs. CPU and memory are planned maximum requests. They can
exceed new limits after a policy change.

An operator bearer can also read `GET /v1/operator/queue`. The default
view lists unresolved jobs. Pass `?view=active` for current dispatches,
runs and cancellations. Each page contains fleet totals and up to 50 jobs
by ID. Supply `next_after` as `after` with the same view to continue.
Each page is a new snapshot. Refresh from the start to see new arrivals.
The `since` timestamp marks dispatch for active work or loss of certainty
for unresolved work. A stale policy returns 503 during rollout.

The panel is read-only. Use the job label to investigate an unknown
outcome and follow the recovery procedure below before releasing quota.

## Scheduling and recovery

Workers take turns among eligible principals by least recent dispatch.
Within a principal, priority ranges from 0 to 9, with one extra level per
minute since eligibility by time. Only work fitting the remaining CPU,
memory and running budgets can start. Large jobs can still wait behind
smaller jobs. Queue limits count both `queued` and `dispatching` jobs,
reserving space for a deferred grant check. Each worker interleaves one
launch and one observation when both are due. Scale workers for start
throughput and polling latency.
PostgreSQL serializes short admission decisions. No transaction spans
a Kubernetes call.

A worker commits `dispatching` before making one SDK submission. A matching
receipt moves the job to `running`. If PostgreSQL becomes unavailable,
the worker retries saving the same receipt under the original 90-second
claim. Launch time consumes that budget. A lost commit reply is safe
because the committed write clears the claim. A partial receipt preserves
the known driver identity while leaving the outcome `unknown`. The chart
allows workers 105 seconds for graceful shutdown.

Other workers can reclaim expired observation claims. If a dispatch claim
expires before its worker records the outcome, the job becomes `unknown`
and the scheduler never resubmits it. Ambiguous creation, disappearance
and UID mismatch can also become `unknown`. Unresolved jobs retain quota.
Success means the recorded driver reached Succeeded before any confirmed
cancellation. Verify data publication separately.

An operator can list the 100 oldest unresolved jobs at
`GET /v1/operator/jobs/unknown`. Stop and fence the original worker,
inspect the approved namespace by label `spark-on-k8s.io/scheduler-job=<id>`,
verify receipts and all dependent resources, and establish the write
outcome independently. A missing label or temporarily failed list cannot
prove absence. After verifying cleanup, an operator can POST
`{"worker_fenced":true,"resources_absent":true}` to
`/v1/operator/jobs/{id}/reconcile`. This is a trusted human attestation.
The service records who released quota and when. The job remains
`unknown`, dependencies remain blocked and its request ID stays reserved.
Never restore a stale database while old submitters can still run.

## Verify on disposable kind

Use an installed gateway wheel, a test PostgreSQL DSN, and the Spark 4.3.0
image from the gateway CI workflow already loaded on the kind worker. The
fixture shares the gateway's disposable namespace and database schema
helpers. It races two workers, resends the original request, then uses a
fresh worker to observe completion. It checks the application output and
counts driver Pods before cleanup.

```sh
python -I integrations/gateway/tests/kind_dispatch.py \
  --context kind-gateway-ci --kubeconfig "$KUBECONFIG" \
  --image spark-gateway-test:4.3.0 --artifacts "$RUNNER_TEMP/dispatch"
```
