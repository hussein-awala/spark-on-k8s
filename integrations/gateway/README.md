# Experimental Spark Connect gateway

A separately installed service for trusted Spark SQL clients with PostgreSQL-backed reservations.
It has its own lifecycle and does not change the default dbt adapter, SDK or standalone API.

Use the [dbt setup guide](../../docs/user-guide/dbt_gateway.md) for a
client-only installation. Operators can [build the container](CONTAINER.md)
and [deploy the separate Helm chart](chart/README.md).

## Choose a workload boundary

Start with exclusive placement and one identity per workload. Keep the optional
features below disabled until the operators and data owners agree on the
trust group, load limits and failure procedure.

| Need | Operator guide | Key decision |
|---|---|---|
| A fresh driver per reservation or concurrent sessions on one driver | [Placement and lifetime](ISOLATION.md) | Choose which callers may share the JVM, service account, global state and failure domain. |
| Resume from a second process | [Named sessions](NAMED.md) | Only one holder may attach. Preserve state on the original driver for a bounded detach window. |
| Evidence before lending a driver again | [Strict handoff](HANDOFF.md) | Check complete Spark activity before the next warm run. Keep data verification independent. |
| Inspect overload and idle resources | [Monitoring](MONITORING.md) | Track refusals, admission latency, reserved slots and idle driver estimates separately. |
| Exercise a rolling upgrade | [Replicated Helm test](HA.md) | Verify credential rotation, replica drain and resource cleanup. |
| Run a batch job later or after a dependency | [Distributed scheduler](SCHEDULER.md) | Limit workloads to approved job templates in a dedicated namespace. |
| Let an agent run one approved check | [Verification runner](../mcp/agent.md) | Bind the decision to one incident, snapshot and template. Require independent evidence of the result. |

## Ownership and persistence

PostgreSQL is the single writable authority for one Kubernetes cluster. Use a
dedicated database and schema with a fixed search path. The registry commits
a creation intent before calling Kubernetes. Only one controller can claim it.
The controller saves the returned ownership receipt before waiting for a real
Spark query, verifies the namespace, Pod, Services and EndpointSlice targets,
and publishes the driver only if the claim and lease still match.

By default one reservation owns a driver at a time. Parallel workers get
separate SQL sessions. The user and team policies also allow simultaneous
reservations. Each reservation consumes its full slot budget. A failed
member drains the driver and existing peers can finish before retirement.
A warm return requires the last reservation to end, successful session
closure, no unresolved dispatches, stable idle observations and matching
ownership. Zero idle seconds disables sequential reuse. Select dedicated
placement to also prohibit simultaneous use.

All sessions on one driver share caches, global temporary views, credentials
and JVM state. Restrict sharing to one trust group. A profile caps all drivers
across principals, including pending, deleting and quarantined generations.

If creation is ambiguous, the controller never resubmits that generation.
Only a proven rejection before creation releases the slot immediately.
A delayed receipt permits cleanup only. Failed UID-checked deletes retry
after 2, 4, 8 and 16 seconds. After five attempts, quarantine holds the
slot until an operator requests another verified cleanup. Missing receipts
require a separate absence check after fencing the original submitter.
Never adopt or delete a same-name replacement. The driver's Kubernetes
runtime limit is a final backstop independent of lease renewal.

Keep terminal request and session records to reject delayed retries. Monitor
PostgreSQL size and back it up. A restored or lagging database cannot safely
authorize work on live drivers. Stop ingress and controllers and reconcile
or retire all old generations before accepting new requests after a restore.
This experimental version has no automatic tombstone pruning or cross-region
failover.

## Local development

Use a private throwaway PostgreSQL database for tests. The test role needs
permission to create schemas. Each registry test creates and removes its own.

```bash
UV_PROJECT_ENVIRONMENT="$PWD/.venv-gateway" uv sync \
  --project integrations/gateway --locked --python 3.12 --group test
# Export GATEWAY_TEST_DSN from the local test environment first.
.venv-gateway/bin/python -I -m pytest integrations/gateway/tests
```

## Start the services

Build the gateway wheel separately. Install it in the runtime image. The
`serve` process hosts two TLS listeners, gRPC on 15002 and HTTPS on 8443.
The controller uses Kubernetes credentials. The optional scheduler workers
use their own service account. Run `migrate` once before starting workers,
including on upgrade. The migration changes the live lease index and adds
membership, attachment and observation data. Use PostgreSQL 14 or newer
with permission to install PL/pgSQL triggers. The `check` command verifies
that required registry columns are readable.

For the first upgrade from single-owner drivers, freeze new admissions,
let active runs finish, drain the fleet, stop all old replicas and back up
the registry. Migrate before deploying the new binaries. Start with
exclusive placement. Verify a fresh run, cleanup and stable credentials
before enabling new policies. Change the profile revision together on all
replicas. Read the [placement upgrade procedure](ISOLATION.md#upgrade)
before rolling back. An older gateway cannot enforce a named holder.

```bash
spark-on-k8s-gateway migrate --config /etc/gateway/config.json
spark-on-k8s-gateway check --config /etc/gateway/config.json
# Start these as independent processes in the cluster.
spark-on-k8s-gateway serve --config /etc/gateway/config.json
spark-on-k8s-gateway controller --config /etc/gateway/config.json
```

A minimal configuration follows. Choose resources, a shared catalog and
warehouse appropriate to your workload. The example alone is suitable for
simple SQL checks. Every client of a profile runs as its Spark service account.
Keep unrelated trust domains in separate deployments.

```json
{
  "database_file": "/etc/gateway/secrets/database",
  "identity_file": "/etc/gateway/secrets/identities.json",
  "cert_file": "/etc/gateway/tls/tls.crt",
  "key_file": "/etc/gateway/tls/tls.key",
  "profiles": {
    "analytics": {
      "revision": "1",
      "max_drivers": 4,
      "max_sessions": 8,
      "startup_seconds": 180,
      "lease_seconds": 120,
      "idle_seconds": 300,
      "compute": {
        "namespace": "spark",
        "service_account": "spark-driver",
        "image": "apache/spark:4.3.0-scala2.13-java21-python3-ubuntu",
        "server_jar": "local:///opt/spark/jars/spark-connect_2.13-4.3.0.jar",
        "max_runtime": 3600
      }
    }
  }
}
```

Use the same profile revision on every worker and edge. Drain before changing
policy. Bump the revision whenever identity, compute, credentials, permissions,
catalog or resource settings change. A lease does not extend the driver's hard
runtime limit. Allocate enough time for startup, the run, cleanup and idle.

The database file contains a PostgreSQL DSN. Use verified TLS to a single
writable primary. Mount the identity file as a private Secret. Replace these
placeholders with distinct random bearer credentials (at least 32 printable
ASCII characters, no spaces or commas) and real expiration times with a time
zone. Generate at least 32 random bytes per credential. Never commit them.

```json
{"identities":[
  {"name":"dbt-ci","profile":"analytics","token":"<workload-secret>","expires_at":"2030-01-01T00:00:00Z"},
  {"name":"platform","operator":true,"token":"<operator-secret>","expires_at":"2030-01-01T00:00:00Z"}
]}
```

Distribute only the individual token to its client. Operators can inspect
and drain compute but cannot run Spark requests. Workloads cannot use
operator endpoints. The server reads the identity file again on every call
and periodically on long streams. To rotate a key, briefly publish two
tokens for the same name and grant, move clients, then remove the older one.
Update the whole file atomically. Allow for Secret propagation across Pods.
Do not recycle identity names. Restart to reload the certificate or DSN.

## Client and operator contract

A native Spark Connect 4.3 client uses the gateway's TLS address and a
bearer token. The first eligible RPC acquires compute for that session.
A cold start can outlast short client deadlines. Use a longer deadline or
make an explicit reservation before opening worker sessions.

```python
from pathlib import Path
from urllib.parse import quote

from pyspark.sql.connect.session import SparkSession

token = Path("/run/identity/spark-token").read_text().strip()
address = "sc://gw-analytics.spark-gateway.svc:15002/"
with SparkSession.builder.remote(address + ";use_ssl=true;token=" + quote(token, safe="")).create() as spark:
    print(spark.sql("SELECT sum(id) FROM range(1000)").first())
```

Use a trusted certificate. Never log the connection URL. Foundry ADBC uses
the Spark driver's Connect backend (`spark.api=connect`) over TLS. Clients
must supply canonical session UUIDs and stable ExecutePlan operation UUIDs.
Artifact upload and session cloning are disabled.

For Spark 4.3 JDBC, use `org.apache.spark:spark-connect-client-jdbc_2.13:4.3.0`
and driver `org.apache.spark.sql.connect.client.jdbc.SparkConnectDriver`.
Provide the same authenticated `sc://` URI through `SPARK_REMOTE` in a
dedicated process and open `jdbc:sc://gw-analytics.spark-gateway.svc:15002/;use_ssl=true`
with `DriverManager`. Fix both endpoints to the same trusted host. Keep
the URI private and out of logs. Configure the JVM truststore and use
`--add-opens=java.base/java.nio=ALL-UNNAMED` with JDK 21. Use plain statements
and auto-commit. Prepared statements and transactions are unsupported.
HiveServer2 JDBC and PyHive require a separate service such as Kyuubi.

Every business API call requires `Authorization: Bearer <token>`. The
management API returns no backend addresses. A named attachment issues a
private holder ID to its owner. Keep it out of logs and receipts.

| Request | Contract |
|---|---|
| `POST /v1/leases` | Send a fresh UUID `request_id` and positive integer `slots`. Retry acquisition with the same inputs to resolve an uncertain reply. A 429 indicates temporary saturation. |
| `GET /v1/leases/{id}` | Poll under the original identity up to the startup deadline. Wait for `ready` and verify the returned `app_id` through each physical session. |
| `POST /v1/leases/{id}/renew` | Renew before expiry. Send the lease UUID as `x-spark-reservation` alongside authorization on all Spark RPCs, including interruption and release. |
| `POST /v1/leases/{id}/release` | Close every physical session first. Send `{"success":true}` only after a fully clean run. Send false after failure. Verify the returned state. |
| `POST /v1/named`, `GET /v1/named` | Create or list the caller's names. Use [the attachment protocol](NAMED.md) for all subsequent actions. |
| `GET /v1/drivers/{id}/placement` | Operator view of isolation, remaining lifetime, live leases and attachment state. |
| `GET /v1/overview` | Operator view of active totals and at most 100 recent records per resource, including history. |
| `GET /v1/runs/{lease_id}` | Operator lookup of a reservation, its time window, Spark app ID, driver Pod UID and up to 100 sessions. Follow `?after=<next_after>` until null. |
| `POST /v1/drivers/{id}/drain` | Operator request to retire the generation after all current leases end. The controller confirms deletion separately. |
| `POST /v1/drivers/{id}/reconcile` | Operator request to recheck a quarantined generation. HTTP 202 queues the check and keeps capacity reserved. |
| `GET /metrics` | Operator-only aggregate driver, lease and session gauges. |
| `GET /healthz`, `GET /readyz` | Public process liveness and registry availability. Neither proves Spark or Kubernetes readiness. |

## Investigate a run in the console

Open the management origin at `https://gw-analytics.spark-gateway.svc:8443/`
with a trusted certificate. Enter an operator token. The console keeps the
credential in memory until disconnect or page reload. Filter recent drivers
by identity, profile, Pod UID or state and follow the links from driver to
lease to session. The three totals include active records outside the recent
lists. Confirm drain to prevent the next handoff. Acknowledgment records
intent. Check that the driver reaches `gone` and investigate `quarantined`
with the original operator.

For an older incident, take the lease ID from the private dbt receipt and use
the operator run endpoint. For a complete list, paginate after the run ends.
Active runs may continue to open sessions. The end time records the registry
decision, which can be later than expiry. Older data may lack a Pod UID or
end time. Use the UID and time window to correlate driver logs with the
specific reservation. SQL outcomes still require catalog or table evidence.
Treat these identifiers and timestamps as private operational data.

Run `migrate` before updating existing deployments. It adds nullable evidence
fields, preserving earlier records. Rebuild the packaged console with
`npm ci && npm run build` in `frontend/` before building the wheel.

## Recover quarantined capacity

Use an operator credential on the management origin. The driver ID is the
registry generation UUID. Inspect `recovery` on the overview or locate the
generation from its reservation. Drain returns HTTP 409 for quarantine.

- For `retry_delete`, confirm **Retry cleanup** in the console or send `{"action":"retry_delete"}` to
  `POST /v1/drivers/{id}/reconcile`. This starts another bounded series of
  cleanup attempts with the stored ownership receipt. The controller checks
  UIDs and waits for dependents to disappear.
- For `verify_absence`, pause admission and stop every controller that could
  still submit the original attempt. Confirm outstanding Kubernetes requests
  have settled using the original cluster's audit records. Verify the exact
  namespace and profile revision, investigate resources with the generation
  marker (first 16 hex digits of the driver UUID), and resolve any remaining
  ownership uncertainty. A name match alone never authorizes deletion.
  If these steps cannot be verified, keep the generation quarantined.
  Otherwise obtain the original namespace UID with
  `kubectl get namespace <compute-namespace> -o jsonpath='{.metadata.uid}'`
  and send `{"action":"verify_absence","namespace_uid":"<original-uid>","fenced":true}`
  to the same endpoint. The flag attests that the original submitter and
  outstanding writes are fenced. Start a fresh controller. It performs a
  read-only inventory of Pods, Services and ConfigMaps and checks the
  namespace UID before and after the scan. Any match or failed check keeps
  the generation quarantined. Older records without a stored namespace UID
  require the operator to establish it from the original audit evidence.

Only a confirmed `gone` state frees capacity. Check the registry if an HTTP
reply is lost. Each accepted request records the latest operator and time.

## Scale and recovery

Scale edge replicas for concurrent streams and network traffic. Each instance
accepts up to 32 simultaneous RPCs and admits at most 16 concurrent startup
and streaming calls to leave room for control requests. Each message is
limited to 128 MiB. Size memory against actual Arrow batch sizes. Scale
controllers for parallel startup and retirement. Each controller processes
one claimed task at a time. Budget up to eight PostgreSQL connections per
process plus migration and operational headroom.

When capacity is full, admission waits only within the configured gRPC
budget or returns an HTTP overload response. There is no durable waiting
queue for interactive reservations or prewarmed floor. The optional batch
scheduler has an independent queue. Scale Spark executors separately from
driver count. Reuse requires a compatible isolation policy, identity or
team, profile revision, free slots and sufficient remaining lifetime.
Track cold-start time, failed admissions, idle cost and quarantine count.
Test the slowest jobs and burst arrivals against your own targets.

All replicas resolve the same durable session binding. On an edge loss,
a compatible client with a valid binding may reattach to retained results on the original Spark
application. On driver loss, end the session. A new driver cannot recover
its temporary objects. Control calls cannot provision replacement compute.
The gateway never resends an execution to recover a missing result. A new
operation ID is a new request. Verify table commits independently before
retrying any interrupted write. SQL, plans and Arrow bytes are never stored
in the registry. The authenticated caller receives Spark application error
messages and the binary status trailer needed to interpret typed SQL errors.
Treat client logs as sensitive. The gateway keeps SQL diagnostics out of its
own logs and hides bootstrap and transport details. Even a handled statement
error currently disqualifies this driver from the next warm handoff.

In-flight calls retry a temporarily unavailable registry or identity file
only within the last confirmed lease and credential lifetime. A revocation,
changed grant, lost session or expiry stops the call. A missed check never
extends that deadline. New calls still require live authorization and
registry access.

After binding a session, the gateway allows up to three seconds each to
retry registration and completion in PostgreSQL, bounded by the confirmed
lease, credential and client deadline. Each incoming RPC gets a private
attempt ID. If PostgreSQL committed registration but the reply was lost,
only that handler can confirm its unfinished record and proceed. Completion
is idempotent. Neither retry sends SQL to Spark. The gateway withholds the
terminal response until it confirms completion. If confirmation still fails,
the write may already have landed. Check the table before running it again.

This service assumes trusted client code. It does not sandbox arbitrary Spark
SQL or provide row-level authorization. Only gateway and controller Pods should
reach the private driver port. Require enforced network policy and restrict
port forwarding and direct access to driver Services.


## Exercise a disposable kind cluster

Run from the repository root with the gateway test environment above, a
private `GATEWAY_TEST_DSN`, `kubectl`, `openssl`, a disposable kind kubeconfig
and a Spark 4.3 image already loaded into the cluster. Point `SPARK_IMAGE` at
that exact image. The test creates a dedicated PostgreSQL schema, namespace
and namespaced RBAC. It starts the gateway locally with temporary TLS
credentials and tunnels to a real private driver. Do not select a shared
cluster. The test needs permission to create and remove its namespace.

```bash
.venv-gateway/bin/python integrations/gateway/tests/kind_smoke.py \
  --context kind-gateway-test --kubeconfig "$KUBECONFIG" \
  --image "$SPARK_IMAGE" --artifacts ./gateway-test-results
```

By default the harness checks PySpark startup, a second session with no
leaked local view, concurrent workers on an explicit reservation, continued
SQL during drain and cleanup. Add `--dbt-wrapper .venv-dbt/bin/spark-on-k8s-dbt`
to exercise independent dbt invocations without kubeconfig. Add
`--adbc-python .venv-dbt/bin/python` for native ADBC cold startup and reuse.
With both switches the dbt environment also needs the ADBC extra and Spark
driver 0.5.0. The test writes `result.json` after driver and namespace
cleanup. To simulate a missing acknowledgement after Kubernetes removes
the driver, add `--drop-delete-reply`. The test requires the controller to
wait for backoff and repeat the UID-checked cleanup with the original receipt.

Repeat the command with `--dbt-errors` and the wrapper to check that dbt
compiles against a missing schema, reports Spark's suggested column name
and continues an independent model after a failed statement. With both
transports, this creates four separate drivers in sequence. These cases
intentionally retire the driver after each run, including handled schema
errors. This second invocation writes `dbt-errors.json`.

Run `integrations/gateway/tests/kind_recovery.py` with the same four required
arguments for the admission and quarantine checks. This test needs permission
to create a ResourceQuota in its own namespace. It rejects Pod admission,
checks that capacity returns, and simulates a missing receipt with a live
ConfigMap that must block recovery until the test removes it.

Repeat against the actual in-cluster deployment to check ingress policy,
Pod proxy access, readiness and network routes.
