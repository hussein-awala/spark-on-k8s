# Arrow Flight SQL on the Spark gateway

The optional Flight SQL process accepts Arrow Flight clients over TLS. It
streams Spark Arrow results through a single configured Spark Connect
gateway. It never routes directly to drivers. The gateway still owns identity,
compute admission, the application check, operation fencing and session
cleanup. Existing Connect, JDBC and dbt clients keep their original endpoint.

## Launch a listener

Install the [gateway wheel](README.md) with its locked dependencies. Run a
separate process from the same image, with the following command and
arguments. Use a DNS name in the gateway certificate. Give the Flight process
its own certificate covering the hostname that Flight clients will use.

```bash
python -m spark_on_k8s_gateway.flight \
  --config /etc/flight/config.json \
  --gateway gw-analytics.spark-gateway.svc:15002 \
  --gateway-ca /etc/flight/gateway-ca.pem \
  --host 0.0.0.0 --port 31337 \
  --capacity 8 --ticket-seconds 30 --query-seconds 600
```

The configuration uses the gateway JSON format with Flight's own
`cert_file` and `key_file`. Use the same workload identities and profile
names as the gateway. The required `database_file` path is unused. Do not
mount a database secret or Kubernetes token in this process. Restrict its
network access to the gateway and approved clients. The default bind address
is loopback. Omitting `--gateway-ca` uses the gRPC default trust roots.

Clients must send a single workload bearer header on **every RPC**. All
requests are checked locally against the reloadable identity file. SQL goes
to the configured gateway using the caller's own bearer, with just the
optional `x-spark-reservation` header forwarded alongside it. Operators cannot
run SQL. There is no password handshake or token exchange. Protect the
identity file and keep request headers out of ingress logs.

## Enable the optional Helm listener

Follow the [gateway chart guide](chart/README.md) to prepare the namespaces,
image, PostgreSQL, credentials and upstream TLS first. The listener is off by
default. For the `analytics` release in `spark-gateway`, issue a separate
listener certificate covering `gw-analytics-flight.spark-gateway.svc`. The
upstream certificate must cover `gw-analytics.spark-gateway.svc`. Make a
workload-only copy of the approved identity records in `flight-ids.json`.
Exclude operators and all database credentials. Keep key material outside
the checkout.

```sh
kubectl -n spark-gateway create secret generic flight-ids \
  --from-file=identities.json=flight-ids.json
kubectl -n spark-gateway create secret tls flight-tls \
  --cert=flight.crt --key=flight.key
kubectl -n spark-gateway create configmap gateway-ca \
  --from-file=ca.crt=gateway-ca.pem
```

Add the following options to the gateway installation, preserving any
custom values with the same reviewed values files.

```sh
helm upgrade --install analytics integrations/gateway/chart -n spark-gateway \
  --set-string image="${GATEWAY_IMAGE:?}" --set flight.enabled=true \
  --set-string flight.identitySecret=flight-ids,flight.tlsSecret=flight-tls \
  --set-string flight.gatewayCAConfigMap=gateway-ca,flight.clientNamespace=dbt \
  --wait --wait-for-jobs --timeout 10m
```

Label approved client Pods in the `dbt` namespace with
`spark-on-k8s.io/flight-client: analytics` and connect to
`grpc+tls://gw-analytics-flight.spark-gateway.svc:31337` with the listener's
CA. Limit who can create or label those Pods. The NetworkPolicy requires
an enforcing network plugin. It allows listener ingress from these Pods and
egress to this release's gateway servers on TCP 15002 and to `k8s-app=kube-dns`
Pods in `kube-system` on TCP/UDP 53. If the cluster uses a different resolver
such as NodeLocal DNS, add a narrowly scoped DNS allow rule. Review additive
policies and allow the listener at the gateway if ingress there is isolated.
The listener mounts neither a Kubernetes token nor the gateway database Secret.

Readiness verifies certificate names, trust and HTTP/2 on the local TLS
listener and the upstream Service. Test SQL separately with a workload token.
TCP liveness stays independent of upstream outages. One Deployment replica
and a Recreate strategy keep the ClusterIP pinned to one ticket store.
Do not autoscale the listener. Tune `flight.capacity`, `flight.resources`,
`flight.ticketSeconds` and `flight.querySeconds` for the expected load.
For maintenance, stop new client submissions and consume all outstanding
results before restarting or upgrading. Expect listener downtime and loss
of unfinished tickets on replacement. Identity files reload on calls.
After rotating the listener's key pair or upstream trust roots, restart
the Deployment to load the new files.

### Scale across independent endpoints

First measure concurrent calls, ticket age and memory on one listener.
To add capacity, partition clients across independent endpoints. For
example, give reporting clients the `analytics` release above and batch
clients a second Helm release `batch` with its own gateway and compute
namespaces, registry database, workload grants and certificates. For that
release, use the label `spark-on-k8s.io/flight-client: batch` and the
endpoint `grpc+tls://gw-batch-flight.batch-gateway.svc:31337` in namespace
`batch-gateway`. Budget driver quotas and database connections per release.
Use a shared external Spark catalog and warehouse if both groups need the
same durable tables.

Alternatively, run independent listener processes as described above, each
with its own DNS name and one serving Pod, against one existing gateway.
In this arrangement all listeners draw from the same gateway quotas.
Assign an endpoint when opening a client and keep all calls there until
the client closes. A round-robin Service or DNS record spanning listeners
can strand tickets on reconnect. Move new clients to a healthy endpoint
before draining another listener. Outstanding streams, tickets and writes
cannot fail over.

## Query with the Apache ADBC Flight SQL driver

This example uses `adbc-driver-flightsql==1.13.0` and PyArrow 27. Use an
absolute path to the CA that signed the **Flight** server certificate.

```python
from pathlib import Path
from adbc_driver_flightsql import dbapi

params = {
    "adbc.flight.sql.authorization_header": "Bearer " + Path("/run/workload/token").read_text().strip(),
    "adbc.flight.sql.client_option.tls_root_certs": Path("/run/workload/flight-ca.pem").read_text(),
}
with dbapi.connect("grpc+tls://flight.example.org:31337", db_kwargs=params, autocommit=True) as db:
    with db.cursor() as cursor:
        cursor.execute("SELECT sum(id) FROM range(1000)")
        assert cursor.fetchone() == (499500,)
```

Each statement uses a fresh Spark session. Temporary views and `USE` settings
do not carry across statements. To share compute across several statements,
first acquire and renew an explicit gateway reservation. Set
`params["adbc.flight.sql.rpc.call_header.x-spark-reservation"]` to its UUID
before connecting. Consume all results, close the client and release the
reservation as described in the [gateway guide](README.md).

## Browse Spark catalogs

Use `db.adbc_get_objects(depth="tables").read_all()` on the connection
above for persistent tables and views. Use `depth="db_schemas"` to stop
before table discovery. Clients requesting column schemas, including the
default ADBC depth of `all`, are unsupported.

`GetDbSchemas` and `GetTables` with `include_schema=false` discover live
objects using the caller's gateway identity. Catalog filters match exact
names. Schema and table patterns support `%` for any substring and `_` for
one character. Filters are case-sensitive and run in the listener. Only
Spark-returned catalog and single-level namespace names of up to 256 ASCII
letters, digits, hyphens or underscores can be traversed. Table types are
`TABLE` and `VIEW`. Temporary objects are excluded.

Each discovery command has one Spark session and one query timeout across
at most 64 Spark operations, 10,000 rows and 8 MiB of Arrow data before
filtering. Each filter string can contain 256 characters and a request can
specify up to 16 types. Exceeding a limit fails the command. No partial
listing is returned. Narrow catalog and schema filters reduce the number
of namespaces visited. A table name filter still scans its whole namespace.

## Supported wire operations

- A [Flight SQL](https://arrow.apache.org/docs/format/FlightSql.html)
  statement query starts once at `GetFlightInfo`. That call can wait for
  driver startup and the first Arrow schema. `DoGet` pulls successive IPC
  batches on demand. No result file or full result table is materialized by
  the listener.
- A descriptor-only statement update uses `DoPut`. The client can call
  `AdbcStatement.execute_update()`. The server consumes the whole response
  and checks release before returning the protocol's unknown row count of
  `-1`. Autocommit only. Query text is arbitrary Spark SQL and requires
  trusted clients.
- SQL server information, table types and catalog browsing support
  `GetSchema` and `GetFlightInfo`. SQL planning through `GetSchema` is
  disabled to avoid executing statements during introspection. Other
  metadata, prepared statements, parameter uploads, transactions, bulk
  ingestion and Substrait are unsupported.

## Failure and capacity limits

Each opaque ticket is valid once, on its issuing process, for the same
credential, principal and reservation. Keep a client on one listener for
both RPCs. A missing, expired or already consumed ticket fails. Rotation can
invalidate a pending ticket. Pending results expire and release capacity
after 30 seconds by default. Capacity counts running calls and unclaimed
tickets together. Size memory for one Spark IPC message per active query
plus transport buffers. The listener limits command descriptors to 1 MiB
and incoming Spark gRPC messages to 64 MiB. Multi-chunk IPC batches are
unsupported. Keep Spark batch size below client and server message limits.

A disconnect cancels the outstanding stream. Server loss leaves gateway
expiry as the cleanup backstop. Execution and release errors are reported
without SQL, addresses or credentials. Verify the catalog before submitting
another write after any interruption. A new `GetFlightInfo` or `DoPut`
submission is fresh work, even if its SQL text is identical. Never configure
automatic retries of those calls or assume that a missing reply means rollback.
