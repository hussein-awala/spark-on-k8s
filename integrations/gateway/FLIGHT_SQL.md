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
- SQL server information, table types and available catalogs support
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
