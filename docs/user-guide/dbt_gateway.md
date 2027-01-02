# Run dbt through a Spark gateway

The development adapter can reserve one Spark driver for a dbt invocation.
Each dbt connection opens a fresh Spark session. Multiple commands in the same
wrapper invocation hold the same reservation. A later invocation can receive the
same driver after the gateway verifies the previous handoff.

Use this experimental mode only when your platform team operates a gateway
and approves shared application state for your identity. A fresh session can
still see global temporary views, cached data and the driver's permissions.
The [managed mode](dbt.md) keeps its existing lifecycle, including deletion at
the end of each invocation.

## Configure the client

Install the adapter from the source checkout in an isolated Python 3.12 environment.

```bash
uv venv --python 3.12 .venv-dbt
source .venv-dbt/bin/activate
uv pip install ./integrations/dbt
```

Ask the operator for the HTTPS and Spark Connect endpoints, a client credential
file and a session limit. The authenticated identity selects the approved compute
profile, including catalog, storage access, image and Kubernetes resources.
Keep credentials outside the repository. The client needs network access to
both endpoints. It needs no kubeconfig or local gateway installation.

In `profiles.yml`, replace `compute` with `gateway`. Use the profile selected by
your project's `dbt_project.yml`.

```yaml
analytics:
  target: ci
  outputs:
    ci:
      type: spark_on_k8s
      method: connect
      schema: analytics_ci
      threads: 2
      gateway:
        api_url: https://gateway.example.org:8443
        endpoint: sc://gateway.example.org:15002
        credential_file: /run/identity/spark-token
        slots: 4
        startup_timeout: 180
```

Both transports require TLS. For a private CA, set `gateway.ca_file` to an
absolute path to the PEM CA bundle for both endpoints. `credential_file` is an
absolute path to a file containing just the bearer token. The control client
and PySpark read it for every new request. Rotate it atomically under the same
identity. A stream that outlives its original grant can still be interrupted.

For [ADBC](dbt.md#adbc-over-spark-connect) install the extra and native driver,
set `method: adbc` and use certificates trusted by the host. The native driver
captures the token when opening a connection and cannot use `gateway.ca_file`.
A changed token prevents further SQL on that connection. Cancellation and
cleanup use fresh credentials. Prefer `connect` for jobs that span rotations.
Thrift profiles require managed mode.

## Run and inspect

```bash
spark-on-k8s-dbt check --target ci
spark-on-k8s-dbt run -- build --target ci -- docs generate --target ci
```

The check validates local settings, credentials and client libraries without
reserving compute. Kubernetes checks are skipped. The wrapper requests capacity
on the first connection. `slots` defaults to 4 and must cover workers and any
concurrent metadata or hook sessions. `startup_timeout` defaults to 180 seconds
and accepts whole seconds from 1 through 3600. A full pool can reject a request
with HTTP 429. The wrapper retries temporary admission and readiness failures
with the same request ID and bounded backoff until cancellation or the
original startup deadline. Keep the same principal during token rotation.
It never falls back to private compute or retries a SQL plan.

The wrapper renews the reservation while dbt runs and requests release after
the last command. If the release reply is lost, the wrapper checks that
reservation before repeating the same release intent. Recovery has a
ten-second request budget. A cleanup error can still turn a successful
command into exit 2. Verify the destination before retrying any write.
A temporary renewal outage can recover only within the
last confirmed lease. A revoked credential or changed lease identity ends
access immediately. A definite Spark SQL error fails the statement and
allows dbt to keep building independent models. Keep client logs private
because Spark's diagnostics can include SQL. Only exit 0 with confirmed
cleanup can qualify for warm reuse. The gateway currently retires the driver
even when dbt handles a missing schema and exits successfully. A failed test
or model, cancellation, lost renewal or uncertain release can retire the
driver. If a process dies, the gateway expires its reservation.
Check the private receipt's request, lease and driver IDs in the gateway
console. The managed `cleanup` command cannot delete a gateway driver.
An expired reservation or missing reply leaves write outcomes uncertain.
Verify table and catalog state before retrying.
