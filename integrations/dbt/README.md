# Experimental dbt adapter

Run dbt Core SQL workloads on invocation-scoped Spark compute, using Thrift,
PySpark Connect or ADBC over Spark Connect. `spark-on-k8s-dbt run -- build` creates the server lazily, shares
it across dbt threads, and deletes owned compute when the command finishes;
`spark-on-k8s-dbt run -- seed -- build` runs both commands on one server.

This is an opt-in, separately installed experimental distribution. Its API and
profile format may change. See the
[managed dbt guide](https://hussein.awala.fr/spark-on-k8s/develop/user-guide/dbt/) for installation, profiles,
recovery and support limits. This distribution is not published by the main
package release workflow.

## Unpublished 0.2.0rc1 candidate

The candidate adds [gateway reservations](https://hussein.awala.fr/spark-on-k8s/develop/user-guide/dbt_gateway/)
for Connect and ADBC and statement deadlines for managed connections.
Keep the published SDK 0.14.x in this environment. Record the source revision
and adapter wheel SHA-256 for each test.

To use `method: adbc`, install the adapter from this checkout with the
`adbc` extra and install the native Foundry Spark 0.5.0 driver in the same
environment. See the [ADBC setup](https://hussein.awala.fr/spark-on-k8s/develop/user-guide/dbt/#adbc-over-spark-connect)
for the commands. ADBC uses the same private Connect server as `method: connect`.
Thrift remains the default. The released 0.1.2 wheel supports Thrift and PySpark Connect.

## Changes in 0.1.2

Install with `python -m pip install 'dbt-spark-on-k8s==0.1.2'` on Python 3.11–3.13.
This version requires `spark-on-k8s[connect]>=0.14.0,<0.15`. If your environment
must stay on SDK 0.13.x, keep the adapter pinned to 0.1.1.

- Each new Spark Connect session checks the managed application's ID before
  applying settings or running SQL, even when reusing an existing tunnel.
- Connect cleanup uses one time budget for the deletion request, confirmation
  of driver and Service removal, and checks for remaining executors and ConfigMaps.
  Keep the recovery receipt if cleanup fails.

## Changes in 0.1.1

This patch keeps the Python 3.11–3.13 and `spark-on-k8s[connect]` 0.13.x requirements.

- Check warehouse paths and Thrift retries and timeouts before connecting. Validate
  bucketing settings before running hooks or replacing tables. See the
  [upgrade guide](https://hussein.awala.fr/spark-on-k8s/develop/user-guide/dbt/#upgrading-from-010-to-011).
- Preserve explicit result aliases, catalog identifiers and table statistics when
  Spark returns duplicate names or identifiers that resemble numbers or booleans.
- Check cancellation before starting compute and between Spark Connect requests.
  Release replaced Thrift cursors and preserve statement outcomes when a socket
  fails to close.
- Keep previously observed executor identities in cleanup receipts when Kubernetes
  returns only a partial inventory.
