# Experimental dbt adapter

Run dbt Core SQL workloads on invocation-scoped Spark compute, using Thrift or
Spark Connect. `spark-on-k8s-dbt run -- build` creates the server lazily, shares
it across dbt threads, and deletes owned compute when the command finishes;
`spark-on-k8s-dbt run -- seed -- build` runs both commands on one server.

This is an opt-in, separately installed experimental distribution. Its API and
profile format may change. See the
[managed dbt guide](https://hussein.awala.fr/spark-on-k8s/latest/user-guide/dbt/) for installation, profiles,
recovery and support limits. This distribution is not published by the main
package release workflow.

## Changes in 0.1.1

This patch keeps the Python 3.11–3.13 and `spark-on-k8s[connect]` 0.13.x requirements.

- Check warehouse paths and Thrift retries and timeouts before connecting. Validate
  bucketing settings before running hooks or replacing tables. See the
  [upgrade guide](https://hussein.awala.fr/spark-on-k8s/latest/user-guide/dbt/#upgrading-from-010-to-011).
- Preserve explicit result aliases, catalog identifiers and table statistics when
  Spark returns duplicate names or identifiers that resemble numbers or booleans.
- Check cancellation before starting compute and between Spark Connect requests.
  Release replaced Thrift cursors and preserve statement outcomes when a socket
  fails to close.
- Keep previously observed executor identities in cleanup receipts when Kubernetes
  returns only a partial inventory.
