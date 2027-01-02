# Check embedding coverage for an agent

Did the last document refresh leave eligible content without vectors?
An agent can propose one named check. An operator can preview the request
offline and decide whether to run it in a temporary Spark Connect workspace.
The [experimental example](https://github.com/hussein-awala/spark-on-k8s/tree/main/examples/agent_checks)
uses two small synthetic snapshots and returns one aggregate. It never writes
an index, calls a model or exposes a Spark session to the requester.
For the installed CLI and Python API, including duplicate and null checks,
see [named workspace checks](workspace-checks.md).

## Preview offline

Install the wheel built from the same checkout in a virtual environment.
The example imports the workspace implementation from that installation.
From the checkout, pass the request on stdin.
The preview uses the SDK's resource planner without contacting Kubernetes,
reading storage or starting Spark.

```bash
request='{"check":"embedding_coverage","dataset_ref":"support_docs","snapshot_ref":"last_closed"}'
printf '%s\n' "$request" | python -I examples/agent_checks/check.py
```

Only `snapshot_ref` can vary. Choose `last_closed` or `reconciled`.
The parser requires one UTF-8 JSON object of at most 512 bytes and rejects
duplicate or additional fields. Keep the executable, flags, working directory,
environment and credentials under operator control. Pass the JSON as data.
Never interpolate agent text into a shell script.

The preview reports 11 input rows for `last_closed` and 7 for `reconciled`.
One driver and one executor request a combined 2 CPU cores and 3,072 MiB
before admission. The example rejects unknown or changed request totals.
Enforce concurrency and actual resource limits separately.

## Run once with operator approval

Only use this mode in a dedicated Linux process inside an isolated cluster.
The operator must review the exact request, checkout and target before execution.

- Install `spark-on-k8s[connect]` and `pyspark-client==4.3.0` on Python 3.11–3.14.
  Review the pinned Spark image, `spark` namespace and `spark` driver service account
  in `spark_on_k8s/workspace.py`. The runner uses in-cluster credentials.
- Follow the [private server prerequisites](spark_connect_server.md#prerequisites).
  Restrict the plaintext ClusterIP to the runner. Any client with network access
  can execute Spark code with the server's data permissions.
- Mount a durable, operator-only volume that supports hard links for SDK receipts
  and atomic rename for the manifest. Allocate a fresh attempt path for each
  approved execution. Serialize runs, disable automatic
  retries and enforce an outer deadline, for example a Job with
  `backoffLimit: 0` and `activeDeadlineSeconds: 600`. Assign a cleanup owner
  in case the process dies. Keep receipts, stderr and the private directory away
  from agents.

The following **creates Kubernetes resources**. Use only after approval.

```bash
printf '%s\n' "$request" | python -I examples/agent_checks/check.py \
  --execute /private/checks/attempt-42
```

The operator records the request and a random reference, then creates the
server and saves its driver and Service identities. A 90-second process timer
covers submission, with a further 30-second interval for rollback. Readiness
has a 120-second deadline, including scheduling and an identity-checked probe.
The query runs in a separate process with a 60-second timeout, including
session release. The driver also has a 300-second `max_runtime` after pod start.
A client timeout alone cannot stop remote execution.

The workload checks the Spark application ID before and after the aggregate
and atomically publishes a private `manifest.json`. The runner rechecks the
server, requests UID-conditional deletion and waits up to 60 seconds for
confirmed absence of the driver and both Services. Verify executor cleanup
separately. Before returning counts, the verifier compares the receipt, attempt
reference, exact request, driver identity, schema, commit marker and all seven
fixture totals against the expected result.

## Interpret the answer

For `last_closed`, stdout resembles the following result.

```json
{
  "state": "verified",
  "manifest_ref": "313d29c37eff453ea2894e2593782143",
  "source_records": 7,
  "eligible_links": 6,
  "eligible_keys": 4,
  "excluded_records": 1,
  "missing_keys": 3,
  "links_to_add": 5,
  "links_to_remove": 4,
  "publish_allowed": false
}
```

Six eligible documents need four distinct keys because some share content
within the same tenant, policy, model and chunker. Three keys lack vectors.
The check succeeded and publication remains blocked. The `reconciled` fixture
has the same four keys with zero gaps or pending link changes. A separate
publisher must enforce the decision against the exact verified snapshot.

On errors, withhold publication even when a manifest exists. The runner
attempts cleanup whenever it has a full server handle, including after query
timeouts or receipt failures. A failed check exits nonzero. Treat missing,
malformed or unverified output as inconclusive. Before another submission,
inspect `server.json` using [server status and deletion](spark_connect_server.md).
Partial creation can leave a UID-bearing `driver.json` or only the planned
identity in `unconfirmed.json`. Reconcile with the cluster owner. Never adopt
or delete by name alone. Reusing the same attempt directory fails before creation.

## Adapt to an approved dataset

The synthetic fixtures model the retrieval starter's private `coverage` relation.
For real data, have the owner resolve an immutable snapshot inside the
workload. Bind approval to the caller, cluster, resolved inputs, budgets,
policy revision and expiry. Enforce input size and scan limits independently
of result size. Replace fixture totals with independent completeness checks
against trusted source manifests and check the sink's actual commit protocol.
Suppress sensitive small counts and authorize access to each manifest reference.
This example provides no hosted authorization, deduplication or publication service.

### Route a recurring check through reviewed batch submission

For a single scheduled audit, package a reviewed batch entrypoint that resolves
the same two snapshot names and commits aggregate evidence. Keep its credentials
and storage destinations fixed by the operator. The illustrative
[remote policy](remote-submission.md#admission-policy) below admits two exact
argument lists. Replace the sample digest with your reviewed image in both files.

```json
{
  "schema_version": 1,
  "namespaces": {"spark": ["spark"]},
  "applications": [{
    "image": "registry.example.com/coverage@sha256:1111111111111111111111111111111111111111111111111111111111111111",
    "app_path": "local:///opt/jobs/coverage.py",
    "class_name": null,
    "arguments": [["last_closed"], ["reconciled"]]
  }],
  "limits": {
    "driver_cpu": 1, "driver_memory_mb": 1536,
    "executor_cpu": 1, "executor_memory_mb": 1536,
    "executors": 1, "max_runtime": 300
  }
}
```

Prepare `coverage.yaml` in the trusted runner. Remote jobs omit profiles,
Kubernetes settings and pod templates.

```yaml
apiVersion: spark-on-k8s/v1
kind: SparkJob
metadata:
  name: embedding-coverage
spec:
  namespace: spark
  service_account: spark
  image: registry.example.com/coverage@sha256:1111111111111111111111111111111111111111111111111111111111111111
  app_path: local:///opt/jobs/coverage.py
  app_arguments: [last_closed]
  executor_instances:
    initial: 1
  max_runtime: 300
```

After [configuring the remote service](remote-submission.md), the operator
runs `spark-on-k8s remote plan coverage.yaml`. Keep the shared bearer outside
the model's environment because it also grants management access. After
review, submit once with `spark-on-k8s remote submit coverage.yaml --timeout 30 --receipt-file run.json`.
Each accepted submission can create a distinct run. Reconcile ambiguous
timeouts before retrying and verify the batch manifest separately from the receipt.
