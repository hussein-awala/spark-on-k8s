# Verify a dbt write on a reusable gateway driver

A lost reply can leave a committed write and a failed dbt invocation. Check the
destination before making a publication decision. The experimental
`spark_on_k8s_gateway.write_outcomes` module verifies one operation after its
lease ends, including when a healthy driver is already serving another job.
The SDK's separate cleanup and driver-absence checks still apply to evidence
that claims compute has been removed.

## Gather independent evidence

1. Before execution, allocate a fresh UUID marker for the logical write. Save
   the intended destination, dbt model unique ID, SHA-256 of the immutable input
   snapshot and marker in a private job record. Use a unique receipt directory
   and dbt target directory per invocation. Keep them if the client disconnects.
2. Run `spark-on-k8s-dbt run --write-report --receipt-dir <private-dir> -- run`.
   Match the selected command's `dbt_invocation_id` from `report.json` against
   `metadata.invocation_id` and the model's `unique_id` in `run_results.json`.
   Missing IDs, stale artifacts and ambiguous receipt ownership block publication.
3. Fetch `GET /v1/runs/{lease_id}` with an operator identity over verified TLS.
   Use the original private `receipt.json` and the expected principal and profile.
   Pin the driver Pod UID from the trusted launch record or operator inventory.
   The verifier checks the operator's terminal lease against these identities.
4. Read the destination with a separate trusted observer. Count **all** rows for
   the marker, then count those that also match the expected invocation, input
   snapshot and data assertion. Validate the catalog, destination and complete
   result against the intended model. Set `settled` only when the writer is
   fenced against further changes and the reader sees the authoritative state.
   A lease expiring, a disconnected client or an empty eventually consistent
   listing cannot establish this. Use a transaction or other sink-specific
   commit protocol when the data and marker must commit atomically.

The following example assumes a single `run` command, fresh artifacts and a
trusted reader that returns the observation time, both counts and the fencing
decision. The caller supplies the input fingerprint and marker recorded before
submission. Treat exceptions and missing evidence as a stop condition.

```python
from spark_on_k8s_gateway.write_outcomes import (
    SinkCheck, WriteAttempt, read_outcome, verify_write,
)

def reconcile(receipt, report, results, operator_run, pod_uid, snapshot, marker, observe):
    command, = report["commands"]
    invocation = command["dbt_invocation_id"]
    model = "model.billing.orders"
    if not invocation or invocation != results["metadata"]["invocation_id"]:
        raise ValueError("Missing or stale invocation")
    if sum(row["unique_id"] == model for row in results["results"]) != 1:
        raise ValueError("Missing or ambiguous model")
    attempt = WriteAttempt(
        lease_id=receipt["lease_id"], request_id=receipt["request_id"],
        driver_id=receipt["driver_id"], driver_uid=pod_uid,
        app_id=receipt["app_id"], principal="billing", profile="batch",
        dbt_invocation_id=invocation, model=model, input_snapshot=snapshot,
        destination="finance.orders", marker=marker,
    )
    observation = observe(attempt)
    check = None if observation is None else SinkCheck(attempt=attempt, **observation)
    outcome = verify_write(attempt, operator_run, check)
    return attempt, outcome.model_dump_json()
```

The observation fields are `checked_at` (timezone-aware datetime),
`marker_rows`, `matching_rows` and `settled`. Capture the time at the read.
The read must follow the end of the lease, be at most five minutes old and
never be in the future. Synchronize clocks. When loading an outcome, use
`read_outcome(attempt, operator_run, document)` with independently obtained
records. It repeats these checks and recomputes the conclusion. After the
window closes, obtain a fresh observation. The JSON is unsigned. Keep it
private and integrity protected alongside the original receipt. A caller
that can fabricate an observation can also fabricate the counts.

| Result | Meaning | Action |
| --- | --- | --- |
| `committed` | Settled, exactly one marker and exactly one complete match | Check dbt success, cleanup and business publication policy in addition to `publication_allowed`. |
| `absent` | Settled, zero markers | Investigate partial effects and any competing writers. |
| `unknown` | No observation, unsettled state, duplicates or mismatched data | Block publication and replay. Obtain better evidence. |

Only a committed result on a released lease sets `publication_allowed`. A failed
or expired lease always blocks it, including when the write committed.
`retry_allowed` is always false. A fresh write requires its own authorization
and deduplication controls. The verifier never submits SQL.

## Repeat the kind check

Use the installed gateway and dbt wheels and disposable cluster prepared by
[the gateway workflow](../../.github/workflows/gateway.yml). The workflow
loads Spark 4.3 with Java 21 and the test Hadoop image and installs the native
Spark ADBC driver. Export `GATEWAY_TEST_DSN` for a disposable PostgreSQL
database and `KUBECONFIG` for that cluster. Run from the repository root with
a fresh artifacts path.

```sh
.venv-gateway/bin/python -I integrations/gateway/tests/kind_writes.py \
  --context kind-gateway-ci --kubeconfig "$KUBECONFIG" \
  --image spark-gateway-test:4.3.0 --hadoop-image gateway-hadoop-test:3.5.0 \
  --artifacts ./gateway-writes --with-adbc \
  --dbt-wrapper .venv-dbt/bin/spark-on-k8s-dbt
```

The test runs the TLS gateway locally against real Kubernetes drivers. For
each transport it runs three separate wrapper processes on the same driver.
The first lease starts cold. The second uses a verified warm driver with new
session IDs. The third loses the final reply after Spark completes a
non-idempotent post-hook INSERT. dbt must fail and the driver must retire.
A Hive and Parquet client in the metastore Pod reads the HDFS warehouse
directly after every invocation. It verifies all incremental order rows and
every historical marker, including one marker for each lost reply. The
test also counts completed marker requests at the gateway.

Each private `<transport>-<phase>.json` starts as unknown and is replaced
after a successful check. The fixture uses serial writers and independent
data and marker statements. It demonstrates a specific lost reply with
observable committed effects. It cannot establish atomicity across the two
statements or general exactly-once delivery. Catalog and data survive driver
replacement and are removed with the UID-checked disposable namespace.
