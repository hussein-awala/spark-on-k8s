# ETL, lakehouse and retrieval starters

This guide covers three small projects with data, application images,
and [portable job definitions](jobs.md). Each has real Spark execution checks;
they are starting points for batch pipelines, not production storage or catalog
installations. Run the following commands from the repository root.

For paragraph-level retrieval, review checks, training data deduplication
and batch classification, see [AI workloads on Spark](ai-workloads.md).

## Order events to Parquet

`examples/starters/etl/` reads JSON events with an explicit schema. It normalizes
country codes, quarantines invalid amounts, countries, and timestamps, chooses
the latest event per order, and writes three Parquet datasets:

| Dataset | Fixture result |
| --- | --- |
| `clean_orders` | 4 orders; `o1` keeps its latest amount of 1,250 cents |
| `quarantine` | 4 invalid events with rejection reasons |
| `daily_revenue` | 1 January: France, 2 paid orders, 1,750 cents; 2 January: US, 1 paid order, 2,000 cents |

Cancelled orders remain in the clean dataset but are excluded from revenue.
Money uses integer cents and dates use UTC. Revenue stays on the original order
date even when a newer event arrives on a later day; the fixture checks that
case. Equal update timestamps use a deterministic
record hash as a tie-break. Replace that rule with an authoritative event sequence
if your source provides one. Replays overwrite only the three named datasets
under the selected output prefix, so use a dedicated prefix for this job. This
Parquet replacement is not an atomic multi-table transaction: do not run concurrent
writers against the same output prefix.

Build and check the example without a Kubernetes cluster:

```bash
docker build -f examples/starters/etl/Dockerfile -t starter-etl:4.3.0 .
docker run --rm --network none --memory 2g --cpus 2 \
  -e SPARK_LOCAL_IP=127.0.0.1 \
  --mount "type=bind,source=$PWD/tests/integration/starters/check.py,target=/opt/spark/work-dir/check.py,readonly" \
  --entrypoint /opt/spark/bin/spark-submit starter-etl:4.3.0 \
  --master 'local[2]' --conf spark.ui.enabled=false --conf spark.driver.host=127.0.0.1 \
  /opt/spark/work-dir/check.py --case etl --project /opt/spark/work-dir/starters \
  --work-dir /tmp/starter-check --spark-version 4.3.0
```

The check runs the pipeline twice and reads the written Parquet data to assert
those results. `SPARK_STARTER_OK` indicates success; output data in this disposable
container is removed when it exits. The ETL check covers Spark 3.5.9, 4.0.5, and
4.3.0 in the [runtime workflow](https://github.com/hussein-awala/spark-on-k8s/actions/workflows/spark-compatibility.yml).
Use the matching `SPARK_IMAGE` build argument to test another supported image.

## Replayable Iceberg updates

`examples/starters/lakehouse/` bootstraps two fixture orders and merges a batch
containing a new order and two versions of an existing order. It deduplicates the
incoming batch and updates a stored order only when the incoming timestamp is
newer. Equal incoming timestamps use amount and country as deterministic
tie-breaks; equal timestamps already stored in the table are not overwritten.
The expected final rows are `o1=1250`, `o2=500`, and `o3=2000` cents. Replaying the
batch must leave those values and the row count unchanged.

This example uses **Spark 4.0.5, Scala 2.13, and Iceberg 1.12.0**. Apache Iceberg
1.12.0 publishes Spark 3.5, 4.0, and 4.1 runtime artifacts; it does not publish a
Spark 4.3 runtime artifact. Do not use this jar with Spark 4.3. See the
[official Iceberg release artifacts](https://iceberg.apache.org/releases/).

Download the pinned jar, verify its published checksum, and build the image:

```bash
mkdir -p examples/starters/target
ICEBERG_JAR=examples/starters/target/iceberg-spark-runtime-4.0_2.13-1.12.0.jar
curl --fail --location --retry 3 \
  https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.12.0/iceberg-spark-runtime-4.0_2.13-1.12.0.jar \
  -o "$ICEBERG_JAR"
printf '%s  %s\n' \
  '03b923f05fb7c9224dbf36a0a443726915a4b81fd9ff171e7c90395e992220294197918c3725076485f6e72bfdd4838d46599a37416ccdd77abc757330b02aff' \
  "$ICEBERG_JAR" | shasum -a 512 --check
docker build -f examples/starters/lakehouse/Dockerfile -t starter-lakehouse:4.0.5 .
```

The jar is bundled into the image; Spark does not need to download Maven packages
at runtime. Check merges, replay safety, and reading the pre-merge snapshot:

```bash
docker run --rm --network none --memory 2g --cpus 2 \
  -e SPARK_LOCAL_IP=127.0.0.1 \
  --mount "type=bind,source=$PWD/tests/integration/starters/check.py,target=/opt/spark/work-dir/check.py,readonly" \
  --entrypoint /opt/spark/bin/spark-submit starter-lakehouse:4.0.5 \
  --master 'local[2]' --conf spark.ui.enabled=false --conf spark.driver.host=127.0.0.1 \
  /opt/spark/work-dir/check.py --case iceberg --project /opt/spark/work-dir/starters \
  --work-dir /tmp/starter-check --spark-version 4.0.5
```

The check verifies both the original snapshot and the current table contents.
This is a single-writer demonstration. The bootstrap step is not a concurrent
initialization protocol, and snapshot cleanup or retention policies are not
configured. Set those policies before growing a real table indefinitely.

## Plan a retrieval index refresh

Use `examples/starters/retrieval/` to answer two questions before an embedding
job runs. Which document links changed, and how many distinct vectors are
missing? This Spark 4.3.0 starter stages a plan on synthetic data. It makes no
model calls and leaves the index untouched.

```bash
docker build -f examples/starters/retrieval/Dockerfile -t starter-retrieval:4.3.0 .
docker run --rm --network none --memory 2g --cpus 2 \
  -e SPARK_LOCAL_IP=127.0.0.1 \
  --mount "type=bind,source=$PWD/tests/integration/starters/check.py,target=/opt/spark/work-dir/check.py,readonly" \
  --entrypoint /opt/spark/bin/spark-submit starter-retrieval:4.3.0 \
  --master 'local[2]' --conf spark.ui.enabled=false --conf spark.driver.host=127.0.0.1 \
  /opt/spark/work-dir/check.py --case retrieval --project /opt/spark/work-dir/starters \
  --work-dir /tmp/starter-check --spark-version 4.3.0
```

Look for `SPARK_STARTER_OK`. Of seven current documents, one lost access and
six can be indexed with four distinct vectors. The starter can reuse one
existing vector. Editing a document, deleting one, revoking another and moving
a fourth to a different audience invalidate four old links.

| Scenario | Remove links | Add links | Missing vectors |
| --- | ---: | ---: | ---: |
| Refresh from `s1` to `s2` | 4 | 5 | 3 |
| Links updated, original vector inventory | 0 | 0 | 3 |
| Replay after simulated complete commit | 0 | 0 | 0 |
| Change either model or chunker revision | 6 | 6 | 4 |

### Inputs and safeguards

- `--previous` must reproduce the last committed links. `--current` is a new,
  complete source snapshot. Each directory contains JSON Lines in
  `documents.json` and a single `manifest.json` record. The check rejects an
  unconfirmed or empty snapshot, missing revisions, incorrect totals, duplicate
  tenant/document pairs, mismatched snapshot IDs and missing eligible text.
  Use immutable snapshots and trusted counts. Counts alone cannot prove
  completeness. Never pass an incremental change feed as a full snapshot.
- Each document is one chunk. The vector key combines tenant, policy revision,
  model revision, chunker revision and SHA-256 of the UTF-8 body. A link adds
  the document ID. Equal text can share a vector only within the same scope.
  `staff-v1` and `private-v1` represent fixed reader sets per tenant under the
  same policy rules on both snapshots. Other or missing policies are denied.
  Change the policy revision whenever readers change. If you change the
  allowlist itself, compare against the committed links or reconstruct them
  with the original allowlist first. Applying today's rules to both snapshots
  can hide links that still need to be revoked.
- `--inventory` lists the keys of **available** vectors as JSON Lines. Supply
  confirmed successes from the sink. Stale inventory can hide missing vectors.
  Retain the input revisions and inventory version with the run.

### Staging and replay

On Kubernetes, `job.yaml` stages a fresh directory under
`/data/retrieval/<Spark application ID>/` for each application. Use a single
writer and discard incomplete attempts. Require successful completion and
verify the final JSON `manifest` against the intended snapshots and revisions
before consuming either Parquet dataset.

- `coverage` has an `add` or `keep` row for each eligible current document,
  an `exclude` placeholder for each denied document and a `remove` row for
  each obsolete link. `missing` flags eligible links without a matching vector.
  Removing one link can leave other references to the same vector.
- `requests` selects one representative document ID per missing key. Before
  embedding, retrieve the authorized source from the pinned snapshot and
  verify the digest and current access again. Enforce revocations at query
  time immediately, even while a refresh is pending.

The application prints aggregate counts. Its `publish_allowed` check requires at
least one eligible key, zero missing keys and no pending link changes. A true
result cannot authorize publication or prove a sink commit. Apply changes and
verify the index separately before advancing the committed snapshot. Keep
staging, digests and raw logs private. Check whether even small aggregate counts
are safe to share with an agent. The shared demo volume is for synthetic data.

### Batch prediction and evaluation

For local inference, build a reviewed image with a pinned model and dependencies.
Use [Spark's batch prediction UDF](https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.functions.predict_batch_udf.html)
on revalidated requests. For a paid API, hand the request keys to a rate-limited
worker that deduplicates retries and reconciles successful responses by key.
[Spark can retry tasks](https://spark.apache.org/docs/4.3.0/configuration.html#scheduling),
so calling that API per row can repeat charges.

To prepare a separate evaluation cohort, start with approved, redacted
`traces` and `references` DataFrames for one tenant and fixed input versions.
This example keeps matched requests for one model and stops on conflicting
observations. Choose a new private `cohort_path` for each version.

```python
from pyspark.sql import functions as F

matched = (
    traces.where("model = 'm1'")
    .select("request_id", "question")
    .join(references.select("request_id", "expected_response"), "request_id")
    .dropna()
    .distinct()
)
if matched.groupBy("request_id").count().where("count > 1").take(1):
    raise ValueError("Conflicting evaluation records")
matched.select(
    F.create_map(F.lit("question"), "question").alias("inputs"),
    F.create_map(F.lit("expected_response"), "expected_response").alias("expectations"),
).write.parquet(cohort_path)
```

Track unmatched requests separately. The evaluation system can read the
Parquet as a [Spark DataFrame for MLflow](https://mlflow.org/docs/latest/genai/eval-monitor/running-evaluation/eval-examples/#evaluate-using-a-spark-dataframe)
and choose a compatible prediction function and scorers. Both handoffs are
optional adaptations. The starter image includes no model or MLflow dependency.

## Submit on Kubernetes

Configure namespace `spark` and service account `spark` as described in
[Getting Started](getting_started.md). The job definitions mount the same PVC at
`/data` in **both** driver and executor templates. This is required: a driver's
local filesystem is not shared with executor Pods.

`examples/starters/storage.yaml` requests `ReadWriteMany`. Select an RWX-capable
StorageClass for your cluster and ensure it grants write access to group `185`.
The templates set `fsGroup: 185`, but storage provisioners differ in how they apply
ownership. For a single-node demo only, `ReadWriteOnce` can be used instead.

```bash
kubectl apply -f examples/starters/storage.yaml
kubectl -n spark get pvc spark-starter-data
```

Continue only when the claim is `Bound`. For a local kind cluster, preload the
images; the job files use `image_pull_policy: Never`:

```bash
kind load docker-image starter-etl:4.3.0 starter-lakehouse:4.0.5 starter-retrieval:4.3.0
uv run --no-sync spark-on-k8s job validate examples/starters/etl/job.yaml
uv run --no-sync spark-on-k8s job plan examples/starters/etl/job.yaml --output json
uv run --no-sync spark-on-k8s job submit examples/starters/etl/job.yaml --timeout 300
uv run --no-sync spark-on-k8s job submit examples/starters/lakehouse/job.yaml --timeout 300
uv run --no-sync spark-on-k8s job submit examples/starters/retrieval/job.yaml --timeout 600
```

For another cluster, push the images to a registry it can access, then update the
job files' image names and use `IfNotPresent`. Change the input and output paths
for your own data. Data paths must be accessible to every Pod; the client does not
upload local datasets. The same job files can be loaded with `JobSpec` and passed
to an [Airflow operator](jobs.md#python-and-airflow).

The lakehouse job uses a Hadoop catalog on the shared filesystem at
`file:///data/lakehouse`. It requires a filesystem with appropriate atomic rename
semantics. For object storage, configure a suitable catalog (for example REST)
and storage connector instead of changing this local path to an S3 URI. Follow
[Iceberg catalog configuration](https://iceberg.apache.org/docs/latest/spark-configuration/)
and keep credentials in Kubernetes Secrets or workload identity.

Deleting a driver does not delete these output datasets or the PVC. The local
checks and CI container checks validate Spark computation and data results;
shared-storage provisioning and Kubernetes execution of these particular starter
jobs still depend on the target cluster. The separate compatibility workflow
also exercises actual Kubernetes submission and driver-owned resource cleanup.

## Adaptation contracts

The ETL example records the first matching rejection reason. When a row violates
multiple rules, later reasons are not retained. Keep that precedence in mind when
diagnosing upstream input; a production extension should use stable rule IDs and
explicitly decide whether multiple reasons or raw records may be retained.

Latest-event deduplication is not point-in-time feature reconstruction. For
example, a change received after a prediction timestamp must be excluded from
that prediction's training features even when it is the latest update today.
Replay determinism does not establish historical feature correctness.

For CDC adaptation, define an authoritative source sequence and deletion policy.
Equal event timestamps, backfills and delete-then-reinsert events cannot be
ordered safely by timestamp alone. This starter is a batch demonstration, not a
database CDC connector contract.

Lakehouse `before_snapshot`/`after_snapshot` values are observed table state.
They do not independently prove which writer committed a snapshot. Keep the
single-writer restriction when interpreting the example as execution evidence.

To adapt an Iceberg example to Delta or Hudi, begin with a complete, reviewed
connector configuration. Job profiles recursively merge maps: adding a Delta
setting does not remove inherited Iceberg catalog keys. Inspect the effective
plan before submission and qualify the chosen Spark/Scala/connector combination.
A shared 1Gi demo PVC is a dataset/output mount, not a recommended Spark shuffle
layout, production storage capacity baseline or data retention policy.
