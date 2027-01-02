# AI workloads on Spark

The `examples/starters/ai/` project runs two synthetic support workloads on
Spark 4.3.0. Use `--task refresh` to prepare missing embeddings and plan index
changes, `--task datasets` to run a small classifier and prepare training and
evaluation data, or `--task all` for both. The job runs on CPUs with no model
service, embedding charges or index writes.

## Run the checks locally

From the repository root, build the image and run the same output checks as CI.

```bash
docker build -f examples/starters/ai/Dockerfile -t starter-ai:4.3.0 .
docker run --rm --network none --memory 2g --cpus 2 -e SPARK_LOCAL_IP=127.0.0.1 \
  --mount "type=bind,source=$PWD/tests/integration/starters/check_ai.py,target=/opt/spark/work-dir/check_ai.py,readonly" \
  --entrypoint /opt/spark/bin/spark-submit starter-ai:4.3.0 \
  --master 'local[2]' --conf spark.ui.enabled=false --conf spark.driver.host=127.0.0.1 \
  /opt/spark/work-dir/check_ai.py --project /opt/spark/work-dir/starters \
  --work-dir /tmp/starter-check --spark-version 4.3.0
```

Look for `SPARK_STARTER_OK`. The check reads back the private Parquet files,
simulates a committed index, verifies replay and tests conflicting labels.
The container discards its files on exit.

| Output | Expected result |
| --- | --- |
| `chunks` | 7 paragraphs from 4 eligible documents |
| `review` | 2 documents held for human review, with rule IDs only alongside their source identities |
| `coverage` | 6 links to add, 1 to keep, 5 to remove, 3 documents excluded |
| `requests` | 5 missing vector keys across 4 scoped batches of at most 2 requests |
| `evaluation` | 3 scored requests, including 1 mismatch. One additional request lacks a reference |
| `training` | 2 distinct labeled examples after exclusions and deduplication |

## Refresh paragraph embeddings

Under `--source`, supply immutable `previous/` and `current/` directories and
`inventory.json` using the [retrieval starter input contract](starters.md#inputs-and-safeguards).
The previous snapshot must reproduce the last committed links. Use the actual
successful vector keys as inventory, even if a previous batch only partly
succeeded. A missing or incomplete source snapshot can imply spurious removals.
The starter validates both manifests and record counts. You must still establish
that the source and inventory are authoritative.

Each snapshot's `chunker` selects fixed review rules and paragraph boundaries.

| Revision | Synthetic redaction review checks |
| --- | --- |
| `paragraphs-v1` | Flag an email-shaped string |
| `paragraphs-v2` | Also flag case IDs such as `CASE-1234` regardless of letter case |

Unknown revisions fail. A match anywhere holds the entire document, even
paragraphs before the match. The owner can redact the source and provide a new
approved snapshot. A missing or unknown access policy excludes the document
without creating a review record. These patterns miss many kinds of sensitive
data and can flag harmless text. Use separate authorization and privacy review
before working with real data. Give any new rule set a new revision.

Blank lines separate nonempty paragraphs. The link replaces the original
document ID with a JSON pair of source ID and zero-based ordinal. The vector
key still combines tenant, policy, model, chunker and text digest. In the
fixture the guide and FAQ share one new paragraph. Equal text under another
tenant or policy needs its own vector. Moving a paragraph can change links
while reusing an existing vector. Coverage counts links per paragraph and
keeps one anonymous placeholder per excluded document. Its row counts differ
from the one-document-per-link example.

For a batch worker, group `requests` by `tenant`, `policy`, `model`, `chunker`
and `batch`. Set `--batch-size` between 1 and 1000. Use `request_id`, derived
from the full vector key, to reconcile retries. Batch numbers can change.
Join each request to `chunks` on all vector key fields and `doc`, then verify
access and digest again before inference. Enforce revocation at query time
immediately. A removed link can leave other references to its vector.

Verify the vector and index commits separately before advancing the snapshot.
On replay with both snapshots set to the current data and a confirmed complete
inventory, the expected additions, removals and embedding requests are all zero.

## Prepare evaluation and training data

Use `traces.json` and `references.json` from the same frozen source version.
Each trace has a tenant, policy, request ID, question, purpose-specific approval
and split (`training` or `evaluation`). Exact retries collapse. Conflicting
records for the same tenant and request ID stop the run. Only approved traces
under a known policy that pass the `paragraphs-v2` review checks proceed.
The label join includes tenant, policy and request ID. Missing references are
counted and omitted from labeled outputs.

Spark SQL applies a frozen two-feature logistic classifier to evaluation
questions in batch. It scores billing and account-access terms using illustrative
weights. A billing score of at least 0.5 selects `billing`, otherwise `access`.
Filter `evaluation` by `cohort = 'mismatch'` to inspect errors. The example
misses a discount request. The `inputs` and `expectations` maps can also feed a
[separate evaluation workflow](starters.md#batch-prediction-and-evaluation).

Training uses lowercase questions with collapsed Unicode whitespace. It removes
matching evaluation prompts within the same tenant and policy, including
unlabeled holdouts. Duplicate training questions collapse when labels agree.
Conflicting labels stop the run. Near-duplicates and overlaps across scopes
require separate review before combining datasets.

## Use the portable job

The supplied [job file](jobs.md) selects both workloads. Validate and inspect
the plan offline from an [installed checkout](installation.md).

```bash
uv run --no-sync spark-on-k8s job validate examples/starters/ai/job.yaml
uv run --no-sync spark-on-k8s job plan examples/starters/ai/job.yaml --output json
```

For a local kind cluster, first follow the [starter storage setup](starters.md#submit-on-kubernetes)
through the bound claim. Then load the image built above and submit the job.

```bash
kind load docker-image starter-ai:4.3.0
uv run --no-sync spark-on-k8s job submit examples/starters/ai/job.yaml --timeout 600
```

Each application stages a fresh directory at `/data/ai/<Spark application ID>/`.
Keep it private. Files contain approved text, labels, identities and digests.
The shared demo PVC is for synthetic data. Require a successful job and check
the final JSON `manifest` against the intended run before using any files.
Discard partial attempts and retain source versions separately. Share only
approved aggregate counts with agents, considering small groups. Raw logs and
Parquet outputs stay with the data owner.
