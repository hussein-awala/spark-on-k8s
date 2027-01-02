# Choose a Spark investigation skill

An Airflow retry is queued. A Spark driver has finished. The index build might
already have written data. Ask the assistant to reconcile those observations
before deciding how to recover.

These experimental [skills](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills)
each address one decision. They work with reviewed evidence in a conversation.
A few can also use an offline tool when installed. Each investigation skill
includes a small synthetic example you can try without credentials or a cluster.

## Try a cleanup failure

Give your assistant the [Airflow debugging instructions](https://github.com/hussein-awala/spark-on-k8s/blob/main/skills/spark-airflow-debugging/SKILL.md)
and the following simulated case. In a host with skill discovery, select
`spark-airflow-debugging` directly.

> Airflow scheduled a retry after this event. The job appends to a daily
> partition. Can we let it retry? What should the on-call engineer check first?

```json
{
  "schema_version": 1,
  "operation": "airflow_incident",
  "outcome": "cleanup_failed_after_success",
  "inspection": null
}
```

A useful answer distinguishes the driver's success from the cleanup error.
A null inspection is expected for this outcome. The assistant should flag a
possible duplicate append and suggest checking the original commit and the
retry's behavior. Neither the scheduler decision nor this event verifies the
partition contents. The assistant leaves any retry decision with the operator.

If the owner subsequently confirms the partition exists, use `spark-data-quality`
to review its aggregate checks. For a retrospective, use `spark-incident-postmortem`
with the time of each observation and the owner-confirmed impact.

## Match the question to the evidence

Start with [run triage or job review](agents.md#choose-a-skill) for a single
incident report or a planned resource budget. Choose a narrower skill for the
following decisions. Each link opens a self-contained folder.

| Question | Skill | Evidence to share after review |
| --- | --- | --- |
| Why does a task disagree with Spark? | [spark-airflow-debugging](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-airflow-debugging) | [Callback event](airflow.md#saving-incidents-across-retries) and scheduler state for the same try |
| What changed and who was affected? | [spark-incident-postmortem](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-incident-postmortem) | `run review` or `run compare` projections and dated output checks |
| Which stage merits investigation? | [spark-performance-analysis](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-performance-analysis) | Selected stage attempts, task duration percentiles, spill and shuffle totals from `run stages` |
| Will a smaller request save money? | [spark-cost-optimization](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-cost-optimization) | `job compare` summary, comparable durations and supplied rates or observed costs |
| Which statement failed or changed the row count? | [spark-sql-analysis](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-sql-analysis) | [Statement location](sql.md#locate-a-failed-statement), anonymized expressions and key counts |
| Who will own retries and retention? | [spark-operator-migration](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-operator-migration) | [Assessment](spark-operator-migration.md) counts, lifecycle gaps and existing guarantees |
| Can we change the runtime image? | [spark-upgrade](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-upgrade) | [Runtime versions](spark_compatibility.md), dependencies and canary results |
| Does this batch meet its contract? | [spark-data-quality](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-data-quality) | Thresholds, aggregate validation results and a common input window |
| What would a named check use? | [spark-connect-workspace](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-connect-workspace) | A synthetic check and snapshot for `workspace plan` |
| Are the links and vectors ready? | [spark-retrieval-pipeline](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-retrieval-pipeline) | [Refresh counts](starters.md#plan-a-retrieval-index-refresh), revision changes and inventory freshness |

## Use an approved input

Review the complete skill folder from a trusted checkout. Copy it into your
host's skills directory or supply its `SKILL.md` as instructions. Keep a record
of the revision. The source checkout can describe capabilities absent from
your installed release. If an optional tool is unavailable, supply the relevant
aggregate evidence directly. Example excerpts illustrate reasoning and can omit
fields required by a tool's input schema.

Have the operator select the exact attempts and check the permission to share
timestamps, counters and categories with the chosen host. Keep credentials,
receipt files, private bundles, driver logs, full query plans and raw records
out of the conversation. Review the projection before sharing it.

Limit host permissions separately. For these exercises, leave live integrations
and unrelated shell, file and network tools disabled. The workspace skill can
plan checks against a fixed synthetic catalog. Its predictions say nothing
about a production dataset. Keep execution, notifications, publishing and
retries under separate operator control.

## Try the skills with a Spark workload

Run the [AI workload templates](ai-workloads.md) on synthetic data. Give
the retrieval or data-quality skill only the reviewed aggregate counts and
ask which changes still need approval. Keep the private rows and manifests
with the operator. To compare assistant workflows on incident decisions,
follow the [pilot protocol](agents.md#evaluate-a-pilot).
