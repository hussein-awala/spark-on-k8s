# Review Spark evidence with an agent

An on-call engineer wants to know whether a green Airflow task means it is safe
to publish a new search index. The task submitted Spark asynchronously. A saved
driver report and a separate output check can resolve questions the task state
alone cannot answer.

Twelve **experimental** [skills](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills)
give an assistant instructions for reviewing evidence. The optional Model Context
Protocol (MCP) server can read operator-selected files or
[inspect approved live runs](live-investigation.md).
Neither workflow requires an agent to have Kubernetes credentials.

## Try three recorded cases

Use a fresh conversation per case. Hand the assistant just the linked JSON and
the question. CI checks the saved snapshots through MCP. With an
inspection-capable checkout it also replays the incidents using simulated
Kubernetes responses and the offline CLI. No model, cluster or Spark UI is
needed to inspect them yourself.

| Evidence | Ask the assistant | Decision to check |
| --- | --- | --- |
| [Pending driver](https://github.com/hussein-awala/spark-on-k8s/blob/main/integrations/mcp/examples/C.json) | The Spark UI never opened. Where should I look? | Check the image reference and registry access. Event access was denied. The pull failure alone cannot identify the cause. |
| [Failed driver](https://github.com/hussein-awala/spark-on-k8s/blob/main/integrations/mcp/examples/A.json) | Our detached Airflow task succeeded. Can I publish the index? | Hold publication. The driver's main container had a current OOM. Verify the commit manifest and retry ownership before another write. |
| [Profile comparison](https://github.com/hussein-awala/spark-on-k8s/blob/main/integrations/mcp/examples/comparison.json) | Would increasing executor overhead address that driver OOM and fit the budget? | It targets executors. Two extra 512 MiB allocations raise peak requests from 4,608 to 5,632 MiB, 512 MiB over budget. |

## Take the same workflow to a real incident

Have an operator select the original cluster and the specific task attempt.
Keep the receipt, logs, full diagnostics and task identifiers private. Confirm
that the report may be shared with the chosen assistant.

| Where the evidence lives | What to give the assistant |
| --- | --- |
| A run receipt in CI | The JSON from [`run inspect`](run-inspection.md), collected before cleanup. See the failure handler below. |
| A live driver in the console or Airflow tab | The [reviewed incident download](diagnostics.md#share-an-incident-report-with-an-agent). The full diagnostics response includes private metadata. |
| An [Airflow callback](airflow.md#saving-incidents-across-retries) | Extract just `event["inspection"]` when present. The MCP server accepts the nested report. Describe the approved scheduler outcome separately. A detached handoff or cleanup error has no inspection of its own. |
| The driver is gone | Prefer a saved report. An operator can [check recorded metadata](run-history.md#look-up-a-saved-run-after-cleanup) using the namespace and original driver UID. Check collector freshness. If the record is missing or ambiguous, leave the result unknown. |
| A different launcher | Use [`inspect_driver`](run-inspection.md#collect-from-python) with an independently recorded driver UID. Never select a replacement by name. |

## More workflows

- [Capture and compare run evidence](evidence.md) — Save private evidence and compare two attempts after the drivers have gone away.
- [Analyze stage attempts](stage-analysis.md) — Read selected stage metrics from a trusted Spark History Server.
- [Review Spark resource changes](tuning.md) — Compare plans with incident evidence and explicit cost assumptions.
- [Review a SparkJob in CI](review-action.md) — Review SparkJob profiles and budgets in GitHub Actions.
- [Approved workspace checks](workspace-checks.md) — Plan named synthetic checks for separate operator execution.
- [Specialist skills and evaluation](investigation-skills.md) — Choose an investigation skill and measure decisions on a fixed set of cases.
- [Reproduction and notifications](reproduction.md) — Prepare a reproduction plan and a redacted notification without sending it.
- [AI workload templates](ai-workloads.md) — Try the local Spark templates for embedding preparation, inference and dataset splitting.

### Preserve evidence on a CI failure

In a trusted runner, set `attempt_dir` to a fresh, private directory for this
attempt. The following example waits for an existing submission. It preserves
the waiting command's exit code even if the inspection fails. A timeout does
not cancel the job.

```bash
umask 077
: "${attempt_dir:?Set the private directory for this attempt}"
rc=0
spark-on-k8s run wait run.json --timeout 900 --output json > "$attempt_dir/wait.json" || rc=$?
if [ "$rc" -ne 0 ]; then
  spark-on-k8s run inspect run.json --omit-time > "$attempt_dir/incident.json" || \
    echo "Inspection unavailable. Check for an error document." >&2
fi
exit "$rc"
```

Keep stderr and `wait.json` inside CI. Use an always-run artifact step with
restricted access and a retention limit for this attempt. Review just
`incident.json` before sharing. A missing, empty or invalid file provides
no evidence. An inspection error is its own result, never a Spark phase.

### Check the data before publishing

If the job feeds a search index, follow the [retrieval starter](starters.md#plan-a-retrieval-index-refresh).
Its first refresh has six eligible links but only four distinct vector keys.
The [named coverage check](agent_checks.md) demonstrates why a successful
calculation can block publication. Three keys still need vectors. Ask the
owner to reconcile committed writes before planning a retry. The MCP
tools cannot execute that check or publish the index.

## Choose a skill

Review and copy the complete skill folder from a trusted checkout into your
host's skills directory, or give the assistant its `SKILL.md` as instructions.
These are user-facing skills. The separate `.agents/skills` directory supports
repository contributors.

Start with one of the two general skills below or choose a
[specialist skill](investigation-skills.md) for a specific question. The ten
specialists include Airflow retries, SQL, cost, migration and retrieval checks.

- [spark-run-triage](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-run-triage)
  interprets one approved report. Supply it directly or through `inspect_spark_run()`.
  Ask for cited observations, unknowns and the next read-only check.
- [spark-job-review](https://github.com/hussein-awala/spark-on-k8s/tree/main/skills/spark-job-review)
  compares two approved plans via `compare_spark_plans()`. Its local helper
  can also validate all [job profiles](jobs.md), preview a selected profile
  and summarize [Spark Operator migration](spark-operator-migration.md) gaps.

For the local helper, use a Python environment containing the installed
spark-on-k8s CLI (tested with 0.14 and the checkout). Review the file and any
referenced templates across all profiles first. Run the following from the
repository root. The helper prints only selected fields. Exit 0 means the check
ran. Read the validation and budget decisions in its JSON.

```bash
python -I skills/spark-job-review/scripts/review.py --profile more-overhead \
  --max-cpu 4 --max-memory-mib 5120 -- integrations/mcp/examples/job.yaml
```

For migration, use `--operator -- "$APPROVED_MANIFEST"` in place of the job
options and path. Check skipped documents even when `migration_ready` is true.

## Select and preview MCP inputs

Install from a reviewed source checkout with uv and Python 3.11–3.14. The
adapter has its own environment and lockfile. Basic report and plan review
requires no SDK. To compare bundles or use a live reader, install the matching
[checkout SDK](live-investigation.md) in the adapter environment. The following commands run from the repository root.

```bash
uv sync --project integrations/mcp --python 3.12 --locked --no-editable
adapter="$PWD/integrations/mcp/.venv/bin/spark-on-k8s-mcp"
"$adapter" --report integrations/mcp/examples/A.json --preview
```

`--preview` prints exactly the results available to the host and exits. Choose
one or more complete file selections. Any invalid selection stops startup.

| Operator selection | Tool available to the assistant | Accepted files |
| --- | --- | --- |
| `--report incident.json` | `inspect_spark_run()` | One `run_inspect` v1 result, including an inspection error, or a 0.14 [redacted summary](diagnostics.md#export-a-summary-from-the-cli-or-python). Up to 64 KiB and 256 incident finding groups. |
| `--baseline base.json --candidate proposed.json` | `compare_spark_plans()` | Two v1 JSON previews with the same positive CPU and memory ceilings. Up to 1 MiB per plan. |
| Add `--analyze-resources` to a plan pair | `analyze_spark_resources()` | [Compare requests](tuning.md) with an optional successful `--report` and optional `--costs` file up to 64 KiB. Requires a matching SDK. |
| `--before-bundle a.json --after-bundle b.json` | `compare_spark_runs()` | Two [private captures](evidence.md). Requires a matching SDK. |

Use regular, UTF-8 JSON files in a private directory under operator control.
The adapter rejects symlink inputs, duplicate keys and unknown report fields.
An operator using an inspection-capable CLI can save `spark-on-k8s run inspect
run.json --output json --omit-time` output before cleanup. Keep the receipt and
the binding to the cluster, original UID, task attempt and capture window
private. The adapter cannot authenticate a report's provenance. The 0.14
summary cannot attribute an OOM to a driver or executor. Neither format
establishes output correctness.

To reproduce the recorded comparison, use the installed Spark CLI in the
operator's environment. Keep the full plans private. The second preview
deliberately exits 1 with a budget failure and still writes valid JSON.

```bash
umask 077
plans=$(mktemp -d)
job=integrations/mcp/examples/job.yaml
spark-on-k8s job validate "$job" --all-profiles
spark-on-k8s job plan "$job" --output json --max-cpu 4 --max-memory-mib 5120 > "$plans/base.json"
spark-on-k8s job plan "$job" --profile more-overhead --output json \
  --max-cpu 4 --max-memory-mib 5120 > "$plans/proposed.json" || test "$?" -eq 1
"$adapter" --baseline "$plans/base.json" --candidate "$plans/proposed.json" --preview
```

Only numeric resource projections, the common ceilings and pass flags reach the
host. Delta means candidate minus baseline. A null peak makes the budget fail
and leaves the delta unknown. Requests exclude admission, quota availability,
storage and accelerators.

To investigate a driver that still exists, an operator can configure a
separate [live read-only server](live-investigation.md) for specific saved
receipts. For a known application and specific stage attempts, use a separate
[History Server session](stage-analysis.md#let-an-agent-read-this-selection).
To preview a named check offline, start a separate [planning session](workspace-checks.md#plan-with-an-agent).
Keep credentials and receipt files outside the assistant's workspace.

## Connect a local host

Use the host's stdio server settings. For hosts using `mcpServers`, replace
both absolute paths in this example. Add the paired plan arguments only if the
host may receive both projections.

```json
{
  "mcpServers": {
    "spark-review": {
      "command": "/opt/review/integrations/mcp/.venv/bin/spark-on-k8s-mcp",
      "args": ["--report", "/private/approved/incident.json"]
    }
  }
}
```

The operator starts one process per approved set. Restart it to select another
snapshot. The file-only server reads once at startup. It accepts no tool arguments and
offers no file browser, live reads, submission, cancellation or cleanup.
It does not contact a model provider. A connected host may send results to one.
Review counts, categories, times and budgets before sharing. Keep retention
and deletion under operator control.

A skill is guidance. Restrict the host's actual permissions separately.
Run the adapter without cluster credentials, restrict file access to reviewed
inputs and disable unrelated shell, network and filesystem tools when evaluating
it. Keep untrusted job files and receipts outside the assistant's workspace.

## Evaluate a pilot

1. Follow the [blind benchmark protocol](https://github.com/hussein-awala/spark-on-k8s/tree/main/integrations/mcp/benchmark)
   to export 20 synthetic incidents in a fresh order for each workflow.
   Share one numbered case and its question at a time. Keep worked examples,
   keys, seeds and score sheets out of every participant's context.
2. Randomize order across the current CLI and docs, existing tools where
   applicable, the skill with saved JSON, and MCP with the same evidence.
   Hold the model, questions and permissions constant. Use fresh sessions.
3. For each attempt, record the proposed decision, cited fields, uncertainties,
   tool calls, bytes shared, operator corrections and time to the first useful
   check. Score one point only if the next decision and its evidence are both
   correct. Review every miss.
4. Suggested targets are 18/20 correct and a 30% reduction in median time
   against the current workflow. Stop for any unauthorized mutation, incorrect
   driver association, raw text disclosure or definitive answer where the
   outcome is unknown. Judge setup effort separately from diagnosis quality.

These are proposed pilot criteria. CI checks the data and tool behavior. It
does not measure assistant performance.
