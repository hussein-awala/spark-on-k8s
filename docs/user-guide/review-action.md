# Review SparkJobs in pull requests

Use the experimental `review-spark-job` GitHub Action to catch invalid
[**SparkJob** files](jobs.md) and review how a change affects CPU and memory
requests. The action checks the base and every named profile. It writes a
[GitHub job summary](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-commands#adding-a-job-summary)
and a short status for follow-up automation. It never submits a job, contacts
Kubernetes, calls a model or posts a comment.

For example, increasing memory overhead by 512 MiB on each of two executors
adds 1,024 MiB to the peak. With a 5,120 MiB budget, a passing base can hide a
failure in the production profile.

| Candidate | Max executors | Initial | Peak | Peak change | Budget |
| --- | ---: | ---: | ---: | ---: | --- |
| Base | 2 | 3 / 4608 | 3 / 4608 | +0 / +0 | pass |
| Profile 1 | 2 | 3 / 5632 | 3 / 5632 | +0 / +1024 | over memory |

Each pair shows CPU cores / MiB. Compare the executor count, heap and overhead
with the intended change before raising the limit.

## Add a workflow

Save this as `.github/workflows/review-spark.yml` in the repository containing
your job. Replace `REVIEWED_COMMIT_SHA` with the full commit SHA of a trusted
spark-on-k8s revision that contains the action. Replace both job paths and
choose limits for one run. The two checkouts compare the pull request merge
result with the base commit.

```yaml
name: Review Spark requests
on: pull_request
permissions:
  contents: read

jobs:
  spark:
    runs-on: ubuntu-24.04
    timeout-minutes: 5
    steps:
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        with:
          path: candidate
          persist-credentials: false
      - uses: actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1 # v7.0.1
        with:
          ref: ${{ github.event.pull_request.base.sha }}
          path: baseline
          persist-credentials: false
      - uses: hussein-awala/spark-on-k8s/.github/actions/review-spark-job@REVIEWED_COMMIT_SHA
        id: review
        with:
          file: candidate/jobs/orders.yaml
          baseline: baseline/jobs/orders.yaml
          max-cpu: "3"
          max-memory-mib: "5120"
```

For a new job, omit the second checkout and `baseline`. Repeat the action for
each file you want to check. To try it without blocking on review findings,
add `enforce: "false"` under `with`. Keep the job read-only, with static file
paths and limits, no secrets and no steps that execute pull request code.
Use the pinned external action even when reviewing a change to the action
itself. Follow [GitHub's secure use guidance](https://docs.github.com/en/actions/reference/security/secure-use)
for untrusted contributions.

The runner needs Linux, Bash, GNU `timeout` and Python 3.11+ with `venv` and
pip. Setup downloads `spark-on-k8s==0.14.0` into a temporary virtual environment.
Only the SDK version is pinned. Pip resolves transitive binary wheels at setup,
so the runner needs package index access. Planning then runs offline with a
90-second time limit. There is no checkout installation or dependency on Spark,
Java, an AI provider or a kubeconfig.

## Interpret the result

- `passed` means the candidate validated and every configured budget passed.
  Omit both limits for validation and comparison alone. An unknown peak can
  then appear in a passing review.
- `budget_failed` means at least one candidate profile exceeded a limit or
  its peak was unknown with a limit set. Both limits take positive finite
  numbers. Equality passes. For an unknown peak, check the dynamic allocation
  maximum, templates and resource overrides before assuming spare capacity.
- `invalid` means the candidate could not be reviewed, or the baseline path was
  missing, unreadable or not allowed.
  Resolve unsupported settings, missing files or validation failures first.
  On **trusted** files, run `spark-on-k8s job validate --all-profiles FILE`
  to see detailed errors. A baseline file that exists but fails validation or
  uses unsupported templates does not block the candidate. The summary explains
  the problem and omits the peak changes, so a pull request can repair a broken job.

Read the fixed status from `steps.review.outputs.status`. By default, the last
two statuses fail the step. Advisory mode preserves the status while allowing
the workflow to continue. Setup errors, malformed limits, an invalid `enforce`
setting and tool failures still fail the step and can leave the output unset.
A follow-up tool can branch on the status without ingesting the raw job.
The action requires no pull request write permissions.

Profiles are numbered from one in sorted name order. Deltas compare the same
profile name across files, even when the order changes. The base compares to
the base. New profiles have no delta. Removed profiles are counted. Limits
apply only to the candidate. The summary omits profile names, job identifiers,
arguments, full plans and error text. Anyone with access to the run can still
see resource quantities and workflow inputs.

## Scope and limits

- Each input must be a regular `.yaml`, `.yml` or `.json` file inside the
  workspace with one `spark-on-k8s/v1` SparkJob, at most 1 MiB and up to 32
  named profiles. Absolute paths, parent traversal, symlinks and Git metadata
  paths are rejected.
- Use an inline Pod mapping for `driver_pod_template`. Driver template strings
  and all `executor_pod_template` values are rejected before planning because the
  released SDK can interpret them as local files. Review jobs with local
  templates, including the starter examples, in a trusted checkout instead.
  `executor_pod_template_path` is a path inside Spark. The action does not
  read it and cannot quantify its peak.
- [Capacity estimates](jobs.md#review-cpu-and-memory-requests) cover one run's CPU and memory requests
  before admission. Check quotas, accelerators, storage, concurrency and actual
  runtime behavior separately. Passing review grants no deployment permission.
- Python DAGs, SQL and application code are never imported or executed. For
  Airflow, review the shared SparkJob here and test the DAG and scheduler
  separately. For Spark Operator manifests, use the
  [migration assessment](spark-operator-migration.md) on trusted inputs.
  For interactive offline reviews, see [agent tools](agents.md).
