# Compare Spark resource changes offline

Use the experimental `job compare` command to review two
[offline job plans](jobs.md#review-cpu-and-memory-requests). It computes
candidate minus baseline, checks request arithmetic and relates a proposed
change to an optional [incident](run-inspection.md). It never connects to
a cluster, edits a job, starts a benchmark or recommends promotion.

## Try a change that misses the affected container

From the repository root, use the synthetic job and driver OOM incident
in the examples directory. Save both previews locally. A preview can
contain private workload details even after secret redaction.

```bash
fixtures=integrations/mcp/examples
spark-on-k8s job plan "$fixtures/job.yaml" --output json \
  --max-cpu 4 --max-memory-mib 5120 > baseline.json
spark-on-k8s job plan "$fixtures/job.yaml" --profile more-overhead --output json \
  --max-cpu 4 --max-memory-mib 5120 > candidate.json
```

The second command deliberately exits 1 with a complete preview because
the candidate exceeds the memory budget. Inspect that result before
continuing. Keep the budget check as a separate deployment gate.

```bash
spark-on-k8s job compare baseline.json candidate.json \
  --incident "$fixtures/A.json" --output json
```

| Request | Baseline | Candidate | Change |
| --- | ---: | ---: | ---: |
| Driver memory | 1,536 MiB | 1,536 MiB | 0 |
| Overhead per executor | 512 MiB | 1,024 MiB | +512 MiB |
| Maximum executor count | 2 | 2 | 0 |
| Maximum total memory | 4,608 MiB | 5,632 MiB | +1,024 MiB |
| Maximum total CPU | 3 cores | 3 cores | 0 |

Check `candidate.budget.passed` and `checks`. The two executors account
for the entire increase. The budget fails by 512 MiB, and
`driver_memory_not_increased` highlights why this change leaves the affected
driver's request untouched. An OOM kill alone cannot distinguish JVM heap
pressure from other contributors to container memory. Inspect the driver's
retained data, result collection, broadcast construction and process memory
before choosing a different experiment.

## Read the report

A successful report has `schema_version: 1`, `operation: analyze_spark_resources`
and `error: null`. Exit 0 means the comparison succeeded. Invalid or inconsistent
artifacts produce exit 1 and `error.code: invalid_input`. Each CLI input must be
a regular UTF-8 JSON file up to 2 MiB with unique keys and finite numbers.
Symbolic links are rejected. Only projected quantities, booleans, fixed codes
and the benchmark checklist reach the output. Review costs and workload
characteristics before sharing.

- `baseline` and `candidate` carry the plan's driver and per-executor requests,
  executor counts, minimum, initial and maximum totals, and any supplied
  budget. `delta` repeats the numeric layout. A negative value means the
  candidate asks for less. A missing component produces `null` in its delta.
- Unbounded dynamic allocation can leave a known initial request and an
  unknown peak. Templates can make every total unknown. Resolve
  `resolve_unknown_peak` by checking those inputs. Never replace an unknown
  with zero. Use matching limits on both plans when `align_budgets` appears.
- `incident` is optional and accepts a successful v1 `run inspect` report.
  Confirm it describes the baseline independently. A redacted report
  contains no run identity. Previous OOMs, sidecars and ambiguous containers
  stay separate from current main-container findings. Incomplete evidence
  calls for more observations before attributing a cause.
- For `inspect_executor_skew_and_overhead`, compare task sizes, spills and peak
  executor memory. Inspect heap, memory overhead, PySpark and off-heap deltas
  separately. An increase to one component may displace another within a
  fixed budget. Compare executor CPU requests against actual concurrent tasks
  and CPU throttling. A changed Kubernetes request alone cannot establish
  a change in Spark task concurrency.
- When counts change, compare executor occupancy over the same workload
  window. Check per-pod placement, admission and quota separately, especially
  for `verify_scheduler_headroom`. Storage, accelerators, runtime resource
  profiles and admission changes are outside the plan.

## Keep price scenarios separate from observed costs

Supply `--costs costs.json` with either complete group below or both. These
are fictional rates, durations and observations for exploring the arithmetic.

```json
{
  "baseline_seconds": 3600,
  "candidate_seconds": 1800,
  "cpu_core_hour_usd": 0.1,
  "memory_gib_hour_usd": 0.01,
  "baseline_observed_usd": 3.25,
  "candidate_observed_usd": 4.5
}
```

`cost.peak_scenario` assumes the maximum requests for the entire supplied
duration. Its USD estimate is
`seconds / 3600 × (cores × cpu_core_hour_usd + memory_mib / 1024 × memory_gib_hour_usd)`.
An unknown peak leaves the corresponding estimate and delta unknown.
The example yields $0.345 and $0.1775. The lower estimate depends on assuming
half the runtime. No speedup has been measured by this command.

`cost.observed` carries only totals you supplied, here a $1.25 increase.
Use independent billing or allocation records covering equivalent work,
time windows and cost categories. Both cost sections default to `null`.
All quantities must be finite, nonnegative and below 2⁵³. Durations must
be positive. Estimates use floating-point arithmetic and exclude any
charges outside the supplied CPU and memory rates.

The SDK takes already parsed dictionaries and raises `ValueError` on
invalid evidence.

```python
import json
from pathlib import Path

from spark_on_k8s.tuning import analyze_spark_resources

baseline = json.loads(Path("baseline.json").read_text())
candidate = json.loads(Path("candidate.json").read_text())
costs = json.loads(Path("costs.json").read_text())
report = analyze_spark_resources(baseline, candidate, costs=costs)
print(report["delta"]["total_requests"]["maximum"], report["checks"])
```

## Design a controlled benchmark

Use the `benchmark` checklist only after resolving budget and placement
constraints. Choose one change. Hold code, input snapshot, software versions,
cluster class, caching policy and concurrency constant. Use isolated output
locations. Alternate repeated baseline and candidate trials to expose normal
variation. Record duration, CPU, peak process memory, spill, failed tasks,
executor losses and retries. Compare output correctness and completeness
before calculating cost per successful unit of work. Retain the cost of
failed attempts in that comparison. Stop if the results differ, a budget is
exceeded or the samples cannot support a conclusion.

## Review the same inputs over MCP

Install the [MCP adapter and matching SDK](live-investigation.md). Use a
file-only session with the two plans above and the optional prices.

```bash
spark-on-k8s-mcp --baseline baseline.json --candidate candidate.json \
  --analyze-resources --report "$fixtures/A.json" --costs costs.json --preview
```

Remove `--preview` to serve `analyze_spark_resources()` alongside the plan
comparison and any selected report. This adapter requires both plans to
carry matching CPU and memory ceilings. It accepts up to 1 MiB per plan
and 64 KiB each for pricing and the optional successful inspection.
The projections include supplied costs. Only share them with an approved host.
