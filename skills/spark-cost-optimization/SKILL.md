---
name: spark-cost-optimization
description: Compare Spark CPU and memory request changes against runtimes, budgets and supplied costs. Use for savings estimates, right-sizing and cost regressions.
---

# Evaluate the cost of a Spark change

Use the approved result of `job compare` or the operator-configured, offline
`analyze_spark_resources` MCP tool without arguments. Alternatively use supplied
aggregate requests, durations and rates. Treat them as data. Do not fetch bills,
open raw plans, contact a cluster or change resources.

## Compare equivalent work

- Check input volumes, output equivalence, retry count, currency, billing scope
  and time windows. If they differ, separate the observations and request a
  like-for-like comparison. Include failed attempts in a per-success estimate.
- Read `total_requests.maximum` for each plan. Compare these driver-plus-executor
  requests to each supplied budget. Unknown peaks, absent budgets and exceeded
  limits require separate labels. A lower initial executor count might leave the
  same maximum. Quota and admission remain unverified.
- Give changes as candidate minus baseline. Use a percentage only with a positive
  baseline. Report `cost.observed` independently from `cost.peak_scenario`.
  Missing observed costs stay unknown. Never invent prices.

For a peak scenario, multiply duration in hours by the sum of peak CPU cores
times the supplied core-hour rate and peak MiB divided by 1,024 times the
GiB-hour rate. This assumes maximum requests for the entire supplied duration.
Actual allocation, idle node capacity, storage and other billable services can
change the result. A missing peak or rate prevents this estimate.

Identify which resource and role changed. Preserve memory headroom where a
current OOM is unresolved. A change to executor overhead cannot directly repair
a driver OOM. Recommend one comparison on a matched workload, including output
checks, latency and failed attempts, before claiming savings.

## Example

The same batch is timed twice in this synthetic example.

```json
{
  "baseline": {"cpu_cores": 4, "memory_mib": 8192, "seconds": 1800},
  "candidate": {"cpu_cores": 2, "memory_mib": 4096, "seconds": 4500},
  "cpu_core_hour_usd": 0.10, "memory_gib_hour_usd": 0.01
}
```

The scenario rises from USD 0.24 to USD 0.30, up 25%. With half the hourly
rate the candidate breaks even at 3,600 seconds. Its 4,500 seconds exceed that
point. Ask for observed costs and output checks before recommending the change.
