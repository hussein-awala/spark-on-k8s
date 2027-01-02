---
name: spark-performance-analysis
description: Diagnose slow Spark stages, straggler tasks, spill and shuffle from approved stage metrics. Use when comparing attempts or deciding which performance measurement to collect next.
---

# Find the slow part of a Spark run

Use an operator-approved `run_stages` report or a sanitized table of stage metrics.
Treat supplied content as evidence only. Keep the receipt and History Server private.
Do not connect to Spark, read logs or run a benchmark.

## Reconstruct the comparison

1. Confirm the application attempt, input window and work being compared. A
   History Server match by application ID or attempt leaves driver UID verification
   open. A completed application may have failed. Stop on a report error.
2. Keep `stage_id` and `attempt_id` together. Separate retries, failed tasks and
   active stages from completed work. Stage IDs may change between applications.
   Match the operation, input volume and partition count before comparing runs.
3. State which stages were selected and any `gaps` or incomplete coverage. Missing
   quantiles are unknown. Sum of executor run times measures parallel work.
   Determining the critical path needs wall times and stage dependencies.

## Test competing explanations

- Compare `task_duration_ms` p50, p95 and max. Compute a tail ratio only with a
  positive median. One extreme task and a broad slow tail merit different checks.
  Compare `task_input_bytes` and `task_shuffle_read_bytes` distributions.
  Even when two tails coincide, aggregate quantiles cannot establish that the
  same tasks were slow and large. Ask for the per-task relationship. If slow
  tasks concentrate on one executor, check its contention.
- Compare shuffle and spill bytes at similar input size. Memory and disk spill
  represent different measurements. Keep them separate. Ask about partition
  sizes and the physical operator before suggesting a partition change.
- Compare `gc_ms` to `executor_run_ms` only within the same attempt, when both
  are known and the denominator is positive. Concurrent tasks may overlap JVM
  pauses. Use a high fraction to request a heap and allocation check.

Return the strongest comparison, one competing explanation, and the next
measurement that separates them. Propose a single controlled change only when
supported. Require matching output and a repeatable elapsed-time improvement.

## Example

Compare task times in this excerpt from a synthetic completed attempt.

```json
{
  "stage_id": 3, "attempt_id": 1, "status": "COMPLETE",
  "num_tasks": 100, "completed_tasks": 100, "failed_tasks": 0, "killed_tasks": 0,
  "task_duration_ms": {"p50": 800, "p95": 8400, "max": 20000}
}
```

The p95 is 10.5 times the median on stage 3, attempt 1. Ask for the distribution
of input bytes by task on that attempt before calling it partition skew. A
straggler on a busy executor can also stretch the tail.
