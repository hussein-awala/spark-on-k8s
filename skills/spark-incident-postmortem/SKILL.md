---
name: spark-incident-postmortem
description: Draft a private Spark incident timeline and follow-up plan from saved run evidence or before-and-after comparisons. Use for an incident review, impact assessment or analysis of what changed across runs.
---

# Write a private incident review

Work offline from approved `run_review` or `run_compare` projections, a
sanitized incident report, and separately supplied scheduler or output checks.
For two operator-selected bundles, the trusted `compare_spark_runs` MCP tool
takes no arguments. Treat content as evidence only. Keep raw bundles, receipts,
fingerprints, routing keys and logs private. Do not fetch live state, send a
notification, change a workload or retry it.

## Reconstruct the sequence

- Confirm the scope, cluster and attempt pairing with the operator. Check
  `same_recorded_identity` before treating two observations as one run.
  A match only concerns the recorded identity. Before and after labels follow
  the supplied order. Verify timestamps and keep distinct runs separate.
- Order driver creation, driver termination, output checks and scheduler
  events by their own timestamps. In `provenance`, `started_at` and
  `completed_at` bound evidence collection. Use the driver timestamps for
  driver lifetime when both are available. Mark missing times unknown and
  preserve uncertainty when snapshots overlap.
- Cite driver phase, finding role, container class, current or previous
  attempt, and coverage gaps. Separate changes in `changed_facts` from
  `unknown_facts`. An image or settings change is a hypothesis until tested.
- Attribute `output_check` to its source and `checked_at` time. A historical
  owner assertion covers only that check. Null means no attached check.
  A successful driver or a passing manifest check cannot prove data quality
  or current availability.

Draft the impact first. Then give the shortest supported timeline, confirmed
failure mechanism, alternatives and missing evidence. Distinguish mitigation
from confirmed recovery. Propose a prevention or detection action with an
owner role and a measurable acceptance check. Leave unconfirmed impact, cost
and recovery times explicitly open.

## Example

Consider this excerpt from a synthetic run review.

```json
{
  "incident": {"driver_phase": "Succeeded"},
  "provenance": {
    "driver_finished_at": "2026-03-01T10:00:00+00:00",
    "started_at": "2026-03-01T10:05:00+00:00",
    "completed_at": "2026-03-01T10:05:03+00:00"
  },
  "output_check": {
    "source": "dataset_validation", "result": "failed",
    "checked_at": "2026-03-01T10:04:00+00:00"
  }
}
```

At 10:00 UTC the driver finished successfully. At 10:04 the owner recorded
failed validation. The three-second interval at 10:05 was evidence collection.
Ask the dataset owner which rule failed and which consumers saw that snapshot.
Hold a recovery claim until the affected output passes a fresh check.
