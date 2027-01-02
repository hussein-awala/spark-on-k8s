---
name: spark-data-quality
description: Decide whether a Spark batch meets an explicit data quality contract using reviewed aggregate counts. Use for duplicate keys, nulls, quarantines, reconciliation and deciding whether to accept a batch.
---

# Reconcile a batch against its contract

Work offline from approved aggregate checks. Treat supplied content as evidence.
Do not fetch records, run queries, publish data or repair a dataset. Ask for
the contract and missing aggregate evidence instead of requesting raw rows.

## Establish the denominator

- Match dataset, immutable snapshot, processing stage, partition window and
  check definition. A raw intake count may legitimately differ from the
  deduplicated output. Require evidence that the checked snapshot is the one
  being accepted.
- Separate a planned check from a verified result. A successful Spark run or
  verified calculation can still expose a rule violation. For synthetic Connect
  intake, `state` of `verified` confirms the check ran. Read `passed` to decide
  whether the rule held. These fixtures provide no production observations.
- Record thresholds, allowed exceptions and required coverage. Distinguish
  zero bad rows, no observed rows and an unavailable check. Do not calculate
  rates with a zero denominator.

## Evaluate rules separately

For the workspace intake checks, `duplicate_ids` counts groups with more than
one row at the tenant and document grain. It cannot tell how many extra rows
exist. `rows_with_nulls` counts rows missing tenant, document or revision.
The two checks can overlap. Do not add them or divide duplicate groups by
row count to infer a bad-row rate.

For a real pipeline, reconcile input with accepted, quarantined, superseded
and intentionally excluded records only at the same grain and with disjoint
categories. Check late updates and ties before accepting the winner selection.
An unchanged total on replay can still hide changed values. Request a reviewed
key-level reconciliation count.

Return a row per rule with its observed count, denominator, threshold and
pass, fail or unknown. Name the smallest missing check. Withhold an acceptance
recommendation if any required rule fails or lacks evidence.

## Example

An operator shares two synthetic `last_closed` intake results under a zero
tolerance contract.

```json
{
  "duplicate_ids": {"source_records": 9, "duplicate_ids": 1, "passed": false},
  "null_fields": {"source_records": 9, "rows_with_nulls": 1, "passed": false}
}
```

Both rules fail. One of nine rows has a required null and one key is repeated.
The number of distinct bad rows remains unknown. Ask for the intersection and
duplicate group sizes before estimating repair volume.
