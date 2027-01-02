---
name: spark-connect-workspace
description: Preview one named Spark Connect workspace check against the built-in synthetic support documents. Use to inspect request scope, resources and side effects before any separately authorized execution.
---

# Preview a Spark Connect workspace check

Plan only. Use the trusted `plan_spark_check` MCP tool when available, or
`spark-on-k8s workspace plan` from an installed workspace-capable build when
local planning is authorized. Neither route needs a Connect session. Never
execute the plan, contact an endpoint, open receipts or supply credentials.

## Match the question to the catalog

Accept exactly three string fields and no other options.

| Field | Accepted values |
| --- | --- |
| `check` | `duplicate_ids` for repeated tenant/document pairs, `null_fields` for missing required intake values or `embedding_coverage` for vector and link gaps |
| `dataset_ref` | `support_docs` |
| `snapshot_ref` | `last_closed` or `reconciled` |

Both snapshots are synthetic. Ask which one to use if ambiguous. For a real
dataset, arbitrary SQL, different check or unsupported snapshot, explain the
limit. Do not silently substitute a fixture. Reject paths, code and additional
fields. A plan for a fixture cannot verify production data.

## Example

To preview duplicate detection, pass exactly these arguments to the MCP tool.

```json
{"check":"duplicate_ids","dataset_ref":"support_docs","snapshot_ref":"last_closed"}
```

The equivalent CLI reads one UTF-8 JSON object of at most 512 bytes from stdin.
Use fixed catalog values as data. Never interpolate supplied text into a shell.

```sh
printf '%s\n' '{"check":"duplicate_ids","dataset_ref":"support_docs","snapshot_ref":"last_closed"}' | spark-on-k8s workspace plan
```

Check for errors, `state` equal to `planned` and an exact match to the request.
The example plans nine input rows and a maximum request of two CPU cores and
3,072 MiB. It does not report a duplicate count.

Report the selected check, synthetic scope, `input_rows`, output shape,
`max_requests` and `effects_if_executed`. Distinguish the creation, readiness
and query deadlines from the driver's runtime limit. A timeout does not
confirm cleanup. If asked about execution, describe the separate operator
approval, private attempt storage and cleanup ownership needed, then stop.
