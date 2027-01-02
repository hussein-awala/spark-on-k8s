# Preview and run a named workspace check

An agent can translate a question into one of three **experimental** checks.
The base package previews the request offline. A separate operator can authorize
one execution in a temporary Spark Connect workspace. The built-in catalog uses
small, synthetic `support_docs` fixtures. Its results describe those fixtures
only. Neither the CLI nor the SDK accepts prompts, SQL, arbitrary code, storage
locations or connection settings in a request.

## Choose a check

| Question | `check` | `last_closed` | `reconciled` |
| --- | --- | --- | --- |
| How many document IDs repeat within a tenant? | `duplicate_ids` | 1 repeated group in 9 rows | 0 in 7 rows |
| Are required fields missing? | `null_fields` | 1 affected row in 9 | 0 in 7 rows |
| Are eligible documents missing vectors? | `embedding_coverage` | 3 missing keys out of 4 | 0 missing out of 4 |

The first two checks examine synthetic intake records. They count repeated
`(tenant, doc)` groups or rows with a null tenant, document ID or revision.
Only counts leave the workspace. The third checks a separate staged relation
with exclusions and link changes. See [embedding coverage](agent_checks.md#interpret-the-answer)
for the publication rule. A question asking for specific IDs, an unspecified
snapshot, or a different dataset needs clarification before choosing a supported check.

## Plan offline

Send one UTF-8 JSON object on stdin, at most 512 bytes. All three string fields
are required. Duplicate keys, extra fields and unknown choices fail. Send the
proposal as data and keep executable names, options and environment under
operator control.

```bash
printf '%s\n' '{"check":"duplicate_ids","dataset_ref":"support_docs","snapshot_ref":"last_closed"}' \
  | spark-on-k8s workspace plan
```

The version 1 JSON result has `operation: workspace_plan`, `state: planned`,
the three references, input size, potential writes, resource requests and
deadlines. The plan opens no Kubernetes or Spark connection. It grants no
execution rights and provides no evidence about the data.

In Python, call `plan_check` on a parsed proposal.

```python
from spark_on_k8s.workspace import plan_check

proposal = {"check": "duplicate_ids", "dataset_ref": "support_docs", "snapshot_ref": "last_closed"}
plan = plan_check(proposal)
print(plan["input_rows"], plan["max_requests"])
```

## Authorize one execution

Only a **trusted operator** may run this step. Keep the executable, approval
flags, attempt directory and service account unavailable to the agent. Review
the caller, target cluster, exact request, image digest, cost and expiry outside
the model. The runner compares the request to that independently supplied
approval. Access control and concurrency limits belong to the hosting system.

Follow the [private runner requirements](agent_checks.md#run-once-with-operator-approval).
Install the wheel with the Connect extra and `pyspark-client==4.3.0` inside
an isolated virtual environment. The query subprocess uses Python's `-I` mode,
which ignores user-site packages and `PYTHONPATH`. Use a dedicated Linux process
in the approved cluster. The built-in server uses the `spark` namespace
and driver service account, one executor and the pinned Spark 4.3.0 image.
Restrict plaintext Spark Connect access to the runner. Provide a private
durable volume supporting hard links and atomic rename, enforce an outer
deadline and assign an independent cleanup owner. Disable automatic retries.

The following command **creates and deletes Kubernetes resources**. Supply the
proposal through stdin and the approved names through trusted operator flags.

```bash
printf '%s\n' '{"check":"duplicate_ids","dataset_ref":"support_docs","snapshot_ref":"last_closed"}' \
  | spark-on-k8s workspace execute \
      --approved-check duplicate_ids --approved-snapshot last_closed \
      --directory /private/checks/attempt-42
```

The equivalent Python operation uses a new private attempt directory. Keep
the approval independent of `proposal`. Run only one of these examples for
a given approval.

```python
from spark_on_k8s.workspace import workspace

approved = {"check": "duplicate_ids", "dataset_ref": "support_docs", "snapshot_ref": "last_closed"}
with workspace(approved=approved, directory="/private/checks/attempt-42") as session:
    session.run_check(proposal)

print(session.result)
```

Entering the context creates no resources. Calling `run_check` consumes the
approval, even on a mismatch. A matching request triggers a new budget
check and a bounded operation. The server is cleaned up inside that call.
The SDK releases `session.result` only after successful context exit. Use
a fresh approval and directory for any subsequent check.

## Verify the outcome

A successful CLI execution can report a failed data-quality rule.

```json
{
  "schema_version": 1,
  "operation": "workspace_execute",
  "error": null,
  "state": "verified",
  "manifest_ref": "313d29c37eff453ea2894e2593782143",
  "source_records": 9,
  "duplicate_ids": 1,
  "passed": false
}
```

Here, one tenant and document ID pair repeated. The null check instead returns
`rows_with_nulls`. For embedding coverage use `publish_allowed` and the seven
counts. No check publishes data. The SDK returns the same aggregate without
the CLI's `schema_version`, `operation` and `error` fields.

The runner limits creation to 90 seconds, readiness including pending time to
120 seconds and the isolated query process to 60 seconds. The driver also has
a 300-second hard runtime after pod start. The verifier checks the server
receipt, attempt, request, application identity, commit marker and exact
fixture counts. It requires confirmed absence of the driver and both Services
before releasing the aggregate. Check executor cleanup separately.

Treat any error or missing result as inconclusive. The CLI exits 1 on operation
errors, 2 on invalid options, 5 on timeout and 130 on interruption. Reconcile
[private receipts and any partial creation](agent_checks.md#interpret-the-answer)
before another attempt. The manifest reference is opaque. Never pass private
artifacts, stderr or cluster credentials to an agent.

## Plan with an agent

Install the [MCP adapter and matching SDK](live-investigation.md). Start
`spark-on-k8s-mcp --plan-checks` in a dedicated session. The single tool,
`plan_spark_check`, accepts only the three catalog fields. For example,
the host can pass this request.

```json
{"check":"duplicate_ids","dataset_ref":"support_docs","snapshot_ref":"last_closed"}
```

The result previews the input size, resource ceiling, time limits and side
effects of a possible execution. No result rows or check outcomes are available
at planning time. The tool has no execution mode. Keep cluster credentials and
operator approval outside the assistant's environment.
