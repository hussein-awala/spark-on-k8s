# Run one approved Spark verification from an agent

An agent investigating a failed or successful driver can decide to hold, or
launch one **operator-approved verification job**. For example, a failed index
refresh may have committed some links. A fixed SparkJob can count missing
links against an immutable snapshot. The agent learns the verdict, never the
rows. It cannot change the job, choose the snapshot, retry the original
refresh, cancel work or publish an index.

This experimental runner is a **separate executable**. The normal
`spark-on-k8s-mcp` command remains read-only. Running the new command with
an approval can consume cluster resources without another confirmation.

## Set up one approval

1. Deploy the gateway with its distributed batch scheduler enabled. Use a
   dedicated workload principal limited to the approved verification template.
   Register an immutable revision of a reviewed, read-only SparkJob with a
   fixed input snapshot, pinned image, finite runtime and bounded requests.
   Keep the output check independent of that job. The scheduler resolves the
   template. The agent sends no job document or SQL.
2. Run the executor under a separate trusted POSIX identity. Keep its process,
   environment, work directory and credentials outside the agent's shell,
   network and file access. Use an isolated stdio bridge if the model host
   has other tools. Protect access to the bridge. Every caller can spend
   the approval. Keep retries and additional approvals under operator control.
3. Create a fresh private directory (mode 0700) on durable storage supporting
   advisory file locks and fsync. Put the gateway bearer in `token`, optionally
   add a private CA bundle as `ca.pem`, and save a reviewed `run inspect`
   document as `report.json`. Use a timestamped report for the exact terminal
   driver. Confirm the cluster, receipt and snapshot independently.
4. Save `approval.json` in the same directory. It authorizes exactly one
   scheduler request. Use a new UUID, actual limits and an explicit expiry.
   Report age and remaining approval lifetime must each be at most one hour.
   The following operator example assumes the `coverage` revision `r1` is
   registered for the weekly snapshot. Replace the example origin and settings
   with the approved deployment values before running.

```bash
umask 077
export CASE=/private/incident-42
python3 - <<'PY'
import hashlib, json, os, uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

directory = Path(os.environ["CASE"])
with (directory / "approval.json").open("x") as stream:
    json.dump({
        "origin": "https://gateway.example.org:8443",
        "request_id": str(uuid.uuid4()),
        "template": "coverage", "revision": "r1", "snapshot": "weekly",
        "report_sha256": hashlib.sha256((directory / "report.json").read_bytes()).hexdigest(),
        "max_cpu_millis": 3000, "max_memory_mib": 5120, "max_runtime": 180,
        "wait_seconds": 20,
        "expires_at": (datetime.now(timezone.utc) + timedelta(minutes=10)).isoformat(),
    }, stream)
PY
```

The runner checks CPU and memory requests and runtime in seconds against
`GET /v1/templates/{template}` before scheduling. These caps bound the planned
requests. The cluster must enforce actual resource limits. The operator binds
the immutable snapshot to the template revision and the independent verifier.
The snapshot field is a correlation check, never a Spark argument.

## Connect an agent

Install the integration wheel or run `uv sync --project integrations/mcp --locked`
from a trusted checkout. Start the dedicated service in the operator environment.

```bash
integrations/mcp/.venv/bin/spark-on-k8s-agent serve --directory "$CASE"
```

The host connects over stdio. It first calls `inspect_approved_incident` with
no arguments. This returns an opaque `case_id` and the selected incident.
It may then call `decide_spark_verification` with only that `case_id` and
`decision` set to `hold` or `verify_output`. A hold consumes the approval.
The first valid decision wins. Subsequent identical decisions resume
observation. Restart with the same directory if observation was interrupted.

For a non-MCP host, run the equivalent CLI under the trusted operator identity.
Supply only the first command's reviewed JSON to the decision maker. Forward one
line of JSON on stdin to the second command, for example
`{"case_id":"<case_id from inspect>","decision":"verify_output"}`.

```bash
runner=integrations/mcp/.venv/bin/spark-on-k8s-agent
"$runner" inspect --directory "$CASE"
"$runner" run --directory "$CASE" < decision.json
```

## Verify and reconcile

After the scheduled job succeeds, an independent trusted observer checks the
sink's actual commit for the approved snapshot. It atomically publishes
`check.json` in the private directory. Use the exact request, scheduler job
and Pod UID from the authenticated scheduler, and the actual check time after
`ended_at`. An example shape follows.

```json
{
  "request_id": "<approval UUID>", "job_id": "<scheduler UUID>",
  "driver_uid": "<verification driver UID>", "snapshot": "weekly",
  "checked_at": "2027-01-02T10:30:00+00:00",
  "source": "commit_manifest", "result": "passed"
}
```

Sources are `commit_manifest`, `catalog_transaction` or `dataset_validation`.
The observer reports `passed` or `failed`. Only the operator's trusted verifier
may write this file. Schema and timestamp checks cannot authenticate a forged
assertion. The verdict applies to the selected snapshot at the check time.

- `verified` is the only success from `run` (exit 0). Publication remains separate.
- `held`, `declined`, `job_failed`, `unknown`, `awaiting_check` and `check_failed`
  all exit 1. Invalid inputs and unavailable execution return exit 2.
- Each call shares one `wait_seconds` budget (1–60 seconds) across scheduling,
  status reads and the independent check. After a successful job the runner
  keeps the lock and polls only the local file. If the file is still absent
  at the deadline, it returns `awaiting_check`. Repeat the same decision to
  resume. A missing scheduler reply or an invalid assertion yields `unknown`.
  Timing out never requests cancellation. The scheduler enforces the start
  deadline and the job's runtime separately.

Withdrawing the approval stops subsequent inspection and dispatch. The
runner rechecks the approved files before and after each scheduler call and
while waiting for evidence, including the token and optional CA bundle. It
withholds a late verdict if the approval changes. Work already accepted by
the scheduler can continue.
Use operator-side cancellation and independent reconciliation when needed.

Keep `audit.jsonl` private and preserve it across restarts. It records
authorization before scheduling, every submission attempt and the accepted
job ID before polling. Repeated identical observations add no entries. The
runner counts older repeated polls as one observation without rewriting the
file. It stops at 64 prior transitions, a file over 64 KiB or an incomplete
record. A missing submission reply permits
resending only the identical scheduler request ID. Once the job ID is known,
the runner performs status reads only. Never copy or replace a used approval,
rotate credentials in place, or automatically generate a new request ID.
For an expired grant, lost journal or changed token, reconcile through the
scheduler by the original principal and request ID before taking another action.
