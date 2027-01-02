# Plan a reproduction and preview an incident notification

These experimental commands work offline with a **private evidence bundle**
from `spark-on-k8s run capture`. Keep the original in trusted storage. A receipt
alone lacks the observed settings and a [shareable inspection](run-inspection.md)
intentionally omits the identity needed to compare a job.

## Compare the original job before changing it

From a source checkout, try the synthetic evidence and the matching
[SparkJob](jobs.md) with its base settings and then its named profile.

```bash
spark-on-k8s run reproduce tests/fixtures/evidence.json \
  --job integrations/mcp/examples/job.yaml --plan-only

spark-on-k8s run reproduce tests/fixtures/evidence.json \
  --job integrations/mcp/examples/job.yaml --profile more-overhead --plan-only
```

The first plan shows 1,024 MiB of recorded executor memory overhead and
512 MiB proposed. The profile restores 1,024 MiB. Check the increased
`proposed_peak_requests` against the test environment's budget. A null peak
means the planner could not bound the requests.

For a real incident, supply the version-controlled job and profile used for
that attempt. Review the job and referenced local templates before loading
them. The command renders the normal offline plan and requires the original
namespace, matching application name and matching application path. Both
the source values and the effective launcher arguments must match the captured
fingerprints. Missing, overridden or normalized names can prevent a match.
An identity mismatch exits 1 with `error.code=identity_mismatch`. The output
contains no names, fingerprints, pod manifests, connection details or arguments.

An exit of 0 means the comparison ran. Read the plan before any separate test.

* Review `changed_settings` and `uncomparable_settings` for selected driver
  requests, limits, deadlines and Spark properties. Memory values use MiB.
  Settings absent on both sides are omitted. The comparison cannot recover
  application code, arguments, dependency versions or input snapshots.
* A matching image reference can resolve to different bytes. Verify the
  original runtime digest independently and pin it for the test. The tool
  neither pulls images nor verifies their contents.
* Check prior output commits and external effects. Prepare a separate
  isolated namespace with restricted credentials, a bounded input snapshot
  and disposable destinations. Review admission, quotas and the required
  checks with the execution owner.

`--plan-only` is required. There is no execution mode. The Python equivalent
is `spark_on_k8s.reproduction.plan_reproduction(bundle, job)` with a validated
bundle and a `JobSpec`.

## Preview a notification

```bash
spark-on-k8s run notification tests/fixtures/evidence.json --format webhook
spark-on-k8s run notification tests/fixtures/evidence.json --format slack
spark-on-k8s run notification tests/fixtures/evidence.json --format teams
```

The JSON result contains a `payload` for a generic webhook,
[Slack text](https://docs.slack.dev/messaging/sending-messages-using-incoming-webhooks/)
or a [Teams Adaptive Card](https://learn.microsoft.com/en-us/microsoftteams/platform/webhooks-and-connectors/how-to/connectors-using).
No command accepts a destination or sends anything. The preview projects
the recorded inspection only. It omits identifiers, timestamps, links,
logs and separate historical output checks. It shows at most three finding
groups and three suggested checks. Review the complete report locally.

A worker can also call `render_notification` with a successful `run inspect`
dictionary or the event argument of
[`on_spark_incident`](airflow.md#saving-incidents-across-retries). The example
below queues a preview only when the deployment explicitly enables it.
`approved_queue` is a private, deployment-provided queue with a bounded write.

```python
import os

from spark_on_k8s.notifications import render_notification


def queue_incident(target, event):
    if os.environ.get("ENABLE_SPARK_NOTICES") != "yes":
        return
    payload = render_notification(event, format="slack")
    approved_queue.put(payload, timeout=1)
```

Attach the function to the operator with `on_spark_incident=queue_incident`.
Keep the private target out of the message. An authorized delivery worker
chooses the approved destination, manages credentials and retries, and checks
access before delivery. A detached handoff and a cleanup error after Spark
success have no inspection. Neither establishes that the output is safe to
publish.
