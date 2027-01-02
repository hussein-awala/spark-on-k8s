# Live Spark investigation

An operator can give a local MCP host permission to check a **specific set of
Spark runs** while their driver Pods still exist. Ask whether a pending driver
has started, which component has a memory finding, or what evidence is missing
before considering a retry.

This experimental mode requires an explicit `--live` flag. For a retrospective
or an assistant that should have no live access, share an approved
[saved report](agents.md) instead.

## Prepare a reader

Use a dedicated Kubernetes identity scoped to one namespace. The SDK needs
`get` on Pods for the original driver, `list` on Pods for executors, and
`list` on core Events for per-Pod evidence. A denied list can leave gaps.
No permission to fetch logs, read Secrets, exec into containers or modify
resources is required. The underlying list permissions can cover other runs.
Keep the identity, config and receipts out of the model's workspace.

Choose a trusted, regular kubeconfig file up to 1 MiB. Select an explicit
context with a verified lowercase `https://` API origin and either a token or
embedded client certificate and key. Embed any private cluster CA as well.
Use a short-lived credential. The reader has no refresh flow. It rejects
credential plugins, file references in the selected credentials or cluster,
proxy URLs, insecure TLS, YAML aliases and duplicate keys. Environment proxy
variables and the current context cannot redirect it. Token-only HTTP to
`127.0.0.1` or `[::1]` is for simulated APIs with test credentials only.

Select one to ten [run receipts](automation.md#observe-a-saved-run) for that
cluster and namespace. Verify cluster provenance separately. Each receipt
must name a distinct original driver UID. A reused Pod name with a new UID
represents a different run. Receipts and kubeconfig must be regular files,
with no symlink at the selected path. Keep the receipt order and its mapping
to task attempts private.

## Start a dedicated server

From a trusted checkout, install the adapter and the matching Python SDK
into one private environment. The released 0.14 SDK supports saved summaries
and lacks the live inspection method.

```bash
UV_PROJECT_ENVIRONMENT="$PWD/.venv-live" uv sync \
  --project integrations/mcp --python 3.12 --locked --no-editable
uv pip install --python .venv-live/bin/python .
uv pip check --python .venv-live/bin/python
```

For hosts using `mcpServers`, adapt this example with absolute paths. Only
the operator should control this configuration. Omit the second receipt for a
single run. Live mode cannot be combined with saved files or `--preview`.

```json
{
  "mcpServers": {
    "spark-investigation": {
      "command": "/opt/review/.venv-live/bin/spark-on-k8s-mcp",
      "args": [
        "--live",
        "--kubeconfig", "/private/reader/config",
        "--context", "review",
        "--namespace", "analytics",
        "--receipt", "/private/reader/attempt-1.json",
        "--receipt", "/private/reader/attempt-2.json"
      ]
    }
  }
}
```

The server loads the selected inputs once. Restart it to change the selection
or rotate credentials. Treat each process as one authorization boundary.
Every connected client can inspect every configured slot. Disable unrelated
shell, filesystem and network tools. The host may forward evidence to a model
provider, including times, counts and failure categories.

## Ask for evidence

For example, tell the assistant “The detached submission task for `run-2`
succeeded. Check the original driver, cite evidence and identify the next
read-only check. Can I publish the output?”

| Tool | Input | Result |
| --- | --- | --- |
| `list_spark_runs` | `{}` | `{"slots":["run-1","run-2"]}` in receipt order. This local listing says nothing about driver availability. |
| `inspect_spark_run` | `{"slot":"run-2"}` | One fresh [v1 inspection](run-inspection.md) or an inspection error code. |
| `explain_spark_failure` | `{"slot":"run-2"}` | One fresh inspection under `evidence`, a `decision` and suggested operator `checks`. Scheduler state and output verification remain unknown. |

Each observation checks the original driver identity before reading other
evidence. The two observation tools perform separate reads and may see
different phases. A running driver with an executor OOM can still progress.
A failed driver calls for checking output commits and retry ownership.
Even a successful driver leaves publication contingent on data checks.

On `identity_mismatch`, stop. Never follow the replacement by name. On
`not_found`, consult retained evidence for the original UID. A timeout or API
error leaves the outcome open. Report any gaps in coverage. An empty event
count after denied access cannot establish that no event occurred.

## Operational limits

The server permits one active observation and 60 observations per process
across both live tools. Each uses an eight-second SDK budget, an executor
page of 10 and an event page of 20 per Pod, with at most 13 API requests.
Unconfigured slots, extra arguments, concurrent reads and exhausted budgets
produce generic tool errors.

An isolated worker keeps SDK diagnostics off the MCP streams. A 12-second
hard deadline also bounds worker startup and each observation. Cancellation
or a hard timeout stops that worker to prevent a late reply from reaching
another request. Restart the server to resume. These limits affect the reader
only. No tool performs submission, cancellation, cleanup or retry.
