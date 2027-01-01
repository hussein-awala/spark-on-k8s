# Offline review inputs

The incident fixtures A through K simulate Kubernetes observations. Pick one
JSON file at a time for the adapter's `--report` option. Use `summary.json` to
try the 0.14 redacted format. For A, tell the assistant that a detached Airflow
task succeeded. For E, separately report that Airflow cleanup failed.

`comparison.json` records the projected result from two budgeted previews of
`job.yaml`. To replay the comparison, generate fresh previews as described
in the [agent guide](../../../docs/user-guide/agents.md).

Give the assistant just the selected input and question. Keep the
[reviewer's key](ANSWERS.md) separate.
