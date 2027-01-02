# spark-on-k8s-mcp

Experimental read-only tools for a local MCP stdio host.

- [Saved reports and offline plan comparison](../../docs/user-guide/agents.md)
  work without Kubernetes or Spark installed. Choose approved artifacts at
  startup and use `--preview` to check exactly what the host will see.
- [Live investigation](../../docs/user-guide/live-investigation.md) requires
  `--live`, a separately installed SDK with `inspect_run`, a static read-only
  cluster identity and one or more approved run receipts. The host can request
  fresh observations only for the selected slots.

With the matching SDK installed, file-only sessions can also compare
[private run captures](../../docs/user-guide/evidence.md) and review
[resource and cost assumptions](../../docs/user-guide/tuning.md).
Two further session types run separately.

- [Stage analysis](../../docs/user-guide/stage-analysis.md) reads fixed stage
  attempts on a trusted Spark History Server.
- [Workspace planning](../../docs/user-guide/workspace-checks.md) previews one
  named synthetic check at a time. Execution stays outside MCP.

Keep the process and its input files private to one trusted operator. Review the
categories, counts and times the host may forward to its model provider.

## Separate execution service

[Run an approved verification job](agent.md) with the opt-in
`spark-on-k8s-agent` executable and the gateway scheduler. This service can
create work. Keep it separate from the read-only server and bind it to one
operator-approved incident and immutable template revision.
