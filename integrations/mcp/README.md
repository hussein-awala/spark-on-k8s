# spark-on-k8s-mcp

Experimental read-only tools for a local MCP stdio host.

- [Saved reports and offline plan comparison](../../docs/user-guide/agents.md)
  work without Kubernetes or Spark installed. Choose approved artifacts at
  startup and use `--preview` to check exactly what the host will see.
- [Live investigation](../../docs/user-guide/live-investigation.md) requires
  `--live`, a separately installed SDK with `inspect_run`, a static read-only
  cluster identity and one or more approved run receipts. The host can request
  fresh observations only for the selected slots.

Keep the process and its input files private to one trusted operator. Review the
categories, counts and times the host may forward to its model provider.
