# Verify every Spark operation before warm reuse

Require strict handoff for a production trial that lends a driver to another
run. Set `strict_handoff: true` in the compute **profile**, alongside
`idle_seconds`. For example, this Helm values override enables the check
on the chart's existing analytics profile.

```yaml
profiles:
  analytics:
    revision: "2-strict"
    strict_handoff: true
    idle_seconds: 300
```

Drain old drivers, run the gateway migration and update all controllers
and servers to the same revision before accepting clients. The default
`false` preserves the earlier aggregate activity check. Set `idle_seconds: 0`
when the workload needs a new application each time.

## Evidence required for reuse

The controller verifies the application and records the one startup probe
under a dedicated identity before publishing the driver. The proxy registers
the client session UUID, principal, lease and each ExecutePlan UUID in the
dispatch transaction. Control calls and reattachment do not count as new
executions. The existing session checks still require the pinned Spark
server session identity. A failed or unconfirmed call prevents a warm return.
The registry tracks each reattachable execution across stream boundaries.
A normal stream ending leaves that result pending. Only a completion marker
for the same lease, session and operation can clear it, including on another
gateway replica. Closing with a pending result prevents reuse. To exercise
stream rotation on a local Spark 4.3 server, follow the instructions in
[`tests/spark_reattach.py`](tests/spark_reattach.py).

After all reservations finish, the controller compares **every** expected
session and operation for the driver, including previous runs, against
Spark 4.3's `connect/sessions` and `connect/operations` REST endpoints. It
requires two stable, complete observations, at least half a second apart.
The authenticated Pod proxy reads check the driver and both Service UIDs
before and after each sample. Spark's `sessionId` is the client session UUID.
Both records carry `userId`. Each session's `totalExecution` must match.
Each operation needs its recorded `operationId`, finish and close timestamps
and state `CLOSED`. A finished query can still have outstanding results.

The controller allows the asynchronous listener to catch up within the
15-second verification budget. Extra identities, duplicate records, missing
or evicted history, inaccessible UI, or an incomplete release prevent reuse.
The pinned SDK limits each response to 1 MiB and 1,000 records. A busy
driver may retire early under these limits. The registry discards the
extra operation identifiers after verified physical deletion. It never
persists the REST payload, SQL, tokens, plans or result data.

The check cannot prove the client application consumed each row, a table
write committed, or application-wide caches and global views were cleared.
Enforce private driver ingress and keep sharing within a trust boundary.
Run `tests/kind_smoke.py` as described in the [gateway guide](README.md)
to exercise strict reuse and cleanup with Spark on Kubernetes.
