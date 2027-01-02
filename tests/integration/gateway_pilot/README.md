# Compare dbt driver lifetimes

Run from the repository root in an isolated test environment. `pilot.py`
creates billable drivers and a randomly named table in a dedicated, existing
schema. It never retries a write. Keep the output directory private. It contains
wrapper logs, recovery receipts, marker IDs and the table name in `settings.json`.
Inspect unknown outcomes before manually retiring that table.

## Prepare matched profiles

Use the gateway Python environment with PyYAML and psycopg. Point `--wrapper` at
the installed [dbt wrapper](../../../docs/user-guide/dbt.md) with all three
transports. In one `profiles.yml` use the static profile name `gateway_pilot`.
Under `outputs` supply working managed targets named `thrift`, `connect` and
`adbc`. For each window supply two gateway targets for Connect and native ADBC.
For example, one entry under `outputs` can be

```yaml
gateway_connect_30:
  type: spark_on_k8s
  method: connect
  schema: pilot
  threads: 2
  gateway:
    api_url: https://gateway.example.test
    endpoint: sc://gateway.example.test:15002
    credential_file: /run/pilot/window-30
    slots: 4
```

Name its ADBC counterpart `gateway_adbc_30`, setting `method: adbc`. Use a
system-trusted certificate. Configure each window's credential for its own
dedicated gateway profile with the corresponding `idle_seconds`. Window zero
disables reuse. Use equal capacities, catalog snapshots, shared Hive metastore
and warehouse, images, Spark settings, resource requests, schema and threads.
The runner checks target type, mode, method, schema, threads and recorded idle
window. Verify infrastructure equivalence before running. Provide a private
file holding a read-only PostgreSQL conninfo string with SELECT access to the
gateway driver and lease columns used by `observe_registry`.

```sh
pilot=tests/integration/gateway_pilot
python "$pilot/pilot.py" --wrapper /opt/dbt/bin/spark-on-k8s-dbt \
  --profiles-dir /run/pilot --dsn-file /run/pilot/observer.dsn \
  --out /tmp/pilot-observations --windows 0 30 120 300 --rounds 1 --gap 10 \
  --compute-hour 0.9 --service-hour 1.2 --operator-pair 0.01
```

These rates are examples. Replace them with one driver's hourly rate including
minimum executors, the combined hourly service and PostgreSQL rate including
replicas, and allocated operator cost per pair in the same currency. For
overlapping submissions replace `--gap` with `--overlap 0` or a launch offset
in seconds. Repeat with new directories and `--scenario handled` to look up a
missing schema, and `--scenario failure` to trigger an SQL error **after** the
first insert. The latter deliberately returns a nonzero result.

## Interpret the evidence

Each round rotates the order of paired submissions. Managed targets use both
two wrappers and one wrapper with two consecutive commands. Gateway jobs always
use separate processes. A fresh managed Thrift driver checks both markers for a
single row, expected count and checksum. The input is a deterministic Spark
range. Replace this small workload with a representative equivalent before
making a production decision.

- `report.json` uses nearest-rank p50 and p95 from submission through independent
  verification and reader cleanup. The pair duration includes failures. Job
  latency requires a clean wrapper result, acknowledgement and verified marker.
  Both batch jobs share submission time and wrapper exit status. Both jobs wait
  for the same reader. An absent marker is a point-in-time observation only.
- Verified warm hits are divided by all requested jobs. Unassigned jobs include
  final admission timeouts. The client hides individual 429 retries. The runner
  waits for full retirement and rejects mismatched or unrelated leases. The idle
  estimate includes every unleased second, final tail, verification and teardown.
- Cost includes failed attempts and the reader. Managed time uses wrapper
  lifetimes, gateway compute uses registry lifetimes and service time includes
  retirement. One-time setup is excluded. Unknown costs stay null. Missing
  evidence or failed jobs exit 2. Keep per-pair `sample.json` for diagnosis.
- Supply agreed `--min-pairs`, `--min-saved` (job p95 seconds) and `--max-idle`
  (idle cost per success) to evaluate each window against all fresh methods
  and its own zero-window control. Add `--batch-feasible` when consecutive
  commands are acceptable. Numeric gates require complete evidence and verified
  reuse. Owner, business thresholds and rollout approval remain open.

## Measure registry failover

Run as a non-root user with local PostgreSQL tools on PATH and the gateway
dependencies installed. Two temporary socket-only instances are created under
`/tmp`. The test waits for a replay barrier, stops the sole writer and promotes
the physical standby during the proxy's fenced completion retry. It checks the
persisted operation, lease and duplicate rejection. No Spark or cluster is used.

```sh
export PYTHONPATH="$PWD/integrations/gateway/src"
python tests/integration/gateway_pilot/pg_failover.py
python tests/integration/gateway_pilot/pg_failover.py --delay 4
```

| Local PostgreSQL 18.7 sample | Stop to promotion observed | Completion elapsed | Outcome |
| --- | ---: | ---: | --- |
| Immediate promotion | 0.266 s | 0.064 s | Confirmed, release clean |
| Four-second delay | 4.267 s | 3.005 s | Unconfirmed, exit 2 |

The control utility polls for promotion, so a client can observe writability
first. Both samples rejected a duplicate and preserved the lease. This measures
one controlled handoff against the three-second budget. Data loss, split brain,
production network failover and the cluster benchmark remain separate release
checks.
