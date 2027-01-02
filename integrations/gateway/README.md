# Experimental Spark Connect gateway

A separately installed service for trusted Spark SQL clients with PostgreSQL-backed reservations.
It has its own lifecycle and does not change the default dbt adapter, SDK or standalone API.

## Ownership and persistence

PostgreSQL is the single writable authority for one Kubernetes cluster. Use a
dedicated database and schema with a fixed search path. The registry commits
a creation intent before calling Kubernetes. Only one controller can claim it.
The controller saves the returned ownership receipt before waiting for a real
Spark query, verifies the namespace, Pod, Services and EndpointSlice targets,
and publishes the driver only if the claim and lease still match.

A driver is exclusive to one run at a time. Parallel workers get separate SQL
sessions. A return requires a successful run, verified closure of all sessions,
no unresolved dispatches, stable idle observations and matching ownership.
Set the idle window to zero to retire on every return. Reuse preserves caches,
global temporary views, credentials and JVM state. Use it only within one
trusted workload identity. A profile caps all drivers across principals,
including pending, deleting and quarantined generations.

If creation is ambiguous, the controller never resubmits that generation.
Only a proven rejection before creation releases the slot immediately.
A delayed receipt permits cleanup only. Failed UID-checked deletes retry
after 2, 4, 8 and 16 seconds. After five attempts, quarantine holds the
slot until an operator requests another verified cleanup. Missing receipts
require a separate absence check after fencing the original submitter.
Never adopt or delete a same-name replacement. The driver's Kubernetes
runtime limit is a final backstop independent of lease renewal.

Keep terminal request and session records to reject delayed retries. Monitor
PostgreSQL size and back it up. A restored or lagging database cannot safely
authorize work on live drivers. Stop ingress and controllers and reconcile
or retire all old generations before accepting new requests after a restore.
This experimental version has no automatic tombstone pruning or cross-region
failover.

## Local development

Use a private throwaway PostgreSQL database for tests. The test role needs
permission to create schemas. Each registry test creates and removes its own.

```bash
UV_PROJECT_ENVIRONMENT="$PWD/.venv-gateway" uv sync \
  --project integrations/gateway --locked --python 3.12 --group test
# Export GATEWAY_TEST_DSN from the local test environment first.
.venv-gateway/bin/python -I -m pytest integrations/gateway/tests
```
