# Spark driver placement and lifetime

The operator chooses a placement policy per compute profile. The default remains
one reservation at a time with optional reuse by the same principal. Requests
cannot choose a team, change the policy or add themselves to another reservation.

| `isolation` | Concurrent reservations on a driver | Return behavior |
|---|---|---|
| `exclusive` (default) | One, with multiple independent worker sessions | Reuse by the same principal after verification |
| `dedicated` | One, with multiple independent worker sessions | Always delete on return |
| `session` | One, with a single physical session for its entire life | Always delete on return |
| `user` | Multiple for the same authenticated principal | Verify after the last reservation closes |
| `team` | Multiple for principals assigned to the same team | Verify after the last reservation closes |

Use `dedicated` for jobs that cannot share a JVM but require several connections,
including typical dbt invocations. Use separate deployments, namespaces, service
accounts and data permissions for mutually untrusted workloads. Placement alone
cannot enforce a tenant boundary. A shared driver exposes global views, caches,
JVM state, resources and data permissions to all of its users. Driver failure
affects all reservations on it. Use `team` only with explicit approval from a
group whose members already trust each other with those resources.

## Team example

Override the chart's example profile in a values file. The same fields go
under `profiles` in the standalone server configuration.

```yaml
profiles:
  analytics:
    revision: "2"
    isolation: team
    max_drivers: 4
    max_sessions: 8
    min_remaining_seconds: 900
    lease_seconds: 120
    idle_seconds: 300
```

In the identity Secret, give each approved workload a distinct name and
credential. These illustrative strings must be replaced with private random
tokens and appropriate expirations before deployment.

```json
{
  "identities": [
    {"name":"job-a","profile":"analytics","team":"etl","token":"<token-a>","expires_at":"2030-01-01T00:00:00Z"},
    {"name":"job-b","profile":"analytics","team":"etl","token":"<token-b>","expires_at":"2030-01-01T00:00:00Z"}
  ]
}
```

The `team` field is mandatory for team profiles and forbidden for all other
grants, including operators. Changing a principal's team removes its authority
over old reservations. Drain existing work before moving an identity. Keep
operator grants separate as in the [deployment guide](chart/README.md).

## Capacity and failure behavior

Two four-slot requests can run together on this driver's eight-slot budget.
The registry charges reserved slots even before workers open connections.
Concurrent grants require matching profile, revision, isolation and user or
team. They can join an active driver only after its startup is complete.
During cold startup another request can create a second driver within quota
or see a temporary refusal. Every team uses the same profile-wide driver
quota. Idle, deleting and quarantined generations retain their capacity charge.

Membership never lets one principal use another's session, even if they
present the same client session UUID. Each reservation has its own renewal,
release and expiry. A failed, expired or uncertain member drains the driver.
Existing peers can finish and close their own sessions. New grants are blocked
and deletion waits until the last reservation ends. Operator drain follows the
same rule. The driver's principal in the overview identifies the original
creator. Use the lease records to see all users.

With `idle_seconds: 0`, deletion follows the last reservation. Overlapping
reservations can still share in `user` and `team` modes. Use `dedicated`
to disable both simultaneous sharing and sequential reuse.

## Runtime reserve

Set `min_remaining_seconds` to an upper estimate of the job duration including
connection setup and cleanup. The effective floor is the larger of that
value and `lease_seconds`. The registry records a conservative deadline from
database time at initial reservation plus `compute.max_runtime`, before Pod
submission. It checks the reserve on first readiness and subsequent grants.
Near-expiry idle drivers retire. Existing jobs can still hit the hard Pod
lifetime if they overrun the estimate. Lease renewal cannot extend that limit.

Set the hard lifetime above startup plus the effective floor and idle window.
The example requires more than 1,380 seconds with the default 180-second
startup window. Increase the profile revision when changing this policy.

## Reclaim incompatible idle capacity

The default `reclaim_idle_seconds: 0` keeps each idle driver for its ordinary
window. A positive value permits an early drain only when a valid request
cannot obtain compatible compute and the profile has reached its driver cap.
Set the value below `idle_seconds` to leave a useful reclamation window.

The registry chooses the oldest eligible unlocked idle generation whose
principal, team, isolation mode or revision is incompatible. The driver
must have a receipt, no outstanding lease and no controller claim. Active,
starting, detached and verifying workloads remain untouched. Reclamation
marks the generation draining and queues UID-checked deletion. The requester
still receives a temporary refusal. Every slot remains charged until cleanup
is confirmed, including when a failed deletion enters quarantine.

For example, the [capacity overlay](chart/capacity-values.yaml) protects
the first 60 seconds of a 300-second idle window. Each profile can initiate
at most one reclamation per `max(30, reclaim_idle_seconds)` seconds across
all replicas. A pending deletion prevents a second reclamation. Retrying
with the same request ID can trigger at most one drain, even if a different
request wins the released slot. This offers no queue position or fairness
guarantee. On workloads that alternate users, early retirement trades warm
hits for shorter waits and can increase cold starts. Compare admission
refusals, warm reuse and startup latency before enabling it broadly.

## Upgrade

Drain and stop older workers before enabling concurrent placement. Run
`migrate`, then roll out the new service and controllers together. Earlier
revisions assume one active lease per generation. Existing generations that
lack a recorded slot budget cannot be lent again. Before any downgrade,
drain all shared reservations and retire their drivers. Preserve terminal
records and restore the old schema only under a coordinated maintenance plan.
