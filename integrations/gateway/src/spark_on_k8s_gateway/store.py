"""Transactional placement, dispatch and cleanup for profile-scoped Spark drivers.

Admission takes a short transaction lock per profile. All changes to a driver,
its leases, sessions and operations serialize on the same driver row. No SQL
transaction spans a Spark or Kubernetes call. The database clock owns expiry.
"""

from __future__ import annotations

import hashlib
import time
from contextlib import contextmanager
from datetime import UTC
from importlib.resources import files
from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool, PoolClosed
from spark_on_k8s.client import PodResources

from spark_on_k8s_gateway import handoff, telemetry
from spark_on_k8s_gateway.contracts import GatewayError, Policy, Principal, Route, Task

_DELETE_ATTEMPTS = 5


def _uuid(value):
    try:
        return str(UUID(str(value)))
    except ValueError:
        raise GatewayError("invalid", "Expected a UUID.") from None


def _holder_hash(holder_id):
    return hashlib.sha256(holder_id.encode("ascii")).hexdigest() if holder_id is not None else None


def _lost():
    return GatewayError("lost", "The binding is absent, expired or no longer current.")


def _iso(value):
    return value.astimezone(UTC).isoformat()


def _public(lease, driver):
    return {
        "id": lease["id"],
        "request_id": lease["request_id"],
        "driver_id": lease["driver_id"],
        "state": lease["state"],
        "slots": lease["slots"],
        "app_id": driver["app_id"],
        "expires_at": _iso(lease["expires_at"]),
    }


def _operator_lease(row):
    return {
        **_public(row, row),
        "principal": row["principal"],
        "profile": row["profile"],
        "driver_uid": row["driver_uid"],
        "created_at": _iso(row["created_at"]),
        "ended_at": _iso(row["ended_at"]) if row["ended_at"] else None,
    }


def _driver(db, driver_id):
    driver = db.execute(
        """SELECT *, claim_until <= clock_timestamp() AS stale,
                  runtime_until <= clock_timestamp()+grant_floor*interval '1 second' AS too_old
           FROM gateway_drivers WHERE id=%s FOR UPDATE""",
        (driver_id,),
    ).fetchone()
    if not driver:
        raise _lost()
    return driver


def _lease(db, lease_id):
    return db.execute(
        "SELECT *, expires_at <= clock_timestamp() AS expired FROM gateway_leases WHERE id=%s",
        (lease_id,),
    ).fetchone()


def _owned(db, principal, lease_id, *, implicit=False, named=False):
    key = db.execute(
        """SELECT driver_id FROM gateway_leases
           WHERE id=%s AND principal=%s AND profile=%s AND implicit=%s AND (named_name IS NOT NULL)=%s""",
        (lease_id, principal.name, principal.profile, implicit, named),
    ).fetchone()
    if principal.operator or not key:
        raise _lost()
    driver = _driver(db, key["driver_id"])
    if driver["team"] != principal.team:
        raise _lost()
    # Take a fresh snapshot after acquiring the driver lock.
    lease = _lease(db, lease_id)
    if lease["state"] in ("starting", "ready") and lease["expired"]:
        _retire(db, driver, expired=True, member=lease_id)
        lease["state"] = "expired"
    return driver, lease


def _transition(db, driver, state, *, preserve_claim=False):
    db.execute(
        """UPDATE gateway_drivers SET state=%s, lease_id=NULL, updated_at=clock_timestamp(),
                  claim=CASE WHEN %s THEN claim END, claim_until=NULL,
                  draining=(%s IN ('deleting','quarantined','gone'))
           WHERE id=%s""",
        (state, preserve_claim, state, driver["id"]),
    )


def _keep_peers(db, driver, *, drain: bool):
    """Keep accepted peers attached. Only the last member can return a driver."""
    if driver["isolation"] not in ("user", "team"):
        return False
    member = db.execute(
        """SELECT id FROM gateway_leases WHERE driver_id=%s AND state='ready'
           ORDER BY created_at,id LIMIT 1""",
        (driver["id"],),
    ).fetchone()
    if not member:
        return False
    db.execute(
        """UPDATE gateway_drivers SET lease_id=%s, draining=draining OR %s,
           updated_at=clock_timestamp() WHERE id=%s""",
        (member["id"], drain, driver["id"]),
    )
    return True


def _retire(db, driver, *, expired=False, absent=False, member=None):
    """On a member failure drain after its peers finish. Never permit warm reuse."""
    lease_id = member or driver["lease_id"]
    if lease_id:
        db.execute(
            """UPDATE gateway_leases SET state=%s,ended_at=clock_timestamp()
               WHERE id=%s AND state IN ('starting','ready')""",
            ("expired" if expired else "failed", lease_id),
        )
        db.execute(
            "UPDATE gateway_sessions SET state='failed' WHERE lease_id=%s AND state <> 'closed'",
            (lease_id,),
        )
        db.execute("DELETE FROM gateway_operations WHERE lease_id=%s", (lease_id,))
        if _keep_peers(db, driver, drain=True):
            return
    if driver["receipt"] is not None:
        _transition(db, driver, "deleting")
    elif absent or driver["state"] == "pending":
        _transition(db, driver, "gone")
    else:
        # Keep the original creation claim so a delayed receipt can be
        # recorded for deletion. This generation can never be published.
        _transition(db, driver, "quarantined", preserve_claim=True)


def _complete(db, driver, lease, success):
    unclosed = db.execute(
        "SELECT 1 FROM gateway_sessions WHERE lease_id=%s AND state <> 'closed' LIMIT 1",
        (lease["id"],),
    ).fetchone()
    if not success or unclosed or lease["state"] != "ready":
        _retire(db, driver, member=lease["id"])
        return
    db.execute(
        "UPDATE gateway_leases SET state='released',ended_at=clock_timestamp() WHERE id=%s", (lease["id"],)
    )
    if _keep_peers(db, driver, drain=False):
        return
    if driver["draining"] or not driver["idle_seconds"]:
        _transition(db, driver, "deleting")
    else:
        _transition(db, driver, "verifying")


def _extend(db, lease):
    if not db.execute(
        """UPDATE gateway_leases SET expires_at=clock_timestamp()+lease_seconds * interval '1 second'
           WHERE id=%s AND expires_at > clock_timestamp()""",
        (lease["id"],),
    ).rowcount:
        raise _lost()


def _confirmed_until(db, lease_id: str) -> float:
    # Measure remaining time on PostgreSQL's clock. Starting the monotonic
    # interval before the read also consumes network and commit latency.
    started = time.monotonic()
    remaining = db.execute(
        """SELECT extract(epoch FROM expires_at - clock_timestamp())::float8 AS remaining
           FROM gateway_leases WHERE id=%s""",
        (lease_id,),
    ).fetchone()["remaining"]
    if remaining <= 0:
        raise _lost()
    return started + remaining


def _authorize(principal, policy):
    if (
        principal.operator
        or principal.profile != policy.name
        or (policy.isolation == "team") != bool(principal.team)
    ):
        raise GatewayError("forbidden", "This profile is not available.")


def _place(db, principal, policy, slots):
    """Reserve full lease budgets, not the current count of open sessions."""
    if policy.isolation in ("session", "dedicated"):
        return None
    return db.execute(
        """SELECT d.id,d.app_id,d.isolation FROM gateway_drivers d
           WHERE d.profile=%s AND d.revision=%s AND d.isolation=%s
             AND (d.isolation='team' OR d.principal=%s) AND d.team IS NOT DISTINCT FROM %s
             AND NOT d.draining AND d.slot_limit IS NOT NULL
             AND ((d.runtime_until IS NULL AND %s) OR
                  d.runtime_until > clock_timestamp()+greatest(d.grant_floor,%s)*interval '1 second')
             AND ((d.state='idle' AND d.idle_until > clock_timestamp()) OR
                  (d.state='active' AND d.isolation IN ('user','team') AND NOT EXISTS (
                      SELECT 1 FROM gateway_leases l WHERE l.driver_id=d.id AND l.state='ready'
                        AND l.expires_at <= clock_timestamp())))
             AND %s + (SELECT coalesce(sum(l.slots), 0) FROM gateway_leases l
                       WHERE l.driver_id=d.id AND l.state IN ('starting','ready'))
                 <= least(d.slot_limit,%s)
           ORDER BY d.state,d.updated_at,d.id LIMIT 1 FOR UPDATE OF d""",
        (
            policy.name,
            policy.revision,
            policy.isolation,
            principal.name,
            principal.team,
            policy.compute.get("max_runtime") is None,
            policy.grant_floor,
            slots,
            policy.max_sessions,
        ),
    ).fetchone()


def _reclaim_idle(db, principal, policy, request_id):
    """Request one verified retirement under the profile admission lock."""
    age = policy.reclaim_idle_seconds
    if not age:
        return
    candidate = db.execute(
        """SELECT d.id FROM gateway_drivers d
           WHERE d.profile=%s AND d.state='idle' AND d.lease_id IS NULL
             AND d.receipt IS NOT NULL AND NOT d.draining AND d.claim IS NULL
             AND d.updated_at <= clock_timestamp() - %s * interval '1 second'
             AND d.idle_until > clock_timestamp()
             AND (d.revision<>%s OR d.isolation<>%s OR d.team IS DISTINCT FROM %s
                  OR (d.isolation<>'team' AND d.principal<>%s))
             AND NOT EXISTS (SELECT 1 FROM gateway_leases l
                             WHERE l.driver_id=d.id AND l.state IN ('starting','ready'))
             AND NOT EXISTS (SELECT 1 FROM gateway_drivers p
                             WHERE p.profile=d.profile AND p.state='deleting')
             AND NOT EXISTS (SELECT 1 FROM gateway_reclaims r WHERE r.profile=d.profile
                             AND r.reclaimed_at > clock_timestamp() - %s * interval '1 second')
           ORDER BY d.updated_at,d.id LIMIT 1 FOR UPDATE OF d SKIP LOCKED""",
        (policy.name, age, policy.revision, policy.isolation, principal.team, principal.name, max(age, 30)),
    ).fetchone()
    if not candidate:
        return
    # Do not let a retried admission churn through the pool after another
    # request wins the free slot. Keep quota charged until confirmed gone.
    if db.execute(
        """INSERT INTO gateway_reclaims(driver_id,profile,principal,request_id)
           SELECT %s,%s,%s,%s WHERE
               (SELECT count(*) FROM gateway_drivers WHERE profile=%s AND state<>'gone') >= %s
           ON CONFLICT DO NOTHING""",
        (candidate["id"], policy.name, principal.name, request_id, policy.name, policy.max_drivers),
    ).rowcount:
        _transition(db, candidate, "deleting")


def _check_session_id(db, driver, session_id, lease_id):
    # Spark and its monitoring layer can address a session by UUID. Under
    # the driver lock, reject even a closed sibling's ID or a pending native
    # connection's reserved ID. The trusted group never confers ownership.
    if (
        driver["isolation"] == "team"
        and db.execute(
            """SELECT 1 FROM gateway_leases l
               WHERE l.driver_id=%s AND l.id<>%s AND (
                   (l.implicit AND l.request_id=%s) OR
                   EXISTS (SELECT 1 FROM gateway_sessions s WHERE s.lease_id=l.id AND s.id=%s))
               LIMIT 1""",
            (driver["id"], lease_id, session_id, session_id),
        ).fetchone()
    ):
        raise _lost()


def _session(db, route, states=("active",)):
    driver = _driver(db, route.driver_id)
    if driver["state"] != "active":
        raise _lost()
    lease = _lease(db, route.lease_id)
    if not lease or lease["driver_id"] != route.driver_id:
        raise _lost()
    session = db.execute(
        "SELECT state, server_id FROM gateway_sessions WHERE lease_id=%s AND id=%s",
        (route.lease_id, route.session_id),
    ).fetchone()
    if (
        lease["expired"]
        or lease["holder_hash"] != _holder_hash(route.holder_id)
        or bool(lease["named_name"]) != bool(route.holder_id)
        or lease["state"] != "ready"
        or not session
        or session["state"] not in states
        or session["server_id"] != route.server_id
    ):
        raise _lost()
    return driver, lease


class Store:
    def __init__(self, dsn: str):
        self._next_prune = 0.0
        self._pool = ConnectionPool(
            dsn,
            min_size=0,
            max_size=8,
            timeout=5,
            open=True,
            kwargs={"row_factory": dict_row, "connect_timeout": 5},
        )

    @contextmanager
    def _db(self, deadline: float | None = None):
        try:
            timeout = None if deadline is None else max(0, deadline - time.monotonic())
            with self._pool.connection(timeout=timeout) as db:
                if deadline is None:
                    db.execute("SET LOCAL statement_timeout = '5s'; SET LOCAL lock_timeout = '3s'")
                else:
                    # A blocked checkout or driver lock must consume the retry budget.
                    ms = int((deadline - time.monotonic()) * 1000)
                    if ms < 1:
                        raise GatewayError("unavailable", "Registry write timed out.")
                    db.execute("SELECT set_config('statement_timeout', %s, true)", (str(ms),))
                yield db
        except psycopg.errors.UniqueViolation:
            raise GatewayError("conflict", "This identity is already in use.") from None
        except (psycopg.Error, PoolClosed):
            raise GatewayError("unavailable", "The gateway registry is unavailable.") from None

    def close(self):
        self._pool.close()

    def ping(self):
        with self._db() as db:
            db.execute(
                """SELECT driver_uid,ended_at,namespace_uid,delete_attempts,
                          reconciled_by,reconciled_at,attempt_id,isolation,team,grant_floor,runtime_until,
                          slot_limit,shared_driver,named_name,named_team,holder_hash,named_ended,
                          requested_cores,requested_mib,gateway_demand.busy,gateway_observations.event,
                          gateway_reclaims.reclaimed_at
                   FROM gateway_drivers, gateway_leases, gateway_sessions, gateway_operations,
                        gateway_handoff_operations, gateway_demand, gateway_observations, gateway_reclaims
                   LIMIT 0"""
            )

    def migrate(self):
        ddl = files("spark_on_k8s_gateway").joinpath("registry.sql").read_text(encoding="utf-8")
        with self._db() as db:
            db.execute("SELECT pg_advisory_xact_lock(71648211)")
            db.execute(ddl)

    def acquire(
        self,
        principal: Principal,
        policy: Policy,
        request_id: str,
        slots: int,
        *,
        implicit=False,
        named_name=None,
    ):
        _authorize(principal, policy)
        if named_name is not None and (
            not policy.named_detach_seconds or not named_name or implicit or slots != 1
        ):
            raise GatewayError("forbidden", "Named sessions are unavailable.")
        private_session = policy.isolation == "session"
        if (
            type(slots) is not int
            or not 1 <= slots <= policy.max_sessions
            or ((implicit or private_session) and slots != 1)
        ):
            raise GatewayError("invalid", "Reservation exceeds this profile's session capacity.")
        request_id = _uuid(request_id)
        with self._db() as db:
            db.execute("SELECT pg_advisory_xact_lock(71648211, hashtext(%s))", (policy.name,))
            existing = db.execute(
                "SELECT * FROM gateway_leases WHERE principal=%s AND request_id=%s",
                (principal.name, request_id),
            ).fetchone()
            if existing:
                driver, lease = _owned(
                    db, principal, existing["id"], implicit=implicit, named=named_name is not None
                )
                if (
                    lease["slots"] != slots
                    or driver["revision"] != policy.revision
                    or driver["isolation"] != policy.isolation
                    or lease["named_name"] != named_name
                ):
                    raise GatewayError("conflict", "Reservation inputs changed.")
                return _public(lease, driver)
            if (
                named_name
                and db.execute(
                    """SELECT 1 FROM gateway_leases WHERE principal=%s AND profile=%s AND named_name=%s
                       AND named_team IS NOT DISTINCT FROM %s AND state <> 'released' AND NOT named_ended""",
                    (principal.name, policy.name, named_name, principal.team),
                ).fetchone()
            ):
                raise GatewayError("conflict", "This name is reserved.")
            if (
                implicit
                and db.execute(
                    "SELECT 1 FROM gateway_sessions WHERE principal=%s AND id=%s",
                    (principal.name, request_id),
                ).fetchone()
            ):
                raise _lost()
            lease_id = str(uuid4())
            driver = _place(db, principal, policy, slots)
            if driver:
                if implicit:
                    _check_session_id(db, driver, request_id, lease_id)
                # Selection may have waited on a driver lock. Recheck the
                # remaining runtime and any expiry on a fresh snapshot.
                if not db.execute(
                    """UPDATE gateway_drivers d SET lease_id=coalesce(lease_id,%s),state='active',
                           idle_until=NULL,updated_at=clock_timestamp()
                       WHERE d.id=%s AND (d.state='active' OR d.idle_until > clock_timestamp())
                         AND (d.runtime_until IS NULL OR
                              d.runtime_until > clock_timestamp()
                                                + greatest(d.grant_floor,%s)*interval '1 second')
                         AND NOT EXISTS (
                             SELECT 1 FROM gateway_leases l WHERE l.driver_id=d.id AND l.state='ready'
                             AND l.expires_at <= clock_timestamp())""",
                    (lease_id, driver["id"], policy.grant_floor),
                ).rowcount:
                    raise GatewayError("busy", "Driver is no longer available.")
                state, ttl = "ready", policy.lease_seconds
            else:
                used = db.execute(
                    "SELECT count(*) AS n FROM gateway_drivers WHERE profile=%s AND state <> 'gone'",
                    (policy.name,),
                ).fetchone()["n"]
                if used >= policy.max_drivers:
                    # Preserve the refusal and optional drain intent together.
                    # A later success under the same ID counts as one attempt.
                    _reclaim_idle(db, principal, policy, request_id)
                    db.execute(
                        """INSERT INTO gateway_demand(principal,request_id,busy)
                           VALUES (%s,%s,true) ON CONFLICT DO NOTHING""",
                        (principal.name, request_id),
                    )
                    db.commit()
                    raise GatewayError("busy", "No compatible driver capacity is available.")
                # The DB timestamp precedes Pod submission, so this deadline is
                # conservative even when startup is queued behind other work.
                private = policy.isolation in ("session", "dedicated")
                resources = PodResources(**policy.compute.get("driver_resources", {}))
                driver = db.execute(
                    """INSERT INTO gateway_drivers(id,principal,profile,revision,state,lease_id,idle_seconds,
                                                   isolation,team,runtime_until,grant_floor,slot_limit,
                                                   requested_cores,requested_mib)
                       VALUES (%s,%s,%s,%s,'pending',%s,%s,%s,%s,
                               clock_timestamp()+%s*interval '1 second',%s,%s,%s,%s)
                       RETURNING id,app_id,isolation""",
                    (
                        str(uuid4()),
                        principal.name,
                        policy.name,
                        policy.revision,
                        lease_id,
                        0 if private else policy.idle_seconds,
                        policy.isolation,
                        principal.team,
                        policy.compute.get("max_runtime"),
                        policy.grant_floor,
                        policy.max_sessions,
                        resources.cpu,
                        resources.memory + resources.memory_overhead,
                    ),
                ).fetchone()
                state, ttl = "starting", policy.startup_seconds
            lease = db.execute(
                """INSERT INTO gateway_leases(id,principal,profile,request_id,driver_id,state,
                                              implicit,slots,lease_seconds,expires_at,shared_driver,
                                              named_name,named_team)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,clock_timestamp()+%s * interval '1 second',%s,%s,%s)
                   RETURNING *""",
                (
                    lease_id,
                    principal.name,
                    policy.name,
                    request_id,
                    driver["id"],
                    state,
                    implicit,
                    slots,
                    policy.lease_seconds,
                    ttl,
                    policy.isolation in ("user", "team"),
                    named_name,
                    principal.team if named_name else None,
                ),
            ).fetchone()
            if named_name:
                # Fencing the client UUID here also prevents an implicit lease
                # or a different reservation from claiming it before attachment.
                session_id = str(uuid4())
                _check_session_id(db, driver, session_id, lease_id)
                db.execute(
                    """INSERT INTO gateway_sessions(principal,id,lease_id,state)
                       VALUES (%s,%s,%s,'opening')""",
                    (principal.name, session_id, lease_id),
                )
            return _public(lease, driver)

    def get(self, principal: Principal, lease_id: str):
        with self._db() as db:
            driver, lease = _owned(db, principal, _uuid(lease_id))
            return _public(lease, driver)

    def renew(self, principal: Principal, lease_id: str):
        with self._db() as db:
            driver, lease = _owned(db, principal, _uuid(lease_id))
            if lease["state"] != "ready":
                raise _lost()
            _extend(db, lease)
            return _public(_lease(db, lease["id"]), driver)

    def release(self, principal: Principal, lease_id: str, *, success: bool):
        with self._db() as db:
            driver, lease = _owned(db, principal, _uuid(lease_id))
            if lease["state"] in ("starting", "ready"):
                _complete(db, driver, lease, success)
            return _public(_lease(db, lease["id"]), driver)

    def drain(self, driver_id: str):
        with self._db() as db:
            driver = _driver(db, _uuid(driver_id))
            if driver["state"] == "quarantined":
                raise GatewayError("conflict", "Quarantine requires operator reconciliation.")
            if driver["state"] in ("idle", "verifying"):
                _transition(db, driver, "deleting")
            elif driver["lease_id"]:
                db.execute(
                    "UPDATE gateway_drivers SET draining=true, updated_at=clock_timestamp() WHERE id=%s",
                    (driver["id"],),
                )

    def reconcile(
        self, operator: Principal, driver_id: str, action: str, *, namespace_uid=None, fenced=False
    ):
        """Request verified retirement only. Never release quota directly from an operator request."""
        if not operator.operator:
            raise GatewayError("forbidden", "Operator access required.")
        with self._db() as db:
            driver = _driver(db, _uuid(driver_id))
            if driver["state"] != "quarantined" or driver["lease_id"]:
                raise GatewayError("conflict", "Only quarantined generations can be reconciled.")
            if driver["receipt"] is not None:
                if action != "retry_delete" or namespace_uid is not None or fenced:
                    raise GatewayError("conflict", "Retry cleanup using the stored ownership receipt.")
            elif (
                action != "verify_absence"
                or fenced is not True
                or not namespace_uid
                or driver["namespace_uid"] not in (None, namespace_uid)
            ):
                raise GatewayError("conflict", "Fence the original submitter and verify the namespace UID.")
            _transition(db, driver, "deleting")
            db.execute(
                """UPDATE gateway_drivers SET delete_attempts=0,reconciled_by=%s,
                       reconciled_at=clock_timestamp(),namespace_uid=COALESCE(namespace_uid,%s)
                   WHERE id=%s""",
                (operator.name, namespace_uid, driver["id"]),
            )

    def bind(self, principal, policy, session_id, lease_id, *, create, observed=None, holder_id=None):
        _authorize(principal, policy)
        session_id = _uuid(session_id)
        implicit = lease_id is None
        if holder_id is not None and (implicit or not policy.named_detach_seconds):
            raise _lost()
        if implicit:
            with self._db() as db:
                previous = db.execute(
                    """SELECT id FROM gateway_leases WHERE principal=%s AND request_id=%s AND implicit""",
                    (principal.name, session_id),
                ).fetchone()
                if previous:
                    lease_id = previous["id"]
                elif not create or observed:
                    raise _lost()
        if lease_id is None:
            # Commit the create intent before returning busy. A later poll on
            # any replica resolves the same reservation.
            lease_id = self.acquire(principal, policy, session_id, 1, implicit=True)["id"]
        lease_id = _uuid(lease_id)
        with self._db() as db:
            driver, lease = _owned(db, principal, lease_id, implicit=implicit, named=holder_id is not None)
            if (
                driver["revision"] != policy.revision
                or driver["isolation"] != policy.isolation
                or lease["holder_hash"] != _holder_hash(holder_id)
            ):
                raise _lost()
            if lease["state"] == "starting" and create and not observed:
                raise GatewayError("busy", "Driver startup in progress.")
            if lease["state"] != "ready" or driver["state"] != "active":
                raise _lost()
            session = db.execute(
                "SELECT * FROM gateway_sessions WHERE principal=%s AND id=%s",
                (principal.name, session_id),
            ).fetchone()
            if session:
                if session["lease_id"] != lease_id or (observed and observed != session["server_id"]):
                    raise _lost()
                if session["state"] == "opening":
                    raise GatewayError("busy", "Session setup in progress.")
                if session["state"] != "active":
                    raise _lost()
            else:
                if not create or observed or holder_id is not None:
                    raise _lost()
                _check_session_id(db, driver, session_id, lease_id)
                used = db.execute(
                    """SELECT count(*) AS n FROM gateway_sessions
                       WHERE lease_id=%s AND (state <> 'closed' OR %s)""",
                    (lease_id, driver["isolation"] == "session"),
                ).fetchone()["n"]
                if driver["isolation"] == "session" and used:
                    raise _lost()
                if used >= lease["slots"]:
                    raise GatewayError("busy", "No free session slots.")
                db.execute(
                    "INSERT INTO gateway_sessions(principal,id,lease_id,state) VALUES (%s,%s,%s,'opening')",
                    (principal.name, session_id, lease_id),
                )
            if implicit or holder_id is not None:
                _extend(db, lease)
            return Route(
                driver["id"],
                lease_id,
                driver["endpoint"],
                driver["app_id"],
                session_id,
                session["server_id"] if session else None,
                session is None,
                _confirmed_until(db, lease_id),
                holder_id=holder_id,
            )

    def activate(self, route: Route, server_id: str):
        if not server_id:
            raise _lost()
        with self._db() as db:
            _session(db, route, ("opening",))
            db.execute(
                """UPDATE gateway_sessions SET state='active', server_id=%s
                   WHERE lease_id=%s AND id=%s""",
                (server_id, route.lease_id, route.session_id),
            )

    def touch(self, route: Route) -> float:
        with self._db() as db:
            _, lease = _session(db, route)
            if lease["implicit"] or lease["named_name"]:
                _extend(db, lease)

            return _confirmed_until(db, route.lease_id)

    def begin(
        self, route: Route, operation_id: str, *, attempt_id=None, deadline=None, retain=False
    ) -> float:
        with self._db(deadline) as db:
            _, lease = _session(db, route)
            # Only the original handler can resolve a lost commit reply before
            # dispatch. A different RPC (or an old row with NULL) cannot match.
            if not db.execute(
                """INSERT INTO gateway_operations(lease_id,session_id,id,attempt_id)
                   VALUES (%s,%s,%s,%s)
                   ON CONFLICT (lease_id,session_id,id) DO UPDATE SET attempt_id=EXCLUDED.attempt_id
                   WHERE gateway_operations.attempt_id=EXCLUDED.attempt_id
                     AND NOT gateway_operations.finished""",
                (route.lease_id, route.session_id, _uuid(operation_id), attempt_id),
            ).rowcount:
                raise GatewayError("conflict", "This operation is already registered.")
            if retain:
                handoff.record(
                    db, route.driver_id, lease["principal"], route.session_id, operation_id, route.lease_id
                )
            return _confirmed_until(db, route.lease_id)

    def finish(self, route: Route, operation_id: str, *, success: bool, deadline=None):
        with self._db(deadline) as db:
            _session(db, route, ("active", "closing"))
            first = db.execute(
                """UPDATE gateway_operations SET finished=true
                   WHERE lease_id=%s AND session_id=%s AND id=%s AND NOT finished""",
                (route.lease_id, route.session_id, _uuid(operation_id)),
            ).rowcount
            if first and not success:
                db.execute("UPDATE gateway_drivers SET draining=true WHERE id=%s", (route.driver_id,))

    def closing(self, route: Route):
        with self._db() as db:
            _session(db, route)
            db.execute(
                "UPDATE gateway_sessions SET state='closing' WHERE lease_id=%s AND id=%s",
                (route.lease_id, route.session_id),
            )

    def end_session(self, route: Route, *, success: bool):
        with self._db() as db:
            driver, lease = _session(db, route, ("active", "closing"))
            key = (route.lease_id, route.session_id)
            pending = db.execute(
                """SELECT 1 FROM gateway_operations WHERE lease_id=%s AND session_id=%s
                   AND NOT finished LIMIT 1""",
                key,
            ).fetchone()
            clean = success and not pending
            db.execute(
                "UPDATE gateway_sessions SET state=%s WHERE lease_id=%s AND id=%s",
                ("closed" if clean else "failed", *key),
            )
            db.execute("DELETE FROM gateway_operations WHERE lease_id=%s AND session_id=%s", key)
            if lease["implicit"] or lease["named_name"]:
                _complete(db, driver, lease, clean)
            elif not clean:
                db.execute("UPDATE gateway_drivers SET draining=true WHERE id=%s", (driver["id"],))

    def poison(self, route: Route):
        with self._db() as db:
            driver = _driver(db, route.driver_id)
            lease = _lease(db, route.lease_id)
            if (
                lease
                and lease["driver_id"] == driver["id"]
                and lease["state"] == "ready"
                and bool(lease["named_name"]) == bool(route.holder_id)
                and lease["holder_hash"] == _holder_hash(route.holder_id)
            ):
                _retire(db, driver, member=route.lease_id)

    def next_task(self):
        """Claim at most one external action. Never resubmit an uncertain create."""
        if time.monotonic() >= self._next_prune:
            self._next_prune = time.monotonic() + 10
            with self._db() as db:
                telemetry.prune(db)
        with self._db() as db:
            driver = db.execute(
                """SELECT d.* FROM gateway_drivers d
                   WHERE state NOT IN ('gone','quarantined') AND (
                        state='pending'
                     OR (state IN ('verifying','deleting') AND
                         (claim_until IS NULL OR claim_until <= clock_timestamp()))
                     OR (state='idle' AND (idle_until <= clock_timestamp() OR slot_limit IS NULL
                         OR runtime_until <= clock_timestamp()+grant_floor*interval '1 second'))
                     OR (state IN ('creating','active') AND id IN (
                         SELECT driver_id FROM gateway_leases WHERE state IN ('starting','ready')
                             AND expires_at <= clock_timestamp())))
                   ORDER BY updated_at LIMIT 1 FOR UPDATE SKIP LOCKED"""
            ).fetchone()
            if not driver:
                return None
            if driver["state"] == "active":
                # The expired member need not be the representative on the
                # driver. Recheck after the lock in case of a concurrent renewal.
                expired = db.execute(
                    """SELECT id FROM gateway_leases WHERE driver_id=%s AND state='ready'
                       AND expires_at <= clock_timestamp()""",
                    (driver["id"],),
                ).fetchall()
                for item in expired:
                    _retire(db, driver, expired=True, member=item["id"])
                driver = _driver(db, driver["id"])
                if driver["state"] != "deleting":
                    return None
            elif driver["lease_id"]:
                lease = _lease(db, driver["lease_id"])
                if lease["expired"]:
                    _retire(db, driver, expired=True)
                    if driver["receipt"] is None:
                        return None
                    driver["state"] = "deleting"
                elif driver["state"] != "pending":
                    return None
            state = driver["state"]
            action = {"pending": "create", "verifying": "verify", "deleting": "delete", "idle": "delete"}[
                state
            ]
            if action == "delete" and driver["delete_attempts"] >= _DELETE_ATTEMPTS:
                # A claimed worker may have disappeared without reporting failure.
                _transition(db, driver, "quarantined")
                return None
            claim = str(uuid4())
            db.execute(
                """UPDATE gateway_drivers SET state=%s, claim=%s,delete_attempts=delete_attempts+%s,
                       claim_until=COALESCE(%s,clock_timestamp()+interval '90 seconds'),
                       updated_at=clock_timestamp(), draining=draining OR %s WHERE id=%s""",
                (
                    {"create": "creating", "verify": "verifying", "delete": "deleting"}[action],
                    claim,
                    int(action == "delete"),
                    lease["expires_at"] if action == "create" else None,
                    action == "delete",
                    driver["id"],
                ),
            )
            if action == "delete" and driver["receipt"] is None:
                if not driver["reconciled_by"] or not driver["namespace_uid"]:
                    _transition(db, driver, "quarantined")
                    return None
                action = "verify_absent"
            return Task(
                driver["id"],
                action,
                driver["profile"],
                driver["revision"],
                driver["receipt"],
                claim,
                driver["namespace_uid"],
            )

    @staticmethod
    def _claimed(db, task):
        driver = _driver(db, task.driver_id)
        if not task.claim or driver["claim"] != task.claim:
            raise _lost()
        return driver

    def submitting(self, task: Task, namespace_uid: str):
        """Fence the first mutation against expiry and persist the original namespace."""
        with self._db() as db:
            driver = self._claimed(db, task)
            if (
                task.action != "create"
                or driver["state"] != "creating"
                or driver["stale"]
                or not namespace_uid
                or driver["namespace_uid"]
                or driver["receipt"]
            ):
                raise _lost()
            db.execute(
                "UPDATE gateway_drivers SET namespace_uid=%s WHERE id=%s", (namespace_uid, task.driver_id)
            )

    def created(self, task: Task, receipt: dict):
        if task.action != "create" or not receipt:
            raise _lost()
        with self._db() as db:
            driver = self._claimed(db, task)
            if driver["receipt"] is not None:
                if driver["receipt"] != receipt:
                    raise _lost()
                return
            db.execute(
                """UPDATE gateway_drivers SET receipt=%s,driver_uid=%s #>> '{server,run,driver_uid}',
                   updated_at=clock_timestamp() WHERE id=%s""",
                (Jsonb(receipt), Jsonb(receipt), task.driver_id),
            )
            if driver["stale"] or driver["state"] == "quarantined":
                driver["receipt"] = receipt
                _retire(db, driver, expired=True)
                return

    def ready(self, task: Task, endpoint: str, app_id: str):
        with self._db() as db:
            driver = self._claimed(db, task)
            if driver["stale"] or not driver["receipt"] or not endpoint or not app_id:
                raise _lost()
            if driver["too_old"] or driver["slot_limit"] is None:
                _retire(db, driver)
                return
            if task.action == "verify" and driver["state"] == "verifying":
                if driver["endpoint"] != endpoint or driver["app_id"] != app_id:
                    _transition(db, driver, "deleting")
                    return
                db.execute(
                    """UPDATE gateway_drivers SET state='idle', claim=NULL, claim_until=NULL,
                       updated_at=clock_timestamp(),
                       idle_until=clock_timestamp()+idle_seconds * interval '1 second'
                       WHERE id=%s""",
                    (task.driver_id,),
                )
            elif task.action == "create" and driver["state"] == "creating":
                if not db.execute(
                    """UPDATE gateway_leases SET state='ready',
                        expires_at=clock_timestamp()+lease_seconds * interval '1 second'
                       WHERE id=%s AND state='starting' AND expires_at > clock_timestamp()""",
                    (driver["lease_id"],),
                ).rowcount:
                    _retire(db, driver, expired=True)
                    return
                db.execute(
                    """UPDATE gateway_drivers SET state='active', claim=NULL, claim_until=NULL,
                           endpoint=%s, app_id=%s,updated_at=clock_timestamp() WHERE id=%s""",
                    (endpoint, app_id, task.driver_id),
                )
            else:
                raise _lost()

    def record_probe(self, task: Task, session_id: str, operation_id: str):
        with self._db() as db:
            driver = self._claimed(db, task)
            if task.action != "create" or driver["state"] != "creating" or driver["stale"]:
                raise _lost()
            handoff.record(db, task.driver_id, handoff.probe_user(task.driver_id), session_id, operation_id)

    def expected_handoff(self, task: Task) -> handoff.Evidence:
        with self._db() as db:
            driver = self._claimed(db, task)
            if task.action != "verify" or driver["state"] != "verifying" or driver["stale"]:
                raise _lost()
            return handoff.expected(db, task.driver_id)

    def deleted(self, task: Task):
        with self._db() as db:
            driver = self._claimed(db, task)
            action = "delete" if driver["receipt"] is not None else "verify_absent"
            if task.action != action or driver["state"] != "deleting" or driver["stale"]:
                raise _lost()
            _transition(db, driver, "gone")
            db.execute("DELETE FROM gateway_handoff_operations WHERE driver_id=%s", (task.driver_id,))
            db.execute(
                "UPDATE gateway_drivers SET receipt=NULL, endpoint=NULL WHERE id=%s", (task.driver_id,)
            )

    def failed(self, task: Task, *, uncertain: bool = True):
        with self._db() as db:
            driver = self._claimed(db, task)
            if task.action == "delete" and driver["delete_attempts"] < _DELETE_ATTEMPTS:
                # Release this claim and persist the next eligible time. A stale
                # worker cannot complete another worker's UID-checked deletion.
                delay = 2 ** driver["delete_attempts"]
                db.execute(
                    """UPDATE gateway_drivers SET claim=NULL,updated_at=clock_timestamp(),
                           claim_until=clock_timestamp()+%s*interval '1 second' WHERE id=%s""",
                    (delay, task.driver_id),
                )
            elif task.action in ("delete", "verify_absent"):
                _transition(db, driver, "quarantined")
            else:
                _retire(db, driver, absent=not uncertain)

    def run(self, lease_id: str, after: str | None = None):
        """Look up one recorded run even when it has left the recent overview."""
        with self._db() as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            row = db.execute(
                """SELECT l.*,d.app_id,d.driver_uid FROM gateway_leases l
                   JOIN gateway_drivers d ON d.id=l.driver_id WHERE l.id=%s""",
                (_uuid(lease_id),),
            ).fetchone()
            if not row:
                raise _lost()
            sessions = db.execute(
                """SELECT id,lease_id,state,created_at FROM gateway_sessions
                   WHERE lease_id=%s AND id>%s ORDER BY id LIMIT 101""",
                (row["id"], _uuid(after) if after else ""),
            ).fetchall()
            for session in sessions:
                session["created_at"] = _iso(session["created_at"])
            return {
                "lease": _operator_lease(row),
                "sessions": sessions[:100],
                "next_after": sessions[99]["id"] if len(sessions) > 100 else None,
            }

    def snapshot(self, limit: int = 100, *, policies=None):
        """Bound each list, expose active totals and omit control material."""
        limit = max(1, min(100, limit))
        with self._db() as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            counts = db.execute(
                """SELECT (SELECT count(*) FROM gateway_drivers WHERE state <> 'gone') AS drivers,
                          (SELECT count(*) FROM gateway_leases WHERE state IN ('starting','ready')) AS leases,
                          (SELECT count(*) FROM gateway_sessions
                           WHERE state IN ('opening','active','closing')) AS sessions"""
            ).fetchone()
            drivers = db.execute(
                """SELECT id,profile,principal,state,app_id,created_at,updated_at,draining,driver_uid,
                          CASE WHEN state='quarantined' THEN
                            CASE WHEN receipt IS NULL THEN 'verify_absence' ELSE 'retry_delete' END
                          END AS recovery
                   FROM gateway_drivers ORDER BY updated_at DESC LIMIT %s""",
                (limit,),
            ).fetchall()
            leases = db.execute(
                """SELECT l.*,d.app_id,d.driver_uid FROM gateway_leases l
                   JOIN gateway_drivers d ON d.id=l.driver_id
                   ORDER BY l.created_at DESC LIMIT %s""",
                (limit,),
            ).fetchall()
            sessions = db.execute(
                "SELECT id,lease_id,state,created_at FROM gateway_sessions ORDER BY created_at DESC LIMIT %s",
                (limit,),
            ).fetchall()
            for item in drivers:
                item["updated_at"] = _iso(item["updated_at"])
            for item in drivers + sessions:
                item["created_at"] = _iso(item["created_at"])
            return {
                "telemetry": telemetry.observe(db, policies).model_dump() if policies is not None else None,
                "counts": counts,
                "drivers": drivers,
                "sessions": sessions,
                "leases": [_operator_lease(row) for row in leases],
            }
