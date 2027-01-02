"""Reconcile fenced gateway identities with retained Spark Connect 4.3 UI records."""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from uuid import UUID

from spark_on_k8s import connect_activity as activity

# Use the same response bounds as the pinned SDK. Never store raw REST data,
# including statement text, plan details, job tags or Spark error messages.
_LIMIT = 1000
RETENTION = {
    "spark.sql.connect.ui.retainedStatements": str(_LIMIT),
    "spark.sql.connect.ui.retainedSessions": str(_LIMIT),
}
# At the next handoff leave a 10% margin in each history. Never interrupt a
# reservation or drop old records to fit a larger driver into the window.
_ROLLOVER = _LIMIT * 9 // 10


class HistoryFull(RuntimeError):
    """The released driver has reached its normal retirement threshold."""


@dataclass(frozen=True)
class Evidence:
    sessions: frozenset[tuple[str, str]]
    operations: frozenset[tuple[str, str, str]]


def probe_user(driver_id: str) -> str:
    # ':' is outside the workload identity alphabet. This is a correlation
    # marker for the one SDK readiness query, never an authorization grant.
    return f"probe:{driver_id}"


def record(db, driver_id, principal, session_id, operation_id, lease_id=None):
    db.execute(
        """INSERT INTO gateway_handoff_operations(driver_id,principal,session_id,operation_id,lease_id)
           VALUES (%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
        (driver_id, principal, session_id, operation_id, lease_id),
    )


def expected(db, driver_id: str) -> Evidence:
    """Load bounded expectations for the entire driver, including earlier handoffs."""
    rows = db.execute(
        """SELECT s.principal,s.id,s.state,s.server_id,s.lease_id,l.state AS lease_state
           FROM gateway_leases l JOIN gateway_sessions s ON l.id=s.lease_id
           WHERE l.driver_id=%s LIMIT %s""",
        (driver_id, _ROLLOVER - 1),  # One session is reserved for the readiness probe.
    ).fetchall()
    if len(rows) >= _ROLLOVER - 1:
        raise HistoryFull
    sessions = {}
    for row in rows:
        key = row["principal"], row["id"]
        if (
            row["state"] != "closed"
            or not row["server_id"]
            or row["lease_state"] != "released"
            or key in sessions
        ):
            raise RuntimeError("Incomplete gateway session history")
        sessions[key] = row["lease_id"]
    rows = db.execute(
        """SELECT principal,session_id,operation_id,lease_id FROM gateway_handoff_operations
           WHERE driver_id=%s LIMIT %s""",
        (driver_id, _ROLLOVER),  # Operations already include the readiness probe.
    ).fetchall()
    if len(rows) >= _ROLLOVER:
        raise HistoryFull
    probe = None
    operations = set()
    for row in rows:
        key = row["principal"], row["session_id"]
        if row["lease_id"] is None:
            if probe is not None or key[0] != probe_user(driver_id):
                raise RuntimeError("Invalid readiness history")
            probe = key
        elif sessions.get(key) != row["lease_id"]:
            raise RuntimeError("Unbound operation in gateway history")
        operations.add((*key, row["operation_id"]))
    if not probe:
        raise RuntimeError("Missing readiness history")
    return Evidence(frozenset(sessions) | {probe}, frozenset(operations))


def _id(value):
    if not isinstance(value, str) or str(UUID(value)) != value:
        raise RuntimeError("Invalid Spark Connect identity")
    return value


def _closed(rows, kind):
    result = {}
    complete = True
    for row in rows:
        active, _ = activity._activity(row, kind)
        if active:
            complete = False
        user = row.get("userId")
        if not isinstance(user, str) or not user:
            raise RuntimeError("Missing Spark Connect principal")
        key = user, _id(row.get("sessionId"))
        if kind == "operations":
            key = *key, _id(row.get("operationId"))
            detail = row["closeTimestamp"]
        else:
            detail = row.get("totalExecution")
            if type(detail) is not int or detail < 0:
                raise RuntimeError("Missing Spark Connect execution count")
        if key in result:
            raise RuntimeError("Duplicate Spark Connect history")
        result[key] = row["startTimestamp"], row["finishTimestamp"], detail
    return result, complete


def _sample(client, handle, deadline):
    # The pinned SDK brackets its bounded, non-redirecting Pod proxy reads
    # with ownership checks. Reuse those guards while retaining per-ID data.
    with client.k8s_client_manager.client() as raw:
        api = activity._api(raw)
        activity._verify_running(api, handle, deadline)
        ops, released = _closed(activity._records(raw, handle.run, "operations", deadline), "operations")
        sessions, closed = _closed(activity._records(raw, handle.run, "sessions", deadline), "sessions")
        activity._verify_running(api, handle, deadline)
        deadline.remaining()
    counts = Counter((user, session) for user, session, _ in ops)
    complete = (
        released
        and closed
        and counts.keys() <= sessions.keys()
        and all(counts[key] == total for key, (_, _, total) in sessions.items())
    )
    return sessions, ops, complete


def capture_probe(client, handle, deadline, user):
    """Pin the sole startup query before ingress can open any workload sessions."""
    while True:
        sessions, operations, complete = _sample(client, handle, deadline)
        if len(sessions) > 1 or len(operations) > 1:
            raise RuntimeError("Unexpected Spark Connect activity during startup")
        if any(key[0] != user for key in (*sessions, *operations)):
            raise RuntimeError("Incorrect readiness identity")
        if complete and operations:
            _, session, operation = next(iter(operations))
            return session, operation
        deadline.sleep(0.5)


def verify(client, handle, deadline, required: Evidence):
    previous = None
    while True:
        sessions, operations, complete = _sample(client, handle, deadline)
        if not sessions.keys() <= required.sessions or not operations.keys() <= required.operations:
            raise RuntimeError("Unexpected Spark Connect activity during handoff")
        sample = None
        if complete and sessions.keys() == required.sessions and operations.keys() == required.operations:
            sample = sessions, operations
            if sample == previous:
                return
        # The Spark listener is asynchronous. Let a release catch up, never
        # accepting a quiet interval with missing records or unread results.
        previous = sample
        deadline.sleep(0.5)
