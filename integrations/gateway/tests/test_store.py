"""Registry invariants against PostgreSQL. Each test owns a fresh schema."""

from __future__ import annotations

import json
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from spark_on_k8s_gateway.contracts import GatewayError, Policy, Principal
from spark_on_k8s_gateway.store import Store

USER = Principal("alice", "batch")
POLICY = Policy(
    name="batch",
    revision="v1",
    max_drivers=1,
    max_sessions=2,
    idle_seconds=60,
    lease_seconds=60,
    startup_seconds=60,
    compute={},
)
BACKEND = "example.internal:15002"
APP = "spark-example"
RECEIPT = {"run": {"driver_uid": "private-driver-uid"}}


def uid():
    return str(uuid4())


@pytest.fixture
def dsn():
    base = os.environ.get("GATEWAY_TEST_DSN")
    if not base:
        pytest.skip("Set GATEWAY_TEST_DSN for the PostgreSQL registry tests")
    schema = f"gateway_{uuid4().hex}"
    with psycopg.connect(base, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            yield make_conninfo(base, options=f"-c search_path={schema}")
        finally:
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture
def store(dsn):
    registry = Store(dsn)
    try:
        registry.migrate()
        yield registry
    finally:
        registry.close()


def race(first, second):
    barrier = Barrier(2)

    def call(function):
        barrier.wait(timeout=10)
        try:
            return function()
        except GatewayError as error:
            return error.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        return list(pool.map(call, [first, second]))


def start(store):
    task = store.next_task()
    assert task.action == "create"
    store.created(task, RECEIPT)
    store.ready(task, BACKEND, APP)
    return task


def reserve(store):
    lease = store.acquire(USER, POLICY, uid(), 1)
    assert lease["state"] == "starting"
    assert start(store).driver_id == lease["driver_id"]
    return lease["id"]


def open_session(store, lease):
    session = uid()
    route = store.bind(USER, POLICY, session, lease, create=True)
    assert route.bootstrap and route.server_id is None
    server = uid()
    store.activate(route, server)
    bound = store.bind(USER, POLICY, session, lease, create=False, observed=server)
    assert not bound.bootstrap and bound.server_id == server
    return bound


def test_replicas_deduplicate_acquire_and_claim_one_creation(store, dsn):
    other = Store(dsn)
    request = uid()
    try:
        other.migrate()
        first, second = race(
            lambda: store.acquire(USER, POLICY, request, 1),
            lambda: other.acquire(USER, POLICY, request, 1),
        )
        assert first["id"] == second["id"]
        assert first["driver_id"] == second["driver_id"]
        with pytest.raises(GatewayError):
            store.acquire(USER, POLICY, request, 2)
        tasks = [task for task in race(store.next_task, other.next_task) if task is not None]
        assert len(tasks) == 1 and tasks[0].action == "create"
        store.created(tasks[0], RECEIPT)
        store.ready(tasks[0], BACKEND, APP)
        assert other.get(USER, first["id"])["state"] == "ready"
        assert other.renew(USER, first["id"])["state"] == "ready"
        public = json.dumps(other.snapshot())
        assert BACKEND not in public and "private-driver-uid" not in public
    finally:
        other.close()


def test_profile_quota_covers_concurrent_principals(store):
    outcomes = race(
        lambda: store.acquire(USER, POLICY, uid(), 1),
        lambda: store.acquire(Principal("bob", "batch"), POLICY, uid(), 1),
    )
    assert outcomes.count("busy") == 1
    assert len(store.snapshot()["drivers"]) == 1


@pytest.mark.parametrize("slots", [0, -1, POLICY.max_sessions + 1])
def test_bad_reservations_cannot_create_work(store, slots):
    with pytest.raises(GatewayError):
        store.acquire(USER, POLICY, uid(), slots)
    assert store.next_task() is None


def test_session_and_execution_identity_survive_a_clean_handoff(store):
    lease = reserve(store)
    route = open_session(store, lease)
    operation = uid()

    def begin():
        store.begin(route, operation)
        return "started"

    assert race(begin, begin).count("started") == 1
    store.finish(route, operation, success=True)
    with pytest.raises(GatewayError):
        store.begin(route, operation)
    store.end_session(route, success=True)
    store.release(USER, lease, success=True)

    check = store.next_task()
    assert check.action == "verify" and check.receipt == RECEIPT
    with pytest.raises(GatewayError):
        store.acquire(USER, POLICY, uid(), 1)
    store.ready(check, BACKEND, APP)
    with pytest.raises(GatewayError):
        store.acquire(Principal("bob", "batch"), POLICY, uid(), 1)
    following = store.acquire(USER, POLICY, uid(), 1)
    assert following["state"] == "ready" and following["driver_id"] == route.driver_id
    with pytest.raises(GatewayError):
        store.bind(USER, POLICY, route.session_id, following["id"], create=True)
    with pytest.raises(GatewayError):
        store.begin(route, uid())
    assert open_session(store, following["id"]).driver_id == route.driver_id


def test_session_authority_cannot_change_mid_run(store):
    lease = reserve(store)
    route = open_session(store, lease)
    for stranger in (Principal("bob", "batch"), Principal("alice", "other")):
        with pytest.raises(GatewayError):
            store.get(stranger, lease)
        with pytest.raises(GatewayError):
            store.renew(stranger, lease)
        with pytest.raises(GatewayError):
            store.release(stranger, lease, success=True)
    with pytest.raises(GatewayError):
        store.bind(USER, POLICY, uid(), lease, create=True)  # No spare slots.
    with pytest.raises(GatewayError):
        store.bind(USER, POLICY, route.session_id, None, create=True)
    with pytest.raises(GatewayError):
        store.bind(USER, POLICY, route.session_id, lease, create=False, observed=uid())
    with pytest.raises(GatewayError):
        store.bind(USER, replace(POLICY, revision="v2"), route.session_id, lease, create=False)


def test_native_session_cold_start_and_late_rpc_never_recreate(store):
    session = uid()
    with pytest.raises(GatewayError):
        store.bind(USER, POLICY, session, None, create=False)
    with pytest.raises(GatewayError):
        store.bind(USER, POLICY, session, None, create=True, observed=uid())
    assert store.next_task() is None
    with pytest.raises(GatewayError) as pending:
        store.bind(USER, POLICY, session, None, create=True)
    assert pending.value.code == "busy"
    start(store)
    route = store.bind(USER, POLICY, session, None, create=True)
    assert route.bootstrap
    server = uid()
    store.activate(route, server)
    bound = store.bind(USER, POLICY, session, None, create=False, observed=server)
    store.end_session(bound, success=True)
    with pytest.raises(GatewayError):
        store.bind(USER, POLICY, session, None, create=True)
    assert store.next_task().action == "verify"


@pytest.mark.parametrize("reason", ["failed", "open", "running", "draining"])
def test_uncertain_or_drained_driver_is_never_lent_again(store, reason):
    lease = reserve(store)
    route = open_session(store, lease)
    if reason == "running":
        store.begin(route, uid())
    if reason == "draining":
        store.drain(route.driver_id)
        assert store.next_task() is None
        assert store.get(USER, lease)["state"] == "ready"
    if reason in ("draining", "failed"):
        store.end_session(route, success=True)
    store.release(USER, lease, success=reason != "failed")
    task = store.next_task()
    assert task.action == "delete" and task.receipt == RECEIPT
    with pytest.raises(GatewayError):
        store.acquire(USER, POLICY, uid(), 1)
    store.deleted(task)
    fresh = store.acquire(USER, POLICY, uid(), 1)
    assert fresh["driver_id"] != route.driver_id
    assert fresh["state"] == "starting"


def test_lost_create_acknowledgement_holds_capacity(store):
    store.acquire(USER, POLICY, uid(), 1)
    task = store.next_task()
    store.failed(task, uncertain=True)
    assert store.next_task() is None
    with pytest.raises(GatewayError):
        store.acquire(USER, POLICY, uid(), 1)


def test_expired_lease_cannot_be_renewed_or_reused(store, dsn):
    lease = reserve(store)
    route = open_session(store, lease)
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_leases SET expires_at = now() - interval '1 second'")
    with pytest.raises(GatewayError):
        store.renew(USER, lease)
    with pytest.raises(GatewayError):
        store.begin(route, uid())
    task = store.next_task()
    assert task.action == "delete" and task.driver_id == route.driver_id
    assert store.get(USER, lease)["state"] == "expired"


def test_reclaimed_worker_fences_completion_from_the_previous_claim(store, dsn):
    lease = reserve(store)
    store.release(USER, lease, success=True)
    stale = store.next_task()
    assert stale.action == "verify"
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_drivers SET claim_until = now() - interval '1 second'")
    current = store.next_task()
    assert current.driver_id == stale.driver_id and current.claim != stale.claim
    try:
        store.ready(stale, BACKEND, APP)
    except GatewayError:
        pass  # A stale completion may be rejected or ignored, but cannot publish readiness.
    with pytest.raises(GatewayError):
        store.acquire(USER, POLICY, uid(), 1)
    store.ready(current, BACKEND, APP)
    assert store.acquire(USER, POLICY, uid(), 1)["state"] == "ready"


def test_one_slot_handles_concurrent_initial_rpcs_once(store):
    lease = reserve(store)
    session = uid()

    def initial():
        return store.bind(USER, POLICY, session, lease, create=True)

    outcomes = race(initial, initial)
    assert outcomes.count("busy") == 1
    [route] = [result for result in outcomes if result != "busy"]
    assert route.bootstrap
    server = uid()
    store.activate(route, server)
    assert initial().server_id == server
    assert store.snapshot()["counts"]["sessions"] == 1


def test_expired_creation_accepts_late_receipt_only_for_deletion(store, dsn):
    lease = store.acquire(USER, POLICY, uid(), 1)
    create = store.next_task()
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_leases SET expires_at = now() - interval '1 second'")
    assert store.next_task() is None
    assert store.get(USER, lease["id"])["state"] == "expired"
    assert store.snapshot()["drivers"][0]["state"] == "quarantined"
    store.created(create, RECEIPT)
    with pytest.raises(GatewayError):
        store.ready(create, BACKEND, APP)
    delete = store.next_task()
    assert delete.action == "delete" and delete.receipt == RECEIPT
    store.deleted(delete)
    assert store.snapshot()["counts"]["drivers"] == 0


@pytest.mark.parametrize("reason", ["missing_ack", "pending_query", "failed_query"])
def test_closing_fences_dispatch_and_uncertain_release_forces_deletion(store, reason):
    lease = reserve(store)
    route = open_session(store, lease)
    operation = uid()
    if reason != "missing_ack":
        store.begin(route, operation)
    if reason == "failed_query":
        store.finish(route, operation, success=False)
    store.closing(route)
    with pytest.raises(GatewayError):
        store.begin(route, uid())
    with pytest.raises(GatewayError):
        store.bind(USER, POLICY, route.session_id, lease, create=True)
    store.end_session(route, success=reason != "missing_ack")
    store.release(USER, lease, success=True)
    assert store.next_task().action == "delete"


def test_run_evidence_survives_driver_cleanup_without_the_receipt(store):
    lease = store.acquire(USER, POLICY, uid(), 1)["id"]
    task = store.next_task()
    physical = uid()
    store.created(task, {"namespace_uid": "private", "server": {"run": {"driver_uid": physical}}})
    store.ready(task, BACKEND, APP)
    session = open_session(store, lease)
    assert "driver_uid" not in store.get(USER, lease)
    assert store.run(lease)["lease"]["ended_at"] is None
    store.end_session(session, success=True)
    store.drain(task.driver_id)
    store.release(USER, lease, success=True)
    store.deleted(store.next_task())
    store.migrate()
    evidence = store.run(lease)
    record = evidence["lease"]
    assert record["driver_uid"] == physical == store.snapshot()["drivers"][0]["driver_uid"]
    assert record["created_at"] <= record["ended_at"]
    assert record["state"] == "released"
    assert evidence["sessions"][0]["id"] == session.session_id
    assert "private" not in json.dumps(evidence) and BACKEND not in json.dumps(evidence)
    assert evidence["next_after"] is None
    assert store.release(USER, lease, success=False)["state"] == "released"
    assert store.run(lease) == evidence


def test_run_history_is_bounded_and_scoped_to_the_lease(store, dsn):
    lease = reserve(store)
    with psycopg.connect(dsn) as db:
        with db.cursor() as cursor:
            cursor.executemany(
                """INSERT INTO gateway_sessions(principal, id, lease_id, state)
                   VALUES (%s, %s, %s, 'closed')""",
                [(USER.name, uid(), lease) for _ in range(101)],
            )
    store.release(USER, lease, success=False)
    first = store.run(lease)
    assert first["lease"]["ended_at"] and first["lease"]["state"] == "failed"
    assert len(first["sessions"]) == 100
    second = store.run(lease, first["next_after"])
    assert len(second["sessions"]) == 1 and second["next_after"] is None
    assert len({s["id"] for s in first["sessions"] + second["sessions"]}) == 101
    with pytest.raises(GatewayError):
        store.run(uid())
