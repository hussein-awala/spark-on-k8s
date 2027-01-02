"""Conservative admission pressure and concurrent controller claims."""

from __future__ import annotations

from contextlib import closing
from dataclasses import replace

import psycopg
import pytest
from spark_on_k8s_gateway.contracts import GatewayError, Principal
from spark_on_k8s_gateway.store import Store
from test_named import NAMED, holder, ready as ready
from test_store import (
    APP,
    BACKEND,
    POLICY,
    RECEIPT,
    USER,
    dsn as dsn,
    race,
    start,
    store as store,
    uid,
)

BOB = Principal("bob", USER.profile)
PRESSURE = replace(POLICY, reclaim_idle_seconds=15)


def cold(store, user, policy):
    grant = store.acquire(user, policy, uid(), 1)
    assert grant["state"] == "starting"
    start(store)
    return grant


def idle(store, user, grant):
    store.release(user, grant["id"], success=True)
    task = store.next_task()
    assert task.action == "verify"
    store.ready(task, BACKEND, APP)


def age(dsn):
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_drivers SET updated_at=clock_timestamp()-interval '16 seconds'")


def busy(store, principal, policy, request):
    with pytest.raises(GatewayError) as err:
        store.acquire(principal, policy, request, 1)
    assert err.value.code == "busy"


@pytest.mark.parametrize("reason", ["owner", "revision", "team"])
def test_idle_retirement_never_grants_capacity_before_verified_cleanup(store, dsn, reason):
    policy = PRESSURE
    owner, incoming = USER, BOB
    if reason == "team":
        policy = replace(policy, isolation="team")
        owner, incoming = replace(USER, team="etl"), replace(BOB, team="reports")
    grant = cold(store, owner, policy)
    idle(store, owner, grant)
    if reason == "revision":
        policy = replace(policy, revision="v2")
        incoming = owner
    request = uid()
    busy(store, incoming, policy, request)
    assert store.next_task() is None
    age(dsn)
    busy(store, incoming, replace(policy, reclaim_idle_seconds=0), request)
    assert store.next_task() is None
    busy(store, incoming, policy, request)
    [row] = store.snapshot()["drivers"]
    assert row["draining"] and row["state"] == "deleting"
    task = store.next_task()
    assert task.driver_id == grant["driver_id"] and task.receipt == RECEIPT
    busy(store, incoming, policy, request)
    store.deleted(task)
    admitted = store.acquire(incoming, policy, request, 1)
    assert admitted["state"] == "starting" and admitted["driver_id"] != grant["driver_id"]


def test_reclaim_bound_survives_retries_and_replica_changes(store, dsn):
    policy = replace(PRESSURE, max_drivers=2)
    a, b = cold(store, USER, policy), cold(store, USER, policy)
    idle(store, USER, a)
    idle(store, USER, b)
    age(dsn)
    request = uid()
    with closing(Store(dsn)) as peer:
        assert race(
            lambda: store.acquire(BOB, policy, request, 1),
            lambda: peer.acquire(BOB, policy, request, 1),
        ) == ["busy", "busy"]
        task = peer.next_task()
        assert task.action == "delete" and store.next_task() is None
        with psycopg.connect(dsn) as db:
            db.execute("UPDATE gateway_reclaims SET reclaimed_at=clock_timestamp()-interval '31 seconds'")
        busy(store, BOB, policy, uid())  # In-flight retirement still blocks another.
        assert store.next_task() is None
        peer.deleted(task)
        cold(store, Principal("winner", USER.profile), policy)
        busy(peer, BOB, policy, request)  # One request cannot evict twice.
        assert store.next_task() is None
        with psycopg.connect(dsn) as db:
            db.execute("UPDATE gateway_reclaims SET reclaimed_at=clock_timestamp()")
        busy(peer, BOB, policy, uid())  # Shared cooldown also binds other requests.
        assert store.next_task() is None
        assert store.acquire(USER, policy, uid(), 1)["state"] == "ready"


def test_pressure_spares_attached_and_detached_named_session(ready, dsn):
    store, api, _, path = ready
    policy = replace(NAMED, reclaim_idle_seconds=1)
    first = api.post(path + "/attach").json()
    age(dsn)
    busy(store, BOB, policy, uid())
    assert api.post(path + "/detach", json=holder(first)).json()["state"] == "detached"
    busy(store, BOB, policy, uid())
    assert store.next_task() is None
    again = api.post(path + "/attach").json()
    assert again["session_id"] == first["session_id"]
    assert api.post(path + "/end", json=holder(again)).json()["state"] == "ended"


def test_parallel_controller_claims_skip_locked_rows_and_progress_cleanup(store, dsn):
    policy = replace(PRESSURE, max_drivers=3)
    a = cold(store, USER, policy)
    store.release(USER, a["id"], success=False)
    b, c = [store.acquire(USER, policy, uid(), 1) for _ in range(2)]
    with closing(Store(dsn)) as peer, closing(Store(dsn)) as third:
        with psycopg.connect(dsn) as db:
            db.execute("SELECT id FROM gateway_drivers WHERE id=%s FOR UPDATE", (b["driver_id"],))
            claims = race(store.next_task, peer.next_task)
            assert {(task.action, task.driver_id) for task in claims} == {
                ("delete", a["driver_id"]),
                ("create", c["driver_id"]),
            }
            assert third.next_task() is None
        last = third.next_task()
        assert last.driver_id == b["driver_id"] and last.action == "create"
        assert len({task.claim for task in [*claims, last]}) == 3
        assert store.next_task() is None
