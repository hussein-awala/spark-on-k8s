"""Cross-principal sharing, lifetime and retirement with a real PostgreSQL registry."""

from __future__ import annotations

from contextlib import closing
from dataclasses import replace

import grpc
import psycopg
import pytest
from fastapi.testclient import TestClient
from pyspark.sql.connect import proto as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.config import Identities
from spark_on_k8s_gateway.contracts import GatewayError, Principal
from spark_on_k8s_gateway.proxy import add_proxy
from spark_on_k8s_gateway.store import Store
from test_config import _entry, _write
from test_proxy import Spark
from test_replica import listener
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

TEAM = replace(POLICY, isolation="team", max_sessions=4, compute={"max_runtime": 3600})
ALICE = replace(USER, team="etl")
BOB = Principal("bob", TEAM.name, team="etl")


def reserve(store, principal=ALICE, policy=TEAM, slots=1):
    lease = store.acquire(principal, policy, uid(), slots)
    if lease["state"] == "starting":
        start(store)
    return store.get(principal, lease["id"])


def bind(store, principal, policy, lease):
    session = uid()
    route = store.bind(principal, policy, session, lease, create=True)
    store.activate(route, uid())
    return store.bind(principal, policy, session, lease, create=False)


@pytest.mark.parametrize("level", ["exclusive", "session", "dedicated", "user", "team"])
def test_profile_boundaries_and_last_return(store, level):
    policy = replace(TEAM, isolation=level)
    alice = ALICE if level == "team" else USER
    bob = BOB if level == "team" else replace(BOB, team=None)
    first = reserve(store, alice, policy)
    route = bind(store, alice, policy, first["id"])
    if level != "team":
        with pytest.raises(GatewayError, match="capacity"):
            reserve(store, bob, policy)
    if level in ("user", "team"):
        other_user = alice if level == "user" else bob
        other = reserve(store, other_user, policy)
        assert other["driver_id"] == first["driver_id"] and other["id"] != first["id"]
        assert store.release(other_user, other["id"], success=True)["state"] == "released"
        assert store.next_task() is None
        store.touch(route)
    else:
        with pytest.raises(GatewayError, match="capacity"):
            reserve(store, alice, policy)
    store.end_session(route, success=True)
    if level == "session":
        with pytest.raises(GatewayError):
            bind(store, alice, policy, first["id"])
        with pytest.raises(GatewayError) as error:
            reserve(store, alice, policy, slots=2)
        assert error.value.code == "invalid"
    store.release(alice, first["id"], success=True)
    task = store.next_task()
    if level in ("dedicated", "session"):
        assert task.action == "delete"
        store.deleted(task)
        assert reserve(store, alice, policy)["driver_id"] != first["driver_id"]
    else:
        assert task.action == "verify"
        store.ready(task, BACKEND, APP)
        candidate = bob if level == "team" else alice
        assert reserve(store, candidate, policy)["driver_id"] == first["driver_id"]


def test_team_grant_is_operator_controlled_and_scoped_to_the_original_lease(tmp_path, store):
    path = tmp_path / "grants"
    alice = _entry("alice", profile="batch", team="etl")
    profiles = {"batch": TEAM}
    _write(path, alice)
    auth = Identities(str(path), profiles)
    assert auth("Bearer " + alice["token"]) == ALICE
    first = reserve(store)
    with TestClient(make_app(store, profiles, auth)) as api:
        # A team is never a capability asserted by the caller.
        body = {"request_id": uid(), "slots": 1, "team": "etl"}
        headers = {"Authorization": "Bearer " + alice["token"]}
        assert api.post("/v1/leases", json=body, headers=headers).status_code == 400
    _write(path, {**alice, "team": "new"})
    moved = auth("Bearer " + alice["token"])
    for user in (BOB, moved):
        with pytest.raises(GatewayError):
            store.get(user, first["id"])
        with pytest.raises(GatewayError):
            store.renew(user, first["id"])
        with pytest.raises(GatewayError):
            store.release(user, first["id"], success=False)
        with pytest.raises(GatewayError):
            bind(store, user, TEAM, first["id"])
    with pytest.raises(GatewayError, match="capacity"):
        reserve(store, moved)
    with pytest.raises(GatewayError, match="not available"):
        reserve(store, USER)
    with pytest.raises(ValueError):
        Identities(str(path), {"batch": POLICY})
    _write(path, _entry("alice", profile="batch"))
    with pytest.raises(ValueError):
        Identities(str(path), profiles)
    _write(path, _entry("operator", operator=True, team="etl"))
    with pytest.raises(ValueError):
        Identities(str(path), profiles)


def test_driver_slots_count_reserved_capacity_across_replicas(store, dsn):
    first = reserve(store, slots=2)
    with closing(Store(dsn)) as peer:
        results = race(
            lambda: store.acquire(BOB, TEAM, uid(), 2),
            lambda: peer.acquire(ALICE, TEAM, uid(), 2),
        )
    assert results.count("busy") == 1
    winner = next(entry for entry in results if entry != "busy")
    assert winner["driver_id"] == first["driver_id"] and winner["state"] == "ready"
    assert store.snapshot()["counts"] == {"drivers": 1, "leases": 2, "sessions": 0}
    with pytest.raises(GatewayError):
        reserve(store, policy=replace(TEAM, max_sessions=10))
    with pytest.raises(GatewayError):
        reserve(store, policy=replace(TEAM, revision="v2"))


def test_concurrent_users_can_execute_but_never_share_session_authority(store):
    spark = Spark()
    spark.failure = "wait"
    identities = {"Bearer alice": ALICE, "Bearer bob": BOB}
    with (
        listener(lambda server: rpc.add_SparkConnectServiceServicer_to_server(spark, server)) as endpoint,
        listener(lambda server: add_proxy(server, store, {"batch": TEAM}, identities.__getitem__)) as target,
        grpc.insecure_channel(target) as channel,
    ):
        stub = rpc.SparkConnectServiceStub(channel)
        initial = store.acquire(ALICE, TEAM, uid(), 1)
        task = store.next_task()
        store.created(task, RECEIPT)
        store.ready(task, endpoint, spark.app_id)
        second = reserve(store, BOB)
        assert initial["driver_id"] == second["driver_id"]
        left = (("authorization", "Bearer alice"), ("x-spark-reservation", initial["id"]))
        right = (("authorization", "Bearer bob"), ("x-spark-reservation", second["id"]))
        plan = pb.ExecutePlanRequest(session_id=uid(), operation_id=uid())
        plan.user_context.user_id = "bob"
        one = stub.ExecutePlan(plan, metadata=left, timeout=5)
        try:
            assert next(one).arrow_batch.data == b"first"
            # Even with an otherwise valid lease, the same Spark session UUID is fenced.
            with pytest.raises(grpc.RpcError) as error:
                list(stub.ExecutePlan(plan, metadata=right, timeout=5))
            assert error.value.code() == grpc.StatusCode.FAILED_PRECONDITION
            with pytest.raises(grpc.RpcError):
                stub.ReleaseSession(
                    pb.ReleaseSessionRequest(session_id=plan.session_id), metadata=right, timeout=5
                )
            other = pb.ExecutePlanRequest(session_id=uid(), operation_id=uid())
            other.user_context.user_id = "alice"
            two = stub.ExecutePlan(other, metadata=right, timeout=5)
            assert next(two).arrow_batch.data == b"first"
            assert [req.user_context.user_id for req, _ in spark.calls] == ["alice", "alice", "bob", "bob"]
        finally:
            spark.resume.set()
        for stream in (one, two):
            assert [reply.arrow_batch.data for reply in stream] == [b"second"]
        for user, req, metadata in [(ALICE, plan, left), (BOB, other, right)]:
            stub.ReleaseSession(
                pb.ReleaseSessionRequest(session_id=req.session_id), metadata=metadata, timeout=5
            )
            store.release(user, metadata[1][1], success=True)
        assert store.next_task().action == "verify"


@pytest.mark.parametrize("member", [0, 1])
@pytest.mark.parametrize("reason", ["expire", "failed", "poison", "drain"])
def test_only_the_failed_lease_is_fenced_other_members_finish(store, dsn, member, reason):
    users = [ALICE, BOB]
    if member:
        users.reverse()
    leases = {user: reserve(store, user)["id"] for user in users}
    a = bind(store, ALICE, TEAM, leases[ALICE])
    b = bind(store, BOB, TEAM, leases[BOB])
    if reason == "expire":
        with psycopg.connect(dsn) as db:
            db.execute("UPDATE gateway_leases SET expires_at=clock_timestamp() WHERE id=%s", (a.lease_id,))
    elif reason == "poison":
        store.poison(a)
    elif reason == "failed":
        store.release(ALICE, a.lease_id, success=False)
    else:
        store.drain(a.driver_id)
        store.end_session(a, success=True)
        store.release(ALICE, a.lease_id, success=True)
    assert store.next_task() is None
    status = {"drain": "released", "expire": "expired"}.get(reason, "failed")
    assert store.get(ALICE, a.lease_id)["state"] == status
    with pytest.raises(GatewayError):
        store.begin(a, uid())
    with pytest.raises(GatewayError, match="capacity"):
        reserve(store, BOB)
    assert store.renew(BOB, b.lease_id)["state"] == "ready"
    op = uid()
    store.begin(b, op)
    store.finish(b, op, success=True)
    store.end_session(b, success=True)
    store.release(BOB, b.lease_id, success=True)
    assert store.next_task().action == "delete"


def test_implicit_session_collision_does_not_consume_a_slot(store):
    first = reserve(store)
    native = uid()
    route = store.bind(ALICE, TEAM, native, None, create=True)
    assert route.bootstrap and first["driver_id"] == route.driver_id
    with pytest.raises(GatewayError):
        store.bind(BOB, TEAM, native, None, create=True)
    assert store.snapshot()["counts"]["leases"] == 2


@pytest.mark.parametrize("state", ["creating", "verifying", "idle", "active"])
def test_runtime_floor_fences_old_compute_at_grant(store, dsn, state):
    policy = replace(TEAM, min_remaining_seconds=900)
    initial = store.acquire(ALICE, policy, uid(), 1)
    task = store.next_task()
    store.created(task, RECEIPT)
    if state != "creating":
        store.ready(task, BACKEND, APP)
        if state != "active":
            store.release(ALICE, initial["id"], success=True)
            task = store.next_task()
            if state == "idle":
                store.ready(task, BACKEND, APP)
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_drivers SET runtime_until=clock_timestamp()+interval '899 seconds'")
    if state in ("verifying", "creating"):
        store.ready(task, BACKEND, APP)
    with pytest.raises(GatewayError, match="capacity"):
        reserve(store, BOB, policy)
    if state == "active":
        assert store.renew(ALICE, initial["id"])["state"] == "ready"
        assert store.next_task() is None
    else:
        assert store.next_task().action == "delete"
