"""Named Spark handoffs through real PostgreSQL, HTTPS handlers and gRPC listeners."""

from __future__ import annotations

from contextlib import closing
from dataclasses import replace
from uuid import uuid4

import grpc
import pytest
from fastapi.testclient import TestClient
from pyspark.sql.connect import proto as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.contracts import GatewayError, Principal
from spark_on_k8s_gateway.proxy import add_proxy
from spark_on_k8s_gateway.store import Store
from test_proxy import AUTH, Spark, authenticate
from test_replica import listener
from test_store import POLICY, RECEIPT, USER, dsn as dsn, race, uid

NAMED = replace(POLICY, named_detach_seconds=180)
POLICIES = {"batch": NAMED}
PATH = "/v1/named"
OTHER = {"Authorization": "Bearer other"}


def identity(header):
    if header == OTHER["Authorization"]:
        return Principal("bob", USER.profile)
    return authenticate(header)


@pytest.fixture
def ready(dsn):
    spark = Spark()
    request = {"name": "month-end", "request_id": uid()}
    with (
        closing(Store(dsn)) as store,
        listener(lambda server: rpc.add_SparkConnectServiceServicer_to_server(spark, server)) as endpoint,
        TestClient(make_app(store, POLICIES, identity), headers=dict(AUTH)) as api,
    ):
        store.migrate()
        store.migrate()
        reservation = api.post(PATH, json=request).json()
        assert reservation["state"] == "starting"
        assert api.post(PATH, json=request).json() == reservation
        assert api.post(PATH, json={**request, "request_id": uid()}).status_code == 409
        path = PATH + "/" + reservation["id"]
        assert api.post(path + "/attach").status_code == 429
        task = store.next_task()
        store.created(task, RECEIPT)
        store.ready(task, endpoint, spark.app_id)
        assert api.get(path).json()["state"] == "available"
        yield store, api, spark, path


def test_named_opt_in_validation_and_ownership(ready):
    store, api, _, path = ready
    with TestClient(make_app(store, {"batch": POLICY}, identity), headers=dict(AUTH)) as disabled:
        assert disabled.get(PATH).status_code == 403
    assert api.get(PATH, headers={"Authorization": "Bearer operator"}).status_code == 403
    assert api.get(PATH, headers=OTHER).json()["sessions"] == []
    assert api.get(path, headers=OTHER).status_code == 410
    assert api.post(path + "/attach", headers=OTHER).status_code == 410
    assert api.post(PATH, json={"name": "bad name", "request_id": uid()}).status_code == 400
    assert api.post(PATH, json={"name": "x", "request_id": uid(), "token": "private"}).status_code == 400
    session = api.post(path + "/attach").json()
    with store._db() as db:
        assert session["holder_id"] not in str(db.execute("SELECT * FROM gateway_leases").fetchone())
    assert session["holder_id"] not in api.get(PATH).text
    assert session["holder_id"] not in api.get(path).text
    assert session["session_id"] not in api.get(PATH).text
    lease = "/v1/leases/" + session["id"]
    assert api.post(lease + "/release", json={"success": True}).status_code == 410
    assert api.post(lease + "/renew").status_code == 410
    for action in ("renew", "detach", "end"):
        assert api.post(path + "/" + action, headers=OTHER, json=holder(session)).status_code == 410


def holder(session):
    return {"holder_id": session["holder_id"]}


def metadata(session):
    return AUTH + (("x-spark-reservation", session["id"]), ("x-spark-holder", session["holder_id"]))


def test_exclusive_handoff_after_gateway_restart(ready, dsn):
    store, api, spark, path = ready
    spark.failure = "complete"
    first = api.post(path + "/attach").json()
    assert api.post(path + "/renew", json=holder(first)).json()["state"] == "attached"
    session = first["session_id"]
    plan = pb.ExecutePlanRequest(session_id=session, operation_id=uid())
    plan.request_options.add().reattach_options.reattachable = True
    plan.plan.root.sql.query = "INSERT INTO events VALUES (1)"
    with (
        listener(lambda server: add_proxy(server, store, POLICIES, identity)) as edge,
        grpc.insecure_channel(edge) as channel,
    ):
        proxy = rpc.SparkConnectServiceStub(channel)
        for headers in (AUTH, metadata(first)[:-1], metadata(first) + metadata(first)[-1:]):
            with pytest.raises(grpc.RpcError):
                proxy.Config(pb.ConfigRequest(session_id=session), metadata=headers, timeout=3)
        assert len(list(proxy.ExecutePlan(plan, metadata=metadata(first), timeout=5))) == 2

    route = store.bind(USER, NAMED, session, first["id"], create=False, holder_id=first["holder_id"])
    operation = uid()
    store.begin(route, operation)
    assert api.post(path + "/detach", json=holder(first)).status_code == 409
    store.finish(route, operation, success=True)
    assert api.post(path + "/detach", json=holder(first)).json()["state"] == "detached"
    assert store.next_task() is None

    with (
        closing(Store(dsn)) as second,
        TestClient(make_app(second, POLICIES, identity), headers=dict(AUTH)) as survivor,
        listener(lambda server: add_proxy(server, second, POLICIES, identity)) as edge,
        grpc.insecure_channel(edge) as channel,
    ):
        results = race(lambda: api.post(path + "/attach"), lambda: survivor.post(path + "/attach"))
        assert sorted(r.status_code for r in results) == [200, 409]
        attached = next(r.json() for r in results if r.status_code == 200)
        assert attached["session_id"] == session and attached["holder_id"] != first["holder_id"]
        with pytest.raises(GatewayError):
            store.begin(route, uid())
        with pytest.raises(GatewayError):
            store.touch(route)
        store.poison(route)
        proxy = rpc.SparkConnectServiceStub(channel)
        for action in ("renew", "detach", "end"):
            assert survivor.post(path + "/" + action, json=holder(first)).status_code == 410
        with pytest.raises(grpc.RpcError):
            proxy.ReleaseSession(
                pb.ReleaseSessionRequest(session_id=session), metadata=metadata(first), timeout=5
            )
        with pytest.raises(grpc.RpcError):
            list(proxy.ExecutePlan(plan, metadata=metadata(attached), timeout=5))
        response = proxy.AnalyzePlan(
            pb.AnalyzePlanRequest(session_id=session), metadata=metadata(attached), timeout=5
        )
        assert response.server_side_session_id == spark.server_id
        assert survivor.post(path + "/end", json=holder(attached)).json()["state"] == "ended"

    assert [r.DESCRIPTOR.name for r, _ in spark.calls] == [
        "ConfigRequest",
        "ExecutePlanRequest",
        "GetStatusRequest",
        "AnalyzePlanRequest",
        "GetStatusRequest",
        "ReleaseSessionRequest",
    ]
    assert all(r.client_observed_server_side_session_id == spark.server_id for r, _ in spark.calls[1:-1])
    assert all("x-spark-holder" not in m for _, m in spark.calls)
    assert store.next_task().action == "verify"


def test_early_eof_blocks_named_handoff_without_strict_reuse(ready):
    store, api, _, path = ready
    attached = api.post(path + "/attach").json()
    plan = pb.ExecutePlanRequest(session_id=attached["session_id"], operation_id=uid())
    plan.request_options.add().reattach_options.reattachable = True
    with (
        listener(lambda server: add_proxy(server, store, POLICIES, identity)) as edge,
        grpc.insecure_channel(edge) as channel,
    ):
        proxy = rpc.SparkConnectServiceStub(channel)
        replies = list(proxy.ExecutePlan(plan, metadata=metadata(attached), timeout=5))
        assert replies and not any(reply.HasField("result_complete") for reply in replies)

    assert api.post(path + "/detach", json=holder(attached)).status_code == 409
    assert api.post(path + "/attach").status_code == 409
    assert api.post(path + "/end", json=holder(attached)).json()["state"] == "ended"
    assert store.next_task().action == "delete"


def test_only_matching_completion_on_another_edge_reopens_handoff(ready, dsn):
    store, api, spark, path = ready
    attached = api.post(path + "/attach").json()
    session = attached["session_id"]
    op = uid()
    plan = pb.ExecutePlanRequest(session_id=session, operation_id=op)
    plan.request_options.add().reattach_options.reattachable = True
    headers = metadata(attached)

    def detach():
        return api.post(path + "/detach", json=holder(attached)).status_code

    with (
        listener(lambda server: add_proxy(server, store, POLICIES, identity)) as edge,
        grpc.insecure_channel(edge) as channel,
    ):
        proxy = rpc.SparkConnectServiceStub(channel)
        list(proxy.ExecutePlan(plan, metadata=headers, timeout=5))
    assert detach() == 409

    with (
        closing(Store(dsn)) as replica,
        listener(lambda server: add_proxy(server, replica, POLICIES, identity)) as edge,
        grpc.insecure_channel(edge) as channel,
    ):
        proxy = rpc.SparkConnectServiceStub(channel)

        def resume(operation):
            req = pb.ReattachExecuteRequest(session_id=session, operation_id=operation)
            return list(proxy.ReattachExecute(req, metadata=headers, timeout=5))[-1]

        assert not resume(op).HasField("result_complete")
        assert detach() == 409
        spark.failure = "complete"
        assert resume(uid()).HasField("result_complete")
        assert detach() == 409
        assert resume(op).HasField("result_complete")
        with pytest.raises(grpc.RpcError) as duplicate:
            list(proxy.ExecutePlan(plan, metadata=headers, timeout=5))
        assert duplicate.value.code() == grpc.StatusCode.FAILED_PRECONDITION
        assert detach() == 200
        resumed = api.post(path + "/attach").json()
        with pytest.raises(grpc.RpcError):
            resume(op)
        assert api.post(path + "/end", json=holder(resumed)).json()["state"] == "ended"

    assert sum(isinstance(req, pb.ExecutePlanRequest) for req, _ in spark.calls) == 1
    assert store.next_task().action == "verify"


@pytest.mark.parametrize("drain", [False, True])
def test_overlapping_results_cannot_clear_other_plans_or_a_driver_drain(ready, drain):
    store, api, _, path = ready
    attached = api.post(path + "/attach").json()
    route = store.bind(
        USER, NAMED, attached["session_id"], attached["id"], create=False, holder_id=attached["holder_id"]
    )

    def detach():
        return api.post(path + "/detach", json=holder(attached)).status_code

    first, second, resume = uid(), uid(), uid()
    store.begin(route, first, await_result=True)
    store.begin(route, second, await_result=True)
    # A reattachment can win the race with its initial stream's EOF.
    store.begin(route, resume)
    store.finish(route, resume, success=True, completed_plan=first)
    assert detach() == 409
    store.finish(route, first, success=True)
    store.finish(route, second, success=True)
    # A repeated receipt for the first RPC cannot finish a different plan.
    store.finish(route, resume, success=True, completed_plan=second)
    assert detach() == 409
    last = uid()
    store.begin(route, last)
    if drain:
        store.drain(route.driver_id)
    store.finish(route, last, success=True, completed_plan=second)
    assert detach() == (409 if drain else 200)
    if not drain:
        attached = api.post(path + "/attach").json()
    assert api.post(path + "/end", json=holder(attached)).json()["state"] == "ended"
    assert store.next_task().action == ("delete" if drain else "verify")


def test_isolation_change_allows_acknowledgment_only_after_expiry(ready):
    store, api, _, path = ready
    attached = api.post(path + "/attach").json()
    assert api.post(path + "/detach", json=holder(attached)).status_code == 200
    policies = {"batch": replace(NAMED, revision="v2", isolation="user")}
    with TestClient(make_app(store, policies, identity), headers=dict(AUTH)) as changed:
        ack = {"acknowledge_lost": True}
        assert changed.post(path + "/attach").status_code == 410
        assert changed.post(path + "/end", json=ack).status_code == 410
        with store._db() as db:
            db.execute("UPDATE gateway_leases SET expires_at=clock_timestamp()")
        assert changed.get(PATH).json()["sessions"][0]["state"] == "lost"
        assert changed.post(path + "/end", headers=OTHER, json=ack).status_code == 410
        assert changed.post(path + "/end", json=ack).json()["state"] == "ended"
        assert changed.get(PATH).json()["sessions"] == []
        store.deleted(store.next_task())
        new = changed.post(PATH, json={"name": "month-end", "request_id": uid()}).json()
        assert new["id"] != attached["id"] and new["state"] == "starting"


@pytest.mark.parametrize("reason", ["unreachable", "replaced", "expired"])
def test_failed_reconnect_is_terminal_without_recreation(ready, reason):
    store, api, spark, path = ready
    current = api.post(path + "/attach").json()
    assert api.post(path + "/detach", json=holder(current)).json()["state"] == "detached"
    if reason == "unreachable":
        spark.failure = "GetStatus"
    elif reason == "replaced":
        spark.server_id = str(uuid4())
    else:
        with store._db() as db:
            remaining = db.execute(
                "SELECT extract(epoch from expires_at-clock_timestamp()) FROM gateway_leases"
            ).fetchone()
            assert 160 < remaining["extract"] <= 180
            db.execute("UPDATE gateway_leases SET expires_at=clock_timestamp()")
    for _ in range(2):
        assert api.post(path + "/attach").status_code == 410
    assert api.get(path).json()["state"] == "lost"
    assert api.post(PATH, json={"name": "month-end", "request_id": uid()}).status_code == 409
    assert [r.DESCRIPTOR.name for r, _ in spark.calls].count("ConfigRequest") == 1
    assert api.post(path + "/end", json={"acknowledge_lost": True}).json()["state"] == "ended"
    assert store.next_task().action == "delete"


def test_pyspark_clients_close_locally_and_reopen_the_same_session(ready):
    from pyspark.sql.connect.session import SparkSession

    store, api, spark, path = ready
    sessions = []
    for action in ("detach", "end"):
        with listener(lambda server: add_proxy(server, store, POLICIES, identity)) as edge:
            attached = api.post(path + "/attach").json()
            sessions.append(attached["session_id"])
            # Loopback tests use a synthetic auth header. Real clients use TLS and token=.
            remote = (
                f"sc://{edge}/;authorization=Bearer%20client;session_id={attached['session_id']}"
                f";x-spark-reservation={attached['id']};x-spark-holder={attached['holder_id']}"
            )
            with SparkSession.builder.remote(remote).create() as client:
                client.release_session_on_close = False
                assert client.conf.get("spark.app.id") == spark.app_id
            assert api.post(path + "/" + action, json=holder(attached)).status_code == 200
    assert sessions[0] == sessions[1]
    assert [r.DESCRIPTOR.name for r, _ in spark.calls].count("ReleaseSessionRequest") == 1


def test_wrong_application_never_becomes_attached(ready):
    store, api, spark, path = ready
    spark.app_id = "replacement"
    assert api.post(path + "/attach").status_code == 410
    assert api.get(path).json()["state"] == "lost"
    assert api.post(path + "/attach").status_code == 410
    assert len(spark.calls) == 1
    assert store.next_task().action == "delete"


def test_driver_lost_during_execute_never_dispatches_again(ready):
    store, api, spark, path = ready
    attached = api.post(path + "/attach").json()
    spark.failure = "ExecutePlan"
    plan = pb.ExecutePlanRequest(session_id=attached["session_id"], operation_id=uid())
    with (
        listener(lambda server: add_proxy(server, store, POLICIES, identity)) as edge,
        grpc.insecure_channel(edge) as channel,
    ):
        proxy = rpc.SparkConnectServiceStub(channel)
        for _ in range(2):
            with pytest.raises(grpc.RpcError) as error:
                list(proxy.ExecutePlan(plan, metadata=metadata(attached), timeout=5))
            assert error.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    assert [r.DESCRIPTOR.name for r, _ in spark.calls] == ["ConfigRequest", "ExecutePlanRequest"]
    assert api.get(path).json()["state"] == "lost"
    assert api.post(path + "/attach").status_code == 410
    assert store.next_task().action == "delete"


def test_named_holders_stay_private_on_a_shared_driver(dsn):
    from test_sharing import ALICE, BOB, TEAM

    policy = replace(TEAM, named_detach_seconds=180)
    moved = replace(ALICE, team="other")
    credentials = {"Bearer alice": ALICE, "Bearer bob": BOB, "Bearer moved": moved}
    alice, bob, changed = [{"Authorization": value} for value in credentials]
    spark = Spark()
    with (
        closing(Store(dsn)) as store,
        listener(lambda server: rpc.add_SparkConnectServiceServicer_to_server(spark, server)) as endpoint,
        TestClient(make_app(store, {"batch": policy}, credentials.__getitem__)) as api,
    ):
        store.migrate()

        def reserve(headers):
            lease = api.post(PATH, json={"name": "audit", "request_id": uid()}, headers=headers).json()
            return PATH + "/" + lease["id"]

        first = reserve(alice)
        task = store.next_task()
        store.created(task, RECEIPT)
        store.ready(task, endpoint, spark.app_id)
        second = reserve(bob)
        a = api.post(first + "/attach", headers=alice).json()
        b = api.post(second + "/attach", headers=bob).json()
        assert a["session_id"] != b["session_id"] and a["app_id"] == b["app_id"] == spark.app_id
        assert api.get(PATH, headers=changed).json()["sessions"] == []
        for headers in (bob, changed):
            assert api.get(first, headers=headers).status_code == 410
            assert api.post(first + "/end", headers=headers, json=holder(a)).status_code == 410
        for user, lease, grant in ((BOB, a, a), (moved, a, a), (BOB, b, a), (BOB, b, b)):
            with pytest.raises(GatewayError):
                store.bind(
                    user, policy, a["session_id"], lease["id"], create=True, holder_id=grant["holder_id"]
                )
        ordinary = store.acquire(BOB, policy, uid(), 1)
        with pytest.raises(GatewayError):
            store.bind(BOB, policy, a["session_id"], ordinary["id"], create=True)
        with pytest.raises(GatewayError):
            store.bind(BOB, policy, a["session_id"], None, create=True)
        store.release(BOB, ordinary["id"], success=True)
        assert api.post(first + "/detach", headers=alice, json=holder(a)).status_code == 200
        assert api.post(first + "/attach", headers=changed).status_code == 410
        # A failed sibling cannot be rebound and cannot free the surviving
        # member's driver. An existing session can finish during drain.
        with store._db() as db:
            db.execute("UPDATE gateway_leases SET expires_at=clock_timestamp() WHERE id=%s", (b["id"],))
        assert store.next_task() is None
        assert api.get(second, headers=bob).json()["state"] == "lost"
        resumed = api.post(first + "/attach", headers=alice).json()
        assert resumed["session_id"] == a["session_id"]
        assert api.post(first + "/detach", headers=alice, json=holder(resumed)).status_code == 409
        assert api.post(first + "/end", headers=alice, json=holder(resumed)).json()["state"] == "ended"
        assert store.next_task().action == "delete"
