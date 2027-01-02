"""Cross-replica dispatch and recovery with real gRPC listeners and PostgreSQL."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing, contextmanager
from uuid import uuid4

import grpc
import pytest
from fastapi.testclient import TestClient
from pyspark.sql.connect import proto as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.contracts import GatewayError
from spark_on_k8s_gateway.proxy import add_proxy
from spark_on_k8s_gateway.store import Store
from test_proxy import AUTH, Spark, authenticate
from test_store import POLICY, RECEIPT, dsn as dsn

POLICIES = {POLICY.name: POLICY}


@contextmanager
def listener(register):
    with ThreadPoolExecutor(max_workers=4) as executor:
        server = grpc.server(executor)
        register(server)
        address = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
        server.start()
        try:
            yield address
        finally:
            server.stop(0).wait()


@contextmanager
def edge(dsn):
    # Each edge owns its pool. Stopping the first listener must also release
    # its workers and database connections before the survivor handles calls.
    with closing(Store(dsn)) as registry:
        registry.migrate()
        with (
            TestClient(make_app(registry, POLICIES, authenticate), headers=dict(AUTH)) as api,
            ExitStack() as client,
            listener(lambda server: add_proxy(server, registry, POLICIES, authenticate)) as target,
        ):
            # Tear down the server first so the client observes actual edge loss.
            channel = client.enter_context(grpc.insecure_channel(target))
            yield api, rpc.SparkConnectServiceStub(channel), registry


@pytest.mark.parametrize("disconnect_mid_stream", [False, True])
def test_replica_loss_never_dispatches_the_same_plan_twice(dsn, disconnect_mid_stream):
    spark = Spark()
    spark.failure = "wait" if disconnect_mid_stream else "complete"
    reservation = {"request_id": str(uuid4()), "slots": 1}
    request = pb.ExecutePlanRequest(session_id=str(uuid4()), operation_id=str(uuid4()))
    request.plan.root.sql.query = "INSERT INTO events VALUES (1)"
    request.request_options.add().reattach_options.reattachable = True

    with (
        listener(lambda server: rpc.add_SparkConnectServiceServicer_to_server(spark, server)) as endpoint,
        edge(dsn) as (api, survivor, registry),
    ):
        with edge(dsn) as (first_api, first, _):
            lease = first_api.post("/v1/leases", json=reservation).json()
            assert lease["state"] == "starting"
            task = registry.next_task()
            assert task.action == "create" and task.driver_id == lease["driver_id"]
            registry.created(task, RECEIPT)
            registry.ready(task, endpoint, spark.app_id)
            metadata = AUTH + (("x-spark-reservation", lease["id"]),)
            stream = first.ExecutePlan(request, metadata=metadata, timeout=10)
            batch = next(stream)
            assert batch.arrow_batch.data == b"first"
            assert batch.server_side_session_id == spark.server_id
            if not disconnect_mid_stream:
                assert next(stream).HasField("result_complete")
                assert list(stream) == []

        if disconnect_mid_stream:
            with pytest.raises(grpc.RpcError):
                next(stream)
        assert spark.stopped.wait(3)
        recovered = api.post("/v1/leases", json=reservation).json()
        assert recovered["id"] == lease["id"] and recovered["driver_id"] == task.driver_id
        assert recovered["state"] == "ready" and recovered["app_id"] == spark.app_id
        with pytest.raises(grpc.RpcError) as duplicate:
            list(survivor.ExecutePlan(request, metadata=metadata, timeout=5))
        assert duplicate.value.code() == grpc.StatusCode.FAILED_PRECONDITION

        attach = pb.ReattachExecuteRequest(
            session_id=request.session_id,
            operation_id=request.operation_id,
            client_observed_server_side_session_id=batch.server_side_session_id,
        )
        [reply] = survivor.ReattachExecute(attach, metadata=metadata, timeout=5)
        assert reply.operation_id == request.operation_id and reply.server_side_session_id == spark.server_id

        release = pb.ReleaseSessionRequest(session_id=request.session_id)
        survivor.ReleaseSession(release, metadata=metadata, timeout=5)
        with pytest.raises(grpc.RpcError) as stale:
            survivor.ReleaseSession(release, metadata=metadata, timeout=5)
        assert stale.value.code() == grpc.StatusCode.FAILED_PRECONDITION
        assert [message.DESCRIPTOR.name for message, _ in spark.calls] == [
            "ConfigRequest",
            "ExecutePlanRequest",
            "ReattachExecuteRequest",
            "GetStatusRequest",
            "ReleaseSessionRequest",
        ]

        # Even a successful client release cannot make an ambiguous write
        # eligible for warm reuse. Duplicate release must not create new work.
        path = f"/v1/leases/{lease['id']}/release"
        for _ in range(2):
            assert api.post(path, json={"success": True}).json()["state"] == "released"
        followup = registry.next_task()
        assert followup.action == ("delete" if disconnect_mid_stream else "verify")
        assert followup.driver_id == task.driver_id and followup.receipt == RECEIPT
        assert registry.next_task() is None


@pytest.mark.parametrize("phase", ["begin", "finish"])
@pytest.mark.parametrize("committed", [False, True], ids=["before_commit", "lost_ack"])
def test_registry_outage_retries_only_the_write(dsn, monkeypatch, phase, committed):
    spark = Spark()
    spark.failure = "complete"
    request = pb.ExecutePlanRequest(session_id=str(uuid4()), operation_id=str(uuid4()))
    request.plan.root.sql.query = "INSERT INTO events VALUES (1)"
    with (
        listener(lambda server: rpc.add_SparkConnectServiceServicer_to_server(spark, server)) as endpoint,
        edge(dsn) as (api, first, registry),
        edge(dsn) as (_, second, _),
    ):
        lease = api.post("/v1/leases", json={"request_id": str(uuid4()), "slots": 1}).json()
        task = registry.next_task()
        registry.created(task, RECEIPT)
        registry.ready(task, endpoint, spark.app_id)
        metadata = AUTH + (("x-spark-reservation", lease["id"]),)

        def reject_duplicate():
            with pytest.raises(grpc.RpcError) as duplicate:
                list(second.ExecutePlan(request, metadata=metadata, timeout=5))
            assert duplicate.value.code() == grpc.StatusCode.FAILED_PRECONDITION

        write = getattr(registry, phase)
        attempts = 0

        def fail_once(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts > 1:
                return write(*args, **kwargs)
            if committed:
                write(*args, **kwargs)
                if phase == "begin":
                    # The unfinished row belongs exclusively to this in-flight RPC.
                    reject_duplicate()
            raise GatewayError("unavailable", "Registry unavailable.")

        monkeypatch.setattr(registry, phase, fail_once)
        batch, terminal = first.ExecutePlan(request, metadata=metadata, timeout=10)
        assert batch.arrow_batch.data == b"first" and terminal.HasField("result_complete")
        assert attempts == 2
        reject_duplicate()
        assert [msg.operation_id for msg, _ in spark.calls if isinstance(msg, pb.ExecutePlanRequest)] == [
            request.operation_id
        ]

        # A pending operation at session close would force retirement.
        first.ReleaseSession(
            pb.ReleaseSessionRequest(session_id=request.session_id), metadata=metadata, timeout=5
        )
        path = f"/v1/leases/{lease['id']}/release"
        assert api.post(path, json={"success": True}).json()["state"] == "released"
        assert registry.next_task().action == "verify"
