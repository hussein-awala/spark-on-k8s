"""Loopback Spark 4.3 protocol tests with a real gRPC client on each side."""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from types import SimpleNamespace
from unittest.mock import ANY, Mock
from uuid import uuid4

import grpc
import pytest
from google.rpc import error_details_pb2, status_pb2
from grpc_status import rpc_status
from pyspark.sql.connect import proto as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from spark_on_k8s_gateway.contracts import GatewayError, Policy, Principal, Route
from spark_on_k8s_gateway.proxy import add_proxy

AUTH = (("authorization", "Bearer client"),)
USER = Principal("alice", "batch")
POLICY = Policy("batch", "v1", 1, 4, 60, 3, 5, {})
SPOOF = pb.UserContext(user_id="bob", user_name="bob")
SQL_ERROR = "[SCHEMA_NOT_FOUND] The schema 'missing_database' cannot be found."


def authenticate(header):
    if header == "Bearer operator":
        return Principal("operator", "batch", operator=True)
    if header != AUTH[0][1]:
        raise GatewayError("unauthenticated", "Access denied.")
    return USER


class Spark(rpc.SparkConnectServiceServicer):
    def __init__(self):
        self.server_id = str(uuid4())
        self.app_id = "spark-example"
        self.calls = []
        self.failure = None
        self.resume = Event()
        self.stopped = Event()

    def reply(self, request, context, **fields):
        self.calls.append((request, dict(context.invocation_metadata())))
        name = request.DESCRIPTOR.name.removesuffix("Request")
        if name == "ReattachExecute":
            name = "ExecutePlan"
        if self.failure in {"sql", "plain"} and name in {"AnalyzePlan", "ExecutePlan", "Config"}:
            metadata = [("private", "sensitive")]
            if self.failure == "sql":
                status = status_pb2.Status(code=grpc.StatusCode.INTERNAL.value[0], message=SQL_ERROR)
                status.details.add().Pack(
                    error_details_pb2.ErrorInfo(metadata={"errorClass": "SCHEMA_NOT_FOUND", "errorId": "id"})
                )
                metadata.extend(rpc_status.to_status(status).trailing_metadata)
            context.set_trailing_metadata(metadata)
            context.abort(grpc.StatusCode.INTERNAL, SQL_ERROR)
        if name == self.failure:
            context.set_trailing_metadata((("private", "sensitive"),))
            context.abort(grpc.StatusCode.UNAVAILABLE, "sensitive details")
        return getattr(pb, name + "Response")(
            session_id=request.session_id,
            server_side_session_id=self.server_id,
            **fields,
        )

    def Config(self, request, context):
        return self.reply(request, context, pairs=[pb.KeyValue(key="spark.app.id", value=self.app_id)])

    def AnalyzePlan(self, request, context):
        return self.reply(request, context)

    def FetchErrorDetails(self, request, context):
        response = self.reply(request, context)
        response.errors.add(message=SQL_ERROR)
        if self.failure == "mismatch":
            response.server_side_session_id = str(uuid4())
        else:
            response.session_id = ""
            if self.failure != "partial":
                response.server_side_session_id = ""
        return response

    def ExecutePlan(self, request, context):
        try:
            response = self.reply(request, context, operation_id=request.operation_id)
            response.arrow_batch.data = b"first"
            yield response
            if self.failure == "complete":
                response.result_complete.SetInParent()
                yield response
                return
            if self.failure == "wait":
                while context.is_active() and not self.resume.wait(0.05):
                    pass
            if self.failure == "late":
                context.abort(grpc.StatusCode.INTERNAL, "late failure")
            if self.failure == "changed":
                response.server_side_session_id = str(uuid4())
            response.arrow_batch.data = b"second"
            yield response
        finally:
            self.stopped.set()

    def ReattachExecute(self, request, context):
        response = self.reply(request, context, operation_id=request.operation_id)
        if self.failure == "complete":
            response.result_complete.SetInParent()
        yield response

    def Interrupt(self, request, context):
        self.resume.set()
        ids = [] if self.failure == "no-op" else [request.operation_id]
        return self.reply(request, context, interrupted_ids=ids)

    def ReleaseExecute(self, request, context):
        return self.reply(request, context, operation_id=request.operation_id)

    def ReleaseSession(self, request, context):
        response = self.reply(request, context)
        if self.failure == "empty":
            response.server_side_session_id = ""
        return response

    def GetStatus(self, request, context):
        return self.reply(request, context)


@pytest.fixture
def relay(request):
    backend = Spark()
    store = Mock()
    server = grpc.server(ThreadPoolExecutor(max_workers=4))
    proxy = grpc.server(ThreadPoolExecutor(max_workers=4))
    rpc.add_SparkConnectServiceServicer_to_server(backend, server)
    endpoint = f"127.0.0.1:{server.add_insecure_port('127.0.0.1:0')}"
    route = Route(
        str(uuid4()),
        str(uuid4()),
        endpoint,
        backend.app_id,
        str(uuid4()),
        None,
        True,
        time.monotonic() + POLICY.lease_seconds,
    )
    store.bind.return_value = route
    store.begin.return_value = store.touch.return_value = time.monotonic() + POLICY.lease_seconds

    def activate(bound, server_id):
        store.bind.return_value = replace(bound, bootstrap=False, server_id=server_id)

    store.activate.side_effect = activate
    auth = Mock(side_effect=authenticate)
    add_proxy(proxy, store, {"batch": getattr(request, "param", POLICY)}, auth, max_streams=1)
    target = f"127.0.0.1:{proxy.add_insecure_port('127.0.0.1:0')}"
    server.start()
    proxy.start()
    try:
        with grpc.insecure_channel(target) as channel:
            yield SimpleNamespace(
                stub=rpc.SparkConnectServiceStub(channel),
                backend=backend,
                auth=auth,
                store=store,
                target=target,
                session=route.session_id,
                route=route,
            )
    finally:
        backend.resume.set()
        proxy.stop(0).wait()
        server.stop(0).wait()


def plan(relay):
    return pb.ExecutePlanRequest(session_id=relay.session, user_context=SPOOF, operation_id=str(uuid4()))


def test_first_plan_pins_identity_and_interrupt_routes_from_another_channel(relay):
    relay.backend.failure = "wait"
    request = plan(relay)
    relay.store.bind.side_effect = [GatewayError("busy", "Starting"), relay.route]
    stream = relay.stub.ExecutePlan(request, metadata=AUTH, timeout=5)
    assert next(stream).arrow_batch.data == b"first"
    relay.store.bind.side_effect = None
    relay.store.activate.assert_called_once_with(relay.route, relay.backend.server_id)
    relay.store.begin.assert_called_once_with(
        relay.store.bind.return_value,
        request.operation_id,
        attempt_id=ANY,
        deadline=ANY,
        retain=False,
        await_result=False,
    )
    with grpc.insecure_channel(relay.target) as channel:
        stub = rpc.SparkConnectServiceStub(channel)
        with pytest.raises(grpc.RpcError) as error:
            list(stub.ExecutePlan(plan(relay), metadata=AUTH, timeout=5))
        assert error.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
        stub.Interrupt(
            pb.InterruptRequest(
                session_id=relay.session,
                user_context=SPOOF,
                interrupt_type=pb.InterruptRequest.INTERRUPT_TYPE_OPERATION_ID,
                operation_id=request.operation_id,
            ),
            metadata=AUTH,
            timeout=5,
        )
    assert [r.arrow_batch.data for r in stream] == [b"second"]
    relay.store.drain.assert_called_once_with(relay.route.driver_id)
    (probe, _), (execution, _), (interrupt, _) = relay.backend.calls
    assert list(probe.operation.get.keys) == ["spark.app.id"]
    for message, metadata in relay.backend.calls:
        assert message.user_context == pb.UserContext(user_id=USER.name)
        assert "authorization" not in metadata
    for message in (execution, interrupt):
        assert message.client_observed_server_side_session_id == relay.backend.server_id
        assert message.operation_id == request.operation_id
    relay.store.finish.assert_any_call(
        relay.store.bind.return_value, request.operation_id, deadline=ANY, success=True, completed_plan=None
    )


def test_config_first_bootstraps_once_and_routes_followup_control_rpcs(relay):
    metadata = AUTH + (("x-spark-reservation", relay.route.lease_id),)
    request = pb.ConfigRequest(session_id=relay.session, user_context=SPOOF)
    request.operation.set.pairs.add(key="spark.sql.session.timeZone", value="UTC")
    response = relay.stub.Config(request, metadata=metadata, timeout=5)
    relay.store.bind.assert_called_once_with(
        USER, POLICY, relay.session, relay.route.lease_id, create=True, observed=None
    )
    operation = str(uuid4())
    fields = {
        "session_id": relay.session,
        "operation_id": operation,
        "client_observed_server_side_session_id": response.server_side_session_id,
    }
    reattach = pb.ReattachExecuteRequest(**fields, last_response_id=str(uuid4()))
    assert [r.operation_id for r in relay.stub.ReattachExecute(reattach, metadata=metadata, timeout=5)] == [
        operation
    ]
    relay.store.bind.assert_called_with(
        USER, POLICY, relay.session, relay.route.lease_id, create=False, observed=relay.backend.server_id
    )
    release = pb.ReleaseExecuteRequest(**fields)
    release.release_all.SetInParent()
    relay.stub.ReleaseExecute(release, metadata=metadata, timeout=5)
    relay.stub.ReleaseSession(
        pb.ReleaseSessionRequest(session_id=relay.session), metadata=metadata, timeout=5
    )
    relay.store.closing.assert_called_once()
    relay.store.end_session.assert_called_once_with(relay.store.bind.return_value, success=True)
    assert [m.DESCRIPTOR.name for m, _ in relay.backend.calls] == [
        "ConfigRequest",
        "ConfigRequest",
        "ReattachExecuteRequest",
        "ReleaseExecuteRequest",
        "GetStatusRequest",
        "ReleaseSessionRequest",
    ]
    assert all("x-spark-reservation" not in md for _, md in relay.backend.calls)


@pytest.mark.parametrize(
    "metadata,code",
    [
        ((), grpc.StatusCode.UNAUTHENTICATED),
        (AUTH + AUTH, grpc.StatusCode.UNAUTHENTICATED),
        ((("authorization", "Bearer wrong"),), grpc.StatusCode.UNAUTHENTICATED),
        ((("authorization", "Bearer operator"),), grpc.StatusCode.PERMISSION_DENIED),
        (AUTH + (("x-spark-reservation", "bad"),), grpc.StatusCode.INVALID_ARGUMENT),
    ],
)
def test_reject_invalid_auth_before_admission(relay, metadata, code):
    with pytest.raises(grpc.RpcError) as error:
        list(relay.stub.ExecutePlan(plan(relay), metadata=metadata, timeout=5))
    assert error.value.code() == code
    relay.store.bind.assert_not_called()


def test_no_implicit_creation_for_cleanup_and_no_unsupported_reconnect(relay):
    request = pb.ReleaseSessionRequest(session_id=relay.session, allow_reconnect=True)
    with pytest.raises(grpc.RpcError) as error:
        relay.stub.ReleaseSession(request, metadata=AUTH, timeout=5)
    assert error.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    relay.store.bind.assert_not_called()
    request.allow_reconnect = False
    relay.store.bind.side_effect = GatewayError("lost", "Expired session.")
    with pytest.raises(grpc.RpcError) as error:
        relay.stub.ReleaseSession(request, metadata=AUTH, timeout=5)
    relay.store.bind.assert_called_once_with(USER, POLICY, relay.session, None, create=False, observed=None)
    assert error.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    assert not relay.backend.calls


def test_ambiguous_release_blocks_handoff(relay):
    relay.stub.Config(pb.ConfigRequest(session_id=relay.session), metadata=AUTH, timeout=5)
    relay.backend.failure = "empty"
    with pytest.raises(grpc.RpcError) as error:
        relay.stub.ReleaseSession(
            pb.ReleaseSessionRequest(session_id=relay.session), metadata=AUTH, timeout=5
        )
    assert error.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    relay.store.end_session.assert_called_once_with(relay.store.bind.return_value, success=False)


@pytest.mark.parametrize("streaming", [True, False])
@pytest.mark.parametrize("failure", ["sql", "plain"])
def test_spark_application_diagnostics_reach_only_the_calling_client(relay, caplog, streaming, failure):
    relay.stub.Config(pb.ConfigRequest(session_id=relay.session), metadata=AUTH, timeout=5)
    relay.backend.failure = failure
    with pytest.raises(grpc.RpcError) as raised:
        if streaming:
            list(relay.stub.ExecutePlan(plan(relay), metadata=AUTH, timeout=5))
        else:
            relay.stub.AnalyzePlan(pb.AnalyzePlanRequest(session_id=relay.session), metadata=AUTH, timeout=5)
    error = raised.value
    assert error.code() == grpc.StatusCode.INTERNAL and error.details() == SQL_ERROR
    assert "private" not in dict(error.trailing_metadata())
    assert "missing_database" not in caplog.text
    status = rpc_status.from_call(error)
    if failure == "plain":
        assert status is None
        return
    info = error_details_pb2.ErrorInfo()
    assert status.details[0].Unpack(info)
    assert info.metadata["errorClass"] == "SCHEMA_NOT_FOUND"
    details = pb.FetchErrorDetailsRequest(session_id=relay.session, error_id=info.metadata["errorId"])
    result = relay.stub.FetchErrorDetails(details, metadata=AUTH, timeout=5)
    assert not result.session_id and not result.server_side_session_id
    assert result.errors[0].message == SQL_ERROR
    relay.store.bind.assert_called_with(USER, POLICY, relay.session, None, create=False, observed=None)
    assert relay.backend.calls[-1][0].client_observed_server_side_session_id == relay.backend.server_id
    relay.stub.ReleaseSession(pb.ReleaseSessionRequest(session_id=relay.session), metadata=AUTH, timeout=5)
    relay.store.end_session.assert_called_once_with(relay.store.bind.return_value, success=True)
    relay.store.poison.assert_not_called()


@pytest.mark.parametrize("failure", ["mismatch", "partial"])
def test_error_lookup_rejects_an_inconsistent_identity(relay, failure):
    relay.stub.Config(pb.ConfigRequest(session_id=relay.session), metadata=AUTH, timeout=5)
    relay.backend.failure = failure
    with pytest.raises(grpc.RpcError) as error:
        relay.stub.FetchErrorDetails(
            pb.FetchErrorDetailsRequest(session_id=relay.session, error_id="id"), metadata=AUTH, timeout=5
        )
    assert error.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    relay.store.poison.assert_called_once_with(relay.store.bind.return_value)


def test_forwarding_never_exposes_unverified_bootstrap_errors(relay):
    relay.backend.failure = "sql"
    with pytest.raises(grpc.RpcError) as error:
        list(relay.stub.ExecutePlan(plan(relay), metadata=AUTH, timeout=5))
    assert error.value.code() == grpc.StatusCode.INTERNAL
    assert "missing_database" not in error.value.details()
    assert not error.value.trailing_metadata()
    relay.store.poison.assert_called_once_with(relay.route)
    relay.store.begin.assert_not_called()


def test_wrong_application_never_receives_user_plan(relay):
    relay.backend.app_id = "another-app"
    with pytest.raises(grpc.RpcError) as error:
        list(relay.stub.ExecutePlan(plan(relay), metadata=AUTH, timeout=5))
    assert error.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    relay.store.poison.assert_called_once_with(relay.route)
    relay.store.begin.assert_not_called()
    assert len(relay.backend.calls) == 1


@pytest.mark.parametrize(
    "failure,code",
    [
        ("ExecutePlan", grpc.StatusCode.UNAVAILABLE),
        ("late", grpc.StatusCode.INTERNAL),
        ("changed", grpc.StatusCode.FAILED_PRECONDITION),
    ],
)
def test_lost_or_inconsistent_result_is_never_replayed(relay, failure, code):
    request = plan(relay)
    relay.backend.failure = failure
    with pytest.raises(grpc.RpcError) as error:
        list(relay.stub.ExecutePlan(request, metadata=AUTH, timeout=5))
    assert error.value.code() == code
    assert "sensitive" not in error.value.details()
    assert not error.value.trailing_metadata()
    if failure == "changed":
        relay.store.poison.assert_called_once_with(relay.store.bind.return_value)
        relay.store.finish.assert_not_called()
    else:
        relay.store.finish.assert_called_once_with(
            relay.store.bind.return_value,
            request.operation_id,
            deadline=ANY,
            success=False,
            completed_plan=None,
        )
    relay.store.begin.side_effect = GatewayError("conflict", "Already dispatched.")
    with pytest.raises(grpc.RpcError) as duplicate:
        list(relay.stub.ExecutePlan(request, metadata=AUTH, timeout=5))
    assert duplicate.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    assert len(relay.backend.calls) == 2


def test_missing_operation_id_rejected_before_driver_assignment(relay):
    with pytest.raises(grpc.RpcError) as error:
        list(
            relay.stub.ExecutePlan(pb.ExecutePlanRequest(session_id=relay.session), metadata=AUTH, timeout=5)
        )
    assert error.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    relay.store.bind.assert_not_called()


def test_losing_ownership_stops_a_blocked_backend_stream(relay):
    relay.backend.failure = "wait"
    relay.store.touch.side_effect = GatewayError("lost", "Expired lease.")
    stream = relay.stub.ExecutePlan(plan(relay), metadata=AUTH, timeout=5)
    assert next(stream).arrow_batch.data == b"first"
    with pytest.raises(grpc.RpcError):
        next(stream)
    assert relay.backend.stopped.wait(3)
    relay.store.touch.assert_called_once()


def test_terminal_marker_follows_durable_completion(relay):
    relay.backend.failure = "complete"
    request = plan(relay)
    responses = relay.stub.ExecutePlan(request, metadata=AUTH, timeout=5)
    assert next(responses).arrow_batch.data == b"first"
    assert next(responses).HasField("result_complete")
    relay.store.finish.assert_called_once_with(
        relay.store.bind.return_value, request.operation_id, deadline=ANY, success=True, completed_plan=None
    )
    assert list(responses) == []


def test_pre_dispatch_failure_never_reaches_backend(relay, monkeypatch):
    monkeypatch.setattr("spark_on_k8s_gateway.proxy._WRITE_SECONDS", 0.2)
    relay.store.begin.side_effect = GatewayError("unavailable", "Unavailable.")
    with pytest.raises(grpc.RpcError) as error:
        list(relay.stub.ExecutePlan(plan(relay), metadata=AUTH, timeout=5))
    assert error.value.code() == grpc.StatusCode.UNAVAILABLE
    assert len(relay.backend.calls) == 1
    assert relay.backend.calls[0][0].operation.get.keys == ["spark.app.id"]
    relay.store.finish.assert_not_called()


def test_grant_revoked_during_registration_prevents_dispatch(relay):
    relay.auth.side_effect = [USER, GatewayError("unauthenticated", "Revoked")]
    relay.store.begin.side_effect = [GatewayError("unavailable", "Outage"), time.monotonic() + 2]
    with pytest.raises(grpc.RpcError) as error:
        list(relay.stub.ExecutePlan(plan(relay), metadata=AUTH, timeout=5))
    assert error.value.code() == grpc.StatusCode.UNAUTHENTICATED
    assert relay.store.begin.call_count == 2
    assert relay.store.finish.call_args.kwargs["success"] is False
    assert [type(msg) for msg, _ in relay.backend.calls] == [pb.ConfigRequest]


def test_unconfirmed_completion_withholds_terminal_marker_and_never_resends(relay, monkeypatch):
    monkeypatch.setattr("spark_on_k8s_gateway.proxy._WRITE_SECONDS", 0.2)
    relay.backend.failure = "complete"
    relay.store.finish.side_effect = GatewayError("unavailable", "Outage")
    stream = relay.stub.ExecutePlan(plan(relay), metadata=AUTH, timeout=5)
    assert next(stream).arrow_batch.data == b"first"
    with pytest.raises(grpc.RpcError) as error:
        next(stream)
    assert error.value.code() == grpc.StatusCode.UNAVAILABLE
    assert "Verify write outcomes" in error.value.details()
    assert relay.store.finish.call_count > 1
    assert [type(msg) for msg, _ in relay.backend.calls] == [pb.ConfigRequest, pb.ExecutePlanRequest]


def test_disconnect_propagates_to_blocked_backend(relay):
    relay.backend.failure = "wait"
    stream = relay.stub.ExecutePlan(plan(relay), metadata=AUTH, timeout=5)
    assert next(stream).arrow_batch.data == b"first"
    stream.cancel()
    assert relay.backend.stopped.wait(3)


@pytest.mark.parametrize("targeted", [True, False])
def test_jdbc_noop_interrupt_allows_verified_handoff_only_for_a_targeted_operation(relay, targeted):
    request = plan(relay)
    list(relay.stub.ExecutePlan(request, metadata=AUTH, timeout=5))
    relay.backend.failure = "no-op"
    interrupt = pb.InterruptRequest(
        session_id=relay.session, interrupt_type=pb.InterruptRequest.INTERRUPT_TYPE_ALL
    )
    if targeted:
        interrupt.interrupt_type = pb.InterruptRequest.INTERRUPT_TYPE_OPERATION_ID
        interrupt.operation_id = request.operation_id
    relay.stub.Interrupt(interrupt, metadata=AUTH, timeout=5)
    assert relay.store.drain.called is (not targeted)
    relay.store.end_session.assert_not_called()
    relay.stub.ReleaseSession(pb.ReleaseSessionRequest(session_id=relay.session), metadata=AUTH, timeout=5)
    relay.store.end_session.assert_called_once_with(relay.store.bind.return_value, success=True)


@pytest.mark.parametrize("relay", [replace(POLICY, strict_handoff=True)], indirect=True)
@pytest.mark.parametrize("terminal", [False, True])
def test_strict_handoff_requires_terminal_marker_for_reattachable_plans(relay, terminal):
    if terminal:
        relay.backend.failure = "complete"
    request = plan(relay)
    request.request_options.add().reattach_options.reattachable = True
    list(relay.stub.ExecutePlan(request, metadata=AUTH, timeout=5))
    assert relay.store.begin.call_args.kwargs["retain"] is True
    assert relay.store.begin.call_args.kwargs["await_result"] is True
    assert relay.store.finish.call_args.kwargs["success"] is True
    assert relay.store.finish.call_args.kwargs["completed_plan"] == (
        request.operation_id if terminal else None
    )
