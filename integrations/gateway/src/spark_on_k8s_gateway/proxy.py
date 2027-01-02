"""Authenticated Spark Connect 4.3 relay for private, receipt-verified drivers."""

from __future__ import annotations

import time
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from threading import BoundedSemaphore, Event, Thread
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import grpc
from pyspark.sql.connect import proto as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc

from spark_on_k8s_gateway.contracts import GatewayError

if TYPE_CHECKING:
    from collections.abc import Callable

    from spark_on_k8s_gateway.contracts import Policy, Principal, Route
    from spark_on_k8s_gateway.store import Store

_CREATE = {"Config", "AnalyzePlan", "ArtifactStatus", "ExecutePlan"}
_STREAM = {"ExecutePlan", "ReattachExecute"}
_WRITE_SECONDS = 3.0
# Spark can also send a plain application error without a google.rpc.Status.
# Do not relay transport diagnostics such as connection targets on UNAVAILABLE.
_APPLICATION_ERRORS = {
    grpc.StatusCode.INVALID_ARGUMENT,
    grpc.StatusCode.NOT_FOUND,
    grpc.StatusCode.ALREADY_EXISTS,
    grpc.StatusCode.FAILED_PRECONDITION,
    grpc.StatusCode.ABORTED,
    grpc.StatusCode.OUT_OF_RANGE,
    grpc.StatusCode.INTERNAL,
    grpc.StatusCode.DATA_LOSS,
}
_STATUS = {
    "invalid": grpc.StatusCode.INVALID_ARGUMENT,
    "unauthenticated": grpc.StatusCode.UNAUTHENTICATED,
    "forbidden": grpc.StatusCode.PERMISSION_DENIED,
    "conflict": grpc.StatusCode.FAILED_PRECONDITION,
    "lost": grpc.StatusCode.FAILED_PRECONDITION,
    "busy": grpc.StatusCode.RESOURCE_EXHAUSTED,
    "unavailable": grpc.StatusCode.UNAVAILABLE,
    "deadline": grpc.StatusCode.DEADLINE_EXCEEDED,
}
_BACKEND_OPTIONS = (
    ("grpc.enable_retries", 0),
    ("grpc.enable_http_proxy", 0),
    ("grpc.max_receive_message_length", 128 << 20),
    ("grpc.max_send_message_length", 128 << 20),
)


class _SparkFailure(Exception):
    """Diagnostics for the authenticated caller of a pinned Spark RPC only."""

    def __init__(self, error, trailers):
        super().__init__("Spark application error.")
        self.code = error.code()
        self.details = error.details()
        self.trailers = trailers


def _identifier(value: str) -> str:
    # Avoid alternate spellings of a single database UUID mapping to two Spark keys.
    try:
        if str(UUID(value)) == value:
            return value
    except (ValueError, AttributeError):
        pass
    raise GatewayError("invalid", "A canonical UUID is required.")


def _headers(context):
    metadata = context.invocation_metadata()
    credentials = [v for k, v in metadata if k == "authorization"]
    leases = [v for k, v in metadata if k == "x-spark-reservation"]
    holders = [v for k, v in metadata if k == "x-spark-holder"]
    if len(credentials) != 1:
        raise GatewayError("unauthenticated", "One bearer credential is required.")
    if len(leases) > 1:
        raise GatewayError("invalid", "Multiple reservations supplied.")
    if len(holders) > 1 or (holders and not leases):
        raise GatewayError("invalid", "A holder requires one explicit reservation.")
    return (
        credentials[0],
        _identifier(leases[0]) if leases else None,
        _identifier(holders[0]) if holders else None,
    )


def _remaining(context, limit):
    left = context.time_remaining()
    if not context.is_active() or (left is not None and left <= 0):
        raise GatewayError("deadline", "Client disconnected or deadline expired.")
    return limit if left is None else min(left, limit)


def _registry_write(context, confirmed_until, write, *, finishing=False):
    """Retry one fenced registry transaction. Never wrap a Spark call here."""
    now = time.monotonic()
    deadline = min(now + _WRITE_SECONDS, confirmed_until)
    if not finishing and now >= confirmed_until:
        raise GatewayError("lost", "Lease or credential expired before dispatch.")
    # Finish an interrupted RPC once for cleanup, even after a disconnect.
    if not finishing or context.is_active():
        deadline = min(deadline, now + _remaining(context, _WRITE_SECONDS))
    delay = 0.05
    while True:
        try:
            return write(deadline)
        except GatewayError as error:
            if error.code != "unavailable":
                raise
            if context.is_active() and time.monotonic() + delay < deadline:
                time.sleep(delay)
                delay = min(delay * 2, 0.4)
                if context.is_active() and time.monotonic() < deadline:
                    continue
            if finishing:
                raise GatewayError(
                    "unavailable", "Completion unconfirmed. Verify write outcomes before retrying."
                ) from None
            raise


def _verify(route: Route, reply, operation_id: str | None = None):
    # Spark 4.3 omits both IDs on this one lookup. Its request still carries
    # the pinned server ID. Reject a partial identity or an explicit mismatch.
    if (
        isinstance(reply, pb.FetchErrorDetailsResponse)
        and not reply.session_id
        and not reply.server_side_session_id
    ):
        return
    if (
        reply.session_id != route.session_id
        or not reply.server_side_session_id
        or (route.server_id is not None and reply.server_side_session_id != route.server_id)
        or (operation_id is not None and reply.operation_id != operation_id)
    ):
        raise GatewayError("lost", "Spark returned an inconsistent session or operation identity.")


@contextmanager
def _admit(semaphore):
    if not semaphore.acquire(blocking=False):
        raise GatewayError("busy", "Gateway is at capacity.")
    try:
        yield
    finally:
        semaphore.release()


class _Proxy(rpc.SparkConnectServiceServicer):
    def __init__(self, store, policies, authenticate, max_streams):
        self.store = store
        self.policies = policies
        self.authenticate = authenticate
        self.capacity = BoundedSemaphore(max_streams)

    def _bind(self, method, request, context, user, policy, lease, credential, holder):
        session = _identifier(request.session_id)
        observed = getattr(request, "client_observed_server_side_session_id", "") or None
        if method in _STREAM or method == "ReleaseExecute":
            # Never invent a fresh ID on a retry of an execution of unknown outcome.
            _identifier(request.operation_id)
        if method == "ReleaseSession" and request.allow_reconnect:
            raise GatewayError("invalid", "Reopening a released session is unsupported.")
        # Replace the entire UserContext, including client-supplied extensions.
        request.user_context.CopyFrom(pb.UserContext(user_id=user.name))
        deadline = time.monotonic() + _remaining(context, policy.startup_seconds)
        delay = 0.05
        while True:
            _remaining(context, policy.startup_seconds)
            if time.monotonic() >= deadline:
                raise GatewayError("deadline", "Timed out waiting for Spark capacity.")
            try:
                return self.store.bind(
                    user,
                    policy,
                    session,
                    lease,
                    create=method in _CREATE,
                    observed=observed,
                    **({"holder_id": holder} if holder else {}),
                )
            except GatewayError as error:
                if error.code != "busy" or method not in _CREATE or observed:
                    raise
                # Only pre-dispatch admission may be retried. Never hold a
                # database transaction or socket while waiting for Kubernetes.
                left = deadline - time.monotonic()
                time.sleep(max(0, min(delay, left)))
                if self.authenticate(credential) != user:
                    raise GatewayError("unauthenticated", "Grant changed during startup.") from None
                delay = min(delay * 2, 1)

    def _bootstrap(self, stub, route, request, context):
        probe = pb.ConfigRequest(session_id=route.session_id, user_context=request.user_context)
        probe.operation.get.keys.append("spark.app.id")
        try:
            response = stub.Config(probe, timeout=_remaining(context, 10))
            _verify(route, response)
            if [(p.key, p.value) for p in response.pairs] != [("spark.app.id", route.app_id)]:
                raise GatewayError("lost", "Unexpected Spark application.")
            self.store.activate(route, response.server_side_session_id)
            return replace(route, server_id=response.server_side_session_id, bootstrap=False)
        except Exception:
            self.store.poison(route)
            raise

    @contextmanager
    def _watch(self, channel, route, credential, user, policy, confirmed_until):
        # Only a successful read of both authorities can move this deadline.
        # A separate timer must close the stream even if a pool checkout or a
        # filesystem read is blocked beyond the last confirmed lease.
        deadline = min(confirmed_until, user.valid_until)
        if deadline <= time.monotonic():
            raise GatewayError("lost", "Lease or credential expired before dispatch.")
        stopped = Event()
        changed = Event()
        lost = Event()

        def expire():
            if not stopped.is_set():
                lost.set()
                stopped.set()
                channel.close()

        def timer():
            while True:
                # Check the stop flag after clearing the wake-up. A shutdown
                # between those steps must never sleep for the whole lease.
                changed.clear()
                if stopped.is_set():
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    expire()
                    return
                changed.wait(remaining)

        def watch():
            nonlocal deadline
            interval = min(30, policy.lease_seconds / 3)
            retry = 0.1
            delay = interval
            while not stopped.wait(min(delay, max(0.05, (deadline - time.monotonic()) / 3))):
                if time.monotonic() >= deadline:
                    expire()
                    return
                try:
                    current = self.authenticate(credential)
                    if current != user:
                        raise GatewayError("unauthenticated", "Grant changed.")
                    if stopped.is_set():
                        return
                    renewed = self.store.touch(route)
                except GatewayError as error:
                    if error.code == "unavailable":
                        delay = retry
                        retry = min(2, retry * 2)
                        continue
                    expire()
                    return
                except Exception:
                    expire()
                    return
                # A late response cannot resurrect an expired call.
                if stopped.is_set():
                    return
                if time.monotonic() >= min(deadline, current.valid_until, renewed):
                    expire()
                    return
                deadline = min(current.valid_until, renewed)
                changed.set()
                delay, retry = interval, 0.1

        guard = Thread(target=timer, daemon=True)
        worker = Thread(target=watch, daemon=True)
        guard.start()
        worker.start()
        try:
            # Completion may follow several successful renewals.
            yield lambda: deadline
        finally:
            stopped.set()
            changed.set()
            guard.join()
            # A stalled check can no longer extend this call. Its registry
            # mutation is independently fenced by the session and lease IDs.
            worker.join(timeout=0.1)
            if lost.is_set() or time.monotonic() >= deadline:
                raise GatewayError("lost", "Session authorization or ownership lost.") from None

    def _release(self, route, request, context, stub):
        # ReleaseSession has no observed-server field. Fence later admissions
        # first and check the existing session without creating a replacement.
        self.store.closing(route)
        confirmed = False
        try:
            status = pb.GetStatusRequest(
                session_id=route.session_id,
                user_context=request.user_context,
                client_observed_server_side_session_id=route.server_id,
            )
            _verify(route, stub.GetStatus(status, timeout=_remaining(context, 5)))
            response = stub.ReleaseSession(request, timeout=_remaining(context, 30))
            _verify(route, response)
            confirmed = True
            return response
        finally:
            self.store.end_session(route, success=confirmed)

    def _dispatch(self, method, request, context):
        credential, lease, holder = _headers(context)
        user = self.authenticate(credential)
        policy = self.policies.get(user.profile)
        if user.operator or policy is None:
            raise GatewayError("forbidden", "Spark execution is not permitted.")
        route = self._bind(method, request, context, user, policy, lease, credential, holder)
        # No client metadata (especially bearer credentials) reaches the private
        # backend. A channel per call lets disconnect cancel blocking unary RPCs.
        with grpc.insecure_channel(route.endpoint, options=_BACKEND_OPTIONS) as channel:
            if not context.add_callback(channel.close):
                raise GatewayError("deadline", "Client disconnected.")
            stub = rpc.SparkConnectServiceStub(channel)
            if route.bootstrap:
                route = self._bootstrap(stub, route, request, context)
            if not route.server_id:
                raise GatewayError("lost", "Missing Spark session identity.")
            if method == "ReleaseSession":
                if self.authenticate(credential) != user:
                    raise GatewayError("unauthenticated", "Grant changed during startup.")
                yield self._release(route, request, context, stub)
                return

            request.client_observed_server_side_session_id = route.server_id
            # A second ExecutePlan with this key is rejected even on a different
            # replica. Reattachment is a new transport call to the original plan.
            call_id = request.operation_id if method == "ExecutePlan" else str(uuid4())
            attempt_id = str(uuid4())
            handoff = policy.strict_handoff or route.holder_id is not None
            await_result = (
                handoff
                and method == "ExecutePlan"
                and any(option.reattach_options.reattachable for option in request.request_options)
            )
            bound_until = min(route.confirmed_until, user.valid_until)
            confirmed_until = _registry_write(
                context,
                bound_until,
                lambda deadline: self.store.begin(
                    route,
                    call_id,
                    attempt_id=attempt_id,
                    deadline=deadline,
                    retain=policy.strict_handoff and method == "ExecutePlan",
                    await_result=await_result,
                ),
            )
            success = False
            lost = False
            terminal = None
            latest = None
            try:
                current = self.authenticate(credential)
                if current != user:
                    raise GatewayError("unauthenticated", "Grant changed before dispatch.")
                if time.monotonic() >= bound_until:
                    raise GatewayError("lost", "Lease or credential expired during admission.")
                with self._watch(channel, route, credential, current, policy, confirmed_until) as latest:
                    result = getattr(stub, method)(request, timeout=_remaining(context, 3600))
                    if method in _STREAM:
                        # Stream batches directly. Hold only the terminal marker:
                        # PySpark may close the session as soon as it sees it.
                        for response in result:
                            _verify(route, response, request.operation_id)
                            if terminal is not None:
                                raise GatewayError("lost", "Unexpected data after Spark completion.")
                            if response.HasField("result_complete"):
                                terminal = response
                            else:
                                yield response
                    else:
                        _verify(route, result)
                        if method == "Interrupt" and (
                            result.interrupted_ids
                            or request.interrupt_type != pb.InterruptRequest.INTERRUPT_TYPE_OPERATION_ID
                            or not request.operation_id
                        ):
                            # JDBC closes completed statements with a targeted
                            # interrupt. A verified no-op still needs the ordinary
                            # release, in-flight and idle checks. Drain otherwise.
                            self.store.drain(route.driver_id)
                        if method == "ReleaseExecute" and result.operation_id not in (
                            "",
                            request.operation_id,
                        ):
                            raise GatewayError("lost", "Unexpected operation release response.")
                # Spark can end a healthy stream at its duration or byte limit.
                # Completing this RPC does not complete the logical plan.
                success = not handoff or context.is_active()
            except grpc.RpcError as error:
                if route.holder_id and (
                    error.code() == grpc.StatusCode.UNAVAILABLE
                    or "INVALID_HANDLE.SESSION_" in (error.details() or "")
                ):
                    lost = True
                    self.store.poison(route)
                    raise GatewayError("lost", "Named session lost. Verify pending writes.") from None
                # PySpark needs the original message and binary Status together
                # to reconstruct typed errors and fetch their enriched details.
                trailers = tuple(
                    (key, value)
                    for key, value in error.trailing_metadata() or ()
                    if key == "grpc-status-details-bin"
                )
                if trailers or error.code() in _APPLICATION_ERRORS:
                    raise _SparkFailure(error, trailers) from None
                raise
            except GatewayError as error:
                if error.code == "lost":
                    lost = True
                    self.store.poison(route)
                raise
            finally:
                # Retirement already fences the lease and removes its operations.
                if not lost:
                    _registry_write(
                        context,
                        latest() if latest else bound_until,
                        lambda deadline: self.store.finish(
                            route,
                            call_id,
                            success=success,
                            deadline=deadline,
                            completed_plan=request.operation_id
                            if handoff and success and terminal is not None
                            else None,
                        ),
                        finishing=True,
                    )
            if terminal is not None:
                yield terminal
            elif method not in _STREAM:
                yield result

    def _forward(self, method, request, context):
        try:
            # Keep worker capacity available for interruption and release when
            # the data path or cold startup queue is saturated.
            gate = _admit(self.capacity) if method in (_CREATE | _STREAM) else nullcontext()
            with gate:
                yield from self._dispatch(method, request, context)
        except GatewayError as error:
            context.abort(_STATUS[error.code], str(error))
        except _SparkFailure as error:
            context.set_trailing_metadata(error.trailers)
            context.abort(error.code, error.details)
        except grpc.RpcError as error:
            # Keep bootstrap, release probes and transport failures private.
            context.abort(error.code(), "Spark RPC failed. Verify write outcomes before retrying.")
        except Exception:
            context.abort(grpc.StatusCode.UNAVAILABLE, "Gateway unavailable. Verify pending writes.")

    def _unary(self, method, request, context):
        (reply,) = self._forward(method, request, context)
        return reply

    def ExecutePlan(self, request, context):
        return self._forward("ExecutePlan", request, context)

    def ReattachExecute(self, request, context):
        return self._forward("ReattachExecute", request, context)

    def Config(self, request, context):
        return self._unary("Config", request, context)

    def AnalyzePlan(self, request, context):
        return self._unary("AnalyzePlan", request, context)

    def GetStatus(self, request, context):
        return self._unary("GetStatus", request, context)

    def ArtifactStatus(self, request, context):
        return self._unary("ArtifactStatus", request, context)

    def ReleaseExecute(self, request, context):
        return self._unary("ReleaseExecute", request, context)

    def ReleaseSession(self, request, context):
        return self._unary("ReleaseSession", request, context)

    def Interrupt(self, request, context):
        return self._unary("Interrupt", request, context)

    def FetchErrorDetails(self, request, context):
        return self._unary("FetchErrorDetails", request, context)

    def AddArtifacts(self, request_iterator, context):
        context.abort(grpc.StatusCode.UNIMPLEMENTED, "Artifact upload is disabled.")

    def CloneSession(self, request, context):
        context.abort(grpc.StatusCode.UNIMPLEMENTED, "Session cloning is disabled.")


def add_proxy(
    server: grpc.Server,
    store: Store,
    policies: dict[str, Policy],
    authenticate: Callable[[str], Principal],
    *,
    max_streams: int = 16,
) -> None:
    """Register the Spark 4.3 RPC allowlist on a caller-owned TLS server."""
    rpc.add_SparkConnectServiceServicer_to_server(_Proxy(store, policies, authenticate, max_streams), server)
