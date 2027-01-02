"""Optional Arrow Flight SQL listener. Only the configured TLS gateway can run SQL."""

from __future__ import annotations

import argparse
import re
import secrets
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from threading import BoundedSemaphore, Event, Lock, Thread, Timer
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

import grpc
import pyarrow as pa
import pyarrow.flight as flight
from pyspark.sql.connect import proto as pb
from pyspark.sql.connect.proto.base_pb2_grpc import SparkConnectServiceStub

from spark_on_k8s_gateway.config import Identities, load_settings
from spark_on_k8s_gateway.contracts import GatewayError
from spark_on_k8s_gateway.flight_protocol import CATALOGS, MESSAGES, pack, parse, static_metadata

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

_FAILED = "Spark execution or cleanup unconfirmed. Verify write outcomes before retrying."
_OPTIONS = (
    ("grpc.enable_retries", 0),
    ("grpc.enable_http_proxy", 0),
    ("grpc.max_receive_message_length", 64 << 20),
)


class _Caller(flight.ServerMiddleware):
    def __init__(self, principal, credential, lease):
        self.owner = (principal, sha256(credential.encode()).digest(), lease)
        self.metadata = [("authorization", credential)]
        if lease:
            self.metadata.append(("x-spark-reservation", lease))
        self.cleanup = None

    def call_completed(self, exception):
        # A client can disconnect before the first generator iteration.
        if self.cleanup:
            self.cleanup()


class _Authenticate(flight.ServerMiddlewareFactory):
    def __init__(self, authenticate):
        self.authenticate = authenticate

    def start_call(self, info, headers):
        try:
            (credential,) = headers.get("authorization", ())
            (lease,) = headers.get("x-spark-reservation", (None,))
            if lease is not None and str(UUID(lease)) != lease:
                raise ValueError
            principal = self.authenticate(credential)
        except (ValueError, GatewayError):
            raise flight.FlightUnauthenticatedError(
                "A valid gateway credential and headers are required."
            ) from None
        if principal.operator:
            raise flight.FlightUnauthorizedError("A workload identity is required.")
        return _Caller(principal, credential, lease)


@contextmanager
def _guard(context, cancel):
    # Spark can block between Arrow batches. Poll only while the context is
    # valid and cancel the original call on disconnect, never replay the plan.
    stopped = Event()

    def watch():
        while not stopped.wait(0.25):
            if context.is_cancelled():
                cancel()
                return

    thread = Thread(target=watch, daemon=True)
    thread.start()
    try:
        try:
            yield
        except Exception:
            # Raw gRPC exceptions include gateway addresses and SQL diagnostics.
            raise flight.FlightServerError(_FAILED) from None
    finally:
        stopped.set()
        thread.join()


class _Execution:
    def __init__(self, channel, caller, sql, timeout):
        self.session = str(uuid4())
        self.operation = str(uuid4())
        self.server = None
        self.stub = SparkConnectServiceStub(channel)
        self.metadata = caller.metadata
        self.released = False
        request = pb.ExecutePlanRequest(session_id=self.session, operation_id=self.operation)
        request.plan.root.sql.query = sql
        self.call = self.stub.ExecutePlan(request, metadata=self.metadata, timeout=timeout)

    def close(self):
        if self.released:
            return
        self.released = True
        self.call.cancel()
        result = self.stub.ReleaseSession(
            pb.ReleaseSessionRequest(session_id=self.session),
            metadata=self.metadata,
            timeout=5,
        )
        if (
            result.session_id != self.session
            or not self.server
            or result.server_side_session_id != self.server
        ):
            raise RuntimeError("Unexpected Spark release.")

    def abandon(self):
        # No successful result is reported on this path. Expiry is the gateway's
        # backstop if the channel or credential has already disappeared.
        try:
            self.close()
        except (grpc.RpcError, RuntimeError):
            pass

    def batches(self, catalogs):
        schema = None
        for response in self.call:
            if (
                response.session_id != self.session
                or response.operation_id != self.operation
                or not response.server_side_session_id
                or self.server not in (None, response.server_side_session_id)
            ):
                raise RuntimeError("Unexpected Spark identity.")
            self.server = response.server_side_session_id
            if not response.HasField("arrow_batch"):
                continue
            arrow = response.arrow_batch
            if arrow.num_chunks_in_batch > 1:
                raise RuntimeError("Unexpected chunked IPC stream.")
            with pa.ipc.open_stream(arrow.data) as reader:
                if schema is None:
                    schema = reader.schema
                    yield CATALOGS if catalogs else schema
                elif schema != reader.schema:
                    raise RuntimeError("Spark changed the query schema.")
                rows = 0
                for batch in reader:
                    rows += batch.num_rows
                    if catalogs:
                        yield pa.record_batch([batch.column(0).cast(pa.string())], schema=CATALOGS)
                    else:
                        yield batch
                if rows != arrow.row_count:
                    raise RuntimeError("Incomplete Arrow stream.")
        self.close()
        if schema is None:
            yield CATALOGS if catalogs else pa.schema([])


@dataclass
class _Result:
    schema: pa.Schema
    batches: Iterator[pa.RecordBatch]
    cancel: Callable[[], object]
    resources: ExitStack


@dataclass
class _Ticket:
    owner: tuple
    expires: float
    result: _Result
    timer: Timer


class FlightSQL(flight.FlightServerBase):
    """Fixed upstream. Clients never supply a Spark endpoint, user context or SQL plan."""

    def __init__(
        self, *, host, port, cert, key, gateway, roots, authenticate, capacity=8, ttl=30, timeout=600
    ):
        if (
            not re.fullmatch(r"[a-zA-Z0-9._-]+:[0-9]{1,5}", gateway)
            or not 1 <= int(gateway.split(":")[1]) <= 65535
        ):
            raise ValueError("Set the fixed gateway to host:port.")
        if not (1 <= capacity <= 128 and 0 < ttl <= 120 and 0 < timeout <= 3600):
            raise ValueError("Invalid Flight SQL limits.")
        self.gateway = gateway
        self.credentials = grpc.ssl_channel_credentials(roots)
        self.capacity = BoundedSemaphore(capacity)
        self.ttl, self.timeout = ttl, timeout
        self.lock = Lock()
        self.pending = {}
        super().__init__(
            flight.Location.for_grpc_tls(host, port),
            tls_certificates=[(cert, key)],
            middleware={"caller": _Authenticate(authenticate)},
        )

    def _start(self, context, name, command):
        caller = context.get_middleware("caller")
        with ExitStack() as resources:
            if not self.capacity.acquire(blocking=False):
                raise flight.FlightUnavailableError("Flight SQL is at capacity.")
            resources.callback(self.capacity.release)
            batch = static_metadata(name, command)
            if batch is not None:
                return _Result(batch.schema, iter([batch]), lambda: None, resources.pop_all())
            catalogs = name == "CommandGetCatalogs"
            sql = "SHOW CATALOGS" if catalogs else command.query
            channel = resources.enter_context(
                grpc.secure_channel(self.gateway, self.credentials, options=_OPTIONS)
            )
            if context.is_cancelled():
                raise flight.FlightCancelledError("Cancelled before execution.")
            execution = _Execution(channel, caller, sql, self.timeout)
            resources.callback(execution.abandon)
            batches = execution.batches(catalogs)
            resources.callback(batches.close)
            with _guard(context, execution.call.cancel):
                schema = next(batches)
            return _Result(schema, batches, execution.call.cancel, resources.pop_all())

    def _expire(self, key):
        with self.lock:
            ticket = self.pending.pop(key, None)
        if ticket:
            ticket.timer.cancel()
            ticket.result.resources.close()

    def discard_pending(self):
        with self.lock:
            keys = list(self.pending)
        for key in keys:
            self._expire(key)

    def get_flight_info(self, context, descriptor):
        name, command = parse(descriptor)
        if name == "CommandStatementUpdate":
            raise pa.ArrowInvalid("Submit updates with DoPut.")
        caller = context.get_middleware("caller")
        result = self._start(context, name, command)
        key = pack(MESSAGES["TicketStatementQuery"](statement_handle=secrets.token_bytes(32)))
        timer = Timer(self.ttl, self._expire, args=(key,))
        timer.daemon = True
        try:
            endpoint = flight.FlightEndpoint(flight.Ticket(key), [])
            info = flight.FlightInfo(result.schema, descriptor, [endpoint], -1, -1)
            with self.lock:
                self.pending[key] = _Ticket(caller.owner, time.monotonic() + self.ttl, result, timer)
            timer.start()
            return info
        except Exception:
            with self.lock:
                self.pending.pop(key, None)
            result.resources.close()
            raise

    def do_get(self, context, ticket):
        caller = context.get_middleware("caller")
        with self.lock:
            item = self.pending.get(ticket.ticket)
            if not item or item.owner != caller.owner or item.expires <= time.monotonic():
                raise flight.FlightUnauthorizedError("Unknown or expired Flight ticket.")
            del self.pending[ticket.ticket]
        item.timer.cancel()
        result = item.result
        caller.cleanup = result.resources.close

        def stream():
            with result.resources, _guard(context, result.cancel):
                yield from result.batches

        return flight.GeneratorStream(result.schema, stream())

    def do_put(self, context, descriptor, reader, writer):
        name, command = parse(descriptor)
        if name != "CommandStatementUpdate":
            raise NotImplementedError("Expected a statement update.")
        # Flight SQL updates carry only a descriptor. Reject uploads before
        # dispatching SQL and drain the Spark stream before acknowledging.
        for _ in reader:
            raise NotImplementedError("Parameter and bulk uploads are unsupported.")
        result = self._start(context, name, command)
        with result.resources, _guard(context, result.cancel):
            for _ in result.batches:
                pass
        writer.write(MESSAGES["DoPutUpdateResult"](record_count=-1).SerializeToString())

    def get_schema(self, context, descriptor):
        name, command = parse(descriptor)
        if name == "CommandGetCatalogs":
            return flight.SchemaResult(CATALOGS)
        batch = static_metadata(name, command)
        if batch is None:
            # Do not run client SQL during planning. DDL may have side effects.
            raise NotImplementedError("Query schema is returned by GetFlightInfo.")
        return flight.SchemaResult(batch.schema)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--gateway", required=True, help="Trusted gateway DNS name and TLS port.")
    parser.add_argument("--gateway-ca", type=Path)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=31337)
    parser.add_argument("--capacity", type=int, default=8)
    parser.add_argument("--ticket-seconds", type=int, default=30)
    parser.add_argument("--query-seconds", type=int, default=600)
    args = parser.parse_args()
    settings = load_settings(args.config)
    server = FlightSQL(
        host=args.host,
        port=args.port,
        cert=Path(settings.cert_file).read_bytes(),
        key=Path(settings.key_file).read_bytes(),
        gateway=args.gateway,
        roots=args.gateway_ca.read_bytes() if args.gateway_ca else None,
        authenticate=Identities(settings.identity_file, settings.policies()),
        capacity=args.capacity,
        ttl=args.ticket_seconds,
        timeout=args.query_seconds,
    )
    try:
        server.serve()
    finally:
        server.discard_pending()


if __name__ == "__main__":
    main()
