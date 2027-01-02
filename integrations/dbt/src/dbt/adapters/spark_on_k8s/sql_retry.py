"""One retry budget per gateway statement, shared by preflight and safe metadata reads."""

from __future__ import annotations

from enum import StrEnum
from time import monotonic, sleep

import grpc
from dbt_common.exceptions import DbtRuntimeError


class GatewayRead(StrEnum):
    """Only these adapter-generated, unparameterized catalog calls may be reissued."""

    CATALOGS = "SHOW CATALOGS"
    DATABASES = "SHOW DATABASES"
    TABLES = "SHOW TABLES"
    VIEWS = "SHOW VIEWS"


_TRANSIENT = {grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.RESOURCE_EXHAUSTED}


def _transient_read(error):
    from pyspark.errors.exceptions.connect import SparkConnectGrpcException

    if type(error) is SparkConnectGrpcException:
        return (
            error.getGrpcStatusCode() in _TRANSIENT and not error.getSqlState() and not error.getCondition()
        )

    # Foundry can report either SQL errors or transport failures as ADBC IO.
    # Require the exact binary status and no competing SQL/error detail.
    try:
        from adbc_driver_manager import Error
    except ImportError:
        return False
    if not isinstance(error, Error) or error.sqlstate:
        return False
    from google.protobuf.message import DecodeError
    from google.rpc import code_pb2, status_pb2

    try:
        [(key, value)] = error.details or ()
        if key != b"spark.connect.grpc_status":
            return False
        status = status_pb2.Status.FromString(value)
        return not status.details and status.code in (code_pb2.UNAVAILABLE, code_pb2.RESOURCE_EXHAUSTED)
    except (DecodeError, TypeError, ValueError):
        return False


def checked_submit(
    submit,
    *,
    read: bool,
    lease,
    check,
    get_status,
    session_id: str,
    server_id: str,
    deadline: float | None,
):
    """Submit on the original verified session. Never retry fetching results."""
    from pyspark.sql.connect import proto

    def budget():
        check()
        lease.require_active()
        remaining = 5.0 if deadline is None else min(5.0, deadline - monotonic())
        if remaining <= 0:
            raise DbtRuntimeError("Gateway statement deadline exceeded")
        return remaining

    if not session_id or not server_id:
        lease.invalidate()
        raise DbtRuntimeError("Missing gateway session identity")
    request = proto.GetStatusRequest(
        session_id=session_id,
        user_context=proto.UserContext(user_id="dbt"),
        client_observed_server_side_session_id=server_id,
    )
    retries = lease.config.sql_retries
    for attempt in range(retries + 1):
        if attempt:
            sleep(min(0.1 * 2 ** (attempt - 1), budget()))
        try:
            reply = get_status(request, timeout=budget())
        except grpc.RpcError as error:
            if attempt < retries and error.code() in _TRANSIENT:
                continue
            raise DbtRuntimeError("Gateway SQL preflight failed before submission") from None
        if reply.session_id != session_id or reply.server_side_session_id != server_id:
            lease.invalidate()
            raise DbtRuntimeError("Gateway SQL preflight session identity mismatch")
        budget()
        try:
            return submit()
        except Exception as error:
            if not read or attempt >= retries or not _transient_read(error):
                raise
