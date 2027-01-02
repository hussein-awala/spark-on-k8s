"""dbt SQL over the Foundry Spark ADBC driver and Spark Connect 4.3."""

from __future__ import annotations

import re
import sys
from contextlib import ExitStack
from hashlib import sha256
from threading import Event, Lock
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
from uuid import uuid4

from dbt.adapters.spark.connections import SparkConnectionWrapper
from dbt.adapters.spark_on_k8s.connect_cursor import bind_sql, result_limit
from dbt.adapters.spark_on_k8s.query_timeout import statement_timer
from dbt.adapters.spark_on_k8s.sql_retry import GatewayRead, checked_submit
from dbt_common.exceptions import DbtRuntimeError

if TYPE_CHECKING:
    from collections.abc import Sequence
    from typing import Any

    from spark_on_k8s_dbt.gateway import GatewayLease

    from spark_on_k8s.connect import ConnectProfile

_INSTALL = "Install dbt-spark-on-k8s[adbc] and run dbc install spark=0.5.0 in the active environment."
_RPC_TIMEOUT = 5


def _options(host: str, port: int) -> dict[str, str]:
    return {
        "spark.api": "connect",
        "spark.auth_type": "none",
        "spark.tls": "false",
        "spark.host": host,
        "spark.port": str(port),
        # Driver 0.5.0 swallows ReleaseSession errors on close. Require a
        # matching acknowledgement over the control channel instead.
        "spark.connect.release_session": "false",
    }


def check_adbc_driver() -> None:
    """Load the native driver and validate options without opening a network connection."""
    try:
        from adbc_driver_manager import AdbcDatabase

        with AdbcDatabase(driver="spark", **_options("127.0.0.1", 15002)):
            pass
    except Exception:
        raise DbtRuntimeError(_INSTALL) from None


def _bound_plan(sql, bindings):
    # Foundry 0.5.0 accepts Bind but does not apply its values to ExecuteQuery.
    # Send the same typed SQL relation as the pinned Spark Connect client.
    from pyspark.sql.connect import proto
    from pyspark.sql.connect.expressions import LiteralExpression

    query, values = bind_sql(sql, bindings)
    plan = proto.Plan()
    plan.root.sql.query = query
    for value in values:
        plan.root.sql.pos_arguments.append(LiteralExpression._from_value(value).to_plan(None))
    return plan.SerializeToString()


def _spark_sql_message(error: BaseException) -> str | None:
    """Return only a structured Spark statement error, never a native transport diagnostic."""
    from adbc_driver_manager import Error
    from google.protobuf.message import DecodeError
    from google.rpc import code_pb2, error_details_pb2, status_pb2

    # Foundry 0.5.0 reports even an unresolved column as ADBC IO. Distinguish
    # SQL syntax, catalog, constraint and data errors using Spark's SQLSTATE.
    # Session, cancellation, connection and unknown outcomes stay fail-closed.
    if not isinstance(error, Error) or not re.fullmatch(
        r"(?:07|0A|21|22|23|24|2B|38|39|3F|42|46|51|54|P0)[A-Z0-9]{3}", error.sqlstate or ""
    ):
        return None
    try:
        raw = dict(error.details or ()).get(b"spark.connect.grpc_status")
        if not raw:
            return None
        status = status_pb2.Status.FromString(raw)
        if status.code != code_pb2.INTERNAL:
            return None
        info = error_details_pb2.ErrorInfo()
        for detail in status.details:
            if (
                detail.Unpack(info)
                and info.domain == "org.apache.spark"
                and info.metadata.get("sqlState") == error.sqlstate
                and info.metadata.get("errorClass")
            ):
                return status.message or None
    except (DecodeError, TypeError, ValueError):
        return None
    return None


class AdbcConnectionWrapper(SparkConnectionWrapper):
    """One native SQL connection and bounded control RPCs for the same session."""

    arraysize = 1

    def __init__(
        self,
        profile: ConnectProfile | GatewayLease,
        parameters: dict[str, str] | None = None,
        *,
        expected_app_id: str,
        query_timeout: int | None = None,
    ):
        import grpc
        from pyspark.sql.connect import proto
        from pyspark.sql.connect.proto.base_pb2_grpc import SparkConnectServiceStub
        from spark_on_k8s_dbt.gateway import GatewayLease

        self._gateway = profile if isinstance(profile, GatewayLease) else None
        if self._gateway is not None:
            if self._gateway.config.ca_file is not None:
                self._gateway.invalidate()
                raise DbtRuntimeError(
                    "Gateway ADBC requires native system TLS trust. Use Connect for ca_file."
                )
        elif profile.tls or profile.token_env or profile.user_id:
            raise DbtRuntimeError("Managed ADBC requires the private, unauthenticated Spark endpoint")
        if not isinstance(expected_app_id, str) or not re.fullmatch(
            r"[a-z0-9][a-z0-9-]{0,62}", expected_app_id
        ):
            self._invalidate()
            raise DbtRuntimeError("ADBC requires a valid expected Spark application ID")
        url = urlsplit(profile.endpoint)
        if not url.hostname or not url.port:
            self._invalidate()
            raise DbtRuntimeError("ADBC requires a host and port")
        host = f"[{url.hostname}]" if ":" in url.hostname else url.hostname
        self._query_timeout = query_timeout
        self._session_id = str(uuid4())
        self._user = proto.UserContext(user_id="dbt")
        self._server_id = None
        self._cancelled = Event()
        self._control_lock = Lock()
        self._closed = False
        self._table = None
        self._resources = ExitStack()
        options = {
            **_options(host, url.port),
            "username": self._user.user_id,
            "spark.connect.session_id": self._session_id,
        }
        try:
            from adbc_driver_manager import dbapi

            if self._gateway is not None:
                self._gateway.require_active()
                token = self._gateway.token()
                self._credential = sha256(token.encode()).digest()
                options.update(
                    {
                        "spark.tls": "true",
                        "spark.validate_server_certificate": "true",
                        "spark.auth_type": "token",
                        "password": token,
                        "spark.connect.call_header.x-spark-reservation": self._gateway.id,
                    }
                )
            self._connection = dbapi.connect(driver="spark", db_kwargs=options, autocommit=True)
        except Exception:
            self._invalidate()
            raise DbtRuntimeError("Failed to open the ADBC connection. " + _INSTALL) from None
        self._resources.callback(self._connection.close)
        try:
            # Read through the actual native transport. Supplying spark.opt.* at
            # connection time would apply user settings before this check.
            self._check_gateway()
            with self._connection.cursor() as cursor:
                cursor.execute("SET spark.app.id")
                if cursor.fetchall() != [("spark.app.id", expected_app_id)]:
                    raise DbtRuntimeError("The ADBC endpoint is not the expected Spark application")
            channel = (
                self._gateway.channel()
                if self._gateway is not None
                else grpc.insecure_channel(f"{host}:{url.port}")
            )
            self._resources.callback(channel.close)
            self._stub = SparkConnectServiceStub(channel)
            # GetStatus can only find an existing session. Config.Get would
            # silently create one if the two transports reached different drivers.
            self._server_id = self._status()
            self._resources.callback(self._release)
            if parameters:
                self._check_gateway()
                request = proto.ConfigRequest(**self._session())
                for key, value in parameters.items():
                    request.operation.set.pairs.add(key=key, value=str(value))
                self._control(self._stub.Config, request, "configure")
        except BaseException as error:
            self._invalidate()
            self.close()
            if isinstance(error, Exception) and not isinstance(error, DbtRuntimeError):
                raise DbtRuntimeError("Could not verify or configure the ADBC session") from None
            raise

    def _invalidate(self):
        if self._gateway is not None:
            self._gateway.invalidate()

    def _check_gateway(self):
        if self._gateway is None:
            return
        self._gateway.require_active()
        # Foundry binds the bearer at connection creation. The control channel
        # refreshes it per RPC, so a successful status check alone is not enough.
        try:
            current = sha256(self._gateway.token().encode()).digest()
        except Exception:
            raise DbtRuntimeError("Could not read the gateway ADBC credential") from None
        if current != self._credential:
            raise DbtRuntimeError("Gateway credential changed. Open a new ADBC connection.")

    def _session(self):
        fields = {"session_id": self._session_id, "user_context": self._user}
        if self._server_id is not None:
            fields["client_observed_server_side_session_id"] = self._server_id
        return fields

    def _control(self, rpc, request, action):
        try:
            response = rpc(request, timeout=_RPC_TIMEOUT)
        except Exception:
            raise DbtRuntimeError(f"Could not {action} the ADBC session") from None
        if (
            response.session_id != self._session_id
            or not response.server_side_session_id
            or (self._server_id is not None and response.server_side_session_id != self._server_id)
        ):
            raise DbtRuntimeError(f"Could not {action} the ADBC session: identity mismatch")
        return response.server_side_session_id

    def _status(self):
        from pyspark.sql.connect import proto

        return self._control(self._stub.GetStatus, proto.GetStatusRequest(**self._session()), "verify")

    def _release(self):
        from pyspark.sql.connect import proto

        # ReleaseSession lacks an observed server ID. Verify the binding before
        # dispatch and require both IDs in the reply. A missing session can
        # otherwise yield an empty successful acknowledgement.
        self._status()
        request = proto.ReleaseSessionRequest(
            session_id=self._session_id, user_context=self._user, allow_reconnect=False
        )
        self._control(self._stub.ReleaseSession, request, "release")

    def _ensure_active(self):
        if self._closed or self._cancelled.is_set():
            raise DbtRuntimeError("The ADBC connection is closed or cancelled")

    def cursor(self):
        self._ensure_active()
        self._table = None
        return self

    def execute(self, sql: str, bindings: Sequence[Any] | None = None) -> None:
        self.cursor()
        try:
            with statement_timer(self._query_timeout, self.cancel) as deadline:
                self._check_gateway()
                if not self._gateway or not self._gateway.config.sql_retries:
                    self._status()
                self._ensure_active()
                table = self._execute(sql, bindings, deadline)
            self._ensure_active()
            self._table = table
        except BaseException as error:
            if self._gateway is None:
                raise
            message = _spark_sql_message(error)
            if message:
                # dbt handles missing schemas and can continue independent
                # models. The gateway still decides whether to retire the driver.
                raise DbtRuntimeError(message) from None
            self._invalidate()
            if isinstance(error, Exception) and not isinstance(error, DbtRuntimeError):
                raise DbtRuntimeError(
                    "Gateway ADBC statement failed. Verify the outcome before retrying."
                ) from None
            raise

    def _execute(self, sql, bindings, deadline):
        import pyarrow as pa
        from adbc_driver_manager import AdbcStatement

        remaining = result_limit.get()
        batches = []
        with AdbcStatement(self._connection.adbc_connection) as statement:
            read = type(sql) is GatewayRead and bindings is None
            if bindings is None:
                statement.set_sql_query(sql.value if read else sql)
            else:
                statement.set_options(**{"spark.query.logical_plan": _bound_plan(sql, bindings)})

            def submit():
                self._check_gateway()
                self._ensure_active()
                return statement.execute_query()

            if self._gateway and self._gateway.config.sql_retries:
                stream, _ = checked_submit(
                    submit,
                    read=read,
                    lease=self._gateway,
                    check=self._ensure_active,
                    get_status=self._stub.GetStatus,
                    session_id=self._session_id,
                    server_id=self._server_id,
                    deadline=deadline,
                )
            else:
                stream, _ = submit()
            with pa.RecordBatchReader.from_stream(stream) as reader:
                schema = reader.schema
                # Drain even after the requested prefix. Spark can report an error
                # in a later batch, including for a statement whose result is ignored.
                for batch in reader:
                    self._ensure_active()
                    if remaining is None:
                        batches.append(batch)
                    elif remaining > 0 and batch.num_rows:
                        take = min(remaining, batch.num_rows)
                        # A slice can pin a large unused string or binary payload.
                        if take == batch.num_rows:
                            batches.append(batch)
                        else:
                            batches.append(batch.take(pa.array(range(take), type=pa.int64())))
                        remaining -= take
        self._ensure_active()
        return pa.Table.from_batches(batches, schema=schema)

    @property
    def description(self):
        if self._table is None:
            return None
        return [
            (field.name, str(field.type), None, None, None, None, field.nullable)
            for field in self._table.schema
        ]

    def fetchone(self):
        rows = self.fetchmany(1)
        return rows[0] if rows else None

    def fetchmany(self, size=None):
        self._ensure_active()
        size = self.arraysize if size is None else size
        if type(size) is not int or size < 0:
            raise ValueError("fetchmany size must be a non-negative integer")
        if self._table is None:
            return []
        page = self._table.slice(0, size)
        # Bound temporary Python lists and preserve duplicate SQL aliases.
        rows = []
        for batch in page.to_batches(max_chunksize=8192):
            self._ensure_active()
            rows.extend(zip(*(column.to_pylist() for column in batch.columns), strict=True))
        self._ensure_active()
        # Drop consumed chunks while keeping the result schema for description.
        self._table = (
            self._table.slice(len(rows))
            if len(rows) < self._table.num_rows
            else self._table.schema.empty_table()
        )
        return rows

    def fetchall(self):
        return self.fetchmany(0 if self._table is None else self._table.num_rows)

    def cancel(self):
        from pyspark.sql.connect import proto

        # dbt cancels from another thread. Never take this lock around SQL
        # execution or Arrow reads. Each session belongs to one dbt connection.
        with self._control_lock:
            if self._closed or self._cancelled.is_set():
                return
            self._cancelled.set()
            request = proto.InterruptRequest(
                **self._session(), interrupt_type=proto.InterruptRequest.INTERRUPT_TYPE_ALL
            )
            try:
                self._control(self._stub.Interrupt, request, "interrupt")
            finally:
                self._invalidate()

    def close(self):
        with self._control_lock:
            if self._closed:
                return
            self._closed = True
        self._table = None
        # Release remotely while the channel is available. Always dispose of
        # both local handles, even if the remote acknowledgement is missing.
        primary = sys.exception()
        try:
            self._resources.close()
        except Exception:
            self._invalidate()
            message = "ADBC cleanup unconfirmed. Verify session release and driver cleanup."
            if primary is None:
                raise DbtRuntimeError(message) from None
            primary.add_note(message)

    def rollback(self, *args, **kwargs):
        # Spark SQL statements are autocommitted.
        return None
