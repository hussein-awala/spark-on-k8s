from __future__ import annotations

import sys
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pyarrow as pa
import pytest
from dbt.adapters.spark_on_k8s.adbc_cursor import AdbcConnectionWrapper, check_adbc_driver, result_limit
from dbt_common.exceptions import DbtRuntimeError
from pyspark.sql.connect import proto
from spark_on_k8s.connect import ConnectProfile

PROFILE = ConnectProfile(endpoint="sc://127.0.0.1:23456", tls=False)
PARAMETERS = {"spark.sql.ansi.enabled": "false"}
APP_ID = "dbt-app"


class NativeError(Exception):
    """Foundry can use the same exception class for SQL and network failures."""

    sqlstate = None
    details = None


@pytest.fixture
def driver(monkeypatch):
    # Exercise real Arrow streams and Spark protobufs even in the base environment.
    manager = SimpleNamespace(
        AdbcStatement=MagicMock(), dbapi=Mock(), AdbcDatabase=MagicMock(), Error=NativeError
    )
    monkeypatch.setitem(sys.modules, "adbc_driver_manager", manager)
    manager.statement = manager.AdbcStatement.return_value.__enter__.return_value
    manager.native = MagicMock()
    manager.dbapi.connect.return_value = manager.native
    manager.probe = manager.native.cursor.return_value.__enter__.return_value
    manager.probe.fetchall.return_value = [("spark.app.id", APP_ID)]
    manager.channel = Mock()
    manager.stub = Mock()
    monkeypatch.setattr("grpc.insecure_channel", Mock(return_value=manager.channel))
    monkeypatch.setattr(
        "pyspark.sql.connect.proto.base_pb2_grpc.SparkConnectServiceStub", Mock(return_value=manager.stub)
    )
    manager.events = []
    manager.probe.execute.side_effect = lambda sql: manager.events.append(sql)
    manager.native.close.side_effect = lambda: manager.events.append("native close")
    manager.channel.close.side_effect = lambda: manager.events.append("channel close")

    def reply(request, *, timeout):
        name = request.DESCRIPTOR.name.removesuffix("Request")
        manager.events.append(name)
        options = manager.dbapi.connect.call_args.kwargs["db_kwargs"]
        assert request.session_id == options["spark.connect.session_id"]
        assert request.user_context.user_id == options["username"] == "dbt"
        assert 0 < timeout <= 5
        if name != "ReleaseSession":
            observed = request.client_observed_server_side_session_id
            assert observed == ("" if len(manager.events) == 2 else "server-id")
        return getattr(proto, name + "Response")(
            session_id=request.session_id, server_side_session_id="server-id"
        )

    for name in ("GetStatus", "Config", "Interrupt", "ReleaseSession"):
        getattr(manager.stub, name).side_effect = reply
    return manager


@pytest.fixture
def cursor(driver):
    connection = AdbcConnectionWrapper(PROFILE, PARAMETERS, expected_app_id=APP_ID)
    yield connection
    connection.close()


def stream():
    batch = pa.record_batch([[1, 2], ["two", None]], names=["x", "x"])
    return pa.RecordBatchReader.from_batches(batch.schema, [batch, batch]), -1


def test_preflight_loads_native_driver_without_connecting(driver):
    check_adbc_driver()
    driver.AdbcDatabase.assert_called_once()
    driver.dbapi.connect.assert_not_called()
    driver.AdbcDatabase.side_effect = RuntimeError("internal detail")
    with pytest.raises(DbtRuntimeError, match="dbc install") as exc:
        check_adbc_driver()
    assert "internal detail" not in str(exc.value)


@pytest.mark.parametrize("app", [None, "", "wrong app"])
def test_missing_identity_cannot_open_an_unverified_session(driver, app):
    with pytest.raises(DbtRuntimeError, match="application ID"):
        AdbcConnectionWrapper(PROFILE, expected_app_id=app)
    driver.dbapi.connect.assert_not_called()


@pytest.mark.parametrize("options", [{"tls": True}, {"token_env": "TOKEN"}, {"user_id": "some-user"}])
def test_managed_transport_rejects_external_credentials(driver, options):
    profile = ConnectProfile(endpoint="sc://localhost:15002", **{"tls": False, **options})
    with pytest.raises(DbtRuntimeError, match="private"):
        AdbcConnectionWrapper(profile, expected_app_id=APP_ID)
    driver.dbapi.connect.assert_not_called()


def test_native_app_then_existing_session_then_settings_then_confirmed_release(driver, cursor):
    options = driver.dbapi.connect.call_args.kwargs["db_kwargs"]
    assert options["spark.host"] == "127.0.0.1"
    assert options["spark.port"] == "23456"
    assert options["spark.api"] == "connect"
    assert options["spark.connect.release_session"] == "false"
    assert not any(key.startswith("spark.opt.") for key in options)
    assert driver.events == ["SET spark.app.id", "GetStatus", "Config"]
    request = driver.stub.Config.call_args.args[0]
    assert [(pair.key, pair.value) for pair in request.operation.set.pairs] == list(PARAMETERS.items())
    cursor.close()
    cursor.close()
    assert driver.events[3:] == ["GetStatus", "ReleaseSession", "channel close", "native close"]
    assert not driver.stub.ReleaseSession.call_args.args[0].allow_reconnect
    driver.native.close.assert_called_once_with()


@pytest.mark.parametrize("rows", [[], [("spark.app.id", "other")], [("unexpected", APP_ID)]])
def test_wrong_application_receives_no_user_settings_queries_or_release(driver, rows):
    driver.probe.fetchall.return_value = rows
    with pytest.raises(DbtRuntimeError, match="expected Spark application"):
        AdbcConnectionWrapper(PROFILE, PARAMETERS, expected_app_id=APP_ID)
    assert driver.events == ["SET spark.app.id", "native close"]
    driver.AdbcStatement.assert_not_called()
    driver.stub.Config.assert_not_called()
    driver.stub.ReleaseSession.assert_not_called()


def test_failed_native_probe_disposes_connection_and_redacts_driver_details(driver):
    driver.probe.execute.side_effect = RuntimeError("sensitive driver failure")
    driver.native.close.side_effect = RuntimeError("other details")
    with pytest.raises(DbtRuntimeError, match="verify") as exc:
        AdbcConnectionWrapper(PROFILE, PARAMETERS, expected_app_id=APP_ID)
    driver.native.close.assert_called_once_with()
    driver.stub.GetStatus.assert_not_called()
    assert "sensitive" not in str(exc.value)


@pytest.mark.parametrize("defect", ["missing", "client", "server"])
def test_status_cannot_establish_session_identity(driver, defect):
    def broken(request, **kwargs):
        if defect == "missing":
            raise RuntimeError("missing")
        return proto.GetStatusResponse(
            session_id="unrelated" if defect == "client" else request.session_id,
            server_side_session_id="" if defect == "server" else "server-id",
        )

    driver.stub.GetStatus.side_effect = broken
    with pytest.raises(DbtRuntimeError, match="verify"):
        AdbcConnectionWrapper(PROFILE, PARAMETERS, expected_app_id=APP_ID)
    driver.stub.Config.assert_not_called()
    driver.stub.ReleaseSession.assert_not_called()
    driver.native.close.assert_called_once_with()
    driver.channel.close.assert_called_once_with()


def test_failed_settings_release_verified_session_without_masking_original_error(driver):
    driver.stub.Config.side_effect = RuntimeError("private setting")
    driver.stub.ReleaseSession.side_effect = RuntimeError("private cleanup failure")
    with pytest.raises(DbtRuntimeError, match="configure") as exc:
        AdbcConnectionWrapper(PROFILE, PARAMETERS, expected_app_id=APP_ID)
    assert "private" not in str(exc.value)
    assert "cleanup unconfirmed" in exc.value.__notes__[0]
    driver.stub.ReleaseSession.assert_called_once()
    driver.native.close.assert_called_once_with()
    driver.channel.close.assert_called_once_with()


@pytest.mark.parametrize(
    "defect", ["missing_client", "wrong_client", "missing_server", "wrong_server", "lost"]
)
def test_bad_release_is_not_local_success(driver, cursor, defect):
    def broken(request, **kwargs):
        if defect == "lost":
            raise TimeoutError("lost reply")
        return proto.ReleaseSessionResponse(
            session_id={"missing_client": "", "wrong_client": "other"}.get(defect, request.session_id),
            server_side_session_id={"missing_server": "", "wrong_server": "other"}.get(defect, "server-id"),
        )

    driver.stub.ReleaseSession.side_effect = broken
    with pytest.raises(DbtRuntimeError, match="cleanup unconfirmed"):
        cursor.close()
    driver.stub.ReleaseSession.assert_called_once()
    driver.native.close.assert_called_once_with()
    driver.channel.close.assert_called_once_with()


def test_changed_session_blocks_statement_and_unconditional_release(driver, cursor):
    driver.stub.GetStatus.side_effect = lambda request, **kwargs: proto.GetStatusResponse(
        session_id=request.session_id, server_side_session_id="replacement"
    )
    with pytest.raises(DbtRuntimeError, match="identity mismatch"):
        cursor.execute("INSERT INTO t VALUES (1)")
    driver.statement.execute_query.assert_not_called()
    with pytest.raises(DbtRuntimeError, match="cleanup unconfirmed"):
        cursor.close()
    driver.stub.ReleaseSession.assert_not_called()
    driver.native.close.assert_called_once_with()


def test_interrupt_can_reach_blocked_native_query_and_is_scoped_to_one_session(driver, cursor):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    started = Event()
    interrupted = Event()
    reply = driver.stub.Interrupt.side_effect

    def interrupt(request, **kwargs):
        interrupted.set()
        return reply(request, **kwargs)

    def blocked():
        started.set()
        assert interrupted.wait(5)
        return stream()

    driver.stub.Interrupt.side_effect = interrupt
    driver.statement.execute_query.side_effect = blocked
    with ThreadPoolExecutor(max_workers=1) as pool:
        running = pool.submit(cursor.execute, "SELECT 1")
        assert started.wait(5)
        cursor.cancel()
        with pytest.raises(DbtRuntimeError, match="cancelled"):
            running.result(timeout=5)
    cursor.cancel()
    driver.stub.Interrupt.assert_called_once()
    assert driver.stub.Interrupt.call_args.args[0].interrupt_type == proto.InterruptRequest.INTERRUPT_TYPE_ALL
    with pytest.raises(DbtRuntimeError, match="cancelled"):
        cursor.execute("SELECT 2")
    driver.statement.execute_query.assert_called_once_with()


def test_interrupt_failure_does_not_permit_new_statements(driver, cursor):
    driver.stub.Interrupt.side_effect = TimeoutError("unconfirmed interruption")
    with pytest.raises(DbtRuntimeError, match="interrupt"):
        cursor.cancel()
    with pytest.raises(DbtRuntimeError, match="cancelled"):
        cursor.execute("select 1")
    driver.statement.execute_query.assert_not_called()


def test_arrow_pages_preserve_duplicate_aliases_and_clear_stale_rows(driver, cursor):
    driver.statement.execute_query.return_value = stream()
    cursor.execute("select 1")
    driver.statement.set_sql_query.assert_called_once_with("select 1")
    assert [field[0] for field in cursor.description] == ["x", "x"]
    assert cursor.fetchmany(0) == []
    assert cursor.fetchone() == (1, "two")
    assert cursor.fetchmany(2) == [(2, None), (1, "two")]
    assert cursor.fetchall() == [(2, None)]
    assert cursor.fetchone() is None
    driver.statement.execute_query.side_effect = ValueError("SQL failed")
    with pytest.raises(ValueError, match="SQL failed"):
        cursor.execute("insert into orders values (1)")
    assert driver.statement.execute_query.call_count == 2
    assert cursor.description is None and cursor.fetchall() == []
    cursor.close()
    cursor.close()
    driver.dbapi.connect.return_value.close.assert_called_once_with()
    with pytest.raises(DbtRuntimeError, match="closed"):
        cursor.execute("select 2")


def test_typed_parameters_are_separate_from_sql(driver, cursor):
    driver.statement.execute_query.return_value = stream()
    cursor.execute("select %s, '%s', %s, %s, %s -- %s", ["it's %s", Decimal("3.01"), None, True])
    options = driver.statement.set_options.call_args.kwargs
    relation = proto.Plan.FromString(options["spark.query.logical_plan"]).root.sql
    assert relation.query == "select ?, '%s', ?, ?, ? -- %s"
    text, amount, missing, flag = relation.pos_arguments
    assert text.literal.string == "it's %s"
    assert amount.literal.decimal.value == "3.01"
    assert missing.literal.HasField("null")
    assert flag.literal.boolean
    driver.statement.set_sql_query.assert_not_called()
    with pytest.raises(ValueError, match="markers"):
        cursor.execute("select %s", [])
    driver.statement.execute_query.assert_called_once_with()


def dbt_manager(cursor):
    import multiprocessing

    from dbt.adapters.contracts.connection import Connection, ConnectionState
    from dbt.adapters.spark_on_k8s.connections import SparkOnK8SConnectionManager
    from dbt.adapters.spark_on_k8s.credentials import SparkOnK8SCredentials
    from spark_on_k8s_dbt.lifecycle import invocation_scope

    credentials = SparkOnK8SCredentials(schema="test", method="adbc", compute={"image": "fixture"})
    with invocation_scope(Mock()):
        manager = SparkOnK8SConnectionManager(
            SimpleNamespace(credentials=credentials), multiprocessing.get_context()
        )
    connection = Connection(type="spark_on_k8s", name="test", credentials=credentials)
    connection.state = ConnectionState.OPEN
    connection.handle = cursor
    manager.set_thread_connection(connection)
    return manager


@pytest.mark.parametrize(
    "fetch,limit,expected",
    [(False, None, 0), (False, 1, 0), (True, 1, 1), (True, 3, 3), (True, 0, 4), (True, None, 4)],
)
def test_dbt_fetch_policy_limits_retained_rows_and_releases_batches(driver, cursor, fetch, limit, expected):
    manager = dbt_manager(cursor)
    driver.statement.execute_query.side_effect = stream
    retained = []
    original = cursor.execute

    def execute(sql, bindings=None):
        original(sql, bindings)
        retained.append(cursor._table.num_rows)

    cursor.execute = execute
    _, result = manager.execute("select 1", fetch=fetch, limit=limit)
    assert retained == [expected]
    assert len(result.rows) == expected
    # Empty string columns may still allocate a single offset.
    empty = cursor._table.schema.empty_table()
    assert cursor._table.num_rows == 0
    assert cursor._table.get_total_buffer_size() <= empty.get_total_buffer_size()
    assert [field[0] for field in cursor.description] == ["x", "x"]
    if fetch:
        assert result.column_names == ("x", "x_2")
    cursor.execute("select 2")
    assert len(cursor.fetchall()) == 4


@pytest.mark.parametrize("fetch", [True, False])
def test_unused_batches_still_report_late_errors_and_reset_limits(driver, cursor, fetch):
    batch = pa.record_batch([[1, 2]], names=["id"])

    def broken():
        yield batch
        raise RuntimeError("late Spark failure")

    driver.statement.execute_query.return_value = (
        pa.RecordBatchReader.from_batches(batch.schema, broken()),
        -1,
    )
    manager = dbt_manager(cursor)
    with pytest.raises(DbtRuntimeError, match="late Spark failure"):
        manager.execute("select 1", fetch=fetch, limit=1)
    assert cursor.description is None
    driver.statement.execute_query.assert_called_once_with()
    driver.statement.execute_query.return_value = stream()
    cursor.execute("select 2")
    assert len(cursor.fetchall()) == 4


def test_consumed_arrow_chunks_are_released_without_losing_metadata(driver, cursor):
    first = pa.record_batch([[1, 2, 3]], names=["id"])
    second = pa.record_batch([[4, 5]], names=["id"])
    driver.statement.execute_query.return_value = (
        pa.RecordBatchReader.from_batches(first.schema, [first, second]),
        -1,
    )
    cursor.execute("select id")
    description = cursor.description
    assert cursor.fetchmany(3) == [(1,), (2,), (3,)]
    assert cursor._table.get_total_buffer_size() == second.get_total_buffer_size()
    assert cursor.fetchall() == [(4,), (5,)]
    assert cursor._table.get_total_buffer_size() == 0
    assert cursor.description == description


def test_fetch_policy_is_worker_local_and_restored_after_nested_calls(monkeypatch, cursor):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from dbt.adapters.spark.connections import SparkConnectionManager

    barrier = Barrier(2)
    manager = dbt_manager(cursor)

    def nested(self, sql, **kwargs):
        if sql == "inner":
            assert result_limit.get() is None
            return
        barrier.wait(timeout=5)
        before = result_limit.get()
        self.execute("inner", fetch=True)
        return before, result_limit.get()

    monkeypatch.setattr(SparkConnectionManager, "execute", nested)
    with ThreadPoolExecutor(max_workers=2) as pool:
        discarded = pool.submit(manager.execute, "outer", fetch=False)
        limited = pool.submit(manager.execute, "outer", fetch=True, limit=3)
        assert discarded.result() == (0, 0)
        assert limited.result() == (3, 3)


def test_limited_fetch_does_not_pin_discarded_large_values(driver, cursor):
    batch = pa.record_batch(
        [["a", "x" * 1_000_000], [b"b", b"y" * 1_000_000], [[1], [2, 3]]], names=["s", "b", "n"]
    )
    driver.statement.execute_query.return_value = (
        pa.RecordBatchReader.from_batches(batch.schema, [batch]),
        -1,
    )
    token = result_limit.set(1)
    try:
        cursor.execute("select s,b,n")
    finally:
        result_limit.reset(token)
    assert cursor._table.get_total_buffer_size() < 1024
    assert cursor.fetchall() == [("a", b"b", [1])]


@pytest.mark.parametrize("stage", ["verify", "execute"])
def test_adbc_deadline_discards_late_results_and_prevents_reuse(driver, monkeypatch, stage):
    from dbt.adapters.spark_on_k8s import query_timeout

    timer = Mock()
    monkeypatch.setattr(query_timeout, "Timer", timer)
    cursor = AdbcConnectionWrapper(PROFILE, expected_app_id=APP_ID, query_timeout=15)
    status = driver.stub.GetStatus.side_effect

    def expire(*args, **kwargs):
        timer.call_args.args[1]()
        return status(*args, **kwargs) if stage == "verify" else stream()

    if stage == "verify":
        driver.stub.GetStatus.side_effect = expire
    else:
        driver.statement.execute_query.side_effect = expire
    with pytest.raises(DbtRuntimeError, match="Query exceeded timeout of 15 seconds"):
        cursor.execute("INSERT INTO t VALUES (1)")
    assert driver.statement.execute_query.call_count == (0 if stage == "verify" else 1)
    assert cursor.description is None
    driver.stub.Interrupt.assert_called_once()
    with pytest.raises(DbtRuntimeError, match="cancelled"):
        cursor.execute("SELECT 1")
    driver.stub.GetStatus.side_effect = status
    cursor.close()
    driver.stub.ReleaseSession.assert_called_once()


@pytest.fixture
def gateway(driver):
    from spark_on_k8s_dbt.gateway import GatewayLease

    lease = Mock(spec=GatewayLease)
    lease.id = "843ac7cf-1a97-402e-a381-46a81aebb709"
    lease.endpoint = "sc://spark.example.org:443"
    lease.config = SimpleNamespace(ca_file=None, sql_retries=0)
    lease.channel.return_value = driver.channel
    lease.token.return_value = "synthetic-credential"
    return lease


def test_gateway_authenticates_native_and_control_calls(driver, gateway):
    import grpc

    cursor = AdbcConnectionWrapper(gateway, PARAMETERS, expected_app_id=APP_ID)
    options = driver.dbapi.connect.call_args.kwargs["db_kwargs"]
    assert options["spark.host"] == "spark.example.org"
    assert options["spark.port"] == "443"
    assert options["spark.tls"] == options["spark.validate_server_certificate"] == "true"
    assert options["spark.auth_type"] == "token"
    assert options["password"] == gateway.token.return_value
    assert options["spark.connect.call_header.x-spark-reservation"] == gateway.id
    assert options["spark.connect.release_session"] == "false"
    driver.statement.execute_query.return_value = stream()
    cursor.execute("SELECT 1")
    assert len(cursor.fetchall()) == 4
    cursor.close()
    gateway.channel.assert_called_once_with()
    grpc.insecure_channel.assert_not_called()
    driver.stub.Config.assert_called_once()
    driver.stub.ReleaseSession.assert_called_once()
    gateway.invalidate.assert_not_called()


def test_gateway_rejects_custom_ca_before_native_open(driver, gateway):
    gateway.config.ca_file = "/custom/root.pem"
    with pytest.raises(DbtRuntimeError, match="native system TLS trust"):
        AdbcConnectionWrapper(gateway, expected_app_id=APP_ID)
    driver.dbapi.connect.assert_not_called()
    gateway.invalidate.assert_called_once_with()


@pytest.mark.parametrize("event", ["rotation", "unreadable", "expired"])
def test_gateway_blocks_new_sql_but_still_closes_on_credential_or_lease_failure(driver, gateway, event):
    cursor = AdbcConnectionWrapper(gateway, expected_app_id=APP_ID)
    if event == "rotation":
        gateway.token.return_value = "changed-credential"
    elif event == "unreadable":
        gateway.token.side_effect = RuntimeError("sensitive credential path")
    else:
        gateway.require_active.side_effect = DbtRuntimeError("Lease expired")
    with pytest.raises(DbtRuntimeError) as exc:
        cursor.execute("INSERT INTO t VALUES (1)")
    assert "sensitive" not in str(exc.value)
    assert "changed-credential" not in str(exc.value)
    gateway.invalidate.assert_called_once_with()
    driver.statement.execute_query.assert_not_called()
    cursor.close()
    driver.stub.ReleaseSession.assert_called_once()


def test_rotation_during_status_check_stops_native_submission(driver, gateway):
    cursor = AdbcConnectionWrapper(gateway, expected_app_id=APP_ID)
    reply = driver.stub.GetStatus.side_effect

    def rotate(*args, **kwargs):
        gateway.token.return_value = "another-test-token"
        return reply(*args, **kwargs)

    driver.stub.GetStatus.side_effect = rotate
    with pytest.raises(DbtRuntimeError, match="credential changed"):
        cursor.execute("SELECT 1")
    gateway.invalidate.assert_called_once_with()
    driver.statement.execute_query.assert_not_called()
    cursor.close()
    driver.stub.ReleaseSession.assert_called_once()


def test_gateway_cancel_after_rotation_uses_live_control_channel(driver, gateway):
    cursor = AdbcConnectionWrapper(gateway, expected_app_id=APP_ID)
    gateway.token.return_value = "new-credential"
    cursor.cancel()
    cursor.close()
    gateway.invalidate.assert_called_once_with()
    driver.stub.Interrupt.assert_called_once()
    driver.stub.ReleaseSession.assert_called_once()


@pytest.mark.parametrize("phase", ["open", "probe", "query", "release"])
def test_gateway_failure_disables_reuse_without_exposing_credentials(driver, gateway, phase):
    failure = RuntimeError("synthetic-credential")
    if phase == "open":
        driver.dbapi.connect.side_effect = failure
    elif phase == "probe":
        driver.probe.execute.side_effect = failure
    elif phase == "query":
        driver.statement.execute_query.side_effect = failure
    else:
        driver.stub.ReleaseSession.side_effect = failure

    with pytest.raises(DbtRuntimeError) as exc:
        cursor = AdbcConnectionWrapper(gateway, expected_app_id=APP_ID)
        try:
            if phase == "query":
                cursor.execute("INSERT INTO t VALUES (1)")
        finally:
            cursor.close()
    assert "synthetic-credential" not in str(exc.value)
    gateway.invalidate.assert_called_once_with()
    if phase == "query":
        driver.statement.execute_query.assert_called_once()


def spark_error(state, condition, *, domain="org.apache.spark"):
    from google.rpc import code_pb2, error_details_pb2, status_pb2

    status = status_pb2.Status(code=code_pb2.INTERNAL, message=f"[{condition}] Spark SQL failed")
    info = error_details_pb2.ErrorInfo(domain=domain, metadata={"sqlState": state, "errorClass": condition})
    status.details.add().Pack(info)
    error = NativeError("IO: [spark] synthetic-credential")
    error.sqlstate = state
    error.details = [(b"spark.connect.grpc_status", status.SerializeToString())]
    return error


@pytest.mark.parametrize(
    ("state", "condition"),
    [
        ("42704", "SCHEMA_NOT_FOUND"),
        ("42703", "UNRESOLVED_COLUMN.WITH_SUGGESTION"),
        ("22012", "DIVIDE_BY_ZERO"),
    ],
)
def test_gateway_sql_error_allows_independent_models(driver, gateway, state, condition):
    cursor = AdbcConnectionWrapper(gateway, expected_app_id=APP_ID)
    driver.statement.execute_query.side_effect = [stream(), spark_error(state, condition), stream(), stream()]
    cursor.execute("SELECT 1")
    with pytest.raises(DbtRuntimeError) as caught:
        cursor.execute("SELECT typo FROM broken")
    assert f"[{condition}]" in caught.value.msg
    assert "synthetic-credential" not in str(caught.value)
    assert cursor.description is None and not cursor.fetchall()
    cursor.execute("SELECT 2")
    assert len(cursor.fetchall()) == 4
    cursor.close()
    # Open a new session on the same invocation reservation.
    driver.events.clear()
    second = AdbcConnectionWrapper(gateway, expected_app_id=APP_ID)
    second.execute("SELECT 3")
    assert len(second.fetchall()) == 4
    second.close()
    assert driver.statement.execute_query.call_count == 4
    assert driver.stub.ReleaseSession.call_count == 2
    gateway.invalidate.assert_not_called()


@pytest.mark.parametrize(
    "defect", ["session", "cancelled", "unavailable", "untrusted", "corrupt", "missing", "mismatch"]
)
def test_gateway_ambiguous_sql_result_still_invalidates(driver, gateway, defect):
    error = spark_error("42703", "UNRESOLVED_COLUMN.WITH_SUGGESTION")
    if defect == "session":
        error = spark_error("56K00", "CONNECT")
    elif defect == "cancelled":
        error = spark_error("HY008", "OPERATION_CANCELED")
    elif defect == "unavailable":
        error = NativeError("IO: [spark] synthetic-credential SQLSTATE: 42703")
    elif defect == "untrusted":
        error = spark_error("42703", "UNRESOLVED_COLUMN", domain="other")
    elif defect == "corrupt":
        error.details = [(b"spark.connect.grpc_status", b"malformed")]
    elif defect == "missing":
        error.details = None
    else:
        error.sqlstate = "22012"
    cursor = AdbcConnectionWrapper(gateway, expected_app_id=APP_ID)
    driver.statement.execute_query.side_effect = error
    with pytest.raises(DbtRuntimeError, match="Verify the outcome") as caught:
        cursor.execute("INSERT INTO t VALUES (1)")
    assert "synthetic-credential" not in str(caught.value)
    gateway.invalidate.assert_called_once_with()
    driver.statement.execute_query.assert_called_once_with()
    cursor.close()


def _native_unavailable():
    from google.rpc import code_pb2, status_pb2

    error = NativeError("IO: [spark] temporary")
    raw = status_pb2.Status(code=code_pb2.UNAVAILABLE, message="temporary").SerializeToString()
    error.details = [(b"spark.connect.grpc_status", raw)]
    return error


def test_gateway_adbc_preflight_and_typed_read_share_retries(driver, gateway, monkeypatch):
    import grpc
    from dbt.adapters.spark_on_k8s.sql_retry import GatewayRead

    gateway.config.sql_retries = 2
    cursor = AdbcConnectionWrapper(gateway, expected_app_id=APP_ID)
    status = driver.stub.GetStatus.side_effect
    unavailable = grpc.RpcError()
    unavailable.code = lambda: grpc.StatusCode.RESOURCE_EXHAUSTED

    def first_busy(*args, **kwargs):
        driver.stub.GetStatus.side_effect = status
        raise unavailable

    driver.stub.GetStatus.side_effect = first_busy
    delay = Mock()
    monkeypatch.setattr("dbt.adapters.spark_on_k8s.sql_retry.sleep", delay)
    driver.statement.execute_query.side_effect = [_native_unavailable(), stream()]
    cursor.execute(GatewayRead.DATABASES)
    assert len(cursor.fetchall()) == 4
    assert delay.call_count == 2 and driver.stub.GetStatus.call_count == 4
    assert driver.statement.execute_query.call_count == 2
    driver.statement.set_sql_query.assert_called_once_with("SHOW DATABASES")
    gateway.invalidate.assert_not_called()
    cursor.close()


@pytest.mark.parametrize("scenario", ["write", "text", "malformed", "unknown", "sqlstate", "partial"])
def test_gateway_adbc_refuses_unsafe_retries(driver, gateway, scenario):
    from dbt.adapters.spark_on_k8s.sql_retry import GatewayRead

    gateway.config.sql_retries = 2
    cursor = AdbcConnectionWrapper(gateway, expected_app_id=APP_ID)
    error = _native_unavailable()
    query = GatewayRead.TABLES
    if scenario == "write":
        query = "INSERT INTO t VALUES (1)"
    elif scenario == "text":
        query = "SHOW TABLES"
    elif scenario == "malformed":
        error.details = [(b"spark.connect.grpc_status", b"malformed")]
    elif scenario == "unknown":
        error.details = None
    elif scenario == "sqlstate":
        error.sqlstate = "42703"
    if scenario == "partial":
        batch = pa.record_batch([[1]], names=["id"])

        def batches():
            yield batch
            raise error

        driver.statement.execute_query.return_value = (
            pa.RecordBatchReader.from_batches(batch.schema, batches()),
            -1,
        )
    else:
        driver.statement.execute_query.side_effect = error
    with pytest.raises(DbtRuntimeError):
        cursor.execute(query)
    driver.statement.execute_query.assert_called_once()
    assert cursor.fetchall() == []
    gateway.invalidate.assert_called_once()
    cursor.close()
