"""Gateway SQL retry boundaries through the real dbt Connect cursor."""

from __future__ import annotations

from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import Mock

import grpc
import pytest
from dbt.adapters.spark_on_k8s import query_timeout, sql_retry
from dbt.adapters.spark_on_k8s.connect_cursor import ConnectConnectionWrapper
from dbt.adapters.spark_on_k8s.impl import SparkOnK8SAdapter
from dbt.adapters.spark_on_k8s.sql_retry import GatewayRead
from dbt_common.exceptions import DbtRuntimeError
from pyspark.errors.exceptions.connect import SparkConnectGrpcException
from pyspark.sql.connect import proto
from spark_on_k8s_dbt.gateway import GatewayConfig, GatewayLease


def transient(code=grpc.StatusCode.UNAVAILABLE):
    return SparkConnectGrpcException(message="temporary outage", grpc_status_code=code)


def status_error(code):
    error = grpc.RpcError()
    error.code = lambda: code
    return error


@pytest.fixture
def gateway_sql(monkeypatch):
    cfg = GatewayConfig("https://gateway", "sc://gateway:443", "/token", sql_retries=2)
    lease = Mock(spec=GatewayLease)
    lease.config = cfg
    status = Mock(return_value=proto.GetStatusResponse(session_id="session", server_side_session_id="server"))
    frame = SimpleNamespace(
        collect=Mock(return_value=[("db",)]),
        toLocalIterator=Mock(return_value=iter([("db",)])),
        schema=SimpleNamespace(fields=[]),
    )
    client = SimpleNamespace(_stub=SimpleNamespace(GetStatus=status), _server_session_id="server")
    session = SimpleNamespace(
        session_id="session", client=client, sql=Mock(return_value=frame), interruptAll=Mock()
    )
    lease.session.return_value = nullcontext(session)
    delay = Mock()
    monkeypatch.setattr(sql_retry, "sleep", delay)
    cursor = ConnectConnectionWrapper(lease, expected_app_id="app", query_timeout=30)
    yield SimpleNamespace(
        lease=lease, cursor=cursor, session=session, status=status, delay=delay, frame=frame
    )
    cursor.close()


@pytest.mark.parametrize("value", [-1, True, 1.5, "1", 4])
def test_sql_retries_requires_a_small_count(value):
    with pytest.raises(DbtRuntimeError, match="gateway.sql_retries"):
        GatewayConfig.parse(
            "connect",
            {
                "api_url": "https://gateway",
                "endpoint": "sc://gateway:443",
                "credential_file": "/token",
                "sql_retries": value,
            },
        )


def test_write_retries_only_preflight_checks(gateway_sql):
    gw = gateway_sql
    gw.status.side_effect = [
        status_error(grpc.StatusCode.UNAVAILABLE),
        status_error(grpc.StatusCode.RESOURCE_EXHAUSTED),
        gw.status.return_value,
    ]
    gw.cursor.execute("INSERT INTO t VALUES(%s)", [3])
    gw.session.sql.assert_called_once_with("INSERT INTO t VALUES(?)", args=[3])
    assert [call.args[0] for call in gw.delay.call_args_list] == [0.1, 0.2]
    for call in gw.status.call_args_list:
        req = call.args[0]
        assert req.session_id == "session" and req.client_observed_server_side_session_id == "server"
        assert 0 < call.kwargs["timeout"] <= 5


@pytest.mark.parametrize(
    "sql",
    [
        "INSERT INTO t VALUES(1)",
        "SHOW DATABASES",
        "SELECT dangerous()",
        "SHOW TABLES; DROP TABLE t",
        "/* safe */ SHOW TABLES",
    ],
)
def test_plain_sql_is_never_reissued(gateway_sql, sql):
    gw = gateway_sql
    gw.session.sql.side_effect = transient()
    with pytest.raises(SparkConnectGrpcException):
        gw.cursor.execute(sql)
    gw.session.sql.assert_called_once_with(sql)
    gw.delay.assert_not_called()


def test_gateway_read_available_to_dbt_and_reuses_same_session(gateway_sql):
    gw = gateway_sql
    gw.session.sql.side_effect = [transient(), gw.frame]
    connection = SimpleNamespace(credentials=SimpleNamespace(method="connect", gateway={}), handle=gw.cursor)
    manager = SimpleNamespace(
        get_thread_connection=lambda: connection, exception_handler=lambda sql: nullcontext()
    )
    adapter = SimpleNamespace(connections=manager)
    assert "gateway_read" in SparkOnK8SAdapter._available_
    assert SparkOnK8SAdapter.gateway_read(adapter, "databases") == [("db",)]
    assert gw.status.call_count == 2
    assert [call.args for call in gw.session.sql.call_args_list] == [("SHOW DATABASES",)] * 2
    assert gw.lease.session.call_count == 1
    with pytest.raises(DbtRuntimeError, match="gateway_read"):
        SparkOnK8SAdapter.gateway_read(adapter, "tables; delete from t")
    connection.credentials.method = "thrift"
    with pytest.raises(DbtRuntimeError, match="gateway_read"):
        SparkOnK8SAdapter.gateway_read(adapter, "tables")
    assert gw.session.sql.call_count == 2


def test_preflight_and_read_share_one_budget(gateway_sql):
    gw = gateway_sql
    gw.status.side_effect = [
        status_error(grpc.StatusCode.UNAVAILABLE),
        gw.status.return_value,
        gw.status.return_value,
    ]
    gw.session.sql.side_effect = transient()
    with pytest.raises(SparkConnectGrpcException):
        gw.cursor.execute(GatewayRead.VIEWS)
    assert gw.status.call_count == 3 and gw.session.sql.call_count == 2


@pytest.mark.parametrize(
    "code",
    [
        grpc.StatusCode.DEADLINE_EXCEEDED,
        grpc.StatusCode.UNAUTHENTICATED,
        grpc.StatusCode.CANCELLED,
        grpc.StatusCode.INTERNAL,
    ],
)
def test_non_transient_status_never_retries(gateway_sql, code):
    gw = gateway_sql
    gw.status.side_effect = status_error(code)
    with pytest.raises(DbtRuntimeError, match="preflight"):
        gw.cursor.execute(GatewayRead.CATALOGS)
    gw.status.assert_called_once()
    gw.session.sql.assert_not_called()
    gw.status.side_effect = None
    gw.session.sql.side_effect = transient(code)
    with pytest.raises(SparkConnectGrpcException):
        gw.cursor.execute(GatewayRead.TABLES)
    gw.session.sql.assert_called_once()
    gw.delay.assert_not_called()


def test_mismatched_server_id_on_retry_stops_read(gateway_sql):
    gw = gateway_sql
    gw.status.side_effect = [
        gw.status.return_value,
        proto.GetStatusResponse(session_id="session", server_side_session_id="other"),
    ]
    gw.session.sql.side_effect = transient()
    with pytest.raises(DbtRuntimeError, match="identity mismatch"):
        gw.cursor.execute(GatewayRead.CATALOGS)
    gw.session.sql.assert_called_once()
    gw.lease.invalidate.assert_called_once()


def test_cancellation_between_attempts_stops_sql(gateway_sql):
    gw = gateway_sql
    gw.session.sql.side_effect = transient()
    gw.delay.side_effect = lambda seconds: gw.cursor.cancel()
    with pytest.raises(RuntimeError, match="cancelled"):
        gw.cursor.execute(GatewayRead.TABLES)
    gw.status.assert_called_once()
    gw.session.sql.assert_called_once()


def test_late_timer_never_gives_a_new_retry_deadline(gateway_sql, monkeypatch):
    gw = gateway_sql
    monotonic = Mock(return_value=100)
    monkeypatch.setattr(query_timeout, "monotonic", monotonic)
    monkeypatch.setattr(sql_retry, "monotonic", monotonic)
    gw.session.sql.side_effect = transient()
    gw.delay.side_effect = lambda seconds: setattr(monotonic, "return_value", 130)
    with pytest.raises(DbtRuntimeError, match="Query exceeded timeout"):
        gw.cursor.execute(GatewayRead.DATABASES)
    gw.status.assert_called_once()
    gw.session.sql.assert_called_once()
    gw.session.interruptAll.assert_called_once()


def test_partial_results_never_reissue_even_typed_metadata(gateway_sql):
    gw = gateway_sql

    def rows():
        yield ("one",)
        raise transient()

    gw.frame.collect.side_effect = lambda: list(rows())
    gw.frame.toLocalIterator.side_effect = rows
    with pytest.raises(SparkConnectGrpcException):
        gw.cursor.execute(GatewayRead.TABLES)
    gw.session.sql.assert_called_once()
    gw.delay.assert_not_called()
    assert gw.cursor.fetchall() == []


def test_default_gateway_never_retries_or_adds_a_probe(gateway_sql):
    gw = gateway_sql
    gw.lease.config = GatewayConfig("https://gateway", "sc://gateway:443", "/token")
    cursor = ConnectConnectionWrapper(gw.lease, expected_app_id="app")
    gw.session.sql.side_effect = transient()
    with pytest.raises(SparkConnectGrpcException):
        cursor.execute(GatewayRead.TABLES)
    cursor.close()
    gw.session.sql.assert_called_once()
    gw.status.assert_not_called()


def test_spark_condition_disallows_transient_read_retry(gateway_sql):
    gw = gateway_sql
    gw.session.sql.side_effect = SparkConnectGrpcException(
        message="invalid session",
        grpc_status_code=grpc.StatusCode.UNAVAILABLE,
        errorClass="INVALID_HANDLE.SESSION_CHANGED",
    )
    with pytest.raises(SparkConnectGrpcException):
        gw.cursor.execute(GatewayRead.VIEWS)
    gw.session.sql.assert_called_once()
    gw.delay.assert_not_called()
