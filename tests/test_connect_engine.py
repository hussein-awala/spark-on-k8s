from __future__ import annotations

import io
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import MagicMock, call, patch

import pytest
from spark_on_k8s.adbc import TableRead, stream
from spark_on_k8s.connect import ConnectClientUnavailable, ConnectError, ConnectProfile
from spark_on_k8s.connect_engine import ConnectEngine
from spark_on_k8s.connect_server import (
    ConnectServerConfig,
    ConnectServerCreateError,
    ConnectServerError,
    ConnectServerHandle,
    ConnectServerOwnershipError,
    ConnectServerTimeout,
)
from spark_on_k8s.utils.run import RunHandle


@pytest.fixture
def dbapi(monkeypatch):
    module = MagicMock()
    monkeypatch.setitem(
        sys.modules,
        "adbc_driver_manager",
        SimpleNamespace(dbapi=module, AdbcDatabase=MagicMock(), Error=OSError, AdbcStatusCode=MagicMock()),
    )
    return module


def test_private_adbc_options_and_release(dbapi, monkeypatch):
    monkeypatch.setenv("SPARK_TOKEN", "a;?secret")
    profile = ConnectProfile(endpoint="sc://spark.example:443/", token_env="SPARK_TOKEN", user_id="alice")
    with profile.adbc() as conn:
        assert conn is dbapi.connect.return_value
        conn.close.assert_not_called()
    conn.close.assert_called_once_with()
    dbapi.connect.assert_called_once_with(
        driver="spark",
        autocommit=True,
        db_kwargs={
            "spark.api": "connect",
            "spark.host": "spark.example",
            "spark.port": "443",
            "spark.tls": "true",
            "spark.auth_type": "token",
            "username": "alice",
            "spark.validate_server_certificate": "true",
            "password": "a;?secret",
        },
    )
    assert "secret" not in repr(profile)
    monkeypatch.delenv("SPARK_TOKEN")
    with pytest.raises(ConnectError, match="missing"), profile.adbc():
        pytest.fail()
    assert dbapi.connect.call_count == 1


def test_adbc_local_options_and_no_plaintext_token(dbapi):
    with ConnectProfile(endpoint="sc://[::1]", tls=False).adbc():
        options = dbapi.connect.call_args.kwargs["db_kwargs"]
        assert options == {
            "spark.api": "connect",
            "spark.host": "[::1]",
            "spark.port": "15002",
            "spark.tls": "false",
            "spark.auth_type": "none",
        }
    profile = ConnectProfile(endpoint="sc://localhost:15002", tls=False, token_env="TOKEN")
    with pytest.raises(ConnectError, match="TLS"), profile.adbc():
        pytest.fail()
    dbapi.connect.assert_called_once()


def test_adbc_failure_handling(dbapi):
    profile = ConnectProfile(endpoint="sc://spark.example")
    dbapi.connect.side_effect = RuntimeError("private")
    with pytest.raises(ConnectError, match="dbc install") as caught, profile.adbc():
        pytest.fail()
    assert "private" not in str(caught.value)
    dbapi.connect.side_effect = None
    dbapi.connect.return_value.close.side_effect = RuntimeError("private")
    with pytest.raises(ConnectError, match="release failed"), profile.adbc():
        pass
    with pytest.raises(KeyError) as original, profile.adbc():
        raise KeyError("query")
    assert "release also failed" in original.value.__notes__[0]


def handle(name):
    return ConnectServerHandle(
        run=RunHandle(namespace="test", app_id=name, driver_pod=f"{name}-driver", driver_uid=f"{name}-uid"),
        service_name=f"{name}-connect",
        service_uid=f"{name}-service",
        driver_service_uid=f"{name}-transport",
        port=15002,
    )


@pytest.fixture
def config():
    return ConnectServerConfig(
        image="spark:4.3.0",
        server_jar="local:///spark.jar",
        namespace="test",
        service_account="spark",
        max_runtime=3600,
    )


@pytest.fixture
def client():
    sdk = MagicMock()
    sdk.create_connect_server.side_effect = [handle("first"), handle("next")]
    sdk.connect_server_status.return_value = {"status": "running"}
    sdk.wait_connect_server_deleted.return_value = {"status": "absent", "remaining_resources": []}
    return sdk


@pytest.fixture
def timers(monkeypatch):
    timers = []

    def timer(seconds, callback):
        result = MagicMock(seconds=seconds, fire=callback)
        timers.append(result)
        return result

    monkeypatch.setattr("spark_on_k8s.connect_engine.Timer", timer)
    return timers


@pytest.fixture
def engine(client, config, timers):
    return ConnectEngine(client, config, idle_timeout=30, allow_insecure=True)


def test_missing_dependency_before_provisioning(client, engine):
    with patch.dict(sys.modules, {"adbc_driver_manager": None}):
        with pytest.raises(ConnectClientUnavailable, match="adbc"), engine.adbc():
            pytest.fail()
    client.create_connect_server.assert_not_called()


@pytest.mark.parametrize("timeout", [False, 0, -1, float("inf"), float("nan"), "1"])
def test_duration_validation(config, client, timeout):
    for settings in ({"idle_timeout": timeout}, {"idle_timeout": 1, "startup_timeout": timeout}):
        with pytest.raises(ValueError, match="timeout"):
            ConnectEngine(client, config, allow_insecure=True, **settings)
    client.create_connect_server.assert_not_called()


def test_trust_must_be_explicit(client, config):
    for kwargs in ({}, {"allow_insecure": "true"}, {"access": "not a context factory"}):
        with pytest.raises(ValueError, match="access"):
            ConnectEngine(client, config, idle_timeout=5, **kwargs)


def test_invalid_access_and_config_rejected_even_on_trusted_network(client, config):
    with pytest.raises(ValueError, match="context manager factory"):
        ConnectEngine(client, config, idle_timeout=5, allow_insecure=True, access="tunnel")
    with pytest.raises(ValueError, match="ConnectServerConfig"):
        ConnectEngine(client, {"max_runtime": 3600}, idle_timeout=5, allow_insecure=True)
    client.create_connect_server.assert_not_called()


def test_concurrent_first_use_and_draining(engine, client, timers, config):
    assert engine.handle is None
    client.create_connect_server.assert_not_called()
    config.spark_conf["spark.test"] = "changed"
    entered = Barrier(4, timeout=10)

    def borrow():
        with engine.lease() as profile:
            entered.wait()
            assert not timers
            entered.wait()
            return profile.endpoint

    with ThreadPoolExecutor(max_workers=3) as executor:
        futures = [executor.submit(borrow) for _ in range(3)]
        entered.wait()
        with pytest.raises(ConnectServerError, match="active"):
            engine.close()
        entered.wait()
        assert {f.result() for f in futures} == {handle("first").endpoint}
    client.create_connect_server.assert_called_once()
    assert client.create_connect_server.call_args.args[0].spark_conf == {}
    assert len(timers) == 1 and timers[0].seconds == 30
    assert timers[0].daemon
    timers[0].start.assert_called_once()
    engine.close()
    engine.close()
    timers[0].fire()
    client.delete_connect_server.assert_called_once_with(handle("first"))
    with pytest.raises(ConnectServerError, match="closed"), engine.lease():
        pytest.fail()


def test_idle_retirement_stale_callbacks_and_restart(client, engine, timers, dbapi):
    dbapi.connect.return_value.cursor.return_value.__enter__.return_value.fetchall.return_value = [
        ("spark.app.id", "first")
    ]
    with engine.adbc() as conn:
        assert engine.handle == handle("first")
        assert conn is dbapi.connect.return_value
        conn.close.side_effect = lambda: client.delete_connect_server.assert_not_called()
    conn.close.assert_called_once()
    with engine.lease() as profile:
        assert profile.allow_insecure and not profile.tls
        timers[0].cancel.assert_called_once()
        timers[0].fire()
    timers[0].fire()  # A newer idle period has started.
    client.delete_connect_server.assert_not_called()
    client.wait_connect_server_ready.assert_called_once()
    assert client.wait_connect_server_ready.call_args.kwargs["probe_method"] == "adbc"
    timers[1].fire()
    assert engine.handle is None
    client.delete_connect_server.assert_called_once_with(handle("first"))
    with engine, engine.lease():
        assert engine.handle == handle("next")
        timers[1].fire()
        assert engine.handle == handle("next")
    assert client.delete_connect_server.call_count == 2


def test_new_tunnel_reverified_and_released_before_timer(client, config, timers):
    @contextmanager
    def tunnel(server):
        assert server == handle("first")
        before = len(timers)
        try:
            yield ConnectProfile(endpoint=f"sc://localhost:{15002 + before}", tls=False)
        finally:
            assert len(timers) == before

    with ConnectEngine(client, config, access=tunnel, idle_timeout=30, startup_timeout=45) as engine:
        with engine.lease() as first:
            client.wait_connect_server_ready.assert_called_once_with(
                handle("first"), profile=first, timeout=45, probe_method="pyspark"
            )
        with engine.lease() as second:
            assert first != second
            assert client.wait_connect_server_ready.call_count == 2


def test_timeout_retains_receipt_and_retries_same_server(engine, client, timers):
    client.wait_connect_server_ready.side_effect = [ConnectServerTimeout(handle("first")), {}]
    with pytest.raises(ConnectServerTimeout), engine.lease():
        pytest.fail()
    assert engine.handle == handle("first")
    client.delete_connect_server.assert_not_called()
    with engine, engine.lease():
        timers[0].fire()
        assert engine.handle == handle("first")
    client.create_connect_server.assert_called_once()
    assert client.wait_connect_server_ready.call_count == 2


def test_starting_status_invalidates_cached_readiness_until_rechecked(client, engine):
    client.connect_server_status.side_effect = [{"status": "starting"}, {"status": "running"}]
    client.wait_connect_server_ready.side_effect = [{}, ConnectServerTimeout(handle("first")), {}]
    with engine.lease():
        pass
    with pytest.raises(ConnectServerTimeout), engine.lease():
        pytest.fail()
    with engine, engine.lease():
        assert engine.handle == handle("first")
        assert client.wait_connect_server_ready.call_count == 3
    client.create_connect_server.assert_called_once()


@pytest.mark.parametrize("interrupted", [False, True])
def test_uncertain_create_stops_automatic_resubmission(client, engine, interrupted):
    error = (
        KeyboardInterrupt() if interrupted else ConnectServerCreateError("uncertain", run=handle("first").run)
    )
    client.create_connect_server.side_effect = error
    with pytest.raises(type(error)) as failure, engine.lease():
        pytest.fail()
    assert failure.value is error
    if not interrupted:
        assert failure.value.run == handle("first").run
    with pytest.raises(ConnectServerError, match="closed"), engine.lease():
        pytest.fail()
    client.create_connect_server.assert_called_once()
    client.delete_connect_server.assert_not_called()


@pytest.mark.parametrize("status", ["unknown", ConnectServerOwnershipError("UID changed"), TimeoutError()])
def test_uncertain_state_does_not_replace(client, engine, status):
    with engine.lease():
        pass
    if isinstance(status, str):
        client.connect_server_status.return_value = {"status": status}
    else:
        client.connect_server_status.side_effect = status
    with pytest.raises((ConnectServerError, TimeoutError)), engine.lease():
        pytest.fail()
    assert engine.handle == handle("first")
    client.create_connect_server.assert_called_once()
    client.delete_connect_server.assert_not_called()


def test_dead_driver_replaced_only_without_leases(client, engine):
    with engine.lease():
        client.connect_server_status.return_value = {"status": "terminated"}
        with pytest.raises(ConnectServerError, match="unavailable"), engine.lease():
            pytest.fail()
        client.delete_connect_server.assert_not_called()
    with engine, engine.lease():
        assert engine.handle == handle("next")
        client.delete_connect_server.assert_called_once_with(handle("first"))


def test_background_failure_preserves_receipt_and_blocks_reuse(client, engine, timers, caplog):
    with engine.lease():
        pass
    client.delete_connect_server.side_effect = [ConnectServerOwnershipError("private"), {}]
    timers[0].fire()
    assert "private" not in caplog.text and "retry close" in caplog.text
    assert engine.handle == handle("first")
    with pytest.raises(ConnectServerError, match="closed"), engine.lease():
        pytest.fail()
    engine.close()
    assert engine.handle is None
    assert client.delete_connect_server.call_count == 2


def test_application_error_survives_cleanup_failure(engine, client):
    client.delete_connect_server.side_effect = TimeoutError()
    with pytest.raises(KeyError) as original, engine, engine.lease():
        raise KeyError("query")
    assert "cleanup also failed" in original.value.__notes__[0]
    assert engine.handle == handle("first")


def test_clean_exit_reports_deletion_timeout_and_keeps_receipt_for_retry(engine, client):
    client.wait_connect_server_deleted.side_effect = [
        TimeoutError("still deleting"),
        {"status": "absent", "remaining_resources": []},
    ]
    with pytest.raises(TimeoutError, match="still deleting"), engine, engine.lease():
        pass
    assert engine.handle == handle("first")
    engine.close()
    assert client.wait_connect_server_deleted.call_args_list == [call(handle("first"))] * 2
    assert engine.handle is None


def test_missing_native_driver_before_provisioning(client, engine, dbapi):
    database = sys.modules["adbc_driver_manager"].AdbcDatabase
    database.side_effect = RuntimeError("private")
    with pytest.raises(ConnectClientUnavailable, match="dbc install") as caught, engine.adbc():
        pytest.fail()
    assert "private" not in str(caught.value)
    assert database.call_args.kwargs["spark.auth_type"] == "none"
    dbapi.connect.assert_not_called()
    client.create_connect_server.assert_not_called()


def test_adbc_probe_is_bounded_and_opt_in():
    profile = ConnectProfile(endpoint="sc://localhost", tls=False)
    with patch("spark_on_k8s.connect.subprocess.run") as run:
        with pytest.raises(ConnectError, match="method"):
            profile.probe(method="unknown")
        run.assert_not_called()
        run.return_value.returncode = 0
        run.return_value.stdout = json.dumps({"schema_version": 1, "status": "ok", "spark_version": "4.3.0"})
        result = profile.probe(method="adbc", timeout=3)
        assert not result["warnings"] and result["client_version"] is None
        assert run.call_args.kwargs["timeout"] == 3
        assert json.loads(run.call_args.kwargs["input"])["probe_method"] == "adbc"


@pytest.mark.parametrize(
    ("identity", "result", "success"),
    [
        ("expected", [(1, "4.3.0 build-id")], True),
        ("other", [(1, "4.3.0")], False),
        ("expected", [(0, "4.3.0")], False),
        ("expected", [(1, "  ")], False),
        ("expected", RuntimeError("private"), False),
        ("expected", [], False),
    ],
)
def test_adbc_probe_worker_checks_identity_first(dbapi, monkeypatch, capsys, identity, result, success):
    from spark_on_k8s.connect import _probe_worker

    request = {
        "endpoint": "sc://localhost",
        "tls": False,
        "probe_method": "adbc",
        "expected_app_id": "expected",
    }
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(request)))
    connection = dbapi.connect.return_value
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchall.side_effect = [[("spark.app.id", identity)], result]
    with (
        patch.object(ConnectProfile, "session") as session,
        patch("spark_on_k8s.connect._client_version") as version,
    ):
        assert _probe_worker() == (0 if success else 1)
        session.assert_not_called()
        version.assert_not_called()
    payload = json.loads(capsys.readouterr().out)
    connection.close.assert_called_once_with()
    assert cursor.execute.call_args_list[0].args == ("SET spark.app.id",)
    if success:
        assert payload["app_id"] == "expected" and payload["spark_version"] == "4.3.0"
        assert payload["client_version"] is None
    else:
        assert payload["status"] == "error" and "private" not in payload["error"]
        if identity != "expected":
            cursor.execute.assert_called_once()
            assert "expected Spark application" in payload["error"]


@pytest.mark.parametrize("cleanup_fails", [False, True])
def test_timer_failure_retires_driver_and_keeps_query_error(engine, client, caplog, cleanup_fails):
    if cleanup_fails:
        client.delete_connect_server.side_effect = [TimeoutError("private"), None]
    with patch("spark_on_k8s.connect_engine.Timer") as timer:
        timer.return_value.start.side_effect = RuntimeError("cannot start thread")
        with pytest.raises(KeyError, match="query"), engine.lease():
            raise KeyError("query")
    client.delete_connect_server.assert_called_once_with(handle("first"))
    assert "private" not in caplog.text
    if cleanup_fails:
        assert engine.handle == handle("first")
        with pytest.raises(ConnectServerError, match="closed"), engine.lease():
            pytest.fail()
        engine.close()
        assert client.delete_connect_server.call_count == 2
    assert engine.handle is None


def test_explicit_driver_lifetime_and_single_process_owner(client, config, engine, monkeypatch):
    with pytest.raises(ValueError, match="max_runtime"):
        ConnectEngine(client, replace(config, max_runtime=None), idle_timeout=3, allow_insecure=True)
    with engine.lease():
        pass
    with monkeypatch.context() as patcher:
        patcher.setattr("spark_on_k8s.connect_engine.os.getpid", lambda: -1)
        with pytest.raises(ConnectServerError, match="another process"), engine.lease():
            pytest.fail()
        with pytest.raises(ConnectServerError, match="another process"):
            engine.close()
        client.delete_connect_server.assert_not_called()
    engine.close()


def test_incomplete_deletion_blocks_new_driver(client, engine):
    with engine.lease():
        pass
    client.connect_server_status.return_value = {"status": "missing"}
    client.wait_connect_server_deleted.return_value = {"status": "unknown"}
    with pytest.raises(ConnectServerError, match="unconfirmed"), engine.lease():
        pytest.fail()
    assert engine.handle == handle("first")
    with pytest.raises(ConnectServerError, match="closed"), engine.lease():
        pytest.fail()
    client.create_connect_server.assert_called_once()
    client.wait_connect_server_deleted.return_value = {"status": "absent", "remaining_resources": []}
    engine.close()
    assert engine.handle is None


def test_pyspark_connection_checks_actual_app(engine):
    with patch.object(ConnectProfile, "session") as session, engine, engine.session():
        session.assert_called_once_with(expected_app_id="first")


def test_wrong_application_never_yields_native_connection_or_retries(dbapi, engine):
    connection = dbapi.connect.return_value
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchall.return_value = [("spark.app.id", "replacement")]
    with (
        engine,
        pytest.raises(ConnectError, match="expected Spark application"),
        engine.stream("INSERT INTO users VALUES (1)", retries=3),
    ):
        pytest.fail()
    dbapi.connect.assert_called_once()
    cursor.execute.assert_called_once_with("SET spark.app.id")
    connection.close.assert_called_once()


def test_stream_holds_lease_and_retries_only_typed_read_before_exposing_reader(engine, dbapi, timers):
    connections = [MagicMock(), MagicMock()]
    dbapi.connect.side_effect = connections
    cursors = [item.cursor.return_value.__enter__.return_value for item in connections]
    for cursor in cursors:
        cursor.fetchall.return_value = [("spark.app.id", "first")]
    cursors[0].execute.side_effect = [None, ConnectionError()]
    source = TableRead("warehouse.daily", ("id", "amount"), limit=25)
    expected = "SELECT `id`, `amount` FROM `warehouse`.`daily` LIMIT 25"
    batches = cursors[1].fetch_record_batch.return_value
    batches.__enter__.return_value.__iter__.return_value = [1, 2]
    with patch("spark_on_k8s.adbc.time.sleep") as sleep, engine.stream(source, retries=1) as reader:
        sleep.assert_called_once_with(0.1)
        connections[0].close.assert_called_once()
        connections[1].close.assert_not_called()
        assert list(reader) == [1, 2]
        assert not timers
        with pytest.raises(ConnectServerError, match="active"):
            engine.close()
    assert len(timers) == 1
    for cursor in cursors:
        assert cursor.execute.call_args_list == [call("SET spark.app.id"), call(expected)]
    batches.__exit__.assert_called_once()
    connections[1].close.assert_called_once()
    engine.close()


def test_raw_sql_can_retry_connection_before_dispatch_only(dbapi):
    profile = ConnectProfile(endpoint="sc://localhost", tls=False)
    connection = MagicMock()
    dbapi.connect.side_effect = [TimeoutError(), connection]
    sql = "INSERT INTO items VALUES (1)"
    with patch("spark_on_k8s.adbc.time.sleep"), stream(profile, sql, retries=2):
        pass
    assert dbapi.connect.call_count == 2
    connection.cursor.return_value.__enter__.return_value.execute.assert_called_once_with(sql)


@pytest.mark.parametrize("failure", [TimeoutError("private"), RuntimeError("private")])
def test_failed_app_id_read_never_dispatches_sql_and_retries_only_transport_errors(dbapi, failure):
    profile = ConnectProfile(endpoint="sc://localhost", tls=False)
    connection = dbapi.connect.return_value
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.fetchall.side_effect = failure
    with (
        patch("spark_on_k8s.adbc.time.sleep"),
        pytest.raises(ConnectError, match="Could not read the ADBC application ID") as caught,
        stream(profile, "INSERT INTO items VALUES (1)", retries=1, expected_app_id="first"),
    ):
        pytest.fail()
    assert "private" not in str(caught.value)
    attempts = 2 if isinstance(failure, TimeoutError) else 1
    assert cursor.execute.call_args_list == [call("SET spark.app.id")] * attempts
    assert dbapi.connect.call_count == connection.close.call_count == attempts


@pytest.mark.parametrize(
    ("statement", "retries", "calls"),
    [
        ("INSERT INTO items VALUES (1)", 3, 1),
        ("SELECT * FROM items", 3, 1),
        ("SELECT side_effect() FROM items", 2, 1),
        (TableRead("items"), 0, 1),
        (TableRead("items"), 2, 3),
    ],
)
def test_dispatch_attempts_are_bounded_and_raw_sql_is_never_replayed(dbapi, statement, retries, calls):
    profile = ConnectProfile(endpoint="sc://localhost", tls=False)
    connection = dbapi.connect.return_value
    cursor = connection.cursor.return_value.__enter__.return_value
    cursor.execute.side_effect = TimeoutError("unknown result")
    with (
        patch("spark_on_k8s.adbc.time.sleep"),
        pytest.raises(TimeoutError),
        stream(profile, statement, retries=retries),
    ):
        pytest.fail()
    assert cursor.execute.call_count == connection.close.call_count == calls


def test_stream_never_replays_errors_after_reader_delivery(dbapi):
    profile = ConnectProfile(endpoint="sc://localhost", tls=False)
    cursor = dbapi.connect.return_value.cursor.return_value.__enter__.return_value
    reader = cursor.fetch_record_batch.return_value.__enter__.return_value
    reader.read_next_batch.side_effect = [1, ConnectionError()]
    with pytest.raises(ConnectionError), stream(profile, TableRead("items"), retries=3) as batches:
        assert batches.read_next_batch() == 1
        batches.read_next_batch()
    cursor.execute.assert_called_once()
    dbapi.connect.return_value.close.assert_called_once()


@pytest.mark.parametrize(
    ("statement", "retries"),
    [
        (TableRead(None), 1),
        (TableRead("items", ["id"]), 1),
        (TableRead("items; DROP TABLE products"), 1),
        (TableRead("items", ("id AS name",)), 1),
        (TableRead("items", ("x`",)), 1),
        (TableRead("items", limit=True), 1),
        (TableRead("items", limit="1; CALL fn()"), 1),
        (TableRead("items"), -1),
        ("SELECT 1", True),
        ("", 1),
    ],
)
def test_invalid_stream_options_fail_before_provisioning(client, engine, statement, retries):
    with pytest.raises(ValueError), engine.stream(statement, retries=retries):
        pytest.fail()
    client.create_connect_server.assert_not_called()
