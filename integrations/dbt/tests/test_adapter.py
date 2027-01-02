from __future__ import annotations

import multiprocessing
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from dbt.adapters.contracts.connection import Connection, ConnectionState, LazyHandle
from dbt.adapters.spark import SparkAdapter
from dbt.adapters.spark_on_k8s import Plugin
from dbt.adapters.spark_on_k8s.connections import ManagedPyhiveConnectionWrapper, SparkOnK8SConnectionManager
from dbt.adapters.spark_on_k8s.credentials import SparkOnK8SCredentials
from dbt.adapters.spark_on_k8s.impl import SparkOnK8SAdapter
from dbt_common.exceptions import DbtRuntimeError
from spark_on_k8s_dbt.lifecycle import Endpoint, invocation_scope


def credentials(**overrides):
    return SparkOnK8SCredentials(schema="analytics", compute={"image": "fixture"}, **overrides)


def manager(creds, owner):
    with invocation_scope(owner):
        return SparkOnK8SConnectionManager(SimpleNamespace(credentials=creds), multiprocessing.get_context())


def connection(creds, name="model"):
    return Connection(type="spark_on_k8s", name=name, credentials=creds)


def owner_mock():
    owner = Mock()
    owner.cancelled = False  # No interrupt has reached the invocation owner.
    return owner


@pytest.mark.parametrize("method", ["connect", "adbc"])
def test_profile_deserialization_and_spark_parent_plugin(method):
    creds = SparkOnK8SCredentials.from_dict(
        {"schema": "analytics", "method": method, "compute": {"image": "test"}}
    )
    assert creds.type == "spark_on_k8s"
    assert creds.host == "managed"
    assert creds.port == 0
    assert creds.query_retries == 0
    assert creds.server_side_parameters["spark.sql.ansi.enabled"] == "false"
    assert creds._connection_keys() == ("method", "schema", "user")
    assert Plugin.dependencies == ["spark"]
    assert issubclass(SparkOnK8SAdapter, SparkAdapter)
    assert SparkOnK8SAdapter.type() == "spark_on_k8s"


@pytest.mark.parametrize(
    "values, message",
    [
        ({"method": "session"}, "only method"),
        ({"method": "connect", "query_timeout": 0}, "query_timeout"),
        ({"method": "adbc", "query_timeout": -1}, "query_timeout"),
        ({"connect_retries": True}, "connect_retries"),
        ({"connect_timeout": None}, "connect_timeout"),
        ({"poll_interval": 0.5}, "poll_interval"),
        ({"query_retries": 1}, "must be 0"),
        ({"host": "external"}, "Do not set host"),
        ({"port": 10000}, "Do not set host"),
        ({"auth": "KERBEROS"}, "auth: NONE"),
        ({"token": "secret"}, "auth: NONE"),
        ({"password": "secret"}, "auth: NONE"),
        ({"use_ssl": True}, "auth: NONE"),
    ],
)
def test_invalid_profile_settings_fail_early(values, message):
    with pytest.raises(DbtRuntimeError, match=message):
        credentials(**values)


@pytest.mark.parametrize("schema", [None, "", "  "])
def test_schema_is_required(schema):
    with pytest.raises(DbtRuntimeError, match="non-empty schema"):
        SparkOnK8SCredentials(schema=schema, compute={"image": "test"})


@pytest.mark.parametrize("compute", [None, {}, []])
def test_compute_mapping_is_required(compute):
    with pytest.raises(DbtRuntimeError, match="compute mapping"):
        SparkOnK8SCredentials(schema="test", compute=compute)


def test_plain_dbt_cannot_bypass_invocation_owner():
    with pytest.raises(DbtRuntimeError, match="spark-on-k8s-dbt run"):
        SparkOnK8SConnectionManager(SimpleNamespace(credentials=credentials()), multiprocessing.get_context())


@pytest.mark.parametrize(
    "method,wrapper_name", [("connect", "ConnectConnectionWrapper"), ("adbc", "AdbcConnectionWrapper")]
)
def test_connect_open_is_lazy_and_captures_owner_before_worker_threads(monkeypatch, method, wrapper_name):
    profile = credentials(method=method, query_timeout=30)
    owner = owner_mock()
    owner.ensure_endpoint.return_value = Endpoint("localhost", 1234, Mock(), "dbt-app")
    wrapper = Mock()
    constructor = Mock(return_value=wrapper)
    monkeypatch.setattr(f"dbt.adapters.spark_on_k8s.connections.{wrapper_name}", constructor)
    connections = manager(profile, owner)
    owner.ensure_endpoint.assert_not_called()
    conn = connection(profile)
    connections.open(conn)
    assert conn.state == ConnectionState.OPEN
    assert conn.handle is wrapper
    assert connections.open(conn) is conn
    owner.ensure_endpoint.assert_called_once_with(method, profile.compute)
    constructor.assert_called_once_with(
        owner.ensure_endpoint.return_value.connect_profile,
        profile.server_side_parameters,
        expected_app_id="dbt-app",
        query_timeout=30,
    )
    connections.set_thread_connection(conn)
    connections.cleanup_all()
    wrapper.close.assert_called_once_with()
    owner.close.assert_not_called()
    # dbt docs generate does more work after its compilation task closes clients.
    second = connection(profile, "catalog")
    connections.open(second)
    assert owner.ensure_endpoint.call_count == 2
    assert second.state == ConnectionState.OPEN


def test_thrift_endpoint_does_not_mutate_shared_credentials(monkeypatch):
    profile = credentials()
    owner = owner_mock()
    owner.ensure_endpoint.return_value = Endpoint("127.0.0.1", 34123)
    raw = Mock()

    def spark_open(creds):
        assert creds.host == "127.0.0.1"
        assert creds.port == 34123
        return ManagedPyhiveConnectionWrapper(raw, query_retries=0)

    monkeypatch.setattr("dbt.adapters.spark_on_k8s.connections.open_thrift_connection", spark_open)
    connections = manager(profile, owner)
    first, second = connection(profile), connection(profile, "other-thread")
    connections.open(first)
    connections.open(second)
    assert profile.host == "managed" and profile.port == 0
    assert first.credentials is not profile and first.credentials is not second.credentials
    assert isinstance(first.handle, ManagedPyhiveConnectionWrapper)
    assert first.handle.query_retries == 0
    first.credentials.compute["image"] = "changed"
    assert profile.compute == {"image": "fixture"}


def test_failed_open_sets_failure_state(monkeypatch):
    owner = owner_mock()
    owner.ensure_endpoint.return_value = Endpoint("localhost", 1234, Mock(), "dbt-app")
    monkeypatch.setattr(
        "dbt.adapters.spark_on_k8s.connections.ConnectConnectionWrapper",
        Mock(side_effect=ValueError("failed")),
    )
    profile = credentials(method="connect")
    conn = connection(profile)
    with pytest.raises(ValueError, match="failed"):
        manager(profile, owner).open(conn)
    assert conn.state == ConnectionState.FAIL


def test_pyhive_wrapper_preserves_numeric_precision_and_fetch_limit():
    raw = Mock()
    wrapper = ManagedPyhiveConnectionWrapper(raw)
    cursor = wrapper.cursor()
    large = 2**60 + 1
    amount = Decimal("123456789012345678.123456")
    timestamp = datetime(2026, 1, 2, 3, 4, 5, 123456)
    assert wrapper._fix_binding(large) == large
    assert wrapper._fix_binding(amount) == "123456789012345678.123456"
    assert wrapper._fix_binding(timestamp) is timestamp
    assert wrapper._fix_binding(None) is None
    cursor.fetchmany(2)
    raw.cursor.return_value.fetchmany.assert_called_once_with(2)
    cursor.fetchone()
    raw.cursor.return_value.fetchone.assert_called_once_with()


@pytest.mark.parametrize(
    "names, expected",
    [
        (["id", "id", "id_2"], ("id", "id_3", "id_2")),
        (["id", "id_2", "id"], ("id", "id_2", "id_3")),
        (["id", "id", "id_2", "id", "id_3"], ("id", "id_4", "id_2", "id_5", "id_3")),
        (["id", "id"], ("id", "id_2")),
    ],
)
def test_result_columns_preserve_explicit_aliases_and_all_values(names, expected):
    cursor = Mock()
    cursor.description = [(name,) for name in names]
    values = tuple(range(1, len(names) + 1))
    cursor.fetchall.return_value = [values]
    result = SparkOnK8SConnectionManager.get_result_from_cursor(cursor, limit=None)
    assert result.rows[0].values() == values
    assert result.column_names == expected


def test_limited_fetch_keeps_result_aliases_when_cursor_is_exhausted():
    cursor = Mock()
    cursor.description = [("id",), ("id",), ("id_2",)]
    cursor.fetchmany.side_effect = [[(1, 2, 3)], []]
    first = SparkOnK8SConnectionManager.get_result_from_cursor(cursor, limit=1)
    last = SparkOnK8SConnectionManager.get_result_from_cursor(cursor, limit=1)
    assert first.column_names == last.column_names == ("id", "id_3", "id_2")
    assert first.rows[0].values() == (1, 2, 3)
    assert not last.rows
    assert cursor.description == [("id",), ("id",), ("id_2",)]


def test_python_models_are_explicitly_rejected():
    adapter = SparkOnK8SAdapter.__new__(SparkOnK8SAdapter)
    with pytest.raises(DbtRuntimeError, match="SQL models only"):
        adapter.submit_python_job({"config": {}}, "def model(): pass")
    assert adapter.python_submission_helpers == {}


def test_cleanup_does_not_resolve_failed_lazy_connection_again():
    owner = owner_mock()
    owner.ensure_endpoint.side_effect = RuntimeError("startup failed")
    profile = credentials(method="connect")
    connections = manager(profile, owner)
    conn = connection(profile)
    conn.handle = LazyHandle(connections.open)
    connections.set_thread_connection(conn)
    with pytest.raises(RuntimeError, match="startup failed"):
        _ = conn.handle
    connections.cleanup_all()
    owner.ensure_endpoint.assert_called_once_with("connect", profile.compute)
    assert conn.state == ConnectionState.CLOSED


def test_cancel_does_not_resolve_unused_lazy_connections():
    owner = owner_mock()
    profile = credentials(method="connect")
    connections = manager(profile, owner)
    conn = connection(profile, "unused-worker")
    conn.handle = LazyHandle(connections.open)
    connections.thread_connections[(9999, 9999)] = conn
    assert connections.cancel_open() == ["unused-worker"]
    owner.ensure_endpoint.assert_not_called()
    connections.cleanup_all()
    owner.ensure_endpoint.assert_not_called()


def test_cancel_during_startup_prevents_opening_the_ready_endpoint(monkeypatch):
    owner = owner_mock()
    profile = credentials(method="connect")
    connections = manager(profile, owner)
    endpoint = Endpoint("localhost", 1234, Mock(), "dbt-app")

    def ensure_endpoint(method, compute):
        connections.cancel_open()
        return endpoint

    owner.ensure_endpoint.side_effect = ensure_endpoint
    constructor = Mock()
    monkeypatch.setattr("dbt.adapters.spark_on_k8s.connections.ConnectConnectionWrapper", constructor)
    with pytest.raises(DbtRuntimeError, match="invocation was cancelled"):
        connections.open(connection(profile))
    constructor.assert_not_called()
    # dbt also cancels for --fail-fast and then opens a connection for on-run-end
    # hooks. Only an open already in progress is stopped; a new one may proceed.
    owner.ensure_endpoint.side_effect = None
    owner.ensure_endpoint.return_value = endpoint
    later = connection(profile, "on-run-end")
    connections.open(later)
    assert later.state == ConnectionState.OPEN
    constructor.assert_called_once_with(
        endpoint.connect_profile,
        profile.server_side_parameters,
        expected_app_id="dbt-app",
        query_timeout=None,
    )


def test_interrupt_prevents_every_later_open_without_using_the_endpoint(monkeypatch):
    owner = owner_mock()
    owner.ensure_endpoint.return_value = Endpoint("localhost", 1234, Mock(), "dbt-app")
    profile = credentials(method="connect")
    connections = manager(profile, owner)
    constructor = Mock()
    monkeypatch.setattr("dbt.adapters.spark_on_k8s.connections.ConnectConnectionWrapper", constructor)
    owner.cancelled = True  # Ctrl-C/SIGTERM reached the invocation owner.
    conn = connection(profile, "after-interrupt")
    with pytest.raises(DbtRuntimeError, match="invocation was cancelled"):
        connections.open(conn)
    assert conn.state == ConnectionState.FAIL
    owner.ensure_endpoint.assert_not_called()
    constructor.assert_not_called()


def test_interrupt_while_reusing_a_ready_endpoint_prevents_the_open(monkeypatch):
    owner = owner_mock()
    profile = credentials(method="connect")
    connections = manager(profile, owner)

    def ensure_endpoint(method, compute):
        owner.cancelled = True
        return Endpoint("localhost", 1234, Mock(), "dbt-app")

    owner.ensure_endpoint.side_effect = ensure_endpoint
    constructor = Mock()
    monkeypatch.setattr("dbt.adapters.spark_on_k8s.connections.ConnectConnectionWrapper", constructor)
    with pytest.raises(DbtRuntimeError, match="invocation was cancelled"):
        connections.open(connection(profile))
    constructor.assert_not_called()


def test_cancel_while_the_session_opens_closes_it_unused(monkeypatch):
    owner = owner_mock()
    owner.ensure_endpoint.return_value = Endpoint("localhost", 1234, Mock(), "dbt-app")
    profile = credentials(method="connect")
    connections = manager(profile, owner)
    wrapper = Mock()

    def opening_session(*args, **kwargs):
        # cancel_open scans while this connection is still INIT, so it cannot
        # cancel the handle itself; the open must not publish it afterwards.
        connections.cancel_open()
        return wrapper

    monkeypatch.setattr(
        "dbt.adapters.spark_on_k8s.connections.ConnectConnectionWrapper", Mock(side_effect=opening_session)
    )
    conn = connection(profile)
    with pytest.raises(DbtRuntimeError, match="invocation was cancelled"):
        connections.open(conn)
    wrapper.close.assert_called_once_with()
    assert conn.state == ConnectionState.FAIL


def test_cancel_failure_on_one_connection_still_cancels_the_others():
    owner = owner_mock()
    profile = credentials(method="connect")
    connections = manager(profile, owner)
    stalled, running = connection(profile, "stalled-worker"), connection(profile, "running-worker")
    stalled.state, stalled.handle = ConnectionState.OPEN, Mock()
    stalled.handle.cancel.side_effect = DbtRuntimeError("Timed out acquiring the managed Thrift RPC lock")
    running.state, running.handle = ConnectionState.OPEN, Mock()
    connections.thread_connections[(9999, 1)] = stalled
    connections.thread_connections[(9999, 2)] = running
    # dbt must still log the cancelled names, join its workers and run cleanup.
    assert connections.cancel_open() == ["stalled-worker", "running-worker"]
    stalled.handle.cancel.assert_called_once_with()
    running.handle.cancel.assert_called_once_with()


def test_fail_fast_still_runs_on_run_end_hooks(tmp_path, monkeypatch):
    from dbt.cli.main import dbtRunner

    executed = []

    class Session:
        description = None

        def __init__(self, profile, parameters, *, expected_app_id, query_timeout):
            assert expected_app_id == "dbt-app"
            self.rows = []

        def cursor(self):
            return self

        def execute(self, sql, bindings=None):
            executed.append(sql)
            if "fail_me" in sql and "create" in sql.lower():
                raise RuntimeError("model failed on purpose")
            self.description = [("x", "string", None, None, None, None, True)]

        def fetchall(self):
            return self.rows

        def fetchmany(self, size):
            return self.rows[:size]

        def cancel(self):
            pass

        def close(self):
            pass

        def rollback(self):
            pass

    monkeypatch.setattr("dbt.adapters.spark_on_k8s.connections.ConnectConnectionWrapper", Session)
    (tmp_path / "models").mkdir()
    (tmp_path / "dbt_project.yml").write_text(
        "name: fail_fast\nversion: 1.0.0\nconfig-version: 2\nprofile: fail_fast\n"
        "on-run-end:\n  - \"select 'on_run_end_hook_ran'\"\n"
    )
    (tmp_path / "profiles.yml").write_text(
        "fail_fast:\n  target: local\n  outputs:\n    local:\n"
        "      type: spark_on_k8s\n      method: connect\n      schema: example\n"
        "      compute: {image: fixture}\n      threads: 1\n"
    )
    (tmp_path / "models" / "fail_me.sql").write_text("{{ config(materialized='view') }}\nselect 1 as id\n")
    owner = owner_mock()
    owner.ensure_endpoint.return_value = Endpoint("localhost", 1234, Mock(), "dbt-app")
    with invocation_scope(owner):
        result = dbtRunner().invoke(
            [
                "run",
                "--fail-fast",
                "--project-dir",
                str(tmp_path),
                "--profiles-dir",
                str(tmp_path),
                "--log-path",
                str(tmp_path / "logs"),
                "--target-path",
                str(tmp_path / "target"),
                "--no-partial-parse",
                "--no-send-anonymous-usage-stats",
            ]
        )
    assert not result.success and result.exception is None
    assert any("on_run_end_hook_ran" in sql for sql in executed)
    statuses = {item.node.unique_id: str(item.status) for item in result.result.results}
    assert statuses == {
        "model.fail_fast.fail_me": "error",
        "operation.fail_fast.fail_fast-on-run-end-0": "success",
    }
    owner.close.assert_not_called()


def run_clustered_models(tmp_path, monkeypatch, materialization, settings):
    from dbt.cli.main import dbtRunner

    owner = owner_mock()
    owner.ensure_endpoint.return_value = Endpoint("localhost", 1234, Mock(), "dbt-app")
    session = Mock()
    session.cursor.return_value = session
    session.description = None
    monkeypatch.setattr(
        "dbt.adapters.spark_on_k8s.connections.ConnectConnectionWrapper", Mock(return_value=session)
    )

    def existing_table(adapter, database, schema, identifier):
        return adapter.Relation.create(schema=schema, identifier=identifier, type="table")

    monkeypatch.setattr(SparkOnK8SAdapter, "get_relation", existing_table)
    (tmp_path / "models").mkdir()
    (tmp_path / "dbt_project.yml").write_text("name: bucket_test\nversion: 1.0.0\nprofile: bucket_test\n")
    (tmp_path / "profiles.yml").write_text(
        "bucket_test:\n  target: dev\n  outputs:\n    dev:\n"
        "      type: spark_on_k8s\n      method: connect\n      schema: analytics\n"
        "      compute: {image: fixture}\n      threads: 1\n"
    )
    # Exercise multiple independent models in one real dbt invocation.
    for index, (columns, buckets) in enumerate(settings):
        (tmp_path / f"models/orders_{index}.sql").write_text(
            "{{ config("
            f"materialized={materialization!r}, clustered_by={columns!r}, buckets={buckets!r}, "
            "pre_hook='select 77') }}\nselect 1 as id, 2 as amount\n"
        )
    with invocation_scope(owner):
        result = dbtRunner().invoke(
            [
                "run",
                "--project-dir",
                str(tmp_path),
                "--profiles-dir",
                str(tmp_path),
                "--no-partial-parse",
                "--no-send-anonymous-usage-stats",
                "--quiet",
                "--full-refresh",
            ]
        )
    assert result.exception is None, result.exception
    assert len(result.result.results) == len(settings)
    sql = "\n".join(" ".join(call.args[0].lower().split()) for call in session.execute.call_args_list)
    return result, sql


@pytest.mark.parametrize("materialization", ["table", "incremental"])
@pytest.mark.parametrize(
    "counts, expected_success",
    [
        ([1, 4, "4", "04", 2147483647, "2147483647"], True),
        ([0, -1, "0", "two", True, False, 4.0, "4.0", "4e0", "４", "1_0", ""], False),
        ([2147483648, "2147483648", 9223372036854775807, "99999999999"], False),
    ],
)
def test_bucket_validation_precedes_hooks_and_drop(
    tmp_path, monkeypatch, materialization, counts, expected_success
):
    settings = [("id", count) for count in counts]
    result, sql = run_clustered_models(tmp_path, monkeypatch, materialization, settings)
    if expected_success:
        assert sql.count("drop table") == len(counts)
        assert sql.count("select 77") == len(counts)
        for index, count in enumerate(counts):
            assert f"create table analytics.orders_{index} clustered by (id) into {count} buckets" in sql
    else:
        assert "drop table" not in sql
        assert "select 77" not in sql
        assert all("buckets" in node.message for node in result.result.results)
    assert result.success is expected_success


@pytest.mark.parametrize("materialization", ["table", "incremental"])
@pytest.mark.parametrize(
    "columns, expected_success",
    [
        (["id", ["id", "amount"]], True),
        (["", "  ", [], ["id", ""], [1], True, {"id": 1}], False),
    ],
)
def test_clustered_by_validation_precedes_hooks_and_drop(
    tmp_path, monkeypatch, materialization, columns, expected_success
):
    settings = [(value, 4) for value in columns]
    result, sql = run_clustered_models(tmp_path, monkeypatch, materialization, settings)
    if expected_success:
        assert "clustered by (id) into 4 buckets" in sql
        assert "clustered by (id,amount) into 4 buckets" in sql
    else:
        assert "drop table" not in sql
        assert "select 77" not in sql
        assert all("clustered_by" in node.message for node in result.result.results)
    assert result.success is expected_success


def test_cancel_targets_open_worker_connections_only():
    owner = owner_mock()
    profile = credentials(method="connect")
    connections = manager(profile, owner)
    conn = connection(profile, "running-worker")
    conn.state, conn.handle = ConnectionState.OPEN, Mock()
    connections.thread_connections[(9999, 9999)] = conn
    assert connections.cancel_open() == ["running-worker"]
    conn.handle.cancel.assert_called_once_with()
    owner.close.assert_not_called()


def test_cancelled_thrift_connection_cannot_submit_another_statement():
    raw = Mock()
    wrapper = ManagedPyhiveConnectionWrapper(raw)
    wrapper.cancel()
    with pytest.raises(DbtRuntimeError, match="connection was cancelled"):
        wrapper.execute("INSERT INTO t VALUES (1)")
    raw.cursor.assert_not_called()


@pytest.mark.parametrize("materialization", ["table", "incremental"])
def test_dbt_rejects_python_before_hooks_or_materialization(tmp_path, monkeypatch, materialization):
    from dbt.cli.main import dbtRunner
    from dbt.task.run import ModelRunner
    from dbt_common.exceptions import DbtValidationError

    (tmp_path / "models").mkdir()
    (tmp_path / "dbt_project.yml").write_text(
        "name: language_guard\nversion: 1.0.0\nconfig-version: 2\nprofile: language_guard\n"
    )
    (tmp_path / "profiles.yml").write_text(
        "language_guard:\n  target: local\n  outputs:\n    local:\n"
        "      type: spark_on_k8s\n      method: connect\n      schema: example\n"
        "      compute: {image: fixture}\n      threads: 1\n"
    )
    (tmp_path / "models" / "unsupported.py").write_text(
        "def model(dbt, session):\n"
        f"    dbt.config(materialized='{materialization}')\n"
        "    return session.range(1)\n"
    )
    owner = Mock()
    with invocation_scope(owner):
        result = dbtRunner().invoke(
            [
                "parse",
                "--project-dir",
                str(tmp_path),
                "--profiles-dir",
                str(tmp_path),
                "--no-partial-parse",
                "--no-send-anonymous-usage-stats",
            ]
        )
    assert result.success, result.exception
    owner.ensure_endpoint.assert_not_called()
    manifest = result.result
    node = manifest.nodes["model.language_guard.unsupported"]
    macro = manifest.find_materialization_macro_by_name("language_guard", materialization, "spark_on_k8s")
    assert macro.package_name == "dbt_spark_on_k8s"
    assert macro.supported_languages == ["sql"]
    runner = ModelRunner.__new__(ModelRunner)
    runner.config = SimpleNamespace(project_name="language_guard")
    runner.adapter = Mock()
    runner.adapter.type.return_value = "spark_on_k8s"
    runner._execute_model = Mock()
    monkeypatch.setattr("dbt.task.run.generate_runtime_model_context", lambda *args: {"config": {}})
    with pytest.raises(DbtValidationError, match="only supports languages.*sql"):
        runner.execute(node, manifest)
    runner.adapter.pre_model_hook.assert_not_called()
    runner.adapter.drop_relation.assert_not_called()
    runner._execute_model.assert_not_called()


@pytest.mark.parametrize("method", ["connect", "thrift", "adbc"])
@pytest.mark.parametrize(
    "key",
    [
        "spark.sql.",
        "spark.sql. a",
        "spark.sql.setting\t",
        "spark.sql.warehouse.dir",
        "spark.sql.catalogImplementation",
        "spark.sql.defaultCatalog",
        "spark.sql.catalog.custom",
        "spark.sql.extensions",
        "spark.sql.hive.metastore.version",
        "spark.sql.hive.thriftServer.singleSession",
        "spark.hadoop.hive.metastore.uris",
        "hive.metastore.uris",
        "spark.remote",
        "spark.master",
        "spark.kubernetes.namespace",
        "spark.connect.grpc.binding.port",
        "spark.executor.instances",
    ],
)
def test_session_parameters_cannot_override_compute_configuration(method, key):
    with pytest.raises(DbtRuntimeError, match="compute.spark_conf"):
        credentials(method=method, server_side_parameters={key: "unrelated"})


@pytest.mark.parametrize("fallback", [False, True], ids=["show", "describe"])
@pytest.mark.parametrize(
    "metadata, expected_type, provider",
    [
        (
            [
                ("Type", "MANAGED"),
                ("Provider", "parquet"),
                ("Comment", "Was Type: VIEW, Provider: delta\nType: VIEW\nProvider: delta"),
            ],
            "table",
            None,
        ),
        ([("Type", "VIEW"), ("View Text", "select 'Provider: iceberg' as note")], "view", None),
        ([("Type", "EXTERNAL"), ("Provider", "hudi")], "table", "hudi"),
        ([("Type", "MANAGED"), ("Provider", "delta  ")], "table", "delta"),
        ([("Provider", "iceberg"), ("Type", "MANAGED")], "table", "iceberg"),
        ([("Type", "MANAGED"), ("Comment", "first line\nProvider: delta")], "table", None),
        ([("Type", "MANAGED"), ("Provider", "delta_archive")], "table", None),
    ],
)
def test_relation_kind_and_format_use_metadata_fields(fallback, metadata, expected_type, provider):
    adapter = SparkOnK8SAdapter.__new__(SparkOnK8SAdapter)
    table = ("analytics", "orders", False)
    information = "\n".join(f"{key}: {value}" for key, value in metadata)
    if fallback:
        # DESCRIBE lists column definitions before the table metadata.
        description = [
            ("Provider", "string", ""),
            ("Comment", "string", ""),
            ("Type", "string", ""),
            ("# Detailed Table Information", "", ""),
            *((key, value, "") for key, value in metadata),
        ]
        adapter.execute_macro = Mock(
            side_effect=[
                DbtRuntimeError("SHOW TABLE EXTENDED is not supported for v2 tables"),
                [table],
                description,
            ]
        )
    else:
        adapter.execute_macro = Mock(return_value=[(*table, information)])
    [relation] = adapter.list_relations_without_caching(adapter.Relation.create(schema="analytics"))
    assert relation.type == expected_type
    assert relation.is_delta is (provider == "delta")
    assert relation.is_hudi is (provider == "hudi")
    assert relation.is_iceberg is (provider == "iceberg")
    assert information in relation.information


def test_runtime_sql_parameters_remain_supported():
    creds = credentials(
        method="connect",
        server_side_parameters={
            "spark.sql.shuffle.partitions": "4",
            "spark.sql.session.timeZone": "UTC",
        },
    )
    assert creds.server_side_parameters == {
        "spark.sql.shuffle.partitions": "4",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.ansi.enabled": "false",
    }


def test_release_version_and_package_description_are_publishable():
    import re
    from importlib.metadata import version as distribution_version
    from pathlib import Path

    import spark_on_k8s_dbt
    import yaml
    from dbt.adapters.spark_on_k8s.__version__ import version
    from dbt_common.semver import VersionSpecifier

    # dbt reports __version__.version; the CLI package and wheel metadata must agree.
    assert version == spark_on_k8s_dbt.__version__ == distribution_version("dbt-spark-on-k8s")
    project = yaml.safe_load((Path(Plugin.include_path) / "dbt_project.yml").read_text())
    assert project["version"] == VersionSpecifier.from_version_string(version).to_version_string(
        skip_matcher=True
    )
    # The README is the PyPI description, where repository-relative links do not resolve.
    readme = (Path(__file__).parents[1] / "README.md").read_text()
    links = re.findall(r"\]\(([^)]+)\)", readme)
    assert links and all(link.startswith("https://") for link in links)


@pytest.mark.parametrize("schemas", [[], ["one", "two"]])
def test_docs_catalog_requires_one_schema_per_query(schemas):
    from dbt_common.exceptions import CompilationError

    adapter = SparkOnK8SAdapter.__new__(SparkOnK8SAdapter)
    with pytest.raises(CompilationError, match="one schema"):
        adapter._get_one_catalog(SimpleNamespace(database=None), schemas, frozenset())


@pytest.mark.filterwarnings("error::RuntimeWarning")
def test_docs_catalog_handles_an_empty_schema_without_type_warnings():
    adapter = SparkOnK8SAdapter.__new__(SparkOnK8SAdapter)
    adapter.list_relations = Mock(return_value=[])
    table = adapter._get_one_catalog(SimpleNamespace(database=None), ["empty"], frozenset())
    assert len(table.rows) == 0


@pytest.mark.filterwarnings("error::RuntimeWarning")
def test_docs_catalog_merges_schemas_without_an_owner():
    from dbt_common.clients.agate_helper import merge_tables

    adapter = SparkOnK8SAdapter.__new__(SparkOnK8SAdapter)
    catalogs = []
    for schema in ("001", "false"):
        relation = adapter.Relation.create(
            schema=schema,
            identifier="orders",
            type="table",
            information="Schema: root\n |-- id: int (nullable = true)\n",
        )
        adapter.list_relations = Mock(return_value=[relation])
        catalogs.append(adapter._get_one_catalog(SimpleNamespace(database=None), [schema], frozenset()))
    assert merge_tables(catalogs).columns["table_schema"].values() == ("001", "false")


def test_docs_catalog_handles_a_column_named_statistics_in_describe_fallback():
    from dbt_common.clients.agate_helper import table_from_data_flat

    adapter = SparkOnK8SAdapter.__new__(SparkOnK8SAdapter)
    names = ("col_name", "data_type", "comment")
    rows = [
        ("Statistics", "string", ""),
        ("id", "bigint", ""),
        ("", "", ""),
        ("# Detailed Table Information", "", ""),
        ("Type", "EXTERNAL", ""),
        ("Provider", "iceberg", ""),
        ("Statistics", "500 bytes, 2 rows", ""),
    ]
    description = table_from_data_flat([dict(zip(names, row, strict=True)) for row in rows], names)
    adapter.execute_macro = Mock(
        side_effect=[
            DbtRuntimeError("SHOW TABLE EXTENDED is not supported for v2 tables"),
            [("analytics", "orders", False)],
            description.rows,
            description.rows,
        ]
    )
    relations = adapter.list_relations_without_caching(adapter.Relation.create(schema="analytics"))
    adapter.list_relations = Mock(return_value=relations)
    table = adapter._get_one_catalog(SimpleNamespace(database=None), ["analytics"], frozenset())
    assert table.columns["column_name"].values() == ("Statistics", "id")
    assert table.columns["column_type"].values() == ("string", "bigint")
    assert table.columns["stats:bytes:value"].values() == (500, 500)


def test_docs_catalog_preserves_identifiers_that_look_like_scalars():
    from dbt.task.docs.generate import Catalog

    adapter = SparkOnK8SAdapter.__new__(SparkOnK8SAdapter)
    relation = adapter.Relation.create(
        schema="001",
        identifier="003",
        type="table",
        information=(
            "Owner: true\nStatistics: 500 bytes, 2 rows\nSchema: root\n |-- null: string (nullable = true)\n"
        ),
    )
    adapter.list_relations = Mock(return_value=[relation])
    table = adapter._get_one_catalog(SimpleNamespace(database=None), ["001"], frozenset())
    row = dict(table.rows[0].items())
    assert (row["table_schema"], row["table_name"], row["table_owner"]) == ("001", "003", "true")
    assert row["column_name"] == "null"
    assert row["column_index"] == 0 and row["stats:bytes:value"] == 500
    assert row["stats:bytes:include"] is True
    [entry] = Catalog([row]).values()
    assert entry.metadata.name == "003" and "null" in entry.columns


def test_registered_adapter_run_metadata_uses_explicit_package_name():
    from importlib.metadata import version

    from dbt.adapters.factory import get_adapter_class_by_name, load_plugin
    from dbt.task.run import _get_adapter_info

    load_plugin("spark_on_k8s")
    adapter_class = get_adapter_class_by_name("spark_on_k8s")
    assert adapter_class is SparkOnK8SAdapter
    assert adapter_class.type() == "spark_on_k8s"
    adapter = adapter_class.__new__(adapter_class)
    config = SimpleNamespace(_extra={"file_format": "iceberg"})
    result = SimpleNamespace(node=SimpleNamespace(config=config))
    metadata = _get_adapter_info(adapter, result)
    assert metadata["adapter_name"] == "spark_on_k8s"
    assert metadata["adapter_version"] == version("dbt-spark-on-k8s")
    assert metadata["base_adapter_version"]
    assert metadata["model_adapter_details"] == {
        "adapter_type": "spark_on_k8s",
        "table_format": "iceberg",
    }


@pytest.mark.parametrize("method", ["connect", "adbc"])
def test_connect_never_opens_without_a_recorded_app_id(method):
    owner = owner_mock()
    endpoint = Endpoint("localhost", 1234, Mock())
    owner.ensure_endpoint.return_value = endpoint
    profile = credentials(method=method)
    conn = connection(profile)
    with pytest.raises(DbtRuntimeError, match="application ID"):
        manager(profile, owner).open(conn)
    endpoint.connect_profile.session.assert_not_called()
    assert conn.state == ConnectionState.FAIL


def test_reused_endpoint_verifies_each_session_before_applying_parameters(monkeypatch):
    from pyspark.sql.connect.session import SparkSession
    from spark_on_k8s.connect import ConnectError, ConnectProfile

    first, replacement = Mock(), Mock()
    first.conf.get.return_value = "dbt-app"
    replacement.conf.get.return_value = "replacement"
    create = Mock(side_effect=[first, replacement])
    monkeypatch.setattr(SparkSession.Builder, "create", create)
    owner = owner_mock()
    endpoint = ConnectProfile(endpoint="sc://127.0.0.1:1234", tls=False)
    owner.ensure_endpoint.return_value = Endpoint("127.0.0.1", 1234, endpoint, "dbt-app")
    profile = credentials(method="connect")
    connections = manager(profile, owner)
    original = connections.open(connection(profile))
    original.handle.close()
    first.conf.get.assert_called_once_with("spark.app.id")
    first.conf.set.assert_called()
    later = connection(profile, "catalog")
    with pytest.raises(ConnectError, match="expected Spark application"):
        connections.open(later)
    assert later.state == ConnectionState.FAIL and later.handle is None
    replacement.conf.get.assert_called_once_with("spark.app.id")
    replacement.conf.set.assert_not_called()
    replacement.sql.assert_not_called()
    replacement.stop.assert_called_once_with()


@pytest.mark.parametrize("method", ["connect", "adbc"])
@pytest.mark.parametrize("seconds", [True, False, 0.1, 2.8, 0, -3, 10**30])
def test_statement_deadline_is_a_positive_whole_number(method, seconds):
    with pytest.raises(DbtRuntimeError, match="query_timeout"):
        SparkOnK8SCredentials.from_dict(
            {"schema": "test", "method": method, "compute": {"image": "test"}, "query_timeout": seconds}
        )


@pytest.mark.parametrize("method", ["connect", "adbc", "thrift"])
def test_query_timeout_accepts_templated_integer(method):
    profile = SparkOnK8SCredentials.from_dict(
        {"schema": "test", "method": method, "compute": {"image": "test"}, "query_timeout": "30"}
    )
    assert profile.query_timeout == 30


@pytest.mark.parametrize("key", ["query_retries", "connect_retries", "poll_interval", "connect_timeout"])
@pytest.mark.parametrize("value", [False, 0.75])
def test_rendered_retry_and_poll_settings_never_truncate(key, value):
    with pytest.raises(DbtRuntimeError, match=key):
        SparkOnK8SCredentials.from_dict(
            {"schema": "test", "method": "thrift", "compute": {"image": "test"}, key: value}
        )


@pytest.mark.parametrize("value", [None, ["private"], {"private": "details"}])
def test_invalid_sql_parameter_values_do_not_become_strings(value):
    with pytest.raises(DbtRuntimeError, match="non-null scalars") as error:
        SparkOnK8SCredentials.from_dict(
            {
                "schema": "test",
                "method": "connect",
                "compute": {"image": "test"},
                "server_side_parameters": {"spark.sql.shuffle.partitions": value},
            }
        )
    assert "private" not in str(error.value)


@pytest.mark.parametrize("method", ["connect", "thrift", "adbc"])
def test_rendered_numeric_strings_and_scalar_sql_settings_remain_supported(method):
    profile = SparkOnK8SCredentials.from_dict(
        {
            "method": method,
            "schema": "test",
            "compute": {"image": "test"},
            "query_timeout": "30",
            "query_retries": "0",
            "server_side_parameters": {"spark.sql.shuffle.partitions": 8, "spark.sql.ansi.enabled": False},
        }
    )
    assert profile.query_timeout == 30 and profile.query_retries == 0
    assert profile.server_side_parameters["spark.sql.shuffle.partitions"] == "8"
    assert profile.server_side_parameters["spark.sql.ansi.enabled"].lower() == "false"


@pytest.mark.parametrize("fetch, limit, expected", [(False, 3, 0), (True, 1, 1), (True, 0, None)])
def test_connect_manager_forwards_fetch_policy_until_execute_returns(monkeypatch, fetch, limit, expected):
    from dbt.adapters.spark.connections import SparkConnectionManager
    from dbt.adapters.spark_on_k8s.connect_cursor import result_limit

    def execute(self, sql, **kwargs):
        assert result_limit.get() == expected
        raise RuntimeError("late failure")

    monkeypatch.setattr(SparkConnectionManager, "execute", execute)
    wrapper = manager(credentials(method="connect"), owner_mock())
    with pytest.raises(RuntimeError, match="late failure"):
        wrapper.execute("SELECT id", fetch=fetch, limit=limit)
    assert result_limit.get() is None
