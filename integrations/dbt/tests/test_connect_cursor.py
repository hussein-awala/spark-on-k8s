from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
from threading import Event, Thread
from types import SimpleNamespace
from unittest.mock import Mock, PropertyMock

import pytest
from dbt.adapters.spark_on_k8s.connect_cursor import ConnectConnectionWrapper, bind_sql


class Profile:
    def __init__(self, rows=None):
        self.sessions = []
        self.released = []
        self.rows = rows or [(1,), (2,), (3,)]

    @contextmanager
    def session(self, *, expected_app_id):
        assert expected_app_id == "dbt-app"
        data_type = SimpleNamespace(simpleString=lambda: "bigint")
        schema = SimpleNamespace(fields=[SimpleNamespace(name="id", dataType=data_type, nullable=False)])
        frame = SimpleNamespace(toLocalIterator=Mock(return_value=self.rows), schema=schema)
        session = SimpleNamespace(sql=Mock(return_value=frame), conf=Mock(), interruptAll=Mock())
        self.sessions.append(session)
        try:
            yield session
        finally:
            self.released.append(session)


def test_parameters_use_native_bindings_preserving_types_and_not_interpolation():
    profile = Profile()
    wrapper = ConnectConnectionWrapper(
        profile, {"spark.sql.ansi.enabled": "false"}, expected_app_id="dbt-app"
    )
    timestamp = datetime(2026, 1, 2, 3, 4, 5, 123456)
    values = [2**60 + 1, Decimal("1234567890123456.123456"), timestamp, "x'); DROP TABLE t;--", None]
    wrapper.execute("SELECT %s, %s, %s, %s, %s", values)
    profile.sessions[0].sql.assert_called_once_with("SELECT ?, ?, ?, ?, ?", args=values)
    profile.sessions[0].conf.set.assert_called_once_with("spark.sql.ansi.enabled", "false")
    assert wrapper.description == [("id", "bigint", None, None, None, None, False)]


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT '%s', \"%s\", `%s`, %s", "SELECT '%s', \"%s\", `%s`, ?"),
        ("-- %s\nSELECT %s /* %s */", "-- %s\nSELECT ? /* %s */"),
        ("SELECT 'it''s %s', %s", "SELECT 'it''s %s', ?"),
        (r"SELECT 'it\'s %s', %s", r"SELECT 'it\'s %s', ?"),
        ("/* nested /* %s */ %s */ SELECT %s", "/* nested /* %s */ %s */ SELECT ?"),
    ],
)
def test_placeholder_conversion_preserves_sql_literals_and_comments(sql, expected):
    assert bind_sql(sql, [7]) == (expected, [7])


@pytest.mark.parametrize("bindings", [[], [1, 2]])
def test_wrong_binding_count_fails_before_sql_execution(bindings):
    profile = Profile()
    wrapper = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    with pytest.raises(ValueError, match="parameter markers"):
        wrapper.execute("SELECT %s", bindings)
    profile.sessions[0].sql.assert_not_called()


@pytest.mark.parametrize("bindings", ["value", b"value", {"name": "value"}])
def test_named_and_string_bindings_rejected(bindings):
    with pytest.raises(TypeError, match="list or tuple"):
        bind_sql("SELECT %s", bindings)


def test_fetch_methods_consume_rows_and_new_execution_resets_results():
    profile = Profile()
    wrapper = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    wrapper.execute("SELECT id FROM source")
    assert wrapper.fetchone() == (1,)
    assert wrapper.fetchmany(0) == []
    assert wrapper.fetchmany() == [(2,)]
    assert wrapper.fetchall() == [(3,)]
    assert wrapper.fetchone() is None
    assert wrapper.fetchall() == []
    wrapper.execute("SELECT id FROM source")
    assert wrapper.fetchmany(100) == [(1,), (2,), (3,)]
    wrapper.cursor()
    assert wrapper.description is None
    assert wrapper.fetchall() == []


@pytest.mark.parametrize("size", [-1, 1.5, True])
def test_invalid_fetch_size(size):
    with pytest.raises(ValueError, match="non-negative integer"):
        ConnectConnectionWrapper(Profile(), expected_app_id="dbt-app").fetchmany(size)


def test_query_failure_clears_previous_results_and_does_not_retry():
    profile = Profile()
    wrapper = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    wrapper.execute("SELECT id")
    profile.sessions[0].sql.side_effect = RuntimeError("SQL failed")
    with pytest.raises(RuntimeError, match="SQL failed"):
        wrapper.execute("INSERT INTO t SELECT bad")
    assert profile.sessions[0].sql.call_count == 2
    assert wrapper.description is None
    assert wrapper.fetchall() == []


def test_iteration_failure_is_reported_before_execute_returns():
    profile = Profile()
    wrapper = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    profile.sessions[0].sql.return_value.toLocalIterator.side_effect = RuntimeError("executor failed")
    with pytest.raises(RuntimeError, match="executor failed"):
        wrapper.execute("SELECT id")
    assert wrapper.description is None


def test_sessions_are_independent_and_close_is_idempotent(monkeypatch):
    monkeypatch.setenv("SPARK_REMOTE", "sc://unrelated-server:15002")
    profile = Profile()
    first = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    second = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    first.cancel()
    profile.sessions[0].interruptAll.assert_called_once_with()
    profile.sessions[1].interruptAll.assert_not_called()
    first.close()
    first.close()
    first.cancel()
    assert profile.released == [profile.sessions[0]]
    second.execute("SELECT 1")
    second.close()
    assert profile.released == profile.sessions
    import os

    assert os.environ["SPARK_REMOTE"] == "sc://unrelated-server:15002"
    with pytest.raises(RuntimeError, match="closed"):
        first.execute("SELECT 1")


def test_cancel_during_binding_does_not_submit_sql(monkeypatch):
    from dbt.adapters.spark_on_k8s import connect_cursor

    profile = Profile()
    wrapper = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")

    def bind_then_cancel(sql, bindings):
        bound = bind_sql(sql, bindings)
        wrapper.cancel()
        return bound

    monkeypatch.setattr(connect_cursor, "bind_sql", bind_then_cancel)
    with pytest.raises(RuntimeError, match="connection was cancelled"):
        wrapper.execute("INSERT INTO t VALUES (%s)", [1])
    profile.sessions[0].sql.assert_not_called()


def test_cancel_during_sql_does_not_start_result_iteration():
    profile = Profile()
    wrapper = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    session = profile.sessions[0]

    def plan(sql):
        wrapper.cancel()
        return session.sql.return_value

    session.sql.side_effect = plan
    with pytest.raises(RuntimeError, match="connection was cancelled"):
        wrapper.execute("SELECT expensive")
    session.sql.assert_called_once_with("SELECT expensive")
    session.interruptAll.assert_called_once_with()
    session.sql.return_value.toLocalIterator.assert_not_called()
    assert wrapper.description is None
    assert wrapper.fetchall() == []


def test_cancel_can_interrupt_an_executing_worker():
    profile = Profile()
    wrapper = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    executing, interrupted = Event(), Event()

    def iterate():
        executing.set()
        assert interrupted.wait(5), "Cancellation was blocked behind the executing query"
        return []

    # Accessing the schema of an uncached Connect DataFrame sends another RPC.
    frame = Mock()
    schema = PropertyMock(return_value=profile.sessions[0].sql.return_value.schema)
    type(frame).schema = schema
    frame.toLocalIterator.side_effect = iterate
    profile.sessions[0].sql.return_value = frame
    profile.sessions[0].interruptAll.side_effect = interrupted.set
    failures = []

    def execute():
        try:
            wrapper.execute("SELECT expensive")
        except BaseException as error:
            failures.append(error)

    worker = Thread(target=execute)
    worker.start()
    try:
        assert executing.wait(5)
        wrapper.cancel()
    finally:
        interrupted.set()
        worker.join(5)
        wrapper.close()
    assert not worker.is_alive()
    schema.assert_not_called()
    assert len(failures) == 1
    assert isinstance(failures[0], RuntimeError)
    assert "connection was cancelled" in str(failures[0])


def test_cancel_during_schema_lookup_discards_results():
    profile = Profile()
    wrapper = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    session = profile.sessions[0]
    original = session.sql.return_value

    def schema():
        wrapper.cancel()
        return original.schema

    frame = Mock(toLocalIterator=original.toLocalIterator)
    type(frame).schema = PropertyMock(side_effect=schema)
    session.sql.return_value = frame
    with pytest.raises(RuntimeError, match="connection was cancelled"):
        wrapper.execute("SELECT id")
    frame.toLocalIterator.assert_called_once_with()
    assert wrapper.description is None
    assert wrapper.fetchall() == []


def test_failed_configuration_releases_the_new_session():
    released = []

    class BrokenProfile:
        @contextmanager
        def session(self, *, expected_app_id):
            try:
                yield SimpleNamespace(conf=SimpleNamespace(set=Mock(side_effect=ValueError("static config"))))
            finally:
                released.append(True)

    with pytest.raises(ValueError, match="static config"):
        ConnectConnectionWrapper(BrokenProfile(), {"spark.static.setting": "bad"}, expected_app_id="dbt-app")
    assert released == [True]


def test_cancelled_connect_session_cannot_submit_another_statement():
    profile = Profile()
    wrapper = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    wrapper.cancel()
    with pytest.raises(RuntimeError, match="connection was cancelled"):
        wrapper.execute("INSERT INTO t VALUES (1)")
    profile.sessions[0].sql.assert_not_called()


@pytest.mark.parametrize("stage", ["plan", "iteration"])
def test_query_timeout_interrupts_only_the_current_session(monkeypatch, stage):
    from dbt.adapters.spark_on_k8s import query_timeout
    from dbt_common.exceptions import DbtRuntimeError

    profile = Profile()
    first = ConnectConnectionWrapper(profile, expected_app_id="dbt-app", query_timeout=30)
    second = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    timed_out, unaffected = profile.sessions
    timer = Mock()
    monkeypatch.setattr(query_timeout, "Timer", timer)

    def expire(*args):
        timer.call_args.args[1]()
        return timed_out.sql.return_value if stage == "plan" else [(42,)]

    if stage == "plan":
        timed_out.sql.side_effect = expire
    else:
        timed_out.sql.return_value.toLocalIterator.side_effect = expire
    with pytest.raises(DbtRuntimeError, match="Query exceeded timeout"):
        first.execute("select 42")
    timed_out.interruptAll.assert_called_once_with()
    if stage == "plan":
        timed_out.sql.return_value.toLocalIterator.assert_not_called()
    assert first.description is None
    assert first.fetchall() == []
    with pytest.raises(RuntimeError, match="cancelled"):
        first.execute("select 43")
    timed_out.sql.assert_called_once()
    second.execute("select 1")
    assert second.fetchone() == (1,)
    unaffected.interruptAll.assert_not_called()
    first.close()
    second.close()


@pytest.mark.parametrize("limit, expected", [(None, 5), (0, 0), (2, 2), (10, 5)])
def test_stream_drains_and_releases_consumed_rows(limit, expected):
    from dbt.adapters.spark_on_k8s.connect_cursor import result_limit

    seen = []

    def rows():
        for i in range(5):
            seen.append(i)
            yield (i,)

    profile = Profile()
    cursor = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    profile.sessions[0].sql.return_value.toLocalIterator.side_effect = rows
    token = result_limit.set(limit)
    try:
        cursor.execute("SELECT id")
    finally:
        result_limit.reset(token)
    assert seen == list(range(5))
    assert len(cursor._rows) == expected
    assert cursor.fetchmany(1) == [(0,)] * min(1, expected)
    assert len(cursor._rows) == max(0, expected - 1)
    assert cursor.fetchall() == [(i,) for i in range(1, expected)]
    assert not cursor._rows and cursor.description[0][0] == "id"


@pytest.mark.parametrize("limit", [0, 1])
def test_late_iteration_failure_discards_the_retained_prefix(limit):
    from dbt.adapters.spark_on_k8s.connect_cursor import result_limit

    def broken():
        yield (1,)
        raise RuntimeError("executor failed")

    profile = Profile()
    cursor = ConnectConnectionWrapper(profile, expected_app_id="dbt-app")
    profile.sessions[0].sql.return_value.toLocalIterator.side_effect = broken
    token = result_limit.set(limit)
    try:
        with pytest.raises(RuntimeError, match="executor failed"):
            cursor.execute("SELECT id")
    finally:
        result_limit.reset(token)
    assert cursor.description is None and cursor.fetchall() == []
    profile.sessions[0].sql.assert_called_once_with("SELECT id")
