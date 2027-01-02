"""Public workspace checks, with no cluster, network or optional client dependency."""

from __future__ import annotations

import io
import json
import runpy
import signal
import subprocess
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, call

import pytest
from click.testing import CliRunner
from spark_on_k8s import _workspace_query as worker, workspace as sdk
from spark_on_k8s.cli.workspace import workspace_cli
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.connect import ConnectProfile
from spark_on_k8s.connect_server import ConnectServerCreateError, ConnectServerHandle
from spark_on_k8s.utils.run import RunHandle
from urllib3.exceptions import MaxRetryError, NewConnectionError, ReadTimeoutError

REQUEST = {"check": "duplicate_ids", "dataset_ref": "support_docs", "snapshot_ref": "last_closed"}
SERVER = ConnectServerHandle(
    run=RunHandle(namespace="spark", app_id="check-id", driver_pod="check-id-driver", driver_uid="private"),
    service_name="check-id-connect",
    service_uid="private-connect",
    driver_service_uid="private-driver",
    port=15002,
)


def execute(directory, request=REQUEST):
    return CliRunner().invoke(
        workspace_cli,
        [
            "execute",
            "--approved-check",
            "duplicate_ids",
            "--approved-snapshot",
            "last_closed",
            "--directory",
            str(directory),
        ],
        input=json.dumps(request),
    )


@pytest.mark.parametrize("check", ["duplicate_ids", "null_fields", "embedding_coverage"])
@pytest.mark.parametrize("snapshot", ["last_closed", "reconciled"])
def test_offline_plans_match(check, snapshot, monkeypatch):
    monkeypatch.setattr(sdk, "_operator", lambda: pytest.fail("No execution authority"))
    monkeypatch.setattr(SparkOnK8S, "create_connect_server", lambda *_: pytest.fail("No submission"))
    request = {**REQUEST, "check": check, "snapshot_ref": snapshot}
    plan = sdk.plan_check(request)
    assert plan["state"] == "planned"
    assert plan["max_requests"] == {"cpu_cores": 2, "memory_mib": 3072}
    assert (plan["create_seconds"], plan["ready_seconds"], plan["query_seconds"], plan["max_runtime"]) == (
        90,
        120,
        60,
        300,
    )
    assert plan["input_rows"] == (
        7 if snapshot == "reconciled" else 11 if check == "embedding_coverage" else 9
    )
    outcome = CliRunner().invoke(workspace_cli, ["plan"], input=json.dumps(request))
    assert outcome.exit_code == 0
    assert json.loads(outcome.stdout) == {
        "operation": "workspace_plan",
        "schema_version": 1,
        "error": None,
        **plan,
    }


@pytest.mark.parametrize(
    "raw",
    [
        "private",
        " " * 513 + json.dumps(REQUEST),
        '{"check":"unknown",' + json.dumps(REQUEST)[1:],
        json.dumps({**REQUEST, "sql": "private"}),
        json.dumps({**REQUEST, "check": "arbitrary"}),
        json.dumps({**REQUEST, "dataset_ref": "file:///private"}),
        json.dumps({**REQUEST, "snapshot_ref": 1}),
    ],
)
def test_bad_proposals_cannot_control_operator(raw):
    outcome = CliRunner().invoke(workspace_cli, ["plan"], input=raw)
    assert outcome.exit_code == 1
    assert json.loads(outcome.stdout) == {
        "operation": "workspace_plan",
        "schema_version": 1,
        "error": {"code": "operation_error"},
    }


def test_execute_requires_independent_matching_approval(tmp_path, monkeypatch):
    monkeypatch.setattr(sdk, "_operator", lambda: pytest.fail("No operator client before approval"))
    path = tmp_path / "attempt"
    no_flags = CliRunner().invoke(workspace_cli, ["execute"], input=json.dumps(REQUEST))
    assert no_flags.exit_code == 2
    for extra in ({"check": "null_fields"}, {"snapshot_ref": "reconciled"}, {"approved": True}):
        assert execute(path, {**REQUEST, **extra}).exit_code == 1
    approved = REQUEST.copy()
    session = sdk.workspace(approved=approved, directory=path)
    approved["check"] = "null_fields"
    with session:
        with pytest.raises(ValueError):
            session.run_check(approved)
        with pytest.raises(RuntimeError):
            session.run_check(REQUEST)
    with pytest.raises(RuntimeError):
        session.__enter__()
    assert not path.exists()


@pytest.fixture
def operator(monkeypatch):
    client = MagicMock()
    client.plan_connect_server.side_effect = SparkOnK8S().plan_connect_server
    client.create_connect_server.return_value = SERVER
    client.wait_connect_server_ready.return_value = {
        "status": "ready",
        "spark_version": "4.3.0",
        "max_runtime": 300,
        "query_ready": True,
    }
    client.connect_server_status.return_value = {"status": "running", "max_runtime": 300}
    client.wait_connect_server_deleted.return_value = {"status": "absent", "remaining_resources": []}
    monkeypatch.setattr(sdk, "_operator", lambda: client)
    monkeypatch.setattr(sdk, "version", lambda _: "4.3.0")

    def launch(command, *, cwd, input, timeout, **kwargs):
        assert command == [sys.executable, "-I", "-m", "spark_on_k8s._workspace_query"]
        assert timeout == 60 and kwargs["check"]
        assert kwargs["stdout"] == kwargs["stderr"] == subprocess.DEVNULL
        session = MagicMock()
        session.return_value.__enter__.return_value.conf.get.return_value = SERVER.run.app_id
        with monkeypatch.context() as task:
            task.chdir(cwd)
            task.setattr(sys, "stdin", io.StringIO(input))
            task.setattr(ConnectProfile, "session", session)
            worker._run_workload(lambda spark, request: sdk._expected(request))
        session.assert_called_once_with(expected_app_id=SERVER.run.app_id)

    monkeypatch.setattr(subprocess, "run", launch)
    return client


@pytest.mark.parametrize("check", ["duplicate_ids", "null_fields", "embedding_coverage"])
@pytest.mark.parametrize("snapshot", ["last_closed", "reconciled"])
def test_one_check_per_approval(tmp_path, operator, check, snapshot):
    request = {**REQUEST, "check": check, "snapshot_ref": snapshot}
    with sdk.workspace(approved=request, directory=tmp_path / "attempt") as session:
        session.run_check(request)
        with pytest.raises(RuntimeError):
            session.run_check(request)
        with pytest.raises(RuntimeError):
            _ = session.result
    assert session.result["state"] == "verified"
    decision = "publish_allowed" if check == "embedding_coverage" else "passed"
    assert session.result[decision] is (snapshot == "reconciled")
    assert "private" not in json.dumps(session.result)
    operator.create_connect_server.assert_called_once()
    operator.wait_connect_server_deleted.assert_called_once_with(SERVER, timeout=60)


def test_cli_verified_can_report_a_failed_check(tmp_path, operator):
    outcome = execute(tmp_path / "attempt")
    assert outcome.exit_code == 0
    payload = json.loads(outcome.stdout)
    assert len(payload.pop("manifest_ref")) == 32
    assert payload == {
        "schema_version": 1,
        "operation": "workspace_execute",
        "error": None,
        "state": "verified",
        "source_records": 9,
        "duplicate_ids": 1,
        "passed": False,
    }


@pytest.mark.parametrize("failure", ["worker", "readiness", "cleanup", "manifest"])
def test_failed_operation_withholds_aggregates_and_private_errors(tmp_path, operator, monkeypatch, failure):
    if failure == "worker":
        monkeypatch.setattr(
            subprocess, "run", MagicMock(side_effect=subprocess.TimeoutExpired("private", 60))
        )
    elif failure == "readiness":
        operator.wait_connect_server_ready.side_effect = TimeoutError("private")
    elif failure == "cleanup":
        operator.wait_connect_server_deleted.side_effect = RuntimeError("private")
    else:

        def corrupt(*args, **kwargs):
            (kwargs["cwd"] / "manifest.json").write_text('{"private": true}')

        monkeypatch.setattr(subprocess, "run", corrupt)
    outcome = execute(tmp_path / "attempt")
    timeout = failure in {"worker", "readiness"}
    assert outcome.exit_code == (5 if timeout else 1)
    assert json.loads(outcome.stdout) == {
        "schema_version": 1,
        "operation": "workspace_execute",
        "error": {"code": "timeout" if timeout else "operation_error"},
    }
    assert "private" not in outcome.stderr
    operator.delete_connect_server.assert_called_once_with(SERVER, timeout=10)
    operator.wait_connect_server_deleted.assert_called_once_with(SERVER, timeout=60)


def test_do_not_replace_existing_process_timer(tmp_path, operator, monkeypatch):
    monkeypatch.setattr(signal, "getitimer", lambda _: (5, 0))
    assert execute(tmp_path / "attempt").exit_code == 1
    operator.create_connect_server.assert_not_called()


@pytest.mark.parametrize(
    ("cause", "timeout"),
    [
        (ReadTimeoutError(None, None, "private"), True),
        (MaxRetryError(None, "/", ReadTimeoutError(None, None, "private")), True),
        (TimeoutError("private"), True),
        (NewConnectionError(None, "private"), False),
        (MaxRetryError(None, "/", NewConnectionError(None, "private")), False),
    ],
)
@pytest.mark.parametrize("wrapped", [True, False])
def test_transport_errors_keep_timeout_classification(tmp_path, operator, cause, timeout, wrapped):
    if wrapped:
        failure = ConnectServerCreateError("private", run=SERVER.run)
        failure.__cause__ = cause
        operator.create_connect_server.side_effect = failure
    else:
        operator.wait_connect_server_ready.side_effect = cause
    outcome = execute(tmp_path / "attempt")
    assert outcome.exit_code == (5 if timeout else 1)
    assert json.loads(outcome.stdout)["error"] == {"code": "timeout" if timeout else "operation_error"}
    assert "private" not in outcome.output


@pytest.mark.parametrize("unsupported", ["client", "timer"])
def test_runner_prerequisites_checked_before_creation(tmp_path, operator, monkeypatch, unsupported):
    if unsupported == "client":
        monkeypatch.setattr(sdk, "version", lambda _: "4.0.5")
    else:
        monkeypatch.delattr(signal, "setitimer")
    outcome = execute(tmp_path / "attempt")
    assert outcome.exit_code == 1
    operator.create_connect_server.assert_not_called()


def test_replaced_service_receipt_withholds_even_a_complete_manifest(tmp_path, operator):
    directory = tmp_path / "attempt"

    def replaced(*args, **kwargs):
        path = directory / "server.json"
        receipt = json.loads(path.read_text())
        receipt["server"]["service_uid"] = "replacement"
        path.write_text(json.dumps(receipt))
        return {"status": "absent", "remaining_resources": []}

    operator.wait_connect_server_deleted.side_effect = replaced
    outcome = execute(directory)
    assert json.loads((directory / "manifest.json").read_text())["committed"] is True
    assert outcome.exit_code == 1
    assert "manifest_ref" not in json.loads(outcome.stdout)


def prepare_worker(tmp_path, monkeypatch, proposal):
    monkeypatch.chdir(tmp_path)
    SERVER.save_receipt(tmp_path / "server.json")
    attempt = {"request": proposal, "manifest_ref": "approved-attempt"}
    (tmp_path / "request.json").write_text(json.dumps(attempt))
    task = {**attempt, "server": SERVER.to_dict()}
    monkeypatch.setattr(sys, "stdin", io.StringIO(json.dumps(task)))
    session = MagicMock()
    session.return_value.__enter__.return_value.conf.get.return_value = SERVER.run.app_id
    monkeypatch.setattr(ConnectProfile, "session", session)
    return session


@pytest.mark.parametrize("change", ["attempt", "app"])
def test_worker_rechecks_attempt_before_and_application_after_query(tmp_path, monkeypatch, change):
    session = prepare_worker(tmp_path, monkeypatch, REQUEST)
    compute = MagicMock(return_value={"source_records": 9, "duplicate_ids": 1})
    if change == "attempt":
        (tmp_path / "request.json").write_text(json.dumps({"request": REQUEST, "manifest_ref": "stale"}))
        with pytest.raises(ValueError, match="Unexpected attempt"):
            worker._run_workload(compute)
        session.assert_not_called()
        compute.assert_not_called()
    else:
        session.return_value.__enter__.return_value.conf.get.return_value = "other-application"
        with pytest.raises(ValueError, match="Application changed"):
            worker._run_workload(compute)
        compute.assert_called_once()
    assert not list(tmp_path.glob("manifest.*"))


def test_unknown_coverage_fixture_is_rejected_before_constructing_data():
    spark = MagicMock()
    with pytest.raises(ValueError, match="Unknown snapshot"):
        worker.fixture(spark, "unapproved")
    spark.createDataFrame.assert_not_called()


@pytest.mark.parametrize("check", ["duplicate_ids", "null_fields", "embedding_coverage"])
@pytest.mark.parametrize("snapshot", ["last_closed", "reconciled"])
def test_worker_fixture_and_aggregate_contract(tmp_path, monkeypatch, check, snapshot):
    # Core CI has no Spark installation. Record the grouping and projected columns here.
    # The Connect integration harness checks the actual values with a real Spark session.
    proposal = {**REQUEST, "check": check, "snapshot_ref": snapshot}
    expected = sdk._expected(proposal)
    session = prepare_worker(tmp_path, monkeypatch, proposal)
    spark = session.return_value.__enter__.return_value
    frame = spark.createDataFrame.return_value
    functions = MagicMock()
    functions.col.return_value.__gt__.return_value = "repeated"
    for function in (functions.count_if, functions.countDistinct, functions.count, functions.sum):
        function.return_value.alias.side_effect = lambda name: name
    monkeypatch.setitem(sys.modules, "pyspark.sql", SimpleNamespace(functions=functions))
    aggregate = frame.groupBy.return_value.count.return_value.agg if check == "duplicate_ids" else frame.agg
    aggregate.return_value.first.return_value.asDict.return_value = expected

    runpy.run_path(worker.__file__, run_name="__main__")

    session.assert_called_once_with(expected_app_id=SERVER.run.app_id)
    rows, _ = spark.createDataFrame.call_args.args
    assert len(rows) == expected["source_records"] + expected.get("links_to_remove", 0)
    assert set(aggregate.call_args.args) == set(expected)
    if check == "duplicate_ids":
        frame.groupBy.assert_called_once_with("tenant", "doc")
        functions.col.return_value.__gt__.assert_called_once_with(1)
        functions.count_if.assert_called_once_with("repeated")
    elif check == "null_fields":
        assert functions.col.call_args_list == [call("tenant"), call("doc"), call("revision")]
        assert sum(None in row for row in rows) == expected["rows_with_nulls"]
    else:
        functions.struct.assert_called_once_with("tenant", "policy", "model", "chunker", "digest")
        assert functions.countDistinct.call_count == 2
        assert [row for row in rows if row[-2] == "exclude"] == [(None,) * 6 + ("exclude", False)]
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest["counts"] == expected
    assert manifest["request"] == proposal
    assert manifest["committed"] is True
