"""Private operator example. Fake only the cluster and Spark computation."""

from __future__ import annotations

import io
import json
import signal
import subprocess
import sys
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.connect import ConnectProfile
from spark_on_k8s.connect_server import ConnectServerCreateError, ConnectServerHandle, create_connect_server
from spark_on_k8s.utils.run import RunHandle

DIRECTORY = Path(__file__).resolve().parents[1] / "examples/agent_checks"
REQUEST = {"check": "embedding_coverage", "dataset_ref": "support_docs", "snapshot_ref": "last_closed"}
SERVER = ConnectServerHandle(
    run=RunHandle(namespace="spark", app_id="coverage-id", driver_pod="coverage-id-driver", driver_uid="one"),
    service_name="coverage-id-connect",
    service_uid="two",
    driver_service_uid="three",
    port=15002,
)


def load(name):
    spec = spec_from_file_location(name, DIRECTORY / f"{name}.py")
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


check = load("check")
query = load("_query")


def test_default_is_offline(monkeypatch):
    client = SparkOnK8S()
    monkeypatch.setattr(client.k8s_client_manager, "client", lambda: pytest.fail("No cluster access"))
    plan = check.run(client, REQUEST)
    assert plan["state"] == "planned"
    assert plan["max_requests"] == {"cpu_cores": 2, "memory_mib": 3072}
    assert (plan["input_rows"], plan["max_runtime"], plan["query_seconds"]) == (11, 300, 60)
    assert "publish_allowed" not in plan


@pytest.mark.parametrize(
    "data",
    [
        b'{"a":1,"a":2}',
        b'{"check":"test"}',
        b"[" + b" " * 514 + b"]",
        json.dumps({**REQUEST, "snapshot_ref": "../unapproved"}).encode(),
        json.dumps({**REQUEST, "sql": "SELECT confidential"}).encode(),
        json.dumps({**REQUEST, "dataset_ref": "unapproved"}).encode(),
    ],
)
def test_reject_request_before_any_writes(data, tmp_path):
    client = MagicMock()
    with pytest.raises(ValueError):
        check.run(client, check.read_json(io.BytesIO(data), 512), tmp_path / "attempt")
    assert client.mock_calls == []
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(("unknown", "cpu"), [(["unknown"], 2), (None, 2), ([], 3)])
def test_unapproved_plan_stops_before_creation(tmp_path, unknown, cpu):
    client = MagicMock()
    client.plan_connect_server.return_value.capacity = {
        "unknown": unknown,
        "total_requests": {"maximum": {"cpu_cores": cpu, "memory_mib": 3072}},
    }
    with pytest.raises(ValueError, match="Unapproved resource requests"):
        check.run(client, REQUEST, tmp_path / "attempt")
    client.create_connect_server.assert_not_called()
    assert not list(tmp_path.iterdir())


def test_error_stdout_contains_no_details(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["check.py"])
    monkeypatch.setattr(sys, "stdin", io.TextIOWrapper(io.BytesIO(json.dumps(REQUEST).encode())))
    monkeypatch.setattr(check, "run", MagicMock(side_effect=RuntimeError("private")))
    assert check.main() == 1
    assert json.loads(capsys.readouterr().out) == {"state": "unverified", "publish_allowed": False}


@pytest.fixture
def client(monkeypatch):
    client = MagicMock()
    client.plan_connect_server.side_effect = SparkOnK8S().plan_connect_server
    client.create_connect_server.return_value = SERVER
    client.wait_connect_server_ready.return_value = {
        "status": "ready",
        "query_ready": True,
        "max_runtime": 300,
        "spark_version": "4.3.0",
    }
    client.connect_server_status.return_value = {"status": "running", "max_runtime": 300}
    client.wait_connect_server_deleted.return_value = {"status": "absent", "remaining_resources": []}
    monkeypatch.setattr(check, "version", lambda _: "4.3.0")
    return client


@pytest.fixture
def worker(monkeypatch):
    def execute(command, *, cwd, input, text, stdout, timeout, **kwargs):
        assert command == [sys.executable, "-I", str(DIRECTORY / "_query.py")]
        assert text and kwargs["check"] and stdout == subprocess.DEVNULL and timeout == 60
        session = MagicMock()
        session.return_value.__enter__.return_value.conf.get.return_value = SERVER.run.app_id
        with monkeypatch.context() as task:
            task.chdir(cwd)
            task.setattr(sys, "stdin", io.StringIO(input))
            task.setattr(ConnectProfile, "session", session)
            task.setattr(query, "fixture", lambda spark, name: name)
            task.setattr(query, "aggregate", lambda name: check.EXPECTED[name])
            query.main()
        session.assert_called_once_with(expected_app_id=SERVER.run.app_id)

    runner = MagicMock(side_effect=execute)
    monkeypatch.setattr(subprocess, "run", runner)
    return runner


@pytest.mark.parametrize(("name", "allowed"), [("last_closed", False), ("reconciled", True)])
def test_verified_requires_result_and_absence(tmp_path, client, worker, name, allowed):
    attempt = tmp_path / "attempt"
    request = {**REQUEST, "snapshot_ref": name}
    result = check.run(client, request, attempt)
    assert result == {
        "state": "verified",
        "manifest_ref": json.loads((attempt / "request.json").read_text())["manifest_ref"],
        "publish_allowed": allowed,
        **check.EXPECTED[name],
    }
    assert ConnectServerHandle.from_receipt(attempt / "server.json") == SERVER
    assert client.wait_connect_server_ready.call_args.kwargs["profile"].endpoint == SERVER.endpoint
    assert client.wait_connect_server_ready.call_args.kwargs["timeout"] == 120
    client.connect_server_status.assert_called_once_with(SERVER, timeout=10)
    client.delete_connect_server.assert_called_once_with(SERVER, timeout=10)
    client.wait_connect_server_deleted.assert_called_once_with(SERVER, timeout=60)
    with pytest.raises(FileExistsError):
        check.run(client, request, attempt)
    client.create_connect_server.assert_called_once_with(check.SERVER)
    worker.assert_called_once()


@pytest.mark.parametrize(
    "failure", ["receipt", "readiness", "timeout", "interrupt", "changed", "delete", "wait"]
)
def test_failures_still_confirm_cleanup(tmp_path, client, worker, monkeypatch, failure):
    if failure == "receipt":
        monkeypatch.setattr(ConnectServerHandle, "save_receipt", MagicMock(side_effect=OSError))
    elif failure == "readiness":
        client.wait_connect_server_ready.return_value["max_runtime"] = None
    elif failure == "timeout":
        worker.side_effect = subprocess.TimeoutExpired("_query.py", 60)
    elif failure == "interrupt":
        worker.side_effect = KeyboardInterrupt
    elif failure == "changed":
        client.connect_server_status.return_value["status"] = "missing"
    elif failure == "delete":
        client.delete_connect_server.side_effect = TimeoutError
    elif failure == "wait":
        client.wait_connect_server_deleted.return_value = {"status": "unknown", "remaining_resources": None}
    with pytest.raises((OSError, RuntimeError, subprocess.TimeoutExpired, KeyboardInterrupt)):
        check.run(client, REQUEST, tmp_path / "attempt")
    if failure in {"receipt", "readiness"}:
        worker.assert_not_called()
    client.delete_connect_server.assert_called_once_with(SERVER, timeout=10)
    client.wait_connect_server_deleted.assert_called_once_with(SERVER, timeout=60)


def test_timed_out_create_preserves_confirmed_driver(tmp_path, client):
    attempt = tmp_path / "attempt"
    initial = signal.getsignal(signal.SIGALRM)
    client.last_submitted_run = SERVER.run
    client.create_connect_server.side_effect = lambda _: signal.raise_signal(signal.SIGALRM)
    with pytest.raises(check._CreationTimeout, match="creation timed out"):
        check.run(client, REQUEST, attempt)
    assert signal.getsignal(signal.SIGALRM) == initial
    assert RunHandle.from_receipt(attempt / "driver.json") == SERVER.run
    client.create_connect_server.assert_called_once()
    client.delete_connect_server.assert_not_called()


def test_alarms_escape_transport_retries_during_create_and_rollback(tmp_path, client):
    intervals = []

    def interrupted(*_):
        try:
            signal.raise_signal(signal.SIGALRM)
        except OSError:
            pytest.fail("The transport could retry the interrupted request")
        except check._CreationTimeout:
            intervals.append(signal.getitimer(signal.ITIMER_REAL)[1])
            raise

    def submit(**options):
        app_id = options["app_name"] + options["app_id_suffix"]()
        client.last_submitted_run = RunHandle(
            namespace=options["namespace"], app_id=app_id, driver_pod=f"{app_id}-driver", driver_uid="one"
        )
        interrupted()

    client.create_connect_server.side_effect = lambda config: create_connect_server(client, config)
    client.submit_run.side_effect = submit
    client.cancel_run.side_effect = interrupted
    attempt = tmp_path / "attempt"
    with pytest.raises(ConnectServerCreateError) as failed:
        check.run(client, REQUEST, attempt)
    assert isinstance(failed.value.__cause__, check._CreationTimeout)
    assert failed.value.cleanup["status"] == "failed"
    assert intervals == [30, 30]
    assert signal.getitimer(signal.ITIMER_REAL) == (0, 0)
    assert RunHandle.from_receipt(attempt / "driver.json") == client.last_submitted_run
    client.cancel_run.assert_called_once_with(client.last_submitted_run)


def test_create_error_with_handle_is_reconciled(tmp_path, client):
    attempt = tmp_path / "attempt"
    client.create_connect_server.side_effect = ConnectServerCreateError("failed", handle=SERVER)
    with pytest.raises(ConnectServerCreateError):
        check.run(client, REQUEST, attempt)
    assert ConnectServerHandle.from_receipt(attempt / "server.json") == SERVER
    client.delete_connect_server.assert_called_once_with(SERVER, timeout=10)
    client.wait_connect_server_deleted.assert_called_once_with(SERVER, timeout=60)


def test_partial_create_never_adopts_or_retries(tmp_path, client):
    attempt = tmp_path / "attempt"
    run = RunHandle(namespace="spark", app_id="example", driver_pod="example-driver")
    client.create_connect_server.side_effect = ConnectServerCreateError("uncertain", run=run)
    with pytest.raises(ConnectServerCreateError):
        check.run(client, REQUEST, attempt)
    assert json.loads((attempt / "unconfirmed.json").read_text()) == run.to_dict()
    client.create_connect_server.assert_called_once()
    client.delete_connect_server.assert_not_called()


@pytest.mark.parametrize(
    "change",
    [
        {"committed": False},
        {"committed": 1},
        {"schema_version": 2},
        {"manifest_ref": "stale"},
        {"run": {**SERVER.run.to_dict(), "driver_uid": "other"}},
        {"request": {**REQUEST, "snapshot_ref": "reconciled"}},
        {"counts": {**check.EXPECTED["last_closed"], "missing_keys": 0}},
        {"counts": {**check.EXPECTED["last_closed"], "excluded_records": True}},
        {"extra": "private text"},
    ],
)
def test_incomplete_or_wrong_manifest_fails_closed(tmp_path, client, worker, change):
    directory = tmp_path / "attempt"
    result = check.run(client, REQUEST, directory)
    manifest = directory / "manifest.json"
    manifest.write_text(json.dumps({**json.loads(manifest.read_text()), **change}))
    with pytest.raises(ValueError, match="Unverified aggregate"):
        check.verify(directory, SERVER, REQUEST, result["manifest_ref"])
