"""Readiness gives each query check the budget `connect check` uses and reports the last failure."""

from __future__ import annotations

import importlib.util
import json
import subprocess
from pathlib import Path

import pytest
from spark_on_k8s.connect import ConnectProfile
from spark_on_k8s.connect_server import ConnectServerError, ConnectServerTimeout

_SPEC = importlib.util.spec_from_file_location(
    "server_tests", Path(__file__).with_name("test_connect_server.py")
)
server_tests = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(server_tests)
cluster = server_tests.cluster  # The repository's stateful Kubernetes API fixture.


@pytest.fixture
def clock(monkeypatch):
    now = [1000.0]
    monkeypatch.setattr("spark_on_k8s.utils.run.time.monotonic", lambda: now[0])
    monkeypatch.setattr(
        "spark_on_k8s.utils.run.time.sleep", lambda seconds: now.__setitem__(0, now[0] + seconds)
    )
    return now


def child(monkeypatch, clock, *, needs, answer):
    """Stand in for the probe child: it needs `needs` seconds, then prints `answer`."""
    attempts = []

    def run(command, *, input, timeout, **kwargs):
        attempts.append(timeout)
        clock[0] += min(needs, timeout)
        if timeout < needs:
            raise subprocess.TimeoutExpired(command, timeout)
        code, payload = answer(json.loads(input))
        return subprocess.CompletedProcess(command, code, stdout=json.dumps(payload), stderr="")

    monkeypatch.setattr("spark_on_k8s.connect.subprocess.run", run)
    return attempts


def ok(request):
    return 0, {
        "schema_version": 1,
        "status": "ok",
        "spark_version": "4.3.0",
        "client_version": "4.3.0",
        "app_id": request["expected_app_id"],
    }


def test_wait_succeeds_when_the_default_check_would(cluster, monkeypatch, clock):
    sdk, _, _ = cluster
    handle = sdk.create_connect_server(server_tests.config())
    profile = ConnectProfile(endpoint="sc://localhost:15002", tls=False)
    attempts = child(monkeypatch, clock, needs=6, answer=ok)

    # `connect check` (15 seconds by default) passes with this client.
    assert profile.probe(expected_app_id=handle.run.app_id)["status"] == "ok"
    attempts.clear()

    result = sdk.wait_connect_server_ready(handle, profile=profile, timeout=600)
    assert attempts == [15]
    assert result["query_ready"] is True


def test_wait_rejects_late_final_identity_read(cluster, monkeypatch, clock):
    sdk, api, _ = cluster
    handle = sdk.create_connect_server(server_tests.config())
    profile = ConnectProfile(endpoint="sc://localhost:15002", tls=False)
    read = api.read_namespaced_service.side_effect

    def slow_final_read(*, name, **kwargs):
        if name == handle.service_name and clock[0] > 1000:
            clock[0] += 2
        return read(name=name, **kwargs)

    api.read_namespaced_service.side_effect = slow_final_read
    attempts = child(monkeypatch, clock, needs=1, answer=ok)
    with pytest.raises(ConnectServerTimeout) as error:
        sdk.wait_connect_server_ready(handle, profile=profile, timeout=2)

    assert error.value.handle == handle
    assert attempts == [2]
    api.delete_namespaced_service.assert_not_called()
    api.delete_namespaced_pod.assert_not_called()


@pytest.mark.parametrize("state", ["missing", "deleting", "terminated"])
@pytest.mark.parametrize("query_ok", [True, False])
def test_wait_reports_terminal_state_during_query_before_sleeping(
    cluster, monkeypatch, clock, state, query_ok
):
    from datetime import UTC, datetime

    sdk, api, objects = cluster
    handle = sdk.create_connect_server(server_tests.config())
    profile = ConnectProfile(endpoint="sc://localhost:15002", tls=False)

    def answer(request):
        if state == "missing":
            del objects["service"][handle.service_name]
        elif state == "deleting":
            objects["service"][handle.run.app_id].metadata.deletion_timestamp = datetime.now(UTC)
        else:
            objects["pod"][handle.run.driver_pod].status.phase = "Failed"
        if not query_ok:
            return 1, {"schema_version": 1, "status": "error", "error": "Query disconnected"}
        return ok(request)

    attempts = child(monkeypatch, clock, needs=1, answer=answer)
    with pytest.raises(ConnectServerError, match=f"status={state}") as error:
        sdk.wait_connect_server_ready(handle, profile=profile, timeout=2, poll_interval=5)

    assert error.value.handle == handle
    assert error.value.phase == "readiness"
    assert attempts == [2]
    assert clock[0] == 1001.0
    api.delete_namespaced_service.assert_not_called()
    api.delete_namespaced_pod.assert_not_called()


def test_wait_rechecks_kubernetes_after_a_malformed_client_error(cluster, monkeypatch, clock):
    sdk, api, _ = cluster
    handle = sdk.create_connect_server(server_tests.config())
    profile = ConnectProfile(endpoint="sc://localhost:15002", tls=False)

    def answer(request):
        api.read_namespaced_pod.side_effect = lambda **kwargs: None
        return 1, {"schema_version": 1, "status": "error", "code": "client_unavailable", "error": []}

    attempts = child(monkeypatch, clock, needs=1, answer=answer)
    with pytest.raises(ConnectServerError, match="empty response"):
        sdk.wait_connect_server_ready(handle, profile=profile, timeout=2, poll_interval=5)

    assert attempts == [2]
    api.delete_namespaced_service.assert_not_called()
    api.delete_namespaced_pod.assert_not_called()


def test_wait_timeout_says_that_another_application_answered(cluster, monkeypatch, clock):
    sdk, _, _ = cluster
    handle = sdk.create_connect_server(server_tests.config())
    profile = ConnectProfile(endpoint="sc://localhost:15002", tls=False)
    wrong = {
        "schema_version": 1,
        "status": "error",
        "error": "The endpoint is not the expected Spark application",
    }
    child(monkeypatch, clock, needs=1, answer=lambda request: (1, wrong))

    with pytest.raises(ConnectServerTimeout, match="not the expected Spark application") as error:
        sdk.wait_connect_server_ready(handle, profile=profile, timeout=60)
    assert error.value.handle == handle
