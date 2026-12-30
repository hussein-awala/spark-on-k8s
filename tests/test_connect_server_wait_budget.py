"""Connect readiness and deletion observations share one budget across all polls."""

from __future__ import annotations

import importlib.util
import json
import subprocess
from pathlib import Path

import pytest
from kubernetes.client.exceptions import ApiException
from spark_on_k8s.connect import ConnectProfile
from spark_on_k8s.connect_server import (
    ConnectServerDeletionTimeout,
    ConnectServerError,
    ConnectServerOwnershipError,
    ConnectServerTimeout,
)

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


def test_wait_deleted_checks_all_resources_each_poll_under_one_budget(cluster, monkeypatch, clock):
    sdk, api, objects = cluster
    handle = sdk.create_connect_server(server_tests.config())
    del objects["pod"][handle.run.driver_pod]
    api.read_namespaced_pod.reset_mock()
    api.read_namespaced_service.reset_mock()
    services = iter([handle.service_name, handle.run.app_id])

    def remove_next(seconds):
        assert seconds == 2
        clock[0] += seconds
        del objects["service"][next(services)]

    monkeypatch.setattr("spark_on_k8s.utils.run.time.sleep", remove_next)
    assert sdk.wait_connect_server_deleted(handle, timeout=5, poll_interval=2) == {
        "status": "absent",
        "remaining_resources": [],
    }
    assert [call.kwargs["_request_timeout"] for call in api.read_namespaced_pod.call_args_list] == [5, 3, 1]
    assert api.read_namespaced_service.call_count == 6
    api.delete_namespaced_service.assert_not_called()
    api.delete_namespaced_pod.assert_not_called()


def test_wait_deleted_rechecks_absent_names_for_replacement(cluster, monkeypatch):
    sdk, api, objects = cluster
    handle = sdk.create_connect_server(server_tests.config())
    service = objects["service"].pop(handle.service_name)

    def replace(seconds):
        service.metadata.uid = "replacement"
        objects["service"][handle.service_name] = service

    monkeypatch.setattr("spark_on_k8s.utils.run.time.sleep", replace)
    with pytest.raises(ConnectServerOwnershipError):
        sdk.wait_connect_server_deleted(handle)
    api.delete_namespaced_service.assert_not_called()
    api.delete_namespaced_pod.assert_not_called()


def test_wait_deleted_timeout_reports_last_complete_poll(cluster, clock):
    sdk, api, objects = cluster
    handle = sdk.create_connect_server(server_tests.config())
    objects["pod"][handle.run.driver_pod].status.phase = "Failed"
    del objects["service"][handle.service_name]
    with pytest.raises(ConnectServerDeletionTimeout) as error:
        sdk.wait_connect_server_deleted(handle, timeout=3, poll_interval=10)
    assert clock[0] == 1003
    assert error.value.handle == handle
    assert error.value.remaining_resources == ["driver", "driver_service"]
    api.delete_namespaced_service.assert_not_called()
    api.delete_namespaced_pod.assert_not_called()


def test_wait_deleted_late_final_404_is_not_confirmation(cluster, clock):
    sdk, api, objects = cluster
    handle = sdk.create_connect_server(server_tests.config())
    objects["pod"].clear()

    def missing(*, name, **kwargs):
        if name == handle.service_name:
            clock[0] += 5
        raise ApiException(status=404)

    api.read_namespaced_service.side_effect = missing
    with pytest.raises(ConnectServerDeletionTimeout, match="No complete observation") as error:
        sdk.wait_connect_server_deleted(handle, timeout=4)
    assert error.value.remaining_resources is None


def test_wait_deleted_rejects_bad_inputs_and_propagates_uncertainty(cluster):
    from urllib3.exceptions import MaxRetryError, NewConnectionError, ReadTimeoutError

    sdk, api, _ = cluster
    handle = sdk.create_connect_server(server_tests.config())
    api.read_namespaced_pod.reset_mock()
    for target, options in [(None, {}), (handle, {"timeout": 0}), (handle, {"poll_interval": float("nan")})]:
        with pytest.raises(ValueError):
            sdk.wait_connect_server_deleted(target, **options)
    api.read_namespaced_pod.assert_not_called()
    for failure in (ApiException(status=403), MaxRetryError(None, "/", NewConnectionError(None, "offline"))):
        api.read_namespaced_pod.side_effect = failure
        with pytest.raises(type(failure)) as error:
            sdk.wait_connect_server_deleted(handle)
        assert error.value is failure
    api.read_namespaced_pod.side_effect = MaxRetryError(None, "/", ReadTimeoutError(None, "/", "slow"))
    with pytest.raises(ConnectServerDeletionTimeout):
        sdk.wait_connect_server_deleted(handle)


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
