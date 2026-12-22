from __future__ import annotations

from unittest import mock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from kubernetes_asyncio.client import ApiException
from spark_on_k8s.api.app import router
from spark_on_k8s.utils.spark_app_status import SparkAppTargetError


@pytest.mark.parametrize("query, force", [("", False), ("?force=false", False), ("?force=true", True)])
def test_delete_app_forwards_force(query, force):
    app = FastAPI()
    app.include_router(router)
    with mock.patch("spark_on_k8s.api.app.AsyncSparkAppManager") as manager_class:
        manager_class.return_value.delete_app = mock.AsyncMock()

        response = TestClient(app).delete(f"/app/test-namespace/test-app{query}")

    assert response.status_code == 200
    manager_class.return_value.delete_app.assert_awaited_once_with(
        namespace="test-namespace", app_id="test-app", force=force
    )


def test_kill_app_forwards_the_target_and_returns_success():
    app = FastAPI()
    app.include_router(router)
    with mock.patch("spark_on_k8s.api.app.AsyncSparkAppManager") as manager_class:
        manager_class.return_value.kill_app = mock.AsyncMock()
        response = TestClient(app).patch("/app/analytics/app-1")
    assert response.status_code == 200
    assert response.content == b""
    manager_class.return_value.kill_app.assert_awaited_once_with(namespace="analytics", app_id="app-1")


@pytest.mark.parametrize(
    "error, status",
    [
        # The driver finished, disappeared or is ambiguous between listing and the action.
        (SparkAppTargetError("Pod private-driver is not running"), 409),
        (SparkAppTargetError("No pods found for app private-app"), 409),
        (SparkAppTargetError("Multiple driver pods found for app private-app; use a run receipt"), 409),
        (ApiException(status=404, reason="private Kubernetes body"), 404),
        (ApiException(status=403, reason="private Kubernetes body"), 403),
        (ApiException(status=409, reason="private Kubernetes body"), 409),
        (ApiException(status=500, reason="private Kubernetes body"), 500),
    ],
)
@pytest.mark.parametrize("method, manager_method", [("PATCH", "kill_app"), ("DELETE", "delete_app")])
def test_app_action_reports_target_state_errors_with_their_status(method, manager_method, error, status):
    # The Airflow task UI relays 403/404/409 as specific messages and every other status as unavailable.
    app = FastAPI()
    app.include_router(router)
    with mock.patch("spark_on_k8s.api.app.AsyncSparkAppManager") as manager_class:
        setattr(manager_class.return_value, manager_method, mock.AsyncMock(side_effect=error))
        response = TestClient(app).request(method, "/app/analytics/app-1")
    assert response.status_code == status
    assert "private" not in response.text


@pytest.mark.parametrize("method, manager_method", [("PATCH", "kill_app"), ("DELETE", "delete_app")])
def test_failed_app_action_returns_a_safe_error_and_logs_details(caplog, method, manager_method):
    app = FastAPI()
    app.include_router(router)
    with mock.patch("spark_on_k8s.api.app.AsyncSparkAppManager") as manager_class:
        action = mock.AsyncMock(side_effect=RuntimeError("private Kubernetes failure details"))
        setattr(manager_class.return_value, manager_method, action)
        response = TestClient(app).request(method, "/app/analytics/app-1")
    assert response.status_code == 500
    assert "please contact the administrator" in response.text
    assert "private Kubernetes failure details" not in response.text
    assert "private Kubernetes failure details" in caplog.text
    action.assert_awaited_once()


@pytest.mark.parametrize("method, manager_method", [("PATCH", "kill_app"), ("DELETE", "delete_app")])
@pytest.mark.parametrize("delay", ["15", "0", None, "invalid", "１２"])
def test_throttled_app_action_reports_the_retry_delay_without_replaying(method, manager_method, delay):
    from spark_on_k8s.api.utils import install_error_handlers

    app = FastAPI()
    install_error_handlers(app)
    app.include_router(router)
    error = ApiException(status=429, reason="private Kubernetes details")
    if delay is not None:
        error.headers = {"Retry-After": delay, "X-Upstream": "private"}
    with mock.patch("spark_on_k8s.api.app.AsyncSparkAppManager") as manager_class:
        action = mock.AsyncMock(side_effect=error)
        setattr(manager_class.return_value, manager_method, action)
        response = TestClient(app).request(method, "/app/analytics/report")

    action.assert_awaited_once()
    assert response.status_code == 429
    assert response.json()["error"]["code"] == "too_many_requests"
    assert response.headers.get("Retry-After") == (delay if delay in {"15", "0"} else None)
    assert "X-Upstream" not in response.headers
    assert "private" not in response.text


def test_throttled_driver_exec_upgrade_is_reported_once(monkeypatch):
    from types import SimpleNamespace

    import aiohttp
    from kubernetes_asyncio import client as k8s
    from multidict import CIMultiDict
    from spark_on_k8s.api import KubernetesClientSingleton, audit
    from spark_on_k8s.api.main import app
    from spark_on_k8s.k8s import async_client

    manager = async_client.KubernetesAsyncClientManager(
        client_configuration=k8s.Configuration(host="https://cluster.example"), in_cluster=False
    )
    monkeypatch.setattr(KubernetesClientSingleton, "client_manager", manager)
    monkeypatch.setattr(async_client.config, "load_kube_config", mock.AsyncMock())
    pod = SimpleNamespace(
        metadata=SimpleNamespace(name="report-driver"),
        status=SimpleNamespace(phase="Running"),
        spec=SimpleNamespace(containers=[SimpleNamespace(name="driver")]),
    )
    monkeypatch.setattr(
        k8s.CoreV1Api, "list_namespaced_pod", mock.AsyncMock(return_value=SimpleNamespace(items=[pod]))
    )
    # Exercise WsApiClient and aiohttp's upgrade handling. The real handshake
    # failure is a WSServerHandshakeError, unlike a failed REST lookup.
    rejected = mock.Mock(
        status=429,
        headers=CIMultiDict({"retry-after": "15", "X-Upstream": "private"}),
        history=(),
        request_info=SimpleNamespace(real_url="https://cluster.example/exec"),
    )
    request = mock.AsyncMock(return_value=rejected)
    monkeypatch.setattr(aiohttp.ClientSession, "request", request)
    result = TestClient(app).patch("/app/analytics/report")

    request.assert_awaited_once()
    assert "/pods/report-driver/exec?" in str(request.await_args.args[1])
    assert result.status_code == 429
    assert result.headers["Retry-After"] == "15"
    assert "X-Upstream" not in result.headers
    assert result.json()["error"]["code"] == "too_many_requests"
    assert 'spark_on_k8s_api_kubernetes_errors_total{status_class="4xx"} 1' in audit.metric_lines()
    assert (
        'spark_on_k8s_api_audit_events_total{event="app.kill",outcome="rejected",code="too_many_requests"} 1'
        in audit.metric_lines()
    )
