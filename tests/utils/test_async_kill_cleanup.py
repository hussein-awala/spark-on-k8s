from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import aiohttp
import pytest
from kubernetes_asyncio import client as k8s_async
from kubernetes_asyncio.stream import WsApiClient
from spark_on_k8s.utils import async_app_manager


def _exec_socket(frames=(b'\x03{"status":"Success"}',)):
    socket = MagicMock()
    socket.__aenter__.return_value.__aiter__.return_value = [
        SimpleNamespace(
            type=aiohttp.WSMsgType.ERROR if isinstance(frame, Exception) else aiohttp.WSMsgType.BINARY,
            data=frame,
        )
        for frame in frames
    ]
    return socket


@pytest.mark.parametrize("outcome", ["success", "api_error", "cancelled", "timeout"])
def test_kill_closes_websocket_and_outer_client(monkeypatch, outcome):
    async def check_cleanup():
        websocket = WsApiClient()
        context = AsyncMock()
        context.__aexit__.return_value = False
        clients = Mock()
        clients.client.return_value = context
        api = Mock()
        api.read_namespaced_pod = AsyncMock(
            return_value=SimpleNamespace(
                metadata=SimpleNamespace(name="actual-driver"),
                spec=SimpleNamespace(containers=[SimpleNamespace(name="spark-driver")]),
                status=SimpleNamespace(phase="Running"),
            )
        )
        ws_api = Mock(api_client=websocket)
        monkeypatch.setattr(
            async_app_manager.k8s_async,
            "CoreV1Api",
            Mock(side_effect=lambda *args, **kwargs: ws_api if "api_client" in kwargs else api),
        )
        monkeypatch.setattr(async_app_manager, "WsApiClient", Mock(return_value=websocket))
        request_started = asyncio.Event()
        error = async_app_manager.ApiException(status=403, reason="Exec forbidden")

        async def wait_for_status():
            request_started.set()
            await asyncio.Event().wait()
            yield

        socket = _exec_socket()

        async def execute(*args, **kwargs):
            if outcome == "api_error":
                raise error
            if outcome in {"cancelled", "timeout"}:
                socket.__aenter__.return_value.__aiter__.side_effect = wait_for_status
            return socket

        execute_mock = AsyncMock(side_effect=execute)
        ws_api.connect_get_namespaced_pod_exec = execute_mock
        manager = async_app_manager.AsyncSparkAppManager(k8s_client_manager=clients)
        try:
            if outcome == "timeout":
                # Expire the response budget as soon as the first receive suspends.
                timeout = asyncio.timeout
                budget = Mock(side_effect=lambda seconds: timeout(0))
                monkeypatch.setattr(async_app_manager, "asyncio", Mock(wraps=asyncio, timeout=budget))
            task = asyncio.create_task(manager.kill_app(namespace="analytics", pod_name="actual-driver"))
            if outcome == "cancelled":
                await asyncio.wait_for(request_started.wait(), timeout=1)
                task.cancel()
                with pytest.raises(asyncio.CancelledError) as raised:
                    await task
                expected_error = raised.value
            elif outcome == "timeout":
                with pytest.raises(RuntimeError, match="did not confirm") as raised:
                    await asyncio.wait_for(task, timeout=1)
                expected_error = raised.value
                assert request_started.is_set()
                budget.assert_called_once_with(10)
            elif outcome == "api_error":
                with pytest.raises(async_app_manager.ApiException) as raised:
                    await task
                assert raised.value is error
                expected_error = error
            else:
                assert await task is None
                expected_error = None

            execute_mock.assert_awaited_once_with(
                "actual-driver",
                "analytics",
                command=["/bin/sh", "-c", "kill 1"],
                container="spark-driver",
                stderr=True,
                stdin=False,
                stdout=True,
                tty=False,
                _preload_content=False,
            )
            if outcome != "api_error":
                socket.__aexit__.assert_awaited_once()
            context.__aexit__.assert_awaited_once()
            assert context.__aexit__.await_args.args[1] is expected_error
            assert websocket.rest_client.pool_manager.closed
        finally:
            # Keep the failing baseline probe from leaking its real aiohttp session.
            await websocket.close()

    asyncio.run(check_cleanup())


def test_kill_execs_against_the_cluster_of_an_explicit_client_configuration(monkeypatch):
    """An explicit configuration is never the process default, so the exec client must be given it."""
    from spark_on_k8s.k8s import async_client

    configuration = k8s_async.Configuration(host="https://configured-cluster.example")
    configuration.api_key = {"BearerToken": "Bearer test-token"}
    monkeypatch.setattr(async_client.config, "load_kube_config", AsyncMock())
    monkeypatch.setattr(
        k8s_async.CoreV1Api,
        "read_namespaced_pod",
        AsyncMock(
            return_value=SimpleNamespace(
                metadata=SimpleNamespace(name="actual-driver", annotations=None),
                spec=SimpleNamespace(containers=[SimpleNamespace(name="driver")]),
                status=SimpleNamespace(phase="Running"),
            )
        ),
    )
    requests = []

    async def request(self, method, url, headers=None, **kwargs):
        requests.append((url, dict(headers or {})))
        return _exec_socket()

    monkeypatch.setattr(WsApiClient, "request", request)
    manager = async_app_manager.AsyncSparkAppManager(
        k8s_client_manager=async_client.KubernetesAsyncClientManager(
            client_configuration=configuration, in_cluster=False
        )
    )

    asyncio.run(manager.kill_app(namespace="analytics", pod_name="actual-driver"))

    [(url, headers)] = requests
    assert url == "https://configured-cluster.example/api/v1/namespaces/analytics/pods/actual-driver/exec"
    assert headers["authorization"] == "Bearer test-token"


@pytest.mark.parametrize(
    "frames,error",
    [
        ([b'\x03{"status":"Failure","message":"private Kubernetes error"}'], "failed"),
        ([b"\x03not JSON"], "confirm"),
        ([b'\x03{"status":"Unknown"}'], "confirm"),
        ([ConnectionError("private Kubernetes error")], "confirm"),
        ([b'\x01{"status":"Success"}'], "confirm"),
        ([b"\x03", b"\x02diagnostic output", b'\x03{"status":"Success"}'], None),
    ],
    ids=["failure", "malformed-status", "unknown-status", "socket-error", "stdout-only", "success"],
)
def test_kill_requires_successful_kubernetes_exec_status(monkeypatch, frames, error):
    clients = Mock()
    context = MagicMock()
    clients.client.return_value = context
    context.__aenter__.return_value.configuration = k8s_async.Configuration()
    monkeypatch.setattr(
        k8s_async.CoreV1Api,
        "read_namespaced_pod",
        AsyncMock(
            return_value=SimpleNamespace(
                metadata=SimpleNamespace(name="driver"),
                spec=SimpleNamespace(containers=[SimpleNamespace(name="driver")]),
                status=SimpleNamespace(phase="Running"),
            )
        ),
    )
    socket = _exec_socket(frames)
    connect = Mock(return_value=socket)
    monkeypatch.setattr(aiohttp.ClientSession, "ws_connect", connect)
    manager = async_app_manager.AsyncSparkAppManager(k8s_client_manager=clients)
    call = manager.kill_app(namespace="analytics", pod_name="driver")
    if error is None:
        assert asyncio.run(call) is None
    else:
        with pytest.raises(RuntimeError, match=error) as raised:
            asyncio.run(call)
        assert "private Kubernetes error" not in str(raised.value)
    connect.assert_called_once()
    socket.__aexit__.assert_awaited_once()
    context.__aexit__.assert_awaited_once()
