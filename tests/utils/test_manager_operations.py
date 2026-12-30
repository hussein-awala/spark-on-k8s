from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import aiohttp
import pytest
from spark_on_k8s.utils import app_manager, async_app_manager
from websocket import WebSocketConnectionClosedException


def driver_pod(phase="Running"):
    return SimpleNamespace(
        metadata=SimpleNamespace(
            name="actual-driver", uid="driver-uid", labels={"spark-app-id": "report-123"}
        ),
        spec=SimpleNamespace(
            containers=[SimpleNamespace(name="spark-driver"), SimpleNamespace(name="metrics")]
        ),
        status=SimpleNamespace(phase=phase),
    )


@pytest.fixture(params=["sync", "async"])
def manager_case(request, monkeypatch):
    asynchronous = request.param == "async"
    module = async_app_manager if asynchronous else app_manager
    client_module = module.k8s_async if asynchronous else module.k8s
    manager_type = module.AsyncSparkAppManager if asynchronous else module.SparkAppManager
    api = MagicMock()
    if asynchronous:
        for name in ["read_namespaced_pod", "list_namespaced_pod", "delete_namespaced_pod"]:
            setattr(api, name, AsyncMock())
    api.read_namespaced_pod.return_value = driver_pod()
    api.list_namespaced_pod.return_value = SimpleNamespace(items=[driver_pod()])
    clients = Mock()
    context = MagicMock()
    context.__exit__.return_value = False
    context.__aexit__.return_value = False
    clients.client.return_value = context
    websocket = MagicMock()
    websocket.close = AsyncMock()
    websocket.__aenter__.return_value = websocket

    async def close_websocket(*args):
        await websocket.close()

    websocket.__aexit__.side_effect = close_websocket
    ws_api = Mock(api_client=websocket)

    def make_api(*args, **kwargs):
        return ws_api if "api_client" in kwargs else api

    monkeypatch.setattr(client_module, "CoreV1Api", Mock(side_effect=make_api))
    if asynchronous:
        monkeypatch.setattr(module, "WsApiClient", Mock(return_value=websocket))
        execute = AsyncMock()
        ws_api.connect_get_namespaced_pod_exec = execute
        execute.return_value.__aenter__.return_value.__aiter__.return_value = [
            SimpleNamespace(type=aiohttp.WSMsgType.BINARY, data=b'\x03{"status":"Success"}')
        ]
    else:
        execute = Mock()
        execute.return_value.read_channel.return_value = '{"status":"Success"}'
        monkeypatch.setattr(module, "stream", execute)
    manager = manager_type(k8s_client_manager=clients)

    def call(method, **kwargs):
        result = getattr(manager, method)(namespace="analytics", **kwargs)
        return asyncio.run(result) if asynchronous else result

    def assert_closed(error=None):
        if asynchronous:
            context.__aexit__.assert_awaited_once()
            args = context.__aexit__.await_args.args
        else:
            context.__exit__.assert_called_once()
            args = context.__exit__.call_args.args
        assert args[1] is error

    return SimpleNamespace(
        api=api,
        call=call,
        module=module,
        manager=manager,
        clients=clients,
        execute=execute,
        websocket=websocket,
        asynchronous=asynchronous,
        assert_closed=assert_closed,
    )


@pytest.mark.parametrize("method", ["app_status", "kill_app", "delete_app"])
def test_operations_require_a_target(manager_case, method):
    with pytest.raises(ValueError, match="Either pod_name or app_id must be specified"):
        manager_case.call(method)

    manager_case.api.read_namespaced_pod.assert_not_called()
    manager_case.api.list_namespaced_pod.assert_not_called()
    manager_case.api.delete_namespaced_pod.assert_not_called()
    manager_case.execute.assert_not_called()


@pytest.mark.parametrize("method", ["kill_app", "delete_app"])
def test_missing_application_never_mutates_resources(manager_case, method):
    manager_case.api.list_namespaced_pod.return_value = SimpleNamespace(items=[])

    with pytest.raises(ValueError, match="No pods found for app absent") as raised:
        manager_case.call(method, app_id="absent")

    manager_case.api.list_namespaced_pod.assert_called_once_with(
        namespace="analytics", label_selector="spark-app-id=absent,spark-role=driver"
    )
    manager_case.api.delete_namespaced_pod.assert_not_called()
    manager_case.execute.assert_not_called()
    manager_case.assert_closed(raised.value)


@pytest.mark.parametrize("target", [{"pod_name": "actual-driver"}, {"app_id": "report-123"}])
def test_kill_targets_the_selected_pod_and_driver_container(manager_case, target):
    manager_case.call("kill_app", **target)

    if "pod_name" in target:
        manager_case.api.read_namespaced_pod.assert_called_once_with(
            namespace="analytics", name="actual-driver"
        )
        manager_case.api.list_namespaced_pod.assert_not_called()
    else:
        manager_case.api.list_namespaced_pod.assert_called_once_with(
            namespace="analytics", label_selector="spark-app-id=report-123,spark-role=driver"
        )
        manager_case.api.read_namespaced_pod.assert_not_called()
    args = () if manager_case.asynchronous else (manager_case.api.connect_get_namespaced_pod_exec,)
    manager_case.execute.assert_called_once_with(
        *args,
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
    if manager_case.asynchronous:
        manager_case.execute.assert_awaited_once()
        manager_case.websocket.close.assert_awaited_once()
    manager_case.assert_closed()


@pytest.mark.parametrize(
    "annotations,containers",
    [
        ({"kubectl.kubernetes.io/default-container": "spark-driver"}, ["istio-proxy", "spark-driver"]),
        (None, ["istio-proxy", "driver"]),
    ],
    ids=["template-annotation", "default-driver-name"],
)
def test_kill_targets_the_driver_container_after_a_sidecar_is_injected_first(
    manager_case, annotations, containers
):
    # Mutating webhooks can prepend sidecars; PID 1 of the first container is not the driver.
    pod = driver_pod()
    pod.metadata.annotations = annotations
    pod.spec.containers = [SimpleNamespace(name=name) for name in containers]
    manager_case.api.read_namespaced_pod.return_value = pod

    manager_case.call("kill_app", pod_name="actual-driver")

    assert manager_case.execute.call_args.kwargs["container"] == containers[-1]


def test_kill_by_app_id_refuses_an_ambiguous_driver_selection(manager_case):
    manager_case.api.list_namespaced_pod.return_value = SimpleNamespace(items=[driver_pod(), driver_pod()])

    with pytest.raises(ValueError, match="Multiple driver pods found for app report-123") as raised:
        manager_case.call("kill_app", app_id="report-123")

    manager_case.execute.assert_not_called()
    manager_case.assert_closed(raised.value)


@pytest.mark.parametrize("phase", ["Pending", "Succeeded", "Failed"])
def test_kill_does_not_exec_into_a_nonrunning_pod(manager_case, phase):
    manager_case.api.read_namespaced_pod.return_value = driver_pod(phase)

    if manager_case.asynchronous:
        with pytest.raises(ValueError, match="Pod actual-driver is not running") as raised:
            manager_case.call("kill_app", pod_name="actual-driver")
        manager_case.assert_closed(raised.value)
    else:
        assert manager_case.call("kill_app", pod_name="actual-driver") is None
        manager_case.assert_closed()

    manager_case.execute.assert_not_called()
    manager_case.websocket.close.assert_not_called()


@pytest.mark.parametrize("target", [{"pod_name": "actual-driver"}, {"app_id": "report-123"}])
@pytest.mark.parametrize("force", [False, True])
def test_delete_uses_foreground_propagation_and_explicit_force(manager_case, target, force):
    manager_case.call("delete_app", force=force, **target)

    if "app_id" in target:
        manager_case.api.list_namespaced_pod.assert_called_once_with(
            namespace="analytics", label_selector="spark-app-id=report-123,spark-role=driver"
        )
    else:
        manager_case.api.list_namespaced_pod.assert_not_called()
    manager_case.api.delete_namespaced_pod.assert_called_once()
    kwargs = manager_case.api.delete_namespaced_pod.call_args.kwargs
    assert kwargs["name"] == "actual-driver"
    assert kwargs["namespace"] == "analytics"
    assert kwargs["body"].propagation_policy == "Foreground"
    assert kwargs["body"].grace_period_seconds == (0 if force else None)
    if manager_case.asynchronous:
        manager_case.api.delete_namespaced_pod.assert_awaited_once()
    manager_case.assert_closed()


@pytest.mark.parametrize("target", [{"pod_name": "actual-driver"}, {"app_id": "report-123"}])
def test_delete_by_app_id_is_conditional_on_the_selected_driver_uid(manager_case, target):
    # A driver replaced after the label lookup must not be deleted in its place.
    selected = driver_pod()
    selected.metadata.uid = "selected-uid"
    manager_case.api.list_namespaced_pod.return_value = SimpleNamespace(items=[selected])

    manager_case.call("delete_app", **target)

    preconditions = manager_case.api.delete_namespaced_pod.call_args.kwargs["body"].preconditions
    if "app_id" in target:
        assert preconditions.uid == "selected-uid"
    else:
        assert preconditions is None


@pytest.mark.parametrize("uid", [None, "", " "])
@pytest.mark.parametrize("force", [False, True])
def test_delete_by_app_id_refuses_to_delete_without_a_driver_uid(manager_case, uid, force):
    selected = driver_pod()
    selected.metadata.uid = uid
    manager_case.api.list_namespaced_pod.return_value = SimpleNamespace(items=[selected])

    with pytest.raises(ValueError, match="driver UID") as raised:
        manager_case.call("delete_app", app_id="report-123", force=force)

    manager_case.api.delete_namespaced_pod.assert_not_called()
    manager_case.assert_closed(raised.value)


@pytest.mark.parametrize(
    "method,api_method", [("kill_app", "read_namespaced_pod"), ("delete_app", "delete_namespaced_pod")]
)
def test_operation_failures_propagate_and_release_the_client(manager_case, method, api_method):
    error = manager_case.module.ApiException(status=403, reason="Forbidden")
    getattr(manager_case.api, api_method).side_effect = error

    with pytest.raises(manager_case.module.ApiException) as raised:
        manager_case.call(method, pod_name="actual-driver")

    assert raised.value is error
    manager_case.execute.assert_not_called()
    manager_case.assert_closed(error)


def test_list_apps_selects_drivers_and_returns_application_ids(monkeypatch):
    api = Mock()
    first = driver_pod()
    second = driver_pod()
    second.metadata.labels = {"spark-app-id": "other-456"}
    first.metadata.namespace = second.metadata.namespace = "analytics"
    api.list_namespaced_pod.return_value = app_manager.k8s.V1PodList(
        items=[first, second], metadata=app_manager.k8s.V1ListMeta()
    )
    monkeypatch.setattr(app_manager.k8s, "CoreV1Api", Mock(return_value=api))
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())

    assert manager.list_apps("analytics") == ["report-123", "other-456"]
    api.list_namespaced_pod.assert_called_once_with(
        namespace="analytics", label_selector="spark-role=driver", limit=200, _continue=None
    )


def test_list_apps_skips_drivers_not_submitted_by_this_client(monkeypatch):
    # spark-submit cluster mode and other launchers also label drivers with spark-role=driver.
    api = Mock()
    native = driver_pod()
    native.metadata.labels = {"spark-role": "driver", "spark-app-selector": "spark-0123"}
    unlabeled = driver_pod()
    unlabeled.metadata.labels = None
    pods = [native, driver_pod(), unlabeled]
    for pod in pods:
        pod.metadata.namespace = "analytics"
    api.list_namespaced_pod.return_value = app_manager.k8s.V1PodList(
        items=pods, metadata=app_manager.k8s.V1ListMeta()
    )
    monkeypatch.setattr(app_manager.k8s, "CoreV1Api", Mock(return_value=api))
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())

    assert manager.list_apps("analytics") == ["report-123"]


def test_status_with_supplied_client_does_not_acquire_another_client(manager_case):
    status = manager_case.call("app_status", pod_name="actual-driver", client=manager_case.api)

    assert status.value == "Running"
    manager_case.api.read_namespaced_pod.assert_called_once_with(namespace="analytics", name="actual-driver")
    manager_case.api.list_namespaced_pod.assert_not_called()
    manager_case.clients.client.assert_not_called()


@pytest.mark.parametrize(
    "frames,message",
    [
        ([b"\x02diagnostic output", b'\x03{"status":"Success"}'], None),
        ([b'\x03{"status":"Failure","details":{"causes":[{"message":"1"}]}}'], "exit code 1"),
        ([b'\x03{"status":"Failure","details":{"causes":[{"message":"0"}]}}'], "failed"),
        ([b'\x03{"status":"Failure","message":"private error"}'], "failed"),
        ([b"\x03not JSON"], "exit status"),
        ([b'\x03{"status":"Unknown"}'], "exit status"),
        ([b'\x01{"status":"Success"}'], "exit status"),
        ([b"\xff\x03"], "no valid exit status"),
        ([], "exit status"),
    ],
    ids=[
        "success",
        "failed",
        "contradictory",
        "no-details",
        "malformed",
        "unknown",
        "stdout",
        "v5-end",
        "closed",
    ],
)
def test_sync_kill_observes_exec_status_and_closes_websocket(monkeypatch, frames, message):
    from kubernetes.stream import ws_client

    api = Mock()
    api.read_namespaced_pod.return_value = driver_pod()
    monkeypatch.setattr(app_manager.k8s, "CoreV1Api", Mock(return_value=api))
    # Exercise the Kubernetes client's actual channel demultiplexing without a network connection.
    socket = Mock(subprotocol="v5.channel.k8s.io")
    socket.recv_data_frame.side_effect = [
        *((ws_client.ABNF.OPCODE_BINARY, SimpleNamespace(data=data)) for data in frames),
        (ws_client.ABNF.OPCODE_CLOSE, None),
    ]
    monkeypatch.setattr(ws_client, "select", SimpleNamespace(select=lambda *args: ([socket.sock], [], [])))
    monkeypatch.setattr(ws_client, "create_websocket", Mock(return_value=socket))
    session = ws_client.WSClient(None, "wss://cluster.example", {}, capture_all=True)
    monkeypatch.setattr(app_manager, "stream", Mock(return_value=session))
    clients = MagicMock()
    manager = app_manager.SparkAppManager(k8s_client_manager=clients)

    if message:
        with pytest.raises(ValueError, match=message) as raised:
            manager.kill_app(namespace="analytics", pod_name="actual-driver")
        assert "private error" not in str(raised.value)
    else:
        manager.kill_app(namespace="analytics", pod_name="actual-driver")
        # A completed command need not wait for the peer to close the connection.
        assert socket.recv_data_frame.call_count == len(frames)

    socket.close.assert_called_once()
    clients.client.return_value.__exit__.assert_called_once()
    api.delete_namespaced_pod.assert_not_called()


def test_sync_kill_uses_one_deadline_for_all_status_reads(monkeypatch):
    from unittest.mock import call

    from spark_on_k8s.utils import run

    api = Mock()
    api.read_namespaced_pod.return_value = driver_pod()
    monkeypatch.setattr(app_manager.k8s, "CoreV1Api", Mock(return_value=api))
    session = Mock()
    session.read_channel.return_value = ""
    monkeypatch.setattr(app_manager, "stream", Mock(return_value=session))
    monkeypatch.setattr(run, "time", SimpleNamespace(monotonic=Mock(side_effect=[0, 0, 6, 10])))
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())

    with pytest.raises(ValueError, match="within 10 seconds"):
        manager.kill_app(namespace="analytics", pod_name="actual-driver")

    assert session.update.call_args_list == [call(timeout=10), call(timeout=4)]
    session.close.assert_called_once()


def test_sync_kill_releases_websocket_on_interruption(monkeypatch):
    api = Mock()
    api.read_namespaced_pod.return_value = driver_pod()
    monkeypatch.setattr(app_manager.k8s, "CoreV1Api", Mock(return_value=api))
    session = Mock()
    session.read_channel.side_effect = KeyboardInterrupt
    monkeypatch.setattr(app_manager, "stream", Mock(return_value=session))
    manager = app_manager.SparkAppManager(k8s_client_manager=MagicMock())

    with pytest.raises(KeyboardInterrupt):
        manager.kill_app(namespace="analytics", pod_name="actual-driver")

    session.close.assert_called_once()


@pytest.mark.parametrize(
    "reply,message",
    [
        (
            WebSocketConnectionClosedException("abrupt closure"),
            "Kubernetes did not confirm the driver kill command",
        ),
        ('{"status":"Failure","message":"private error"}', "Driver kill command failed"),
    ],
)
def test_sync_kill_reports_an_unconfirmed_or_failed_command_through_click(monkeypatch, reply, message):
    from click.testing import CliRunner
    from spark_on_k8s.cli.app import app_cli

    api = Mock()
    api.list_namespaced_pod.return_value.items = [driver_pod()]
    monkeypatch.setattr(app_manager.k8s, "CoreV1Api", Mock(return_value=api))
    clients = MagicMock()
    monkeypatch.setattr(app_manager, "KubernetesClientManager", Mock(return_value=clients))
    session = Mock()
    session.read_channel.side_effect = [reply]
    execute = Mock(return_value=session)
    monkeypatch.setattr(app_manager, "stream", execute)

    result = CliRunner().invoke(app_cli, ["kill", "--namespace", "analytics", "--app-id", "report-123"])

    assert result.exit_code == 1
    assert isinstance(result.exception, SystemExit)
    assert result.stderr == f"Error: {message}\n"
    execute.assert_called_once()
    session.close.assert_called_once()
    clients.client.return_value.__exit__.assert_called_once()
    api.delete_namespaced_pod.assert_not_called()


@pytest.mark.parametrize("force", [False, True])
def test_named_delete_carries_uid_without_an_extra_read(manager_case, force):
    manager_case.call("delete_app", pod_name="actual-driver", expected_driver_uid="driver-uid", force=force)
    manager_case.api.read_namespaced_pod.assert_not_called()
    manager_case.api.list_namespaced_pod.assert_not_called()
    manager_case.api.delete_namespaced_pod.assert_called_once()
    options = manager_case.api.delete_namespaced_pod.call_args.kwargs["body"]
    assert options.preconditions.uid == "driver-uid"
    assert options.grace_period_seconds == (0 if force else None)
    assert options.propagation_policy == "Foreground"


@pytest.mark.parametrize(
    "method,target", [("kill_app", {"pod_name": "actual-driver"}), ("delete_app", {"app_id": "report-123"})]
)
def test_actions_reject_a_changed_driver(manager_case, method, target):
    from spark_on_k8s.utils.spark_app_status import SparkAppTargetError

    with pytest.raises(SparkAppTargetError, match="driver has changed"):
        manager_case.call(method, **target, expected_driver_uid="old-uid")
    manager_case.execute.assert_not_called()
    manager_case.api.delete_namespaced_pod.assert_not_called()
