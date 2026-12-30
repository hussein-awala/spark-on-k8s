from __future__ import annotations

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from spark_on_k8s.utils import async_app_manager


@pytest.fixture
def log_lookup(monkeypatch):
    api = Mock()
    api.list_namespaced_pod = AsyncMock(
        return_value=SimpleNamespace(
            items=[SimpleNamespace(metadata=SimpleNamespace(name="selected-driver"))]
        )
    )
    api.read_namespaced_pod = AsyncMock(
        return_value=SimpleNamespace(
            status=SimpleNamespace(phase="Running"),
            spec=SimpleNamespace(
                containers=[SimpleNamespace(name="spark-driver"), SimpleNamespace(name="metrics")]
            ),
        )
    )
    context = AsyncMock()
    context.__aexit__.return_value = False
    clients = Mock()
    clients.client.return_value = context
    watcher = MagicMock()
    watcher.__aenter__.return_value = watcher
    watcher.__aexit__.return_value = False

    async def log_lines():
        yield "first"
        yield "second"

    watcher.stream.return_value = log_lines()
    watch_factory = Mock(return_value=watcher)
    monkeypatch.setattr(async_app_manager.watch, "Watch", watch_factory)
    monkeypatch.setattr(async_app_manager.k8s_async, "CoreV1Api", Mock(return_value=api))
    manager = async_app_manager.AsyncSparkAppManager(k8s_client_manager=clients)

    async def collect(**kwargs):
        return [line async for line in manager.logs_streamer(namespace="analytics", **kwargs)]

    return SimpleNamespace(
        api=api,
        clients=clients,
        context=context,
        watcher=watcher,
        watch_factory=watch_factory,
        collect=collect,
    )


@pytest.mark.parametrize("tail_lines", [-1, 0, 7])
def test_async_logs_resolve_app_id_and_forward_tail_limit(log_lookup, tail_lines):
    assert asyncio.run(log_lookup.collect(app_id="report-123", tail_lines=tail_lines)) == ["first", "second"]

    log_lookup.api.list_namespaced_pod.assert_awaited_once_with(
        namespace="analytics", label_selector="spark-app-id=report-123,spark-role=driver"
    )
    log_lookup.api.read_namespaced_pod.assert_awaited_once_with(namespace="analytics", name="selected-driver")
    log_lookup.watcher.stream.assert_called_once_with(
        log_lookup.api.read_namespaced_pod_log,
        namespace="analytics",
        name="selected-driver",
        container="spark-driver",
        tail_lines=tail_lines if tail_lines > 0 else None,
        follow=True,
    )
    assert log_lookup.context.__aexit__.await_count == 2
    assert all(args.args == (None, None, None) for args in log_lookup.context.__aexit__.await_args_list)
    log_lookup.watcher.__aexit__.assert_awaited_once_with(None, None, None)


def test_async_logs_require_a_target_before_acquiring_resources(log_lookup):
    with pytest.raises(ValueError, match="Either pod_name or app_id must be specified"):
        asyncio.run(log_lookup.collect())

    log_lookup.clients.client.assert_not_called()
    log_lookup.watch_factory.assert_not_called()


def test_async_logs_missing_app_closes_lookup_client(log_lookup):
    log_lookup.api.list_namespaced_pod.return_value = SimpleNamespace(items=[])

    with pytest.raises(ValueError, match="No pods found for app absent") as raised:
        asyncio.run(log_lookup.collect(app_id="absent"))

    log_lookup.context.__aexit__.assert_awaited_once()
    assert log_lookup.context.__aexit__.await_args.args[1] is raised.value
    log_lookup.watch_factory.assert_not_called()


@pytest.mark.parametrize(
    "target,request_method",
    [({"app_id": "report-123"}, "list_namespaced_pod"), ({"pod_name": "driver"}, "read_namespaced_pod")],
)
def test_async_log_lookup_errors_release_client_without_starting_watch(log_lookup, target, request_method):
    error = async_app_manager.ApiException(status=403, reason="Forbidden")
    getattr(log_lookup.api, request_method).side_effect = error

    with pytest.raises(async_app_manager.ApiException) as raised:
        asyncio.run(log_lookup.collect(**target))

    assert raised.value is error
    log_lookup.context.__aexit__.assert_awaited_once()
    assert log_lookup.context.__aexit__.await_args.args[1] is error
    log_lookup.watch_factory.assert_not_called()


def test_async_logs_follow_the_annotated_driver_container_after_sidecar_injection(log_lookup):
    log_lookup.api.read_namespaced_pod.return_value = SimpleNamespace(
        metadata=SimpleNamespace(annotations={"kubectl.kubernetes.io/default-container": "spark-driver"}),
        status=SimpleNamespace(phase="Running"),
        spec=SimpleNamespace(
            containers=[SimpleNamespace(name="istio-proxy"), SimpleNamespace(name="spark-driver")]
        ),
    )

    assert asyncio.run(log_lookup.collect(pod_name="selected-driver")) == ["first", "second"]

    assert log_lookup.watcher.stream.call_args.kwargs["container"] == "spark-driver"


def test_async_logs_refuse_an_ambiguous_driver_selection(log_lookup):
    driver = SimpleNamespace(metadata=SimpleNamespace(name="selected-driver"))
    log_lookup.api.list_namespaced_pod.return_value = SimpleNamespace(items=[driver, driver])

    with pytest.raises(ValueError, match="Multiple driver pods found for app report-123"):
        asyncio.run(log_lookup.collect(app_id="report-123"))

    log_lookup.watch_factory.assert_not_called()


@pytest.mark.parametrize("expected_uid", [None, "original"])
@pytest.mark.parametrize("changed_uid", ["replacement", None])
@pytest.mark.parametrize("pending", [False, True])
def test_log_lookup_keeps_selected_uid_until_stream_opens(
    log_lookup, monkeypatch, expected_uid, changed_uid, pending
):
    from spark_on_k8s.utils.spark_app_status import SparkAppDeletedError

    api = log_lookup.api
    api.list_namespaced_pod.return_value.items[0].metadata.uid = "original"
    changed = api.read_namespaced_pod.return_value
    changed.metadata = SimpleNamespace(name="selected-driver", uid=changed_uid)
    waiting = SimpleNamespace(
        metadata=SimpleNamespace(name="selected-driver", uid="original"),
        status=SimpleNamespace(phase="Pending"),
    )
    api.read_namespaced_pod.side_effect = [waiting, changed] if pending else [changed]
    monkeypatch.setattr(async_app_manager.asyncio, "sleep", AsyncMock())
    with pytest.raises(SparkAppDeletedError, match="recorded driver UID"):
        asyncio.run(log_lookup.collect(app_id="report-123", expected_driver_uid=expected_uid))
    assert api.read_namespaced_pod.await_count == 1 + int(pending)
    log_lookup.watch_factory.assert_not_called()


def test_named_log_target_pins_first_pending_uid(log_lookup, monkeypatch):
    from spark_on_k8s.utils.spark_app_status import SparkAppDeletedError

    log_lookup.api.read_namespaced_pod.side_effect = [
        SimpleNamespace(metadata=SimpleNamespace(name="driver", uid=uid), status=SimpleNamespace(phase=phase))
        for uid, phase in [("original", "Pending"), ("new", "Running")]
    ]
    monkeypatch.setattr(async_app_manager.asyncio, "sleep", AsyncMock())
    with pytest.raises(SparkAppDeletedError, match="recorded driver UID"):
        asyncio.run(log_lookup.collect(pod_name="driver"))
    log_lookup.watch_factory.assert_not_called()


def test_matching_driver_uid_allows_log_download(log_lookup):
    log_lookup.api.list_namespaced_pod.return_value.items[0].metadata.uid = "original"
    log_lookup.api.read_namespaced_pod.return_value.metadata = SimpleNamespace(
        name="selected-driver", uid="original"
    )
    assert asyncio.run(log_lookup.collect(app_id="report-123", expected_driver_uid="original")) == [
        "first",
        "second",
    ]
