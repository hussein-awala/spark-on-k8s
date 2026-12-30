from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from kubernetes_asyncio import client as k8s
from spark_on_k8s.api import console, watch
from spark_on_k8s.api.configuration import APIConfiguration

PATH = "/webserver/api/apps/watch"
QUERY = {"namespace": "analytics", "resource_version": "rev/1+="}


@pytest.fixture
def watching(monkeypatch):
    app = FastAPI()
    app.include_router(console.router)
    app.include_router(watch.router)
    api = Mock()
    api.list_namespaced_pod = AsyncMock()
    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_WATCH_ENABLED", True)
    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_NAMESPACES", "analytics")
    monkeypatch.setattr(watch.KubernetesClientSingleton, "client", AsyncMock())
    monkeypatch.setattr(watch.k8s, "CoreV1Api", Mock(return_value=api))
    with TestClient(app) as client:
        yield client, api
    assert not watch._active


def change(kind, **metadata):
    pod = {
        "metadata": {
            "uid": "driver-uid",
            "name": "report-driver",
            "namespace": "analytics",
            "resourceVersion": "rev/2+=",
            "labels": {"spark-role": "driver", "spark-app-id": "report"},
            "annotations": {"private": "do-not-expose"},
            **metadata,
        },
        "status": {"phase": "Running"},
        "spec": {"containers": [{"name": "driver", "env": [{"name": "TOKEN", "value": "do-not-expose"}]}]},
    }
    return json.dumps({"type": kind, "object": pod}).encode() + b"\n"


def test_list_version_and_scoped_watch_emit_only_console_metadata(watching):
    client, api = watching
    page = k8s.V1PodList(items=[], metadata=k8s.V1ListMeta(resource_version=QUERY["resource_version"]))
    kinds = ["ADDED", "MODIFIED", "DELETED"]
    upstream = Mock()
    upstream.content.readline = AsyncMock(side_effect=[change("BOOKMARK"), *map(change, kinds), b""])
    api.list_namespaced_pod.side_effect = [page, upstream]
    assert client.get("/webserver/api/apps").json()["resource_version"] == QUERY["resource_version"]
    response = client.get(PATH, params=QUERY)
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert response.headers["x-accel-buffering"] == "no"
    assert "no-store" in response.headers["cache-control"]
    assert "do-not-expose" not in response.text
    events = response.text.strip().split("\n\n")
    assert events.pop() == "event: reset\ndata: {}"
    for line, kind in zip(events, kinds, strict=True):
        payload = json.loads(line.removeprefix("data: "))
        assert payload["type"] == kind
        assert payload["app"]["app_id"] == "report"
        assert payload["app"]["driver_uid"] == "driver-uid"
        assert payload["app"]["status"] == "Running"
    api.list_namespaced_pod.assert_awaited_with(
        **QUERY,
        label_selector="spark-role=driver",
        timeout_seconds=60,
        _request_timeout=65,
        watch=True,
        _preload_content=False,
    )
    upstream.release.assert_called_once()


def test_rejections_happen_before_access(watching, monkeypatch):
    client, _ = watching
    for params, status in [
        ({}, 422),
        ({"namespace": "../other"}, 422),
        ({"namespace": "other"}, 403),
        ({"resource_version": "0"}, 400),
        ({"resource_version": "\n"}, 422),
        ({"resource_version": "a" * 257}, 422),
    ]:
        assert client.get(PATH, params={**QUERY, **params} if params else {}).status_code == status
    monkeypatch.setattr(watch, "_MAX_WATCHES", 0)
    assert client.get(PATH, params=QUERY).status_code == 429
    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_WATCH_ENABLED", False)
    assert client.get(PATH, params=QUERY).status_code == 404
    watch.KubernetesClientSingleton.client.assert_not_called()


@pytest.mark.parametrize(
    "line, event",
    [
        (change("MODIFIED", namespace="other"), "fallback"),
        (change("MODIFIED", uid=None), "fallback"),
        (change("MODIFIED", labels={"spark-role": "executor"}), "fallback"),
        (change("OTHER"), "fallback"),
        (b"malformed do-not-expose", "fallback"),
        (b'{"type":"ERROR","object":{"code":410,"reason":"Expired","message":"do-not-expose"}}', "reset"),
        (k8s.ApiException(status=403, reason="do-not-expose"), "fallback"),
        (TimeoutError("do-not-expose"), "fallback"),
    ],
)
def test_broken_stream_requires_fresh_list(watching, line, event, caplog):
    client, api = watching
    upstream = Mock()
    upstream.content.readline = AsyncMock(side_effect=[line])
    api.list_namespaced_pod.return_value = upstream
    response = client.get(PATH, params=QUERY)
    assert response.text.strip() == f"event: {event}\ndata: {{}}"
    assert "do-not-expose" not in caplog.text
    upstream.release.assert_called_once()


def test_disconnect_releases_idle_watch(watching):
    client, api = watching
    upstream = Mock()

    async def disconnect():
        reading = asyncio.Event()

        async def idle_read():
            reading.set()
            await asyncio.Future()

        async def receive():
            await reading.wait()
            return {"type": "http.disconnect"}

        upstream.content.readline = idle_read
        api.list_namespaced_pod.return_value = upstream
        scope = {
            "type": "http",
            "path": PATH,
            "query_string": b"namespace=analytics&resource_version=1",
            "headers": [],
            "method": "GET",
        }
        await asyncio.wait_for(client.app(scope, receive, AsyncMock()), timeout=3)

    asyncio.run(disconnect())
    upstream.release.assert_called_once()
