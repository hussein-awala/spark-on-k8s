from __future__ import annotations

import asyncio
from importlib.metadata import version
from unittest import mock

import pytest
from fastapi.testclient import TestClient
from kubernetes_asyncio import client as k8s
from spark_on_k8s.api import AsyncHttpClientSingleton, KubernetesClientSingleton
from spark_on_k8s.api.main import app, on_shutdown


def test_real_application_lifecycle_routes_and_assets(monkeypatch):
    kubernetes_client = mock.Mock(close=mock.AsyncMock())
    create_client = mock.AsyncMock(return_value=kubernetes_client)
    http_client = mock.Mock(aclose=mock.AsyncMock())
    monkeypatch.setattr(KubernetesClientSingleton, "_client", None)
    monkeypatch.setattr(AsyncHttpClientSingleton, "_client", None)
    monkeypatch.setattr(KubernetesClientSingleton.client_manager, "create_client", create_client)
    with (
        mock.patch("spark_on_k8s.api.AsyncClient", return_value=http_client) as http_factory,
        mock.patch("spark_on_k8s.api.apps.CoreV1Api") as api_class,
    ):
        api_class.return_value.list_namespaced_pod = mock.AsyncMock(
            return_value=k8s.V1PodList(items=[], metadata=k8s.V1ListMeta())
        )
        with TestClient(app) as client:
            assert client.get("/").json() == {"message": "Welcome to Spark on Kubernetes!"}
            assert client.get("/health").json() == {"status": "ok"}
            assert client.head("/health").status_code == 200
            assert client.head("/health").content == b""
            schema = client.get("/openapi.json").json()
            assert schema["info"]["version"] == version("spark-on-k8s")
            assert "/app/{namespace}/{app_id}" in schema["paths"]
            assert "/apps/list_apps/{namespace}" in schema["paths"]
            assert client.get("/apps/list_apps/analytics").json() == []
            assert client.get("/apps/list_apps/analytics").json() == []
            logs = client.get("/webserver/logs/analytics/app-1")
            assert logs.status_code == 200
            assert "app-1" in logs.text
            stylesheet = client.get("/static/ui/console.css")
            assert stylesheet.status_code == 200
            assert stylesheet.headers["content-type"].startswith("text/css")
            assert ".spark-console" in stylesheet.text
            bundle = client.get("/static/ui/console.js")
            assert bundle.status_code == 200
            assert len(bundle.content) > 1000
            create_client.assert_awaited_once()
            http_factory.assert_called_once_with()
            kubernetes_client.close.assert_not_awaited()
            http_client.aclose.assert_not_awaited()
        create_client.assert_awaited_once()
        http_factory.assert_called_once_with()
    kubernetes_client.close.assert_awaited_once_with()
    http_client.aclose.assert_awaited_once_with()


@pytest.fixture
def clients(monkeypatch):
    kubernetes = [mock.Mock(close=mock.AsyncMock()) for _ in range(2)]
    http = [mock.Mock(aclose=mock.AsyncMock()) for _ in range(2)]
    monkeypatch.setattr(KubernetesClientSingleton, "_client", None)
    monkeypatch.setattr(AsyncHttpClientSingleton, "_client", None)
    monkeypatch.setattr(
        KubernetesClientSingleton.client_manager, "create_client", mock.AsyncMock(side_effect=kubernetes)
    )
    monkeypatch.setattr("spark_on_k8s.api.AsyncClient", mock.Mock(side_effect=http))
    return kubernetes, http


@pytest.mark.parametrize("failure_type", [RuntimeError, asyncio.CancelledError])
@pytest.mark.parametrize("cleanup_type", [OSError, asyncio.CancelledError])
@pytest.mark.parametrize("cleanup", ["history", "kubernetes", "http"])
def test_failed_startup_keeps_the_original_failure_when_cleanup_fails(
    clients, monkeypatch, failure_type, cleanup_type, cleanup
):
    from spark_on_k8s.api import main

    kubernetes, http = clients
    failure = failure_type("startup interrupted")
    stop_history = mock.AsyncMock()
    monkeypatch.setattr(main, "start_history", mock.AsyncMock(side_effect=failure))
    monkeypatch.setattr(main, "stop_history", stop_history)
    closers = {"history": stop_history, "kubernetes": kubernetes[0].close, "http": http[0].aclose}
    closers[cleanup].side_effect = cleanup_type("private connection detail")

    with pytest.raises(failure_type) as raised:
        asyncio.run(main.on_start_up())

    assert raised.value is failure
    assert any(cleanup_type.__name__ in note for note in failure.__notes__)
    assert all("private connection detail" not in note for note in failure.__notes__)
    for closer in closers.values():
        closer.assert_awaited_once_with()
    assert KubernetesClientSingleton._client is None
    assert AsyncHttpClientSingleton._client is None


@pytest.mark.parametrize("stage", ["history", "kubernetes", "http"])
def test_repeat_cancellation_during_failed_startup_finishes_cleanup(clients, monkeypatch, stage):
    from spark_on_k8s.api import main

    async def scenario():
        started = asyncio.Event()
        closing = asyncio.Event()
        release = asyncio.Event()
        closed = asyncio.Event()

        async def starting():
            started.set()
            await asyncio.Event().wait()

        async def finish_close():
            closing.set()
            await release.wait()
            closed.set()

        kubernetes, http = clients
        stop = mock.AsyncMock()
        monkeypatch.setattr(main, "start_history", starting)
        monkeypatch.setattr(main, "stop_history", stop)
        closers = {"history": stop, "kubernetes": kubernetes[0].close, "http": http[0].aclose}
        closers[stage].side_effect = finish_close
        task = asyncio.create_task(main.on_start_up())
        try:
            await asyncio.wait_for(started.wait(), timeout=2)
            task.cancel("startup interrupted")
            await asyncio.wait_for(closing.wait(), timeout=2)
            task.cancel("cleanup interrupted")
            await asyncio.sleep(0)
            release.set()
            with pytest.raises(asyncio.CancelledError) as raised:
                await asyncio.wait_for(task, timeout=2)
            assert closed.is_set()
            assert raised.value.args == ("startup interrupted",)
            for closer in closers.values():
                closer.assert_awaited_once()
            assert not asyncio.all_tasks() - {asyncio.current_task()}
        finally:
            release.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())


def test_restarting_the_api_creates_fresh_clients(clients):
    kubernetes, http = clients
    for index in range(2):
        with TestClient(app):
            assert KubernetesClientSingleton._client is kubernetes[index]
            assert AsyncHttpClientSingleton.client() is http[index]
        kubernetes[index].close.assert_awaited_once_with()
        http[index].aclose.assert_awaited_once_with()
    asyncio.run(on_shutdown())
    for client in kubernetes:
        client.close.assert_awaited_once_with()
    for client in http:
        client.aclose.assert_awaited_once_with()


@pytest.mark.parametrize("failure", ["start_history", "stop_history", "close"])
def test_failed_lifespan_releases_both_clients(clients, monkeypatch, failure):
    kubernetes, http = clients
    error = RuntimeError(failure)
    if failure == "close":
        kubernetes[0].close.side_effect = error
    else:
        monkeypatch.setattr(f"spark_on_k8s.api.main.{failure}", mock.AsyncMock(side_effect=error))

    with pytest.raises(RuntimeError, match=failure), TestClient(app):
        pass

    kubernetes[0].close.assert_awaited_once_with()
    http[0].aclose.assert_awaited_once_with()
    assert KubernetesClientSingleton._client is None
    assert AsyncHttpClientSingleton._client is None


@pytest.mark.parametrize("method, manager_method", [("patch", "kill_app"), ("delete", "delete_app")])
def test_action_schema_matches_the_empty_success_response(method, manager_method):
    client = TestClient(app)
    with mock.patch("spark_on_k8s.api.app.AsyncSparkAppManager") as manager:
        setattr(manager.return_value, manager_method, mock.AsyncMock())
        response = client.request(method, "/app/analytics/report")
    assert response.status_code == 200
    assert response.content == b""
    assert "content-type" not in response.headers
    operation = client.get("/openapi.json").json()["paths"]["/app/{namespace}/{app_id}"][method]
    assert "content" not in operation["responses"]["200"]


@pytest.mark.parametrize("path", ["/apps/list_apps", "/apps/list_apps/{namespace}"])
def test_list_schema_includes_pagination_header_and_array_body(path):
    client = TestClient(app)
    response = client.get(path.format(namespace="analytics"), params={"continue_from": "no-more-items"})
    assert response.status_code == 200
    assert response.json() == []
    assert response.headers["X-Continue"] == "no-more-items"
    page = client.get("/openapi.json").json()["paths"][path]["get"]["responses"]["200"]
    schema = page["content"]["application/json"]["schema"]
    assert schema["type"] == "array"
    assert schema["items"]["$ref"] == "#/components/schemas/SparkApp"
    token = page["headers"]["X-Continue"]
    assert token["required"] is True
    assert token["schema"]["type"] == "string"
    assert "continue_from" in token["description"]
    assert "no-more-items" in token["description"]
