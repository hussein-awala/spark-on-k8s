from __future__ import annotations

import asyncio
from unittest import mock

import httpx
import pytest
from fastapi import FastAPI, WebSocketDisconnect
from fastapi.testclient import TestClient
from kubernetes_asyncio.client import ApiException
from spark_on_k8s.api import KubernetesClientSingleton
from spark_on_k8s.api.webserver import app_logs_websocket, router


@pytest.mark.parametrize("query, tail", [("", -1), ("?tail=25", 25)])
@pytest.mark.parametrize("lines", [[], ["first line", "<literal log entry>", "last line"]])
def test_websocket_sends_ordered_logs_and_closes(query, tail, lines):
    finished = []

    async def logs():
        try:
            for line in lines:
                yield line
        finally:
            finished.append(True)

    app = FastAPI()
    app.include_router(router)
    with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager_class:
        manager_class.return_value.logs_streamer.return_value = logs()
        with TestClient(app) as client:
            with client.websocket_connect("/webserver/ws/logs/analytics/app-1" + query) as websocket:
                assert [websocket.receive_text() for _ in lines] == lines
                close = websocket.receive()
        manager_class.assert_called_once_with(k8s_client_manager=KubernetesClientSingleton.client_manager)
        manager_class.return_value.logs_streamer.assert_called_once_with(
            namespace="analytics", app_id="app-1", tail_lines=tail
        )
    assert close["type"] == "websocket.close"
    assert close["code"] == 1000
    assert finished == [True]


@pytest.mark.parametrize(
    "error,code",
    [
        (ApiException(status=403), 1008),
        (ApiException(status=404), 1008),
        (ApiException(status=500), 1011),
        (ValueError("missing"), 1008),
        (RuntimeError("private upstream information"), 1011),
    ],
)
def test_websocket_reports_stream_failure_without_rendering_it_as_logs(error, code):
    closed = []

    async def logs():
        try:
            yield "first line"
            raise error
        finally:
            closed.append(True)

    app = FastAPI()
    app.include_router(router)
    with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager:
        manager.return_value.logs_streamer.return_value = logs()
        with TestClient(app) as client, client.websocket_connect("/webserver/ws/logs/spark/app") as websocket:
            assert websocket.receive_text() == "first line"
            event = websocket.receive()
    assert event["type"] == "websocket.close"
    assert event["code"] == code
    assert "private upstream information" not in event.get("reason", "")
    assert closed == [True]


@pytest.mark.parametrize("cleanup_error", [None, RuntimeError("private detail"), asyncio.CancelledError()])
def test_disconnected_browser_closes_log_generator(cleanup_error):
    closed = []

    async def logs():
        try:
            yield "line"
        finally:
            closed.append(True)
            if cleanup_error is not None:
                raise cleanup_error

    async def wait_for_disconnect():
        await asyncio.Event().wait()

    websocket = mock.Mock(
        headers=mock.Mock(getlist=mock.Mock(return_value=[])),
        accept=mock.AsyncMock(),
        receive=mock.AsyncMock(side_effect=wait_for_disconnect),
        send_text=mock.AsyncMock(side_effect=WebSocketDisconnect()),
        close=mock.AsyncMock(),
    )
    with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager:
        manager.return_value.logs_streamer.return_value = logs()
        asyncio.run(app_logs_websocket(websocket, "spark", "app", tail=100))
    assert closed == [True]
    websocket.close.assert_not_awaited()


@pytest.mark.parametrize("read_error, code", [(ApiException(status=403), 1008), (None, 1011)])
def test_websocket_preserves_read_error_when_closing_logs_fails(read_error, code):
    async def logs():
        yield "ready"
        if read_error is not None:
            raise read_error

    async def wait_for_disconnect():
        await asyncio.Event().wait()

    stream = mock.MagicMock()
    stream.__aiter__.side_effect = logs
    stream.aclose = mock.AsyncMock(side_effect=RuntimeError("private detail"))
    websocket = mock.Mock(
        send_text=mock.AsyncMock(),
        headers=mock.Mock(getlist=mock.Mock(return_value=[])),
        accept=mock.AsyncMock(),
        receive=mock.AsyncMock(side_effect=wait_for_disconnect),
        close=mock.AsyncMock(),
    )
    with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager:
        manager.return_value.logs_streamer.return_value = stream
        asyncio.run(app_logs_websocket(websocket, "spark", "app", tail=100))
    stream.aclose.assert_awaited_once_with()
    websocket.close.assert_awaited_once()
    assert websocket.close.await_args.kwargs["code"] == code
    assert "private detail" not in websocket.close.await_args.kwargs["reason"]
    if read_error is not None:
        assert read_error.__notes__ == ["Log stream cleanup also failed (RuntimeError)"]


@pytest.mark.parametrize("termination", ["disconnect", "cancel_handler"])
@pytest.mark.parametrize("cancellations", [1, 2])
def test_cancelling_a_disconnecting_websocket_finishes_async_log_cleanup(termination, cancellations):
    async def scenario():
        reading = asyncio.Event()
        closing = asyncio.Event()
        release = asyncio.Event()
        closed = asyncio.Event()

        async def logs():
            try:
                reading.set()
                await asyncio.Event().wait()
                yield "unreachable"
            finally:
                closing.set()
                await release.wait()
                closed.set()

        async def disconnect():
            await reading.wait()
            if termination == "cancel_handler":
                await asyncio.Event().wait()
            return {"type": "websocket.disconnect"}

        websocket = mock.Mock(
            headers=mock.Mock(getlist=mock.Mock(return_value=[])),
            accept=mock.AsyncMock(),
            receive=mock.AsyncMock(side_effect=disconnect),
            close=mock.AsyncMock(),
        )
        with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager:
            manager.return_value.logs_streamer.return_value = logs()
            task = asyncio.create_task(app_logs_websocket(websocket, "spark", "app", tail=100))
            try:
                if termination == "cancel_handler":
                    await asyncio.wait_for(reading.wait(), timeout=5)
                    task.cancel("first")
                await asyncio.wait_for(closing.wait(), timeout=5)
                for index in range(cancellations):
                    task.cancel(f"stop-{index}")
                    await asyncio.sleep(0)
                    assert not task.done()
                release.set()
                with pytest.raises(asyncio.CancelledError) as raised:
                    await asyncio.wait_for(task, timeout=5)
                expected = "first" if termination == "cancel_handler" else "stop-0"
                assert raised.value.args == (expected,)
                assert closed.is_set()
                websocket.close.assert_not_awaited()
                assert asyncio.all_tasks() == {asyncio.current_task()}
            finally:
                release.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())


@pytest.mark.parametrize("termination", ["disconnect", "cancel_handler"])
def test_disconnect_while_failed_send_is_closing_logs(termination):
    async def scenario():
        closing = asyncio.Event()
        release = asyncio.Event()
        closed = asyncio.Event()
        disconnected = asyncio.Event()

        async def logs():
            try:
                yield "ready"
            finally:
                closing.set()
                await release.wait()
                closed.set()

        async def disconnect():
            await closing.wait()
            if termination == "cancel_handler":
                await asyncio.Event().wait()
            disconnected.set()
            return {"type": "websocket.disconnect"}

        websocket = mock.Mock(
            headers=mock.Mock(getlist=mock.Mock(return_value=[])),
            accept=mock.AsyncMock(),
            receive=mock.AsyncMock(side_effect=disconnect),
            send_text=mock.AsyncMock(side_effect=WebSocketDisconnect()),
            close=mock.AsyncMock(),
        )
        with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager:
            manager.return_value.logs_streamer.return_value = logs()
            task = asyncio.create_task(app_logs_websocket(websocket, "spark", "app", tail=100))
            try:
                await asyncio.wait_for(closing.wait(), timeout=2)
                if termination == "cancel_handler":
                    task.cancel()
                else:
                    await asyncio.wait_for(disconnected.wait(), timeout=2)
                await asyncio.sleep(0)
                release.set()
                if termination == "cancel_handler":
                    with pytest.raises(asyncio.CancelledError):
                        await asyncio.wait_for(task, timeout=2)
                else:
                    await asyncio.wait_for(task, timeout=2)
                assert closed.is_set()
                websocket.close.assert_not_awaited()
                assert not asyncio.all_tasks() - {asyncio.current_task()}
            finally:
                release.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(scenario())


@pytest.mark.parametrize("termination", ["client_disconnect", "cancel_handler"])
def test_idle_websocket_cleans_up_without_waiting_for_another_log_line(termination):
    async def check_cleanup():
        incoming = asyncio.Queue()
        await incoming.put({"type": "websocket.connect"})
        reading = asyncio.Event()
        cleaned = asyncio.Event()

        async def logs():
            try:
                reading.set()
                await asyncio.Event().wait()
                yield "unreachable"
            finally:
                cleaned.set()

        async def receive():
            return await incoming.get()

        sent = []

        async def send(message):
            sent.append(message)

        app = FastAPI()
        app.include_router(router)
        scope = {
            "type": "websocket",
            "asgi": {"version": "3.0", "spec_version": "2.4"},
            "scheme": "ws",
            "path": "/webserver/ws/logs/spark/app",
            "raw_path": b"/webserver/ws/logs/spark/app",
            "root_path": "",
            "query_string": b"tail=10",
            "headers": [],
            "client": ("127.0.0.1", 1234),
            "server": ("testserver", 80),
            "subprotocols": [],
            "state": {},
        }
        with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager:
            manager.return_value.logs_streamer.return_value = logs()
            task = asyncio.create_task(app(scope, receive, send))
            try:
                await asyncio.wait_for(reading.wait(), timeout=5)
                assert sent[0]["type"] == "websocket.accept"
                if termination == "client_disconnect":
                    await incoming.put({"type": "websocket.disconnect", "code": 1000})
                    await asyncio.wait_for(task, timeout=5)
                    assert incoming.empty()
                else:
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await asyncio.wait_for(task, timeout=5)
                assert cleaned.is_set()
                assert asyncio.all_tasks() == {asyncio.current_task()}
                manager.assert_called_once_with(k8s_client_manager=KubernetesClientSingleton.client_manager)
                manager.return_value.logs_streamer.assert_called_once_with(
                    namespace="spark", app_id="app", tail_lines=10
                )
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(check_cleanup())


@pytest.mark.parametrize("remote_mode", [True, False])
@pytest.mark.parametrize("root_path", ["", "/platform/spark"])
@pytest.mark.parametrize(
    "origins,configured,allowed",
    [
        ([], "", True),
        (["http://testserver"], "", True),
        (["http://TESTSERVER:80"], "", True),
        (["https://testserver"], "", False),
        (["https://foreign.example"], "", False),
        (["null"], "", False),
        (["http://testserver", "http://testserver"], "", False),
        (["http://testserver/"], "", False),
        (["http://user@testserver"], "", False),
        (["http://testserver?"], "", False),
        (["http://testserver#"], "", False),
        ([""], "", False),
        ([" http://testserver"], "", False),
        (["http://testserver\\foreign"], "", False),
        (["http://testserver:invalid"], "", False),
        (["http://testserver:65536"], "", False),
        (["http://[broken"], "", False),
        (["https://console.example"], "https://console.example", True),
        (["https://console.example:443"], "https://console.example", True),
        (["http://testserver"], "https://console.example", False),
        (["https://console.example"], "https://console.example/path", False),
        (["https://console.example"], "https://console.example,invalid", False),
        (["https://console.example"], "https://console.example,", False),
        (["https://console.example"], "https://console.example:invalid", False),
        ([], "https://console.example", True),
    ],
)
def test_log_websocket_origin_contract(monkeypatch, root_path, origins, configured, allowed, remote_mode):
    from spark_on_k8s.api import remote_auth
    from spark_on_k8s.api.configuration import APIConfiguration
    from spark_on_k8s.api.remote_auth import RemoteAccessMiddleware
    from spark_on_k8s.api.submission_policy import SubmissionSettings

    token = "dummy-operator-bearer-with-more-than-32-characters"
    monkeypatch.setattr(
        remote_auth, "get_submission_settings", lambda: SubmissionSettings(remote_mode, token.encode())
    )
    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_WEBSOCKET_ALLOWED_ORIGINS", configured)
    app = FastAPI(root_path=root_path)
    app.add_middleware(RemoteAccessMiddleware)
    app.include_router(router)

    async def logs():
        yield "permitted"

    # Spoofed proxy headers must not broaden the direct-origin default.
    headers = [("origin", origin) for origin in origins] + [
        ("authorization", "Bearer " + token),
        ("x-forwarded-host", "foreign.example"),
        ("x-forwarded-proto", "https"),
        ("forwarded", "host=foreign.example;proto=https"),
    ]
    with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager:
        manager.return_value.logs_streamer.return_value = logs()
        with TestClient(app) as client:
            if allowed:
                with client.websocket_connect(
                    root_path + "/webserver/ws/logs/spark/app", headers=httpx.Headers(headers)
                ) as ws:
                    assert ws.receive_text() == "permitted"
            else:
                with pytest.raises(WebSocketDisconnect) as error:
                    with client.websocket_connect(
                        root_path + "/webserver/ws/logs/spark/app", headers=httpx.Headers(headers)
                    ):
                        pytest.fail("Foreign browser origin was accepted")
                assert error.value.code == 1008
                manager.assert_not_called()
        # Avoid an unconsumed test generator in rejected cases.
        asyncio.run(manager.return_value.logs_streamer.return_value.aclose())


@pytest.mark.parametrize(
    "origin,allowed",
    [
        ("https://testserver", True),
        ("https://testserver:443", True),
        ("http://testserver", False),
        ("https://testserver:8443", False),
    ],
)
def test_secure_direct_websocket_uses_https_origin(monkeypatch, origin, allowed):
    from spark_on_k8s.api.configuration import APIConfiguration

    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_WEBSOCKET_ALLOWED_ORIGINS", "")
    app = FastAPI()
    app.include_router(router)

    async def logs():
        yield "secure"

    with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager:
        manager.return_value.logs_streamer.return_value = logs()
        with TestClient(app) as client:
            if allowed:
                with client.websocket_connect(
                    "wss://testserver/webserver/ws/logs/spark/app", headers={"origin": origin}
                ) as ws:
                    assert ws.receive_text() == "secure"
            else:
                with pytest.raises(WebSocketDisconnect):
                    with client.websocket_connect(
                        "wss://testserver/webserver/ws/logs/spark/app", headers={"origin": origin}
                    ):
                        pytest.fail("HTTP origin accepted for secure direct endpoint")
                manager.assert_not_called()
        asyncio.run(manager.return_value.logs_streamer.return_value.aclose())


@pytest.mark.parametrize("hosts", [[], [b"testserver", b"other.example"]])
def test_browser_socket_without_unique_authority_is_rejected_before_collection(monkeypatch, hosts):
    from fastapi import WebSocket
    from spark_on_k8s.api.configuration import APIConfiguration

    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_WEBSOCKET_ALLOWED_ORIGINS", "")
    # An ASGI request with no unique Host cannot establish the direct browser origin.
    send = mock.AsyncMock()
    websocket = WebSocket(
        {
            "type": "websocket",
            "scheme": "ws",
            "path": "/webserver/ws/logs/spark/app",
            "headers": [(b"origin", b"http://testserver"), *[(b"host", host) for host in hosts]],
        },
        receive=mock.AsyncMock(),
        send=send,
    )
    with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager:
        asyncio.run(app_logs_websocket(websocket, "spark", "app", tail=100))
    manager.assert_not_called()
    assert send.await_count == 1
    assert send.call_args.args[0]["type"] == "websocket.close"
    assert send.call_args.args[0]["code"] == 1008


@pytest.mark.parametrize("uid", ["", "a,b", "a+b", "a" * 129, "first&driver_uid=second"])
def test_invalid_or_duplicate_driver_uids_never_start_a_log_lookup(uid):
    app = FastAPI()
    app.include_router(router)
    query = f"/logs/analytics/app-1?driver_uid={uid}"
    with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager, TestClient(app) as client:
        response = client.get("/webserver" + query)
        assert response.status_code == 400
        assert response.json() == {"detail": "Invalid driver identity."}
        with pytest.raises(WebSocketDisconnect) as failure, client.websocket_connect("/webserver/ws" + query):
            pytest.fail("A malformed driver UID was accepted")
        assert failure.value.code == 1008
        manager.assert_not_called()


def test_log_socket_rejects_replaced_driver_without_sending_data():
    from kubernetes_asyncio import client as k8s

    app = FastAPI()
    app.include_router(router)
    api = mock.AsyncMock()
    api.list_namespaced_pod.return_value = k8s.V1PodList(
        items=[k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="app-1-driver", uid="replacement"))]
    )
    with (
        mock.patch.object(KubernetesClientSingleton, "client_manager", mock.MagicMock()),
        mock.patch("kubernetes_asyncio.client.CoreV1Api", return_value=api),
        TestClient(app) as client,
        client.websocket_connect("/webserver/ws/logs/analytics/app-1?driver_uid=original") as socket,
    ):
        close = socket.receive()
    assert close["type"] == "websocket.close" and close["code"] == 1008
    assert close["reason"] == "The application is no longer available."
    api.list_namespaced_pod.assert_awaited_once()
    api.read_namespaced_pod.assert_not_awaited()
    api.read_namespaced_pod_log.assert_not_called()


def test_log_socket_forwards_uid_and_tail():
    async def logs():
        yield "driver output"

    app = FastAPI()
    app.include_router(router)
    with mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager, TestClient(app) as client:
        manager.return_value.logs_streamer.return_value = logs()
        with client.websocket_connect(
            "/webserver/ws/logs/analytics/app-1?tail=50&driver_uid=one%2Btwo"
        ) as socket:
            assert socket.receive_text() == "driver output"
            assert socket.receive()["code"] == 1000
        manager.return_value.logs_streamer.assert_called_once_with(
            namespace="analytics", app_id="app-1", tail_lines=50, expected_driver_uid="one+two"
        )


def test_peer_lost_during_close_preserves_accepted_uid_bound_stream():
    from spark_on_k8s.api.audit import AuditMiddleware

    async def observe():
        async def logs():
            yield "last line"

        incoming = asyncio.Queue()
        incoming.put_nowait({"type": "websocket.connect"})
        outgoing = []

        async def send(message):
            outgoing.append(message)
            if message["type"] == "websocket.close":
                raise OSError("peer has already gone away")

        app = FastAPI()
        app.include_router(router)
        scope = {
            "type": "websocket",
            "path": "/webserver/ws/logs/spark/app",
            "query_string": b"driver_uid=original-uid",
            "headers": [],
        }
        with (
            mock.patch("spark_on_k8s.api.webserver.AsyncSparkAppManager") as manager,
            mock.patch("spark_on_k8s.api.audit._finish") as finish,
        ):
            manager.return_value.logs_streamer.return_value = logs()
            await asyncio.wait_for(AuditMiddleware(app)(scope, incoming.get, send), 5)
            manager.return_value.logs_streamer.assert_called_once_with(
                namespace="spark", app_id="app", tail_lines=-1, expected_driver_uid="original-uid"
            )
            finish.assert_called_once_with(scope, mock.ANY, {}, 101)
        assert [message["type"] for message in outgoing] == [
            "websocket.accept",
            "websocket.send",
            "websocket.close",
        ]
        assert outgoing[-1]["code"] == 1000

    asyncio.run(observe())
