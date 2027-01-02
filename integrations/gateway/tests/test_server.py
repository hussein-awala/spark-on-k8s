"""Role-specific startup and shutdown. None of these tests touch cluster credentials."""

from __future__ import annotations

import asyncio
import sys
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from spark_on_k8s_gateway import server


@pytest.mark.parametrize("role", ["migrate", "check", "serve", "controller"])
def test_startup_dispatch_and_close(tmp_path, monkeypatch, role):
    path = tmp_path / "database"
    path.write_text("test-dsn\n")
    config = Mock(database_file=path)
    store = Mock()
    init = Mock(return_value=store)
    serve = Mock()
    controller = Mock()
    monkeypatch.setattr(server, "load_settings", lambda _: config)
    monkeypatch.setattr(server, "Store", init)
    monkeypatch.setattr(server, "_serve", serve)
    monkeypatch.setattr(server, "_reconcile", controller)
    monkeypatch.setattr(sys, "argv", ["gateway", role, "--config", "config.json"])
    server.main()
    init.assert_called_once_with("test-dsn")
    store.close.assert_called_once()
    assert store.ping.call_count == int(role != "migrate")
    assert store.migrate.call_count == int(role == "migrate")
    assert serve.call_count == int(role == "serve")
    assert controller.call_count == int(role == "controller")
    assert config.policies.call_count == int(role in ("controller", "serve"))


def test_bad_configuration_does_not_log_credentials(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["gateway", "serve", "--config", "config.json"])
    monkeypatch.setattr(server, "load_settings", Mock(side_effect=ValueError("private contents")))
    with pytest.raises(SystemExit) as exit_info:
        server.main()
    assert exit_info.value.code == 1
    assert "private contents" not in capsys.readouterr().err


def test_headers_and_readiness():
    store = Mock()
    with TestClient(server._app(store, {}, Mock())) as client:
        response = client.get("/readyz")
        assert response.status_code == 200
        assert response.headers["Cache-Control"] == "no-store"
        assert "frame-ancestors 'none'" in response.headers["Content-Security-Policy"]
        store.ping.assert_called_once()


def test_shutdown_stops_admission_before_closing_listeners(monkeypatch):
    store = Mock()
    app = server._app(store, {}, Mock())
    rpc = Mock()
    http = server._ManagementServer(server.uvicorn.Config(app), rpc)
    shutdown = AsyncMock()
    monkeypatch.setattr(server.uvicorn.Server, "shutdown", shutdown)

    async def during_drain(seconds):
        assert seconds == 5
        rpc.stop.assert_called_once_with(grace=30)
        shutdown.assert_not_called()
        with TestClient(app) as client:
            assert client.get("/healthz").status_code == 200
            assert client.get("/readyz").status_code == 503
            store.ping.assert_not_called()
            named = "/v1/named/00000000-0000-0000-0000-000000000001"
            for path in ("/v1/leases", "/v1/named", f"{named}/attach", "/v1/jobs", "/v1/jobs/series"):
                rejected = client.post(path)
                assert rejected.status_code == 503 and rejected.headers["Retry-After"] == "1"
            for action in ("renew", "detach", "end"):
                assert client.post(f"{named}/{action}", json={}).status_code == 401
            store.acquire.assert_not_called()
            lease = "/v1/leases/00000000-0000-0000-0000-000000000001"
            for action in ("renew", "release"):
                assert client.post(f"{lease}/{action}", json={"success": True}).status_code == 401

    monkeypatch.setattr(server, "asyncio", Mock(sleep=during_drain, to_thread=asyncio.to_thread))
    asyncio.run(http.shutdown())
    shutdown.assert_awaited_once()
    rpc.stop.return_value.wait.assert_called_once()


def test_scheduler_init_waits_for_matching_revision_without_configuring(monkeypatch, tmp_path):
    path = tmp_path / "database"
    path.write_text("test-dsn")
    store = Mock()
    queue = Mock()
    store.ping.side_effect = [server.GatewayError("unavailable", "migrating"), None, None]
    queue.check.side_effect = [server.GatewayError("unavailable", "old policy"), None]
    monkeypatch.setattr(server, "load_settings", lambda _: Mock(database_file=path, scheduler=Mock()))
    monkeypatch.setattr(server, "Store", lambda _: store)
    monkeypatch.setattr(server, "Scheduler", lambda *_: queue)
    monkeypatch.setattr(server, "time", Mock(monotonic=Mock(return_value=1)))
    monkeypatch.setattr(sys, "argv", ["gateway", "check", "--config", "config.json", "--wait-scheduler"])
    server.main()
    assert queue.check.call_count == 2 and server.time.sleep.call_count == 2
    store.close.assert_called_once()
    queue.configure.assert_not_called()


@pytest.mark.parametrize("reason", ["unavailable", "conflict"])
def test_scheduler_init_never_admits_on_timeout_or_conflict(monkeypatch, reason):
    queue = Mock()
    queue.check.side_effect = server.GatewayError(reason, "not ready")
    clock = Mock(monotonic=Mock(side_effect=[0, 1, 45]))
    monkeypatch.setattr(server, "time", clock)
    monkeypatch.setattr(server, "Scheduler", lambda *_: queue)
    with pytest.raises(server.GatewayError):
        server._wait_for_scheduler(Mock(), Mock())
    assert clock.sleep.call_count == int(reason == "unavailable")
    queue.configure.assert_not_called()
