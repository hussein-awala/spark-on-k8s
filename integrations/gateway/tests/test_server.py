"""Role-specific startup and shutdown. None of these tests touch cluster credentials."""

from __future__ import annotations

import sys
from unittest.mock import Mock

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
