from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
import yaml
from click.testing import CliRunner
from dbt.adapters.spark_on_k8s.credentials import SparkOnK8SCredentials
from dbt_common.exceptions import DbtRuntimeError
from spark_on_k8s_dbt import gateway
from spark_on_k8s_dbt.cli import main
from spark_on_k8s_dbt.gateway import GatewayConfig
from spark_on_k8s_dbt.lifecycle import InvocationOwner


@pytest.fixture
def settings(tmp_path):
    token = tmp_path / "credential"
    token.write_text("test-first-token\n")
    return {
        "api_url": "https://gateway.test:8443",
        "endpoint": "sc://gateway.test:443",
        "credential_file": str(token),
        "slots": 4,
    }


@pytest.mark.parametrize("method", ["connect", "adbc"])
def test_profile_uses_one_compute_source(settings, method):
    creds = SparkOnK8SCredentials.from_dict({"method": method, "schema": "ci", "gateway": settings})
    assert creds.gateway == settings and creds.compute == {}
    with pytest.raises(DbtRuntimeError, match="cannot also"):
        SparkOnK8SCredentials(method=method, schema="ci", compute={"image": "spark"}, gateway=settings)
    with pytest.raises(DbtRuntimeError, match="method"):
        SparkOnK8SCredentials(method="thrift", schema="ci", gateway=settings)
    with pytest.raises(DbtRuntimeError, match="system-trusted"):
        GatewayConfig.parse("adbc", {**settings, "ca_file": "/test.pem"})


@pytest.mark.parametrize(
    "change",
    [
        {"api_url": "http://insecure"},
        {"api_url": "https://user:test@gateway"},
        {"endpoint": "sc://gateway:15002/;token=hidden"},
        {"endpoint": "sc://gateway"},
        {"endpoint": "sc://gateway:0"},
        {"endpoint": "sc://gateway:123456"},
        {"credential_file": "relative"},
        {"kube_context": "cluster"},
        {"token": "hidden"},
        {"slots": True},
        {"slots": 0},
        {"startup_timeout": 0},
    ],
)
def test_invalid_target_cannot_acquire(settings, change):
    with pytest.raises(DbtRuntimeError) as error:
        GatewayConfig.parse("connect", {**settings, **change})
    assert "hidden" not in str(error.value)


@pytest.fixture
def owner(tmp_path):
    return InvocationOwner(tmp_path / "receipt")


@pytest.fixture
def api(monkeypatch):
    state = SimpleNamespace(
        lease_id=str(uuid4()), driver_id=str(uuid4()), calls=[], first="ready", status=200
    )

    class Client:
        def __init__(self, host, port, *, timeout, context):
            assert host == "gateway.test" and port == 8443
            assert 0 < timeout <= 5 and context.check_hostname

        def request(self, method, path, *, body, headers):
            payload = json.loads(body) if body else {}
            state.calls.append((method, path, payload, headers["Authorization"]))
            self.value = "ready"
            if path == "/v1/leases":
                state.request_id = payload["request_id"]
                self.value = state.first
            elif path.endswith("/release"):
                self.value = "released" if payload["success"] else "failed"

        def getresponse(self):
            return SimpleNamespace(status=state.status, read=self.read)

        def read(self, size):
            return json.dumps(
                {
                    "id": state.lease_id,
                    "driver_id": state.driver_id,
                    "request_id": state.request_id,
                    "slots": 4,
                    "app_id": "dbt-test",
                    "state": self.value,
                    "expires_at": (datetime.now(UTC) + timedelta(seconds=90)).isoformat(),
                }
            ).encode()

        def close(self):
            pass

    monkeypatch.setattr(gateway, "HTTPSConnection", Client)
    return state


@pytest.mark.parametrize("exit_code", [0, 1, 2, 130])
def test_one_lease_for_parallel_workers_and_sequences(api, settings, owner, exit_code, tmp_path):
    with ThreadPoolExecutor(max_workers=8) as pool:
        workers = [pool.submit(owner.ensure_gateway, "connect", settings) for _ in range(8)]
    endpoint = workers[0].result()
    assert all(worker.result() is endpoint for worker in workers)
    assert endpoint.expected_app_id == "dbt-test" and owner.sdk is None
    assert len(api.calls) == 1
    owner.prepare_next_command()
    assert owner.ensure_gateway("connect", settings) is endpoint
    with pytest.raises(ValueError, match="mix"):
        owner.ensure_endpoint("connect", {"image": "unreachable"})
    with pytest.raises(ValueError, match="mix"):
        owner.ensure_gateway("connect", {**settings, "slots": 8})
    (tmp_path / "credential").write_text("rotated")
    owner.close(dbt_exit_code=exit_code)
    owner.close(dbt_exit_code=exit_code)
    assert len(api.calls) == 2
    assert api.calls[0][2] == {"request_id": api.request_id, "slots": 4}
    assert api.calls[0][-1] == "Bearer test-first-token"
    assert api.calls[-1] == (
        "POST",
        f"/v1/leases/{api.lease_id}/release",
        {"success": exit_code == 0},
        "Bearer rotated",
    )
    receipt = owner.receipt.read_text()
    assert "rotated" not in receipt and "credential" not in receipt and "test-first-token" not in receipt
    assert json.loads(receipt)["driver_id"] == api.driver_id
    with pytest.raises(ValueError, match="expire"):
        InvocationOwner.recover(owner.receipt)


def test_failed_acquisition_cannot_start_another_driver(api, settings, owner):
    api.status = 429
    with pytest.raises(DbtRuntimeError, match="HTTP 429"):
        owner.ensure_gateway("connect", settings)
    with pytest.raises(RuntimeError, match="already failed"):
        owner.ensure_gateway("connect", settings)
    with pytest.raises(RuntimeError, match="cleanup failed"):
        owner.close(dbt_exit_code=1)
    assert len(api.calls) == 1


def test_cancellation_while_waiting_releases_pending_lease(api, settings, owner, monkeypatch):
    api.first = "starting"
    monkeypatch.setattr(owner._cancelled, "wait", lambda seconds: owner.cancel())
    with pytest.raises(DbtRuntimeError, match="cancelled"):
        owner.ensure_gateway("connect", settings)
    owner.close(dbt_exit_code=130)
    assert api.calls[-1][2] == {"success": False}


def test_poll_and_renew_recheck_driver(api, settings, owner, monkeypatch):
    api.first = "starting"
    monkeypatch.setattr(owner._cancelled, "wait", lambda seconds: None)
    lease = owner.ensure_gateway("connect", settings).connect_profile
    assert api.calls[-1][:2] == ("GET", f"/v1/leases/{lease.id}")
    original = api.driver_id
    api.driver_id = str(uuid4())
    # Exercise the renewal callback directly without waiting a third of a TTL.
    monkeypatch.setattr(lease._stop, "wait", Mock(side_effect=[False, True]))
    lease._renew()
    assert api.calls[-1][:2] == ("POST", f"/v1/leases/{lease.id}/renew")
    with pytest.raises(DbtRuntimeError, match="lost"):
        owner.prepare_next_command()
    api.driver_id = original
    with pytest.raises(RuntimeError, match="cleanup failed"):
        owner.close(dbt_exit_code=0)
    assert api.calls[-1][2] == {"success": False}


def test_grpc_metadata_follows_rotating_credential_and_blocks_expired_work(api, settings, tmp_path, owner):
    lease = owner.ensure_gateway("connect", settings).connect_profile

    def metadata(method):
        callback = Mock()
        lease._metadata(SimpleNamespace(method_name=method), callback)
        return callback.call_args.args

    assert metadata("Config") == (
        (("authorization", "Bearer test-first-token"), ("x-spark-reservation", lease.id)),
        None,
    )
    (tmp_path / "credential").write_text("next-token")
    assert metadata("ExecutePlan")[0][0] == ("authorization", "Bearer next-token")
    lease._expires = time.monotonic() - 1
    assert metadata("ExecutePlan")[1] is not None
    assert metadata("ReleaseSession")[0][0] == ("authorization", "Bearer next-token")
    owner.close(dbt_exit_code=1)


def test_failed_session_release_marks_run_unclean(api, settings, owner, monkeypatch):
    client = Mock()
    spark = Mock(client=client)
    spark.conf.get.return_value = "dbt-test"
    client.release_session.side_effect = RuntimeError("private-error")
    monkeypatch.setattr("pyspark.sql.connect.session.SparkSession", Mock(return_value=spark))
    lease = owner.ensure_gateway("connect", settings).connect_profile
    with pytest.raises(DbtRuntimeError, match="release unconfirmed") as error:
        with lease.session(expected_app_id="dbt-test"):
            client.set_retry_policies.assert_called_once_with([])
            spark.conf.get.assert_called_once_with("spark.app.id")
    assert "private-error" not in str(error.value)
    client.close.assert_called_once_with()
    with pytest.raises(DbtRuntimeError, match="lost"):
        lease.require_active()
    owner.close(dbt_exit_code=1)


def test_gateway_check_needs_no_kubeconfig_or_reservation(api, settings, tmp_path):
    output = {"type": "spark_on_k8s", "method": "connect", "schema": "analytical", "gateway": settings}
    profile = {"target": "ci", "outputs": {"ci": output}}
    (tmp_path / "profiles.yml").write_text(yaml.safe_dump({"project": profile}))
    (tmp_path / "dbt_project.yml").write_text("name: project\nprofile: project\nversion: '1'\n")
    result = CliRunner().invoke(
        main, ["check", "--project-dir", str(tmp_path), "--profiles-dir", str(tmp_path), "--output", "json"]
    )
    assert result.exit_code == 0, result.output
    checks = json.loads(result.stdout)["checks"]
    assert all(item["status"] == "pass" for item in checks[:3])
    assert all(item["status"] == "skip" for item in checks[3:])
    assert not api.calls and "test-first-token" not in result.output
