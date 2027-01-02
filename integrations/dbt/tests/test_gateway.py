from __future__ import annotations

import json
import ssl
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from http.client import IncompleteRead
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
        lease_id=str(uuid4()),
        driver_id=str(uuid4()),
        calls=[],
        first="ready",
        status=200,
        overrides={},
        timeouts=[],
    )

    class Client:
        def __init__(self, host, port, *, timeout, context):
            assert host == "gateway.test" and port == 8443
            assert 0 < timeout <= 5 and context.check_hostname
            state.timeouts.append(timeout)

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
            if isinstance(state.status, Exception):
                raise state.status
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
                    **state.overrides,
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
    api.status = 403
    with pytest.raises(DbtRuntimeError, match="HTTP 403"):
        owner.ensure_gateway("connect", settings)
    with pytest.raises(RuntimeError, match="already failed"):
        owner.ensure_gateway("connect", settings)
    with pytest.raises(RuntimeError, match="cleanup failed"):
        owner.close(dbt_exit_code=1)
    assert len(api.calls) == 1


@pytest.mark.parametrize("phase", ["admission", "poll"])
@pytest.mark.parametrize("failure", [503, TimeoutError(), ConnectionResetError(), IncompleteRead(b"")])
def test_lost_startup_response_keeps_original_request(api, owner, settings, monkeypatch, phase, failure):
    api.first = "starting" if phase == "poll" else "ready"
    if phase == "admission":
        api.status = failure

    def wait(delay):
        api.status = failure if phase == "poll" and len(api.calls) == 1 else 200

    monkeypatch.setattr(owner._cancelled, "wait", wait)
    lease = owner.ensure_gateway("connect", settings).connect_profile
    assert api.calls[-2] == api.calls[-1]
    assert api.calls[-1][0] == ("GET" if phase == "poll" else "POST")
    assert api.calls[0][2]["request_id"] == lease.request_id
    assert lease.id == api.lease_id
    owner.close(dbt_exit_code=0)


@pytest.mark.parametrize("success", [True, False])
@pytest.mark.parametrize("committed", [True, False])
def test_lost_release_requires_lookup_before_repeating_intent(manual_lease, monkeypatch, success, committed):
    calls = []
    terminal = "released" if success else "failed"

    def call(method, suffix, payload=None, *, timeout):
        calls.append((method, suffix, payload))
        if len(calls) <= 2:
            raise gateway._Unavailable("Outage")
        return {"state": terminal if committed or method == "POST" else "ready"}

    monkeypatch.setattr(manual_lease, "_call", call)
    monkeypatch.setattr(gateway.time, "sleep", lambda delay: None)
    assert manual_lease.release(success) == terminal
    intent = ("POST", f"/{manual_lease.id}/release", {"success": success})
    lookup = ("GET", f"/{manual_lease.id}", None)
    assert calls == [intent, lookup, lookup] + ([] if committed else [intent])


def test_release_outage_has_a_single_bounded_recovery_budget(manual_lease, monkeypatch):
    delays = []
    clock = SimpleNamespace(monotonic=lambda: sum(delays), sleep=delays.append)
    monkeypatch.setattr(gateway, "time", clock)
    call = Mock(side_effect=gateway._Unavailable("Outage"))
    monkeypatch.setattr(manual_lease, "_call", call)
    with pytest.raises(DbtRuntimeError, match="Verify write outcomes"):
        manual_lease.release(True)
    assert sum(delays) == 10
    assert [c.args[0] for c in call.call_args_list].count("POST") == 1
    assert call.call_args.kwargs["timeout"] <= 1


@pytest.mark.parametrize("failure", [401, 403, 409, ssl.SSLError("TLS verification")])
def test_release_definitive_error_is_not_retried(api, manual_lease, failure):
    api.status = failure
    with pytest.raises(DbtRuntimeError):
        manual_lease.release(True)
    assert len(api.calls) == 2


def test_busy_admission_reuses_the_original_request(api, settings, owner, monkeypatch):
    api.status = 429

    def available(delay):
        assert delay == 1
        api.status = 200

    monkeypatch.setattr(owner._cancelled, "wait", available)
    lease = owner.ensure_gateway("connect", settings).connect_profile
    assert len(api.calls) == 2 and api.calls[0] == api.calls[1]
    assert api.calls[0][:3] == ("POST", "/v1/leases", {"request_id": lease.request_id, "slots": 4})
    owner.close(dbt_exit_code=0)


@pytest.mark.parametrize("cancel", [True, False])
def test_busy_admission_respects_cancellation_and_startup_budget(api, settings, owner, monkeypatch, cancel):
    api.status = 429
    delays = []
    monkeypatch.setattr(gateway, "time", SimpleNamespace(monotonic=lambda: sum(delays)))

    def wait(delay):
        delays.append(delay)
        if cancel:
            owner.cancel()

    monkeypatch.setattr(owner._cancelled, "wait", wait)
    with pytest.raises(DbtRuntimeError, match="cancelled" if cancel else "timed out"):
        owner.ensure_gateway("connect", {**settings, "startup_timeout": 6})
    assert delays == ([1] if cancel else [1, 2, 3])
    assert len(api.calls) == len(delays)
    assert all(call == api.calls[0] for call in api.calls)
    assert api.timeouts == ([5] if cancel else [5, 5, 3])


@pytest.fixture
def manual_lease(api, settings, monkeypatch):
    # Exercise the renewal loop deterministically without starting a background thread.
    lease = gateway.GatewayLease(GatewayConfig.parse("connect", settings))
    monkeypatch.setattr(gateway, "threading", SimpleNamespace(Thread=Mock()))
    lease.acquire(Mock(is_set=lambda: False), Mock())
    lease._thread.is_alive.return_value = False
    return lease


@pytest.mark.parametrize("failure", [503, 502, 504, 429, TimeoutError(), ConnectionResetError()])
def test_renewal_survives_brief_outage(api, manual_lease, monkeypatch, failure):
    lease = manual_lease
    original = lease._expires
    api.status = failure
    delays = []

    def wait(delay):
        delays.append(delay)
        if len(delays) == 2:
            assert lease._expires == original
            lease.require_active()
            api.status = 200
        return len(delays) == 3

    monkeypatch.setattr(lease._stop, "wait", wait)
    lease._renew()
    lease.require_active()
    assert delays[1] == 0.25 and delays[2] > 28
    assert len(api.calls) == 3 and api.calls[1] == api.calls[2]
    assert api.calls[1][:2] == ("POST", f"/v1/leases/{lease.id}/renew")
    assert lease.release(True) == "released"


@pytest.mark.parametrize(
    "failure",
    [
        401,
        403,
        410,
        ssl.SSLCertVerificationError(),
        {"app_id": "wrong"},
        {"slots": 4.0},
        {"state": "expired"},
        {"expires_at": "bad"},
    ],
)
def test_renewal_fails_closed_on_definitive_loss_or_malformed_reply(api, manual_lease, monkeypatch, failure):
    lease = manual_lease
    if isinstance(failure, dict):
        api.overrides = failure
    else:
        api.status = failure
    wait = Mock(side_effect=[False, True])
    monkeypatch.setattr(lease._stop, "wait", wait)
    lease._renew()
    with pytest.raises(DbtRuntimeError, match="lost"):
        lease.require_active()
    wait.assert_called_once()
    assert len(api.calls) == 2


def test_renewal_stops_retry_at_last_confirmed_expiry(api, manual_lease, monkeypatch):
    lease = manual_lease
    api.status = 503
    lease._expires = 3.0
    delays = []
    monkeypatch.setattr(gateway, "time", SimpleNamespace(monotonic=lambda: sum(delays)))
    monkeypatch.setattr(lease._stop, "wait", delays.append)
    lease._renew()
    assert lease._failed.is_set()
    assert delays == [1, 0.25, 0.5, 1, 0.25]
    assert api.timeouts[1:] == [2, 1.75, 1.25, 0.25]
    assert lease._expires == 3.0


def test_successful_renewal_received_too_late_cannot_revive_lease(api, manual_lease, monkeypatch):
    lease = manual_lease
    original = lease._expires
    renew = lease._call

    def late(*args, **kwargs):
        reply = renew(*args, **kwargs)
        monkeypatch.setattr(gateway, "time", SimpleNamespace(monotonic=lambda: original))
        return reply

    monkeypatch.setattr(lease, "_call", late)
    monkeypatch.setattr(lease._stop, "wait", Mock(side_effect=[False, True]))
    lease._renew()
    assert lease._expires == original and lease._failed.is_set()
    assert len(api.calls) == 2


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
