from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from click.testing import CliRunner
from kubernetes import client as k8s
from kubernetes.client import ApiException
from spark_on_k8s.cli.app import app_cli
from spark_on_k8s.cli.receipts import receipt_writer
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.k8s.sync_client import KubernetesClientManager
from spark_on_k8s.utils.run import RunHandle
from urllib3.util.retry import Retry


@pytest.fixture
def cancellation(tmp_path, monkeypatch):
    run = RunHandle(
        namespace="analytics", app_id="daily-job", driver_pod="daily-job-driver", driver_uid="original-uid"
    )
    receipt = tmp_path / "run.json"
    with receipt_writer(receipt) as save:
        save(run)
    api = Mock()
    api.read_namespaced_pod.return_value = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name=run.driver_pod,
            uid=run.driver_uid,
            labels={"spark-app-id": run.app_id, "spark-role": "driver"},
        ),
        status=k8s.V1PodStatus(phase="Running"),
    )
    factory = Mock(return_value=api)
    monkeypatch.setattr(k8s, "CoreV1Api", factory)
    monkeypatch.setattr(KubernetesClientManager, "client", MagicMock())
    return SimpleNamespace(run=run, receipt=receipt, api=api, factory=factory)


@pytest.mark.parametrize("output", ["json", "text"])
@pytest.mark.parametrize("force", [False, True])
def test_cancel_cli_uses_saved_uid_through_sdk_and_only_requests_deletion(cancellation, output, force):
    args = ["cancel", "--receipt", str(cancellation.receipt), "--output", output]
    result = CliRunner().invoke(app_cli, [*args, *(["--force"] if force else [])])
    assert result.exit_code == 0, result.output
    cancellation.api.read_namespaced_pod.assert_called_once_with(
        name=cancellation.run.driver_pod,
        namespace=cancellation.run.namespace,
    )
    cancellation.api.delete_namespaced_pod.assert_called_once()
    request = cancellation.api.delete_namespaced_pod.call_args.kwargs
    assert request["name"] == cancellation.run.driver_pod
    assert request["namespace"] == cancellation.run.namespace
    assert request["body"].preconditions.uid == cancellation.run.driver_uid
    assert request["body"].propagation_policy == "Foreground"
    assert request["body"].grace_period_seconds == (0 if force else None)
    if output == "json":
        assert json.loads(result.stdout) == {
            "schema_version": 1,
            "operation": "cancel",
            "namespace": "analytics",
            "error": None,
            "run": cancellation.run.to_dict(),
            "accepted": True,
        }
    else:
        assert "Cancellation accepted; resource cleanup may still be in progress." in result.stdout
    cancellation.api.list_namespaced_pod.assert_not_called()
    cancellation.api.delete_namespaced_service.assert_not_called()
    cancellation.api.create_namespaced_pod.assert_not_called()


@pytest.mark.parametrize("mismatch", ["uid", "application", "role"])
def test_cancel_cli_rejects_stale_or_misdirected_receipt_without_mutation(cancellation, mismatch):
    metadata = cancellation.api.read_namespaced_pod.return_value.metadata
    if mismatch == "uid":
        metadata.uid = "replacement-uid"
    elif mismatch == "application":
        metadata.labels["spark-app-id"] = "other-job"
    else:
        metadata.labels["spark-role"] = "executor"
    result = CliRunner().invoke(
        app_cli, ["cancel", "--receipt", str(cancellation.receipt), "--output", "json"]
    )
    assert result.exit_code == 1
    payload = json.loads(result.stdout)
    assert payload["run"] == cancellation.run.to_dict()
    assert payload["error"]["code"] == "operation_error"
    assert "identity does not match" in payload["error"]["message"]
    assert "accepted" not in payload
    cancellation.api.delete_namespaced_pod.assert_not_called()


def test_cancel_cli_not_found_is_a_structured_failure_without_claiming_acceptance(cancellation):
    cancellation.api.read_namespaced_pod.side_effect = ApiException(
        status=404,
        reason="Not Found",
        http_resp=None,
    )
    cancellation.api.read_namespaced_pod.side_effect.body = "private upstream content"
    result = CliRunner().invoke(
        app_cli, ["cancel", "--receipt", str(cancellation.receipt), "--output", "json"]
    )
    assert result.exit_code == 4
    payload = json.loads(result.stdout)
    assert payload["error"]["code"] == "not_found"
    assert payload["run"] == cancellation.run.to_dict()
    assert "accepted" not in payload
    assert "private upstream content" not in result.output
    cancellation.api.delete_namespaced_pod.assert_not_called()


def test_cancel_cli_missing_receipt_is_a_usage_error(cancellation):
    cancellation.receipt.unlink()
    result = CliRunner().invoke(
        app_cli, ["cancel", "--receipt", str(cancellation.receipt), "--output", "json"]
    )
    assert result.exit_code == 2
    assert result.stdout == ""
    assert "does not exist" in result.stderr
    cancellation.factory.assert_not_called()


@pytest.mark.parametrize("output", ["json", "text"])
@pytest.mark.parametrize(
    "invalid,expected",
    [
        ("corrupt", "Expecting property name"),
        ("oversize", "exceeds 64 KiB"),
        ("no_uid", "driver_uid"),
        ("boolean_version", "version 1 run receipt"),
        ("float_version", "version 1 run receipt"),
        ("unreadable", "receipt read denied"),
    ],
)
def test_cancel_cli_rejects_unusable_receipts_before_cluster_access(
    cancellation, monkeypatch, invalid, expected, output
):
    if invalid == "corrupt":
        cancellation.receipt.write_text("{invalid")
    elif invalid == "oversize":
        cancellation.receipt.write_bytes(b" " * 65537)
    elif invalid in ("boolean_version", "float_version"):
        document = json.loads(cancellation.receipt.read_text())
        document["schema_version"] = True if invalid == "boolean_version" else 1.0
        cancellation.receipt.write_text(json.dumps(document))
    elif invalid == "no_uid":
        run = cancellation.run.to_dict()
        run.pop("driver_uid")
        cancellation.receipt.write_text(json.dumps({"schema_version": 1, "run": run}))
    else:
        monkeypatch.setattr(
            "spark_on_k8s.cli.receipts.Path.open", Mock(side_effect=PermissionError("receipt read denied"))
        )
    result = CliRunner().invoke(
        app_cli, ["cancel", "--receipt", str(cancellation.receipt), "--output", output]
    )
    assert result.exit_code == 1
    if output == "json":
        # Like connect server receipt errors, a runtime receipt failure is one versioned document.
        payload = json.loads(result.stdout)
        error = payload.pop("error")
        assert payload == {"schema_version": 1, "operation": "cancel", "namespace": "", "run": None}
        assert error["code"] == "operation_error"
        assert expected in error["message"]
        assert result.stderr == ""
    else:
        assert result.stdout == ""
        assert expected in result.stderr
    cancellation.factory.assert_not_called()
    cancellation.api.delete_namespaced_pod.assert_not_called()


def test_sdk_refuses_name_only_legacy_handle_before_cluster_access(cancellation):
    legacy = RunHandle(namespace="analytics", app_id="daily-job", driver_pod="daily-job-driver")
    with pytest.raises(ValueError, match="driver UID"):
        SparkOnK8S().cancel_run(legacy)
    cancellation.factory.assert_not_called()


@pytest.mark.parametrize(
    "duplicate",
    [
        '{"schema_version": 2, "schema_version": 1, "run": RUN}',
        '{"schema_version": 1, "run": {}, "run": RUN}',
        '{"schema_version": 1, "run": {"driver_uid": "other", FIELDS}}',
    ],
)
def test_cancel_rejects_ambiguous_receipt_even_if_last_identity_matches(cancellation, duplicate):
    run = json.dumps(cancellation.run.to_dict())
    cancellation.receipt.write_text(duplicate.replace("RUN", run).replace("FIELDS", run[1:-1]))
    result = CliRunner().invoke(
        app_cli, ["cancel", "--receipt", str(cancellation.receipt), "--output", "json"]
    )
    assert result.exit_code == 1
    document = json.loads(result.stdout)
    assert document["run"] is None
    assert document["namespace"] == ""
    assert document["error"]["code"] == "operation_error"
    assert "duplicate" in document["error"]["message"].lower()
    cancellation.factory.assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("driver_uid", "   "),
        ("namespace", "bad namespace"),
        ("app_id", "job,other"),
        ("driver_pod", "bad pod"),
    ],
)
def test_cancel_reports_invalid_identity_before_cluster_lookup(cancellation, field, value):
    document = json.loads(cancellation.receipt.read_text())
    document["run"][field] = value
    cancellation.receipt.write_text(json.dumps(document))
    result = CliRunner().invoke(
        app_cli, ["cancel", "--receipt", str(cancellation.receipt), "--output", "json"]
    )
    assert result.exit_code == 1
    payload = json.loads(result.stdout)
    assert payload["run"] is None
    assert payload["namespace"] == ""
    assert payload["error"]["code"] == "operation_error"
    cancellation.factory.assert_not_called()


def test_cancel_accepts_additional_receipt_fields(cancellation):
    document = json.loads(cancellation.receipt.read_text())
    document.update(operation="submit", status=None)
    document["run"]["extra"] = "new field"
    cancellation.receipt.write_text(json.dumps(document))
    result = CliRunner().invoke(
        app_cli, ["cancel", "--receipt", str(cancellation.receipt), "--output", "json"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["run"] == cancellation.run.to_dict()
    cancellation.api.delete_namespaced_pod.assert_called_once()


def _timed_cancellation(cancellation, timeout="5"):
    return CliRunner().invoke(
        app_cli,
        [
            "cancel",
            "--receipt",
            str(cancellation.receipt),
            "--timeout",
            timeout,
            "--output",
            "json",
            "--force",
        ],
    )


def test_cancel_spends_one_budget_on_lookup_and_uid_guarded_delete(cancellation, monkeypatch):
    clock = SimpleNamespace(monotonic=Mock(return_value=0))
    monkeypatch.setattr("spark_on_k8s.utils.run.time", clock)
    api = cancellation.api

    def lookup(**kwargs):
        clock.monotonic.return_value += 2
        return api.read_namespaced_pod.return_value

    api.read_namespaced_pod.side_effect = lookup
    result = _timed_cancellation(cancellation)
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["accepted"] is True
    api.read_namespaced_pod.assert_called_once_with(
        name=cancellation.run.driver_pod, namespace=cancellation.run.namespace, _request_timeout=5
    )
    api.delete_namespaced_pod.assert_called_once()
    request = api.delete_namespaced_pod.call_args.kwargs
    assert request["_request_timeout"] == 3
    assert request["body"].preconditions.uid == cancellation.run.driver_uid
    assert request["body"].grace_period_seconds == 0


@pytest.mark.parametrize("stage", ["lookup", "delete", "transport", "interrupt"])
def test_cancel_does_not_retry_or_claim_acceptance_after_expiry_or_interrupt(
    cancellation, monkeypatch, stage
):
    clock = SimpleNamespace(monotonic=Mock(return_value=0))
    monkeypatch.setattr("spark_on_k8s.utils.run.time", clock)
    api = cancellation.api

    def late_response(**kwargs):
        clock.monotonic.return_value += kwargs["_request_timeout"]
        return api.read_namespaced_pod.return_value

    if stage == "lookup":
        api.read_namespaced_pod.side_effect = late_response
    elif stage == "delete":
        api.delete_namespaced_pod.side_effect = late_response
    elif stage == "transport":
        api.delete_namespaced_pod.side_effect = TimeoutError("unconfirmed response")
    else:
        api.delete_namespaced_pod.side_effect = KeyboardInterrupt()

    result = _timed_cancellation(cancellation)
    assert result.exit_code == (130 if stage == "interrupt" else 5), result.output
    data = json.loads(result.stdout)
    assert data["run"] == cancellation.run.to_dict()
    assert data["error"]["code"] == ("interrupted" if stage == "interrupt" else "timeout")
    assert "may already" in data["error"]["message"]
    assert "accepted" not in data
    api.read_namespaced_pod.assert_called_once()
    assert api.delete_namespaced_pod.call_count == (0 if stage == "lookup" else 1)


@pytest.mark.parametrize("timeout", [True, 0, -1, "1", float("inf"), float("nan")])
def test_sdk_invalid_cancel_timeout_is_rejected_before_cluster_access(cancellation, timeout):
    with pytest.raises(ValueError, match="timeout"):
        SparkOnK8S().cancel_run(cancellation.run, timeout=timeout)
    cancellation.factory.assert_not_called()


@pytest.mark.parametrize("timeout", ["0", "-1", "inf", "nan"])
def test_invalid_cancel_timeout_is_a_usage_error(cancellation, timeout):
    result = _timed_cancellation(cancellation, timeout)
    assert result.exit_code == 2, result.output
    assert result.stdout == ""
    cancellation.factory.assert_not_called()


@pytest.mark.parametrize("operation", ["wait_run_deleted", "cancel_run"])
def test_bounded_calls_leave_concurrent_clients_transport_settings_untouched(cancellation, operation):
    cfg = k8s.Configuration()
    cfg.host = "https://cluster.example"
    cfg.retries = Retry(total=2)
    with k8s.ApiClient(configuration=cfg) as raw:
        manager = MagicMock()
        manager.client.return_value.__enter__.return_value = raw
        sdk = SparkOnK8S(k8s_client_manager=manager)
        pool = raw.rest_client.pool_manager
        original = pool.connection_from_url(cfg.host)

        def inspect_transport(local):
            assert local.configuration is cfg
            assert local.rest_client.pool_manager.connection_from_url(cfg.host).retries == 0
            assert raw.rest_client.pool_manager is pool
            assert pool.connection_from_url(cfg.host) is original
            assert original.retries.total == 2
            return cancellation.api

        cancellation.factory.side_effect = inspect_transport
        if operation == "wait_run_deleted":
            cancellation.api.read_namespaced_pod.side_effect = ApiException(status=404)
        getattr(sdk, operation)(cancellation.run, timeout=5)
        cancellation.factory.assert_called_once()
        assert cfg.retries.total == 2 and pool.connection_from_url(cfg.host) is original
