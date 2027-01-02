"""Receipt observations pass through the installed SDK identity and output contracts."""

from __future__ import annotations

import json
from unittest.mock import MagicMock, Mock, call

import pytest
from click.testing import CliRunner
from kubernetes import client as k8s
from spark_on_k8s.cli import _commands
from spark_on_k8s.cli.receipts import receipt_writer
from spark_on_k8s.cli.run import run_cli
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.diagnostics import Diagnosis
from spark_on_k8s.k8s.sync_client import KubernetesClientManager
from spark_on_k8s.utils.run import RunHandle
from spark_on_k8s.utils.spark_app_status import SparkAppStatus

RUN = RunHandle(namespace="analytics", app_id="daily-report", driver_pod="short-driver", driver_uid="saved")
COMMANDS = ("status", "wait", "wait-deleted", "logs", "diagnose")


@pytest.fixture
def receipt(tmp_path):
    path = tmp_path / "run.json"
    with receipt_writer(path) as save:
        save(RUN)
    return path


@pytest.fixture
def api(monkeypatch):
    core = Mock()
    core.read_namespaced_pod.return_value = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            namespace=RUN.namespace,
            name=RUN.driver_pod,
            uid=RUN.driver_uid,
            labels={"spark-role": "driver", "spark-app-id": RUN.app_id},
        ),
        spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="driver")]),
        status=k8s.V1PodStatus(phase="Failed"),
    )
    monkeypatch.setattr(k8s, "CoreV1Api", Mock(return_value=core))
    monkeypatch.setattr(KubernetesClientManager, "client", MagicMock())
    return core


def invoke(receipt, command, *args, output="json"):
    return CliRunner().invoke(run_cli, [command, str(receipt), *args, "--output", output])


def document(result, code, command):
    assert result.exit_code == code, (result.exception, result.output)
    data = json.loads(result.stdout)
    assert data["schema_version"] == 1
    assert data["operation"] == "run_" + command.replace("-", "_")
    assert data["namespace"] == RUN.namespace
    assert data["run"] == RUN.to_dict()
    return data


def test_run_group_registered_and_read_only():
    assert run_cli in _commands()
    assert set(run_cli.commands) == {
        *COMMANDS,
        "link",
        "inspect",
        "capture",
        "review",
        "compare",
        "stages",
        "reproduce",
        "notification",
    }


@pytest.mark.parametrize(("command", "code"), [("status", 0), ("wait", 3)])
def test_observation_of_failed_driver_uses_receipt_and_distinguishes_wait(receipt, api, command, code):
    result = invoke(receipt, command)
    data = document(result, code, command)
    assert data["status"] == "Failed" and data["error"] is None
    assert api.method_calls == [
        call.read_namespaced_pod(namespace=RUN.namespace, name=RUN.driver_pod, _request_timeout=10)
    ]
    text = invoke(receipt, command, output="text")
    assert text.exit_code == code
    assert text.stdout.strip().endswith("Failed")


def test_unknown_status_is_reported_without_claiming_success(receipt, api):
    api.read_namespaced_pod.return_value.status = None
    result = invoke(receipt, "status", "--timeout", "4.5")
    assert document(result, 0, "status")["status"] == "Unknown"
    assert api.read_namespaced_pod.call_args.kwargs["_request_timeout"] == 4.5


def test_wait_uses_bounded_sdk_budget_and_preserves_receipt(receipt, monkeypatch):
    wait = Mock(return_value=SparkAppStatus.Succeeded)
    monkeypatch.setattr(SparkOnK8S, "wait_run", wait)
    data = document(invoke(receipt, "wait", "--timeout", "60", "--poll-interval", "0.5"), 0, "wait")
    wait.assert_called_once_with(RUN, timeout=60, poll_interval=0.5)
    assert data["status"] == "Succeeded" and data["error"] is None


@pytest.mark.parametrize(
    ("error", "code", "error_code"),
    [
        (TimeoutError("observation expired"), 5, "timeout"),
        (KeyboardInterrupt(), 130, "interrupted"),
        (k8s.ApiException(status=404), 4, "not_found"),
        (k8s.ApiException(status=403), 1, "api_error"),
    ],
)
def test_wait_failure_leaves_driver_and_outcome_untouched(receipt, api, error, code, error_code):
    if isinstance(error, k8s.ApiException):
        error.body = "private upstream response"
    api.read_namespaced_pod.side_effect = error
    result = invoke(receipt, "wait")
    data = document(result, code, "wait")
    assert data["status"] is None and data["error"]["code"] == error_code
    assert "private" not in result.output
    assert len(api.method_calls) == 1


@pytest.mark.parametrize("command", COMMANDS)
def test_replacement_driver_prevents_every_observation(receipt, api, command):
    api.read_namespaced_pod.return_value.metadata.uid = "replacement"
    result = invoke(receipt, command)
    assert document(result, 1, command)["error"]["code"] == "operation_error"
    assert len(api.method_calls) == 1


@pytest.mark.parametrize("command", COMMANDS)
def test_unusable_receipt_does_not_read_cluster(receipt, api, command):
    receipt.write_text('{"schema_version":1,"run":{},"run":{}}')
    result = invoke(receipt, command)
    assert result.exit_code == 1
    data = json.loads(result.stdout)
    assert data["run"] is None and data["namespace"] == ""
    assert data["error"]["code"] == "operation_error"
    assert not api.method_calls


@pytest.mark.parametrize("output", ["json", "text"])
def test_logs_keep_application_text_separate_from_json(receipt, api, output):
    tail = '{"status":"Succeeded"}\nprivate driver text'
    response = api.read_namespaced_pod_log.return_value
    response.read.side_effect = [tail.encode(), b""]
    result = invoke(receipt, "logs", "--tail-lines", "2", output=output)
    assert result.exit_code == 0
    assert api.read_namespaced_pod.call_count == 2
    assert api.read_namespaced_pod_log.call_args.kwargs["tail_lines"] == 2
    if output == "json":
        assert result.stderr == tail
        assert "private" not in result.stdout
        data = document(result, 0, "logs")
        assert data["tail_lines"] == 2 and data["error"] is None
    else:
        assert result.stdout == tail and result.stderr == ""


def test_logs_discard_tail_if_driver_disappears_during_read(receipt, api):
    api.read_namespaced_pod.side_effect = [api.read_namespaced_pod.return_value, k8s.ApiException(status=404)]
    api.read_namespaced_pod_log.return_value.read.side_effect = [b"private", b""]
    result = invoke(receipt, "logs")
    assert document(result, 4, "logs")["error"]["code"] == "not_found"
    assert "private" not in result.output


def test_diagnose_returns_bounded_report_with_its_completeness(receipt, monkeypatch):
    report = Diagnosis(namespace=RUN.namespace, app_id=RUN.app_id, driver_pod=RUN.driver_pod, incomplete=True)
    diagnose = Mock(return_value=report)
    monkeypatch.setattr(SparkOnK8S, "diagnose_run", diagnose)
    result = invoke(receipt, "diagnose", "--pod-limit", "1", "--event-limit", "5", "--timeout", "15")
    diagnose.assert_called_once_with(RUN, pod_limit=1, event_limit=5, timeout=15)
    data = document(result, 0, "diagnose")
    assert data["diagnosis"] == report.to_dict() and data["error"] is None
    text = invoke(receipt, "diagnose", output="text")
    assert text.exit_code == 0
    assert "Namespace: analytics" in text.stdout
    assert "evidence is incomplete" in text.stderr


@pytest.mark.parametrize(
    ("command", "args"),
    [
        ("status", ["--namespace", "other"]),
        ("status", ["--timeout", "nan"]),
        ("wait", ["--poll-interval", "inf"]),
        ("wait", ["--timeout", "0"]),
        ("wait-deleted", ["--poll-interval", "0"]),
        ("wait-deleted", ["--timeout", "inf"]),
        ("logs", ["--tail-lines", "1001"]),
        ("diagnose", ["--timeout", "31"]),
        ("diagnose", ["--pod-limit", "0"]),
        ("diagnose", ["--event-limit", "201"]),
        ("inspect", ["--timeout", "31"]),
        ("inspect", ["--pod-limit", "0"]),
        ("inspect", ["--event-limit", "201"]),
    ],
)
def test_argument_errors_stay_on_stderr(receipt, api, command, args):
    result = invoke(receipt, command, *args)
    assert result.exit_code == 2 and not result.stdout
    assert "Error" in result.stderr
    assert not api.method_calls


def test_wait_deleted_distinguishes_driver_absence_from_workload_success(receipt, api):
    api.read_namespaced_pod.side_effect = k8s.ApiException(status=404)
    result = invoke(receipt, "wait-deleted")
    data = document(result, 0, "wait-deleted")
    assert data["status"] == "absent" and data["error"] is None
    assert api.method_calls == [
        call.read_namespaced_pod(namespace=RUN.namespace, name=RUN.driver_pod, _request_timeout=10)
    ]
    text = invoke(receipt, "wait-deleted", output="text")
    assert text.exit_code == 0
    assert "analytics/short-driver is absent" in text.stdout
    assert "Executor cleanup is unverified" in text.stdout


@pytest.mark.parametrize(
    ("error", "code", "error_code"),
    [
        (TimeoutError("observation expired"), 5, "timeout"),
        (k8s.ApiException(status=403), 1, "api_error"),
        (k8s.ApiException(status=503), 1, "api_error"),
        (KeyboardInterrupt(), 130, "interrupted"),
    ],
)
def test_wait_deleted_never_confuses_a_failed_lookup_with_absence(receipt, api, error, code, error_code):
    api.read_namespaced_pod.side_effect = error
    result = invoke(receipt, "wait-deleted", "--timeout", "5", "--poll-interval", "0.5")
    data = document(result, code, "wait-deleted")
    assert data["status"] is None and data["error"]["code"] == error_code
    assert len(api.method_calls) == 1


def test_link_preserves_prefix_and_uses_no_credentials_or_cluster(receipt, api, monkeypatch):
    monkeypatch.setenv("SPARK_ON_K8S_API_URL", "https://spark.example.org/prefix/")
    monkeypatch.setenv("SPARK_ON_K8S_API_TOKEN", "private")
    expected = (
        "https://spark.example.org/prefix/webserver/run?namespace=analytics&app_id=daily-report"
        "&driver_pod=short-driver&driver_uid=saved"
    )
    result = invoke(receipt, "link")
    data = document(result, 0, "link")
    assert data["url"] == expected and data["error"] is None
    assert "private" not in result.output
    plain = invoke(receipt, "link", "--api-url", "http://[::1]:8080", output="text")
    assert plain.exit_code == 0
    assert plain.stdout.strip() == expected.replace("https://spark.example.org/prefix", "http://[::1]:8080")
    assert not api.method_calls
    KubernetesClientManager.client.assert_not_called()


@pytest.mark.parametrize(
    "base",
    [
        "https://abc:private@example.test",
        "https://example.test?token=private",
        "https://example.test#private",
        "http://example.test",
        "https://example.test:0",
        "https://example.test/jobs with spaces",
        "https://example.test:70000",
        "https://example.test:private",
    ],
)
def test_link_rejects_unsuitable_urls_without_echoing_credentials(receipt, base):
    result = invoke(receipt, "link", "--api-url", base)
    data = document(result, 1, "link")
    assert data["url"] is None and data["error"]["code"] == "operation_error"
    assert "private" not in result.output


def test_console_url_encodes_opaque_uid():
    from dataclasses import replace

    run = replace(RUN, driver_uid="opaque+#&?")
    assert run.console_url("https://example.test").endswith("driver_uid=opaque%2B%23%26%3F")
    for uid in (None, " ", "two,values", "a" * 129):
        with pytest.raises(ValueError, match="UID"):
            replace(RUN, driver_uid=uid).console_url("https://example.test")


@pytest.mark.parametrize("by_receipt", [False, True])
def test_redacted_diagnosis_is_a_standalone_document_without_identity(receipt, by_receipt, monkeypatch):
    from spark_on_k8s.cli.app import app_cli
    from spark_on_k8s.diagnostics import DiagnosticFinding

    report = Diagnosis(
        RUN.namespace,
        RUN.app_id,
        RUN.driver_pod,
        inspected_pods=1,
        incomplete=True,
        findings=[
            DiagnosticFinding("image_pull_failed", "error", RUN.driver_pod, "private", "event", "next")
        ],
    )

    def noisy_client(*args, **kwargs):
        print("private progress")
        return report

    command, args, method = (
        (run_cli, [str(receipt)], "diagnose_run")
        if by_receipt
        else (app_cli, ["--namespace", RUN.namespace, "--app-id", RUN.app_id], "diagnose_app")
    )
    monkeypatch.setattr(SparkOnK8S, method, noisy_client)
    invocation = ["diagnose", *args, "--output", "redacted-json"]
    result = CliRunner().invoke(command, invocation)
    assert result.exit_code == 0, result.output
    assert "private progress" in result.stderr
    assert json.loads(result.stdout) == report.redacted_report()
    assert "private" not in result.stdout and RUN.driver_pod not in result.stdout

    monkeypatch.setattr(SparkOnK8S, method, Mock(side_effect=k8s.ApiException(status=404)))
    failure = CliRunner().invoke(command, invocation)
    assert failure.exit_code == (4 if by_receipt else 1)
    assert failure.stdout == ""
    assert failure.stderr


def test_redacted_diagnosis_still_checks_the_saved_driver(receipt, api):
    api.read_namespaced_pod.return_value.metadata.uid = "replacement"
    result = invoke(receipt, "diagnose", output="redacted-json")
    assert result.exit_code == 1
    assert result.stdout == ""
    api.list_namespaced_pod.assert_not_called()
    api.list_namespaced_event.assert_not_called()
