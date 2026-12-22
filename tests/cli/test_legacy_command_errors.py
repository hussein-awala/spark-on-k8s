"""Text-only commands end with one `Error:` line and exit code 1, never a traceback or response body."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, Mock

import pytest
from click.testing import CliRunner
from kubernetes import client as k8s
from kubernetes.client import ApiException
from spark_on_k8s import client
from spark_on_k8s.cli.app import app_cli
from spark_on_k8s.cli.namespace import namespace_cli
from spark_on_k8s.utils import app_manager

RESPONSE_BODY = '{"message":"pods is forbidden: detail-from-the-response-body"}'


def cluster(monkeypatch, scenario):
    api = Mock()
    if scenario == "missing":
        api.list_namespaced_pod.return_value = SimpleNamespace(items=[])
        api.read_namespaced_pod.side_effect = ApiException(status=404, reason="Not Found")
    else:
        error = ApiException(status=403, reason="Forbidden")
        error.body = RESPONSE_BODY
        for call in (
            "list_namespaced_pod",
            "read_namespaced_pod",
            "read_namespace",
            "list_namespace",
            "create_namespace",
            "read_namespaced_service_account",
            "list_namespaced_service_account",
            "create_namespaced_service_account",
        ):
            getattr(api, call).side_effect = error
    monkeypatch.setattr(k8s, "CoreV1Api", Mock(return_value=api))
    monkeypatch.setattr(k8s, "RbacAuthorizationV1Api", Mock(return_value=api))
    monkeypatch.setattr(client.KubernetesClientManager, "client", MagicMock())
    monkeypatch.setattr(app_manager.watch, "Watch", Mock())
    return api


def ends_through_click(result):
    assert isinstance(result.exception, SystemExit), repr(result.exception)
    assert result.exit_code == 1
    assert result.stderr.startswith("Error: "), result.stderr
    assert "Traceback" not in result.stderr
    assert "detail-from-the-response-body" not in result.stderr + result.stdout


@pytest.mark.parametrize("scenario", ["missing", "forbidden"])
@pytest.mark.parametrize("command", ["logs", "kill", "delete"])
def test_text_only_application_commands_report_failures_through_click(monkeypatch, command, scenario):
    cluster(monkeypatch, scenario)
    result = CliRunner().invoke(app_cli, [command, "--namespace", "spark", "--app-id", "x"])
    ends_through_click(result)


def test_namespace_setup_reports_a_denied_request_through_click(monkeypatch):
    cluster(monkeypatch, "forbidden")
    result = CliRunner().invoke(namespace_cli, ["setup", "--namespace", "spark"])
    ends_through_click(result)


@pytest.mark.parametrize(
    "group,args",
    [
        (app_cli, ["logs", "--app-id", "x"]),
        (app_cli, ["kill", "--app-id", "x"]),
        (app_cli, ["delete", "--app-id", "x"]),
        (namespace_cli, ["setup"]),
    ],
    ids=["logs", "kill", "delete", "namespace-setup"],
)
@pytest.mark.parametrize("reason", ["denied", "malformed"])
def test_text_commands_report_local_kubeconfig_failures(monkeypatch, tmp_path, group, args, reason):
    from spark_on_k8s.utils.configuration import Configuration

    if reason == "denied":
        message = "cannot read kubeconfig"
        monkeypatch.setattr(
            client.KubernetesClientManager, "create_client", Mock(side_effect=PermissionError(message))
        )
    else:
        # Exercise the Kubernetes loader. PyYAML includes the offending source line in its error.
        config = tmp_path / "config"
        config.write_text("apiVersion: v1\nclusters: [private-config-content, }\n")
        monkeypatch.setattr(Configuration, "SPARK_ON_K8S_IN_CLUSTER", False)
        monkeypatch.setattr(Configuration, "SPARK_ON_K8S_CONFIG_FILE", str(config))
        message = "Invalid YAML in Kubernetes configuration"

    result = CliRunner().invoke(group, [*args, "--namespace", "spark"])
    ends_through_click(result)
    assert result.stdout == ""
    assert result.stderr == f"Error: {message}\n"
    assert "private-config-content" not in result.output


def test_text_command_errors_leave_closed_pipes_to_click():
    from spark_on_k8s.cli.automation import text_command_errors

    with pytest.raises(BrokenPipeError), text_command_errors():
        raise BrokenPipeError
