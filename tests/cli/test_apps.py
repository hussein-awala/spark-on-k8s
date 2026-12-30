from __future__ import annotations

import json
from datetime import UTC, datetime
from unittest import mock

import pytest
from click.testing import CliRunner
from kubernetes import client as k8s
from spark_on_k8s.cli.apps import apps_cli
from spark_on_k8s.k8s.sync_client import KubernetesClientManager

TEST_NAMESPACE = "test-namespace"


@mock.patch("spark_on_k8s.utils.app_manager.SparkAppManager")
def test_list(mock_spark_app_manager):
    from spark_on_k8s.cli.apps import list

    mock_spark_app_manager().list_apps.return_value = ["app1", "app2", "app3"]
    args = ["--namespace", TEST_NAMESPACE]
    result = CliRunner().invoke(list, args)
    assert result.exit_code == 0
    assert result.output == "app1\napp2\napp3\n"
    mock_spark_app_manager().list_apps.assert_called_with(namespace=TEST_NAMESPACE, status=None)


@pytest.fixture
def listing(monkeypatch):
    api = mock.Mock()
    monkeypatch.setattr(k8s, "CoreV1Api", lambda client: api)
    monkeypatch.setattr(KubernetesClientManager, "client", mock.MagicMock())
    return api


def pod(uid, phase=None, *, namespace=TEST_NAMESPACE):
    return k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name=f"job-{uid}-driver",
            namespace=namespace,
            uid=uid,
            labels={"spark-role": "driver", "spark-app-id": "job", "other": "ignored metadata"},
        ),
        status=k8s.V1PodStatus(
            phase=phase, reason="Evicted" if phase == "Failed" else None, message="ignored message"
        )
        if phase
        else None,
    )


def page(*items, cursor=None):
    return k8s.V1PodList(items=[*items], metadata=k8s.V1ListMeta(resource_version="100", _continue=cursor))


def test_list_details_filters_across_pages_without_reading_individual_pods(listing):
    listing.list_namespaced_pod.side_effect = [
        page(pod("a", "Failed"), pod("b", "Running"), cursor="opaque"),
        page(pod("c", "Failed"), pod("d")),
    ]
    result = CliRunner().invoke(
        apps_cli, ["list", "-n", TEST_NAMESPACE, "--details", "--status", "failed", "--output", "json"]
    )
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout)["items"] == [
        {
            "app_id": "job",
            "namespace": TEST_NAMESPACE,
            "driver_pod": f"job-{uid}-driver",
            "driver_uid": uid,
            "phase": "Failed",
            "reason": "Evicted",
        }
        for uid in ("a", "c")
    ]
    assert [call.kwargs for call in listing.list_namespaced_pod.call_args_list] == [
        {
            "namespace": TEST_NAMESPACE,
            "label_selector": "spark-role=driver",
            "limit": 200,
            "_continue": cursor,
        }
        for cursor in (None, "opaque")
    ]
    listing.read_namespaced_pod.assert_not_called()


def test_list_text_and_filtered_ids_handle_unreported_phases(listing):
    listing.list_namespaced_pod.return_value = page(pod("a", "Failed"), pod("b"), pod("c", "Running"))
    args = ["list", "-n", TEST_NAMESPACE]
    detailed = CliRunner().invoke(apps_cli, [*args, "--details"])
    assert detailed.exit_code == 0, detailed.output
    assert detailed.stdout.splitlines() == [
        "job  Failed/Evicted  driver=job-a-driver  uid=a",
        "job  Unknown  driver=job-b-driver  uid=b",
        "job  Running  driver=job-c-driver  uid=c",
    ]
    filtered = CliRunner().invoke(apps_cli, [*args, "--status", "Unknown", "--output", "json"])
    assert json.loads(filtered.stdout)["items"] == [{"app_id": "job", "namespace": TEST_NAMESPACE}]
    assert CliRunner().invoke(apps_cli, [*args, "--status", "Running"]).stdout == "job\n"
    assert CliRunner().invoke(apps_cli, [*args, "--status", "Deleted"]).exit_code == 2
    assert listing.list_namespaced_pod.call_count == 3


@pytest.mark.parametrize("operation", [["list"], ["list", "--details"], ["prune", "--delete"]])
@pytest.mark.parametrize("expired", [True, False])
def test_incomplete_or_cross_namespace_listing_never_publishes_or_deletes(listing, operation, expired):
    first = pod("a", "Succeeded")
    first.metadata.name = "job-driver"
    first.metadata.creation_timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    listing.list_namespaced_pod.side_effect = [
        page(first, cursor="opaque"),
        k8s.ApiException(status=410, reason="Expired") if expired else page(pod("b", namespace="other")),
    ]
    result = CliRunner().invoke(apps_cli, [*operation, "-n", TEST_NAMESPACE, "--output", "json"])
    assert result.exit_code == 1
    document = json.loads(result.stdout)
    assert document["items"] is None
    assert document["error"]["code"] == ("api_error" if expired else "operation_error")
    listing.read_namespaced_pod.assert_not_called()
    listing.delete_namespaced_pod.assert_not_called()


def prune_item(app_id, phase="Failed", reason=None):
    return {
        "app_id": app_id,
        "driver_pod": f"{app_id}-driver",
        "driver_uid": f"{app_id}-uid",
        "phase": phase,
        "reason": reason,
        "created_at": "2026-11-07T12:00:00+00:00",
        "age_seconds": 90000,
    }


@mock.patch("spark_on_k8s.utils.app_manager.SparkAppManager")
def test_prune_defaults_to_a_report_without_deleting(mock_spark_app_manager):
    from spark_on_k8s.cli.apps import prune

    manager = mock_spark_app_manager.return_value
    expired = prune_item("expired", reason="DeadlineExceeded")
    manager.find_prunable_drivers.return_value = {
        "items": [expired],
        "excluded": {"active": 2, "recent": 0, "deleting": 0, "unverified": 0},
    }
    result = CliRunner().invoke(prune, ["--namespace", TEST_NAMESPACE, "--older-than", "86400"])
    assert result.exit_code == 0, result.output
    manager.find_prunable_drivers.assert_called_once_with(
        namespace=TEST_NAMESPACE, older_than=86400, include_active=False
    )
    assert "Would delete expired-driver (application expired, Failed/DeadlineExceeded" in result.output
    assert "2 still active (see --include-active)" in result.output
    assert "nothing was deleted (use --delete)" in result.output

    result = CliRunner().invoke(prune, ["--namespace", TEST_NAMESPACE, "--output", "json"])
    assert result.exit_code == 0, result.output
    document = json.loads(result.output)
    assert document["operation"] == "prune"
    assert document["dry_run"] is True
    assert document["error"] is None
    assert document["criteria"] == {"older_than": 0, "include_active": False}
    assert document["items"] == [{**expired, "action": "would_delete", "error": None}]
    assert document["excluded"]["active"] == 2
    manager.delete_prunable_driver.assert_not_called()


@mock.patch("spark_on_k8s.utils.app_manager.SparkAppManager")
def test_prune_delete_reports_each_outcome_and_partial_failure(mock_spark_app_manager):
    from kubernetes.client.exceptions import ApiException
    from spark_on_k8s.cli.apps import prune

    manager = mock_spark_app_manager.return_value
    items = [prune_item(name) for name in ("one", "gone", "swapped", "denied", "two")]
    manager.find_prunable_drivers.return_value = {"items": items, "excluded": {}}
    denied = ApiException(status=403, reason="Forbidden")
    denied.body = "private response body"
    manager.delete_prunable_driver.side_effect = [
        "deletion_requested",
        "absent",
        "replaced",
        denied,
        "deletion_requested",
    ]
    result = CliRunner().invoke(prune, ["-n", TEST_NAMESPACE, "--delete", "--output", "json"])
    assert result.exit_code == 1
    document = json.loads(result.stdout)
    assert document["dry_run"] is False
    assert [item["action"] for item in document["items"]] == [
        "deletion_requested",
        "absent",
        "replaced",
        "failed",
        "deletion_requested",
    ]
    assert document["items"][3]["error"] == {"code": "api_error", "message": "Kubernetes API 403: Forbidden"}
    assert document["error"]["code"] == "operation_error"
    assert "1 of 5" in document["error"]["message"]
    assert "private response body" not in result.output
    assert manager.delete_prunable_driver.call_count == 5
    manager.delete_prunable_driver.assert_any_call(namespace=TEST_NAMESPACE, item=items[0])


@mock.patch("spark_on_k8s.utils.app_manager.SparkAppManager")
def test_prune_text_delete_separates_failures_from_requests(mock_spark_app_manager):
    from spark_on_k8s.cli.apps import prune

    manager = mock_spark_app_manager.return_value
    manager.find_prunable_drivers.return_value = {
        "items": [prune_item("one"), prune_item("two")],
        "excluded": {},
    }
    manager.delete_prunable_driver.side_effect = ["deletion_requested", RuntimeError("unavailable")]
    result = CliRunner().invoke(prune, ["-n", TEST_NAMESPACE, "--delete"])
    assert result.exit_code == 1
    assert "Deletion requested for one-driver" in result.stdout
    assert "Failed to delete two-driver" in result.stderr
    assert "Deletion failed for 1 of 2" in result.stderr


@mock.patch("spark_on_k8s.utils.app_manager.SparkAppManager")
def test_prune_without_matches_explains_why_drivers_were_not_selected(mock_spark_app_manager):
    from spark_on_k8s.cli.apps import prune

    manager = mock_spark_app_manager.return_value
    manager.find_prunable_drivers.return_value = {
        "items": [],
        "excluded": {"active": 0, "recent": 2, "deleting": 1, "unverified": 3},
    }
    result = CliRunner().invoke(prune, ["-n", TEST_NAMESPACE, "--older-than", "3600", "--delete"])
    assert result.exit_code == 0, result.output
    assert result.stdout.splitlines() == [
        "Not selected: 2 newer than --older-than, 1 already being deleted, "
        "3 not verifiably created by spark-on-k8s.",
        "No drivers matched.",
    ]
    # Excluded pods, including foreign ones that only share the labels, are never deleted.
    manager.delete_prunable_driver.assert_not_called()


@mock.patch("spark_on_k8s.utils.app_manager.SparkAppManager")
def test_prune_active_drivers_need_an_explicit_age(mock_spark_app_manager):
    from spark_on_k8s.cli.apps import prune

    result = CliRunner().invoke(prune, ["-n", TEST_NAMESPACE, "--include-active", "--delete"])
    assert result.exit_code == 2
    assert "requires a positive --older-than" in result.output
    mock_spark_app_manager.assert_not_called()


@mock.patch("spark_on_k8s.utils.app_manager.SparkAppManager")
def test_prune_listing_failure_and_interruption_keep_the_json_contract(mock_spark_app_manager):
    from kubernetes.client.exceptions import ApiException
    from spark_on_k8s.cli.apps import prune

    manager = mock_spark_app_manager.return_value
    manager.find_prunable_drivers.side_effect = ApiException(status=403, reason="Forbidden")
    result = CliRunner().invoke(prune, ["-n", TEST_NAMESPACE, "--output", "json"])
    assert result.exit_code == 1
    document = json.loads(result.stdout)
    assert document["items"] is None
    assert document["error"]["code"] == "api_error"

    manager.find_prunable_drivers.side_effect = None
    manager.find_prunable_drivers.return_value = {
        "items": [prune_item("one"), prune_item("two")],
        "excluded": {},
    }
    manager.delete_prunable_driver.side_effect = ["deletion_requested", KeyboardInterrupt()]
    result = CliRunner().invoke(prune, ["-n", TEST_NAMESPACE, "--delete", "--output", "json"])
    assert result.exit_code == 130
    document = json.loads(result.stdout)
    assert document["error"]["code"] == "interrupted"
    assert "may already have been requested" in document["error"]["message"]
    assert [item["action"] for item in document["items"]] == ["deletion_requested", None]
