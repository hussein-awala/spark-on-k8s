"""Receipt-bound evidence for machines, including when observations are incomplete."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock, MagicMock, Mock

import pytest
from click.testing import CliRunner
from kubernetes import client as k8s
from kubernetes_asyncio.client import ApiException as AsyncApiException
from pydantic import TypeAdapter
from spark_on_k8s.cli.run import run_cli
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.diagnostics import Diagnosis, DiagnosticFinding, collect_diagnosis_async
from spark_on_k8s.k8s.sync_client import KubernetesClientManager
from spark_on_k8s.utils.run import RunHandle

RUN = RunHandle(
    namespace="private-ns", app_id="private-app", driver_pod="private-driver", driver_uid="private-uid"
)


def pod(*, executor=False, phase="Running"):
    labels = {"spark-role": "executor" if executor else "driver", "spark-app-id": RUN.app_id}
    owner = k8s.V1OwnerReference(api_version="v1", kind="Pod", name=RUN.driver_pod, uid=RUN.driver_uid)
    container = "spark-kubernetes-executor" if executor else "driver"
    return k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name="private-executor" if executor else RUN.driver_pod,
            namespace=RUN.namespace,
            uid="private-worker" if executor else RUN.driver_uid,
            labels=labels,
            owner_references=[owner] if executor else None,
        ),
        spec=k8s.V1PodSpec(containers=[k8s.V1Container(name=container)]),
        status=k8s.V1PodStatus(phase=phase),
    )


def termination(name, reason="OOMKilled", *, previous=False):
    state = k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(reason=reason, exit_code=137))
    return k8s.V1ContainerStatus(
        name=name,
        image="private-image",
        image_id="private-id",
        ready=previous,
        restart_count=int(previous),
        state=k8s.V1ContainerState(running=k8s.V1ContainerStateRunning()) if previous else state,
        last_state=state if previous else None,
    )


@pytest.fixture
def api(monkeypatch):
    core = Mock()
    core.read_namespaced_pod.return_value = pod()
    core.list_namespaced_pod.return_value = k8s.V1PodList(items=[])
    core.list_namespaced_event.return_value = k8s.CoreV1EventList(items=[])
    monkeypatch.setattr(k8s, "CoreV1Api", Mock(return_value=core))
    monkeypatch.setattr(KubernetesClientManager, "client", MagicMock())
    return core


@pytest.fixture
def receipt(tmp_path):
    path = tmp_path / "private-receipt.json"
    RUN.save_receipt(path)
    return path


def invoke(receipt, *args):
    return CliRunner().invoke(run_cli, ["inspect", str(receipt), "--output", "json", *args])


def test_inspect_reads_once_and_omits_all_identity_and_untrusted_text(api, receipt):
    driver = api.read_namespaced_pod.return_value
    driver.status.phase = "Failed"
    driver.status.container_statuses = [termination("driver")]
    result = invoke(receipt, "--omit-time", "--timeout", "4", "--event-limit", "2", "--pod-limit", "1")
    assert result.exit_code == 0, result.output
    assert json.loads(result.stdout) == {
        "schema_version": 1,
        "operation": "run_inspect",
        "error": None,
        "captured_at": None,
        "driver_phase": "Failed",
        "output_verification": "unknown",
        "coverage": {"pods": 1, "events": 0, "incomplete": False, "gaps": []},
        "findings": [
            {
                "code": "oom_killed",
                "severity": "error",
                "pod_role": "driver",
                "container_class": "main",
                "attempt": "current",
                "count": 1,
            }
        ],
        "next_checks": ["check_memory"],
    }
    assert [call[0] for call in api.method_calls] == [
        "read_namespaced_pod",
        "list_namespaced_pod",
        "list_namespaced_event",
    ]
    assert api.list_namespaced_pod.call_args.kwargs["limit"] == 1
    assert api.list_namespaced_event.call_args.kwargs["limit"] == 2
    assert all(0 < call.kwargs["_request_timeout"] <= 4 for call in api.method_calls)


@pytest.mark.parametrize("phase,expected", [("Succeeded", "Succeeded"), ("private-phase", "Unknown")])
def test_observed_phase_never_verifies_outputs(api, phase, expected):
    api.read_namespaced_pod.return_value.status.phase = phase
    report = SparkOnK8S().inspect_run(RUN)
    assert report["driver_phase"] == expected
    assert report["output_verification"] == "unknown"
    assert "private" not in json.dumps(report)


def test_swapped_oom_and_generic_137_keep_distinct_roles_with_identical_phases(api):
    driver = api.read_namespaced_pod.return_value
    driver.status.phase = "Failed"
    executor = pod(executor=True, phase="Failed")
    api.list_namespaced_pod.return_value.items = [executor]
    for driver_oom in (True, False):
        driver.status.container_statuses = [termination("driver", "OOMKilled" if driver_oom else "Error")]
        executor.status.container_statuses = [
            termination("spark-kubernetes-executor", "Error" if driver_oom else "OOMKilled")
        ]
        diagnosis = SparkOnK8S().diagnose_run(RUN)
        before = diagnosis.to_dict()
        snapshot = diagnosis.incident_report()
        assert snapshot["driver_phase"] == "Failed"
        assert snapshot["captured_at"] == diagnosis.collected_at
        assert datetime.fromisoformat(snapshot["captured_at"]).tzinfo == UTC
        roles = {item["code"]: item["pod_role"] for item in snapshot["findings"]}
        assert roles == {
            "oom_killed": "driver" if driver_oom else "executor",
            "container_failed": "executor" if driver_oom else "driver",
        }
        assert "private" not in json.dumps(snapshot)
        assert diagnosis.to_dict() == before
        # Both the CLI and the console must keep their original diagnostic shapes.
        adapter = TypeAdapter(Diagnosis)
        restored = adapter.validate_json(json.dumps(before))
        assert adapter.dump_python(diagnosis) == before == restored.to_dict()
        legacy = restored.incident_report()
        assert legacy["driver_phase"] == "Unknown"
        assert {item["pod_role"] for item in legacy["findings"]} == {"unknown"}
        assert set(before["findings"][0]) == {
            "code",
            "severity",
            "resource",
            "container",
            "evidence",
            "summary",
            "remediation",
        }
        assert sorted(diagnosis.redacted_report()["findings"], key=lambda item: item["code"]) == [
            {"code": "container_failed", "severity": "error", "count": 1},
            {"code": "oom_killed", "severity": "error", "count": 1},
        ]


def test_previous_attempt_and_non_spark_containers_are_not_confused_with_driver(api):
    driver = api.read_namespaced_pod.return_value
    driver.metadata.annotations = {"kubectl.kubernetes.io/default-container": "private-proxy"}
    driver.spec.containers.insert(0, k8s.V1Container(name="private-proxy"))
    driver.spec.init_containers = [k8s.V1Container(name="private-init")]
    driver.status.init_container_statuses = [termination("private-init", "Error")]
    driver.status.container_statuses = [termination("private-proxy"), termination("driver", previous=True)]
    snapshot = SparkOnK8S().inspect_run(RUN)
    assert snapshot["driver_phase"] == "Running"
    assert {
        (item["container_class"], item["attempt"], item["severity"], item["code"])
        for item in snapshot["findings"]
    } == {
        ("main", "previous", "warning", "oom_killed"),
        ("other", "current", "error", "oom_killed"),
        ("init", "current", "error", "container_failed"),
    }
    assert "private" not in json.dumps(snapshot)


def test_driver_template_can_assign_the_conventional_name_to_a_sidecar(api):
    driver = api.read_namespaced_pod.return_value
    driver.spec.containers = [
        k8s.V1Container(name="driver", args=["start-proxy"]),
        k8s.V1Container(name="custom", args=["driver", "--master", "k8s://cluster"]),
    ]
    driver.status.container_statuses = [termination("driver"), termination("custom", "Error")]
    findings = SparkOnK8S().inspect_run(RUN)["findings"]
    assert {item["code"]: item["container_class"] for item in findings} == {
        "oom_killed": "other",
        "container_failed": "main",
    }
    driver.spec.containers[0].args = ["driver"]
    assert {item["container_class"] for item in SparkOnK8S().inspect_run(RUN)["findings"]} == {"unknown"}


@pytest.mark.parametrize("names", [("custom", "proxy"), ("driver", "spark-kubernetes-driver")])
def test_ambiguous_containers_have_unknown_class(api, names):
    driver = api.read_namespaced_pod.return_value
    driver.spec.containers = [k8s.V1Container(name=name) for name in names]
    driver.status.container_statuses = [termination(names[0])]
    report = SparkOnK8S().inspect_run(RUN)
    assert report["findings"][0]["container_class"] == "unknown"


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("denied", [False, True])
def test_partial_evidence_preserves_read_failures_without_raw_messages(api, asynchronous, denied):
    driver = api.read_namespaced_pod.return_value
    driver.status.phase = "Pending"
    status = termination("driver")
    status.state = k8s.V1ContainerState(
        waiting=k8s.V1ContainerStateWaiting(reason="ErrImagePull", message="private: run untrusted code")
    )
    driver.status.container_statuses = [status]
    error_type = AsyncApiException if asynchronous else k8s.ApiException
    factory = AsyncMock if asynchronous else Mock
    api.list_namespaced_event = factory(side_effect=error_type(status=403 if denied else 503))
    api.list_namespaced_pod = factory(side_effect=error_type(status=401 if denied else 404))
    if asynchronous:
        report = asyncio.run(collect_diagnosis_async(api, driver, namespace=RUN.namespace)).incident_report()
    else:
        report = SparkOnK8S().inspect_run(RUN)
    assert report["coverage"] == {
        "pods": 1,
        "events": 0,
        "incomplete": True,
        "gaps": ["events_denied", "executors_denied"]
        if denied
        else ["events_unavailable", "executors_unavailable"],
    }
    assert {item["code"]: item["count"] for item in report["findings"]} == {
        "image_pull_failed": 1,
        "collection_incomplete": 2,
    }
    assert {"check_coverage", "verify_image_access"} <= set(report["next_checks"])
    assert "private" not in json.dumps(report)


def test_native_selector_tolerated_only_for_uid_bound_driver_lookup(api):
    driver = api.read_namespaced_pod.return_value
    driver.metadata.labels = {"spark-role": "driver", "spark-app-selector": "private-selector"}
    stale = pod(executor=True, phase="Failed")
    stale.metadata.owner_references[0].uid = "replaced"
    api.list_namespaced_pod.return_value = k8s.V1PodList(
        items=[stale], metadata=k8s.V1ListMeta(_continue="x")
    )
    api.list_namespaced_event.return_value = k8s.CoreV1EventList(
        items=[
            k8s.CoreV1Event(
                metadata=k8s.V1ObjectMeta(name="private-event"),
                reason="FailedScheduling",
                message="Insufficient CPU",
                involved_object=k8s.V1ObjectReference(uid="replaced"),
            )
        ],
        metadata=k8s.V1ListMeta(_continue="x"),
    )
    client = SparkOnK8S()
    with pytest.raises(ValueError):
        client.inspect_run(RUN)
    api.list_namespaced_pod.assert_not_called()
    report = client.inspect_driver(
        namespace=RUN.namespace, pod_name=RUN.driver_pod, expected_uid=RUN.driver_uid
    )
    assert api.list_namespaced_pod.call_args.kwargs["label_selector"] == (
        "spark-role=executor,spark-app-selector=private-selector"
    )
    assert report["coverage"] == {
        "pods": 1,
        "events": 0,
        "incomplete": True,
        "gaps": ["events_limit", "executor_ownership", "executors_limit"],
    }
    assert {item["code"] for item in report["findings"]} == {"collection_incomplete"}


@pytest.mark.parametrize("expected_uid", [None, " ", "different"])
def test_inspect_driver_does_not_follow_unknown_identity(api, expected_uid):
    with pytest.raises(ValueError):
        SparkOnK8S().inspect_driver(
            namespace=RUN.namespace, pod_name=RUN.driver_pod, expected_uid=expected_uid
        )
    api.list_namespaced_pod.assert_not_called()
    api.list_namespaced_event.assert_not_called()
    assert api.read_namespaced_pod.call_count == int(expected_uid == "different")


@pytest.mark.parametrize(
    ("error", "code", "exit_code"),
    [
        (k8s.ApiException(status=404, reason="private"), "not_found", 4),
        (k8s.ApiException(status=403, reason="private"), "api_error", 1),
        (TimeoutError("private"), "timeout", 5),
        (KeyboardInterrupt(), "interrupted", 130),
        (RuntimeError("private"), "operation_error", 1),
        (None, "identity_mismatch", 1),
    ],
)
def test_failed_lookup_reports_only_safe_error_and_never_acts(api, receipt, error, code, exit_code):
    api.read_namespaced_pod.return_value.metadata.uid = "private-replacement"
    api.read_namespaced_pod.side_effect = error
    result = invoke(receipt)
    assert result.exit_code == exit_code, result.output
    assert json.loads(result.stdout) == {
        "schema_version": 1,
        "operation": "run_inspect",
        "error": {"code": code},
    }
    assert "private" not in result.output
    assert len(api.method_calls) == 1


def test_malformed_receipt_fails_before_client_access(api, receipt):
    receipt.write_text('{"schema_version":1,"run":{"driver_uid":"private"}}')
    result = invoke(receipt)
    assert result.exit_code == 1
    assert json.loads(result.stdout)["error"] == {"code": "operation_error"}
    assert "private" not in result.output
    assert not api.method_calls


def test_export_preserves_original_collection_time_in_utc():
    diagnosis = Diagnosis(RUN.namespace, RUN.app_id, RUN.driver_pod, collected_at="2025-01-02T03:04:05+03:00")
    assert diagnosis.incident_report(include_time=False)["captured_at"] is None
    assert diagnosis.incident_report()["captured_at"] == "2025-01-02T00:04:05+00:00"


def test_forged_fields_cannot_introduce_workload_text():
    report = Diagnosis(
        RUN.namespace,
        RUN.app_id,
        RUN.driver_pod,
        collected_at="private-timestamp",
        findings=[
            DiagnosticFinding("private-code", "private-level", "private", "private", "private", "private")
        ],
        inspected_pods=True,
        inspected_events=-1,
    ).incident_report()
    assert "private" not in json.dumps(report)
    assert report["captured_at"] is None
    assert report["coverage"]["pods"] is None and report["coverage"]["events"] is None
    assert report["findings"][0]["code"] == report["findings"][0]["severity"] == "unknown"


@pytest.mark.parametrize("method", ["native", "receipt", "capture"])
def test_transport_does_not_restart_the_driver_read_budget(monkeypatch, method, tmp_path):
    from spark_on_k8s.evidence import capture_run
    from urllib3.connectionpool import HTTPSConnectionPool
    from urllib3.exceptions import MaxRetryError, ReadTimeoutError

    settings = k8s.Configuration()
    settings.host = "https://cluster.invalid"
    settings.proxy = None
    monkeypatch.setattr(KubernetesClientManager, "create_client", lambda self: k8s.ApiClient(settings))
    request = Mock(side_effect=ReadTimeoutError(None, None, "timeout"))
    monkeypatch.setattr(HTTPSConnectionPool, "_make_request", request)
    client = SparkOnK8S()
    with pytest.raises(MaxRetryError):
        if method == "capture":
            capture_run(RUN, tmp_path / "bundle", client=client)
        elif method == "native":
            client.inspect_driver(
                namespace=RUN.namespace, pod_name=RUN.driver_pod, expected_uid=RUN.driver_uid
            )
        else:
            client.inspect_run(RUN)
    assert request.call_count == 1
