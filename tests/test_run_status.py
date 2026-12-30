from __future__ import annotations

from dataclasses import replace
from unittest.mock import MagicMock, call, patch

import pytest
from kubernetes import client as k8s
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.utils.run import RunHandle
from spark_on_k8s.utils.spark_app_status import SparkAppStatus
from urllib3.exceptions import ReadTimeoutError

RUN = RunHandle(namespace="spark", app_id="daily-report", driver_pod="short-driver", driver_uid="saved-uid")


@pytest.fixture
def api():
    with patch.object(k8s, "CoreV1Api") as factory:
        api = factory.return_value
        api.read_namespaced_pod.return_value = k8s.V1Pod(
            metadata=k8s.V1ObjectMeta(
                namespace=RUN.namespace,
                name=RUN.driver_pod,
                uid=RUN.driver_uid,
                labels={"spark-role": "driver", "spark-app-id": RUN.app_id},
            ),
            status=k8s.V1PodStatus(phase="Succeeded"),
        )
        yield api


@pytest.mark.parametrize("phase", [*SparkAppStatus, None, "Unrecognized"])
def test_run_status_uses_one_read_of_the_recorded_driver(api, phase):
    client = SparkOnK8S(k8s_client_manager=MagicMock())
    api.read_namespaced_pod.return_value.status = k8s.V1PodStatus(phase=str(phase)) if phase else None
    status = client.run_status(RunHandle(**RUN.to_dict()), timeout=2.5)
    assert status is (phase if isinstance(phase, SparkAppStatus) else SparkAppStatus.Unknown)
    assert api.method_calls == [
        call.read_namespaced_pod(name=RUN.driver_pod, namespace=RUN.namespace, _request_timeout=2.5)
    ]
    assert client.last_submitted_run is None


@pytest.mark.parametrize(
    "change",
    [
        {"uid": "replacement"},
        {"uid": None},
        {"name": "other-driver"},
        {"namespace": "other"},
        {"labels": None},
        {"labels": {"spark-role": "executor", "spark-app-id": RUN.app_id}},
        {"labels": {"spark-role": "driver", "spark-app-id": "different"}},
    ],
)
def test_run_status_rejects_a_different_or_unverified_pod(api, change):
    pod = api.read_namespaced_pod.return_value
    for field, value in change.items():
        setattr(pod.metadata, field, value)
    with pytest.raises(ValueError, match="identity"):
        SparkOnK8S(k8s_client_manager=MagicMock()).run_status(RUN)
    api.read_namespaced_pod.assert_called_once_with(
        name=RUN.driver_pod, namespace=RUN.namespace, _request_timeout=10
    )


@pytest.mark.parametrize("pod", [None, k8s.V1Pod()])
def test_empty_read_does_not_establish_identity(api, pod):
    api.read_namespaced_pod.return_value = pod
    with pytest.raises(ValueError, match="identity"):
        SparkOnK8S(k8s_client_manager=MagicMock()).run_status(RUN)


@pytest.mark.parametrize(
    "failure",
    [k8s.ApiException(status=404), k8s.ApiException(status=403), ReadTimeoutError(None, None, "timeout")],
)
def test_run_status_preserves_read_failures(api, failure):
    api.read_namespaced_pod.side_effect = failure
    with pytest.raises(type(failure)) as caught:
        SparkOnK8S(k8s_client_manager=MagicMock()).run_status(RUN)
    assert caught.value is failure
    assert len(api.method_calls) == 1


@pytest.mark.parametrize(
    "change",
    [
        {"driver_uid": None},
        {"driver_uid": " "},
        {"driver_uid": 5},
        {"driver_pod": ""},
        {"app_id": " "},
        {"namespace": ""},
    ],
)
def test_invalid_run_rejected_before_cluster_access(change):
    manager = MagicMock()
    with pytest.raises(ValueError):
        SparkOnK8S(k8s_client_manager=manager).run_status(replace(RUN, **change))
    manager.client.assert_not_called()


@pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan"), True, None, "10"])
def test_invalid_timeout_rejected_before_cluster_access(timeout):
    manager = MagicMock()
    with pytest.raises(ValueError, match="timeout"):
        SparkOnK8S(k8s_client_manager=manager).run_status(RUN, timeout=timeout)
    manager.client.assert_not_called()
