from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from kubernetes_asyncio import client as k8s
from spark_on_k8s.api import resources
from spark_on_k8s.api.configuration import APIConfiguration

URL = "/webserver/api/apps/team/pods/sales-driver/resources?driver_uid=driver-uid"


def _status(name="spark", **kwargs):
    return k8s.V1ContainerStatus(
        name=name,
        image="private",
        image_id="private",
        ready=True,
        restart_count=0,
        state=k8s.V1ContainerState(**kwargs),
    )


def _pod(role="driver", uid="driver-uid"):
    labels = {"spark-role": role}
    if role == "driver":
        labels["spark-app-id"] = "sales"
    else:
        labels["spark-app-selector"] = "sales"
    return k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name=f"sales-{role}",
            namespace="team",
            uid=uid,
            labels=labels,
            annotations={"token": "private"},
            owner_references=[
                k8s.V1OwnerReference(api_version="v1", kind="Pod", name="sales-driver", uid="driver-uid")
            ]
            if role == "executor"
            else None,
        ),
        spec=k8s.V1PodSpec(
            node_name="worker",
            containers=[
                k8s.V1Container(
                    name="spark",
                    resources=k8s.V1ResourceRequirements(
                        requests={"cpu": "1500m", "memory": "2Gi"}, limits={"cpu": "4", "memory": "3Gi"}
                    ),
                )
            ],
        ),
        status=k8s.V1PodStatus(
            phase="Running",
            container_statuses=[
                _status(
                    running=k8s.V1ContainerStateRunning(started_at=datetime.now(UTC) - timedelta(hours=2))
                )
            ],
        ),
    )


def _metrics():
    return {
        "metadata": {"namespace": "team", "name": "sales-driver"},
        "timestamp": (datetime.now(UTC) - timedelta(seconds=5)).isoformat(),
        "window": "15.5s",
        "containers": [{"name": "spark", "usage": {"cpu": "360000000n", "memory": "20480Ki"}}],
    }


@pytest.fixture
def api(monkeypatch):
    app = FastAPI()
    app.include_router(resources.router)
    core = AsyncMock()
    core.read_namespaced_pod.return_value = _pod()
    core.list_namespaced_pod.return_value = k8s.V1PodList(items=[], metadata=k8s.V1ListMeta())
    metrics = AsyncMock(return_value=_metrics())
    acquire = AsyncMock()
    monkeypatch.setattr(resources.KubernetesClientSingleton, "client", acquire)
    monkeypatch.setattr(resources.k8s, "CoreV1Api", Mock(return_value=core))
    monkeypatch.setattr(
        resources.k8s, "CustomObjectsApi", Mock(return_value=Mock(get_namespaced_custom_object=metrics))
    )
    with TestClient(app) as client:
        yield client, core, metrics, acquire


def test_observed_requests_samples_and_attempt_durations(api):
    client, core, metrics, _ = api
    executor = _pod("executor", "exec-uid")
    executor.status.phase = "Failed"
    executor.status.reason = "Evicted"
    end = datetime.now(UTC) - timedelta(minutes=5)
    executor.status.init_container_statuses = [
        _status("setup", waiting=k8s.V1ContainerStateWaiting(reason="ImagePullBackOff", message="private"))
    ]
    attempt = k8s.V1ContainerStateTerminated(
        exit_code=137,
        reason="OOMKilled",
        started_at=end - timedelta(minutes=30),
        finished_at=end,
        message="private",
    )
    status = _status(terminated=attempt)
    status.restart_count = 1
    status.last_state = k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=1))
    executor.status.container_statuses = [status]
    core.list_namespaced_pod.return_value.items = [executor]
    response = client.get(URL)
    assert response.status_code == 200 and "private" not in response.text
    assert response.headers["cache-control"] == "no-store"
    report = response.json()
    assert not report["incomplete"] and report["namespace"] == "team"
    driver, worker = report["pods"]
    assert driver["uid"] == "driver-uid" and driver["node"] == "worker"
    assert driver["sampled_at"] and driver["window_seconds"] == 15.5
    assert driver["containers"] == [
        {
            "name": "spark",
            "attempt_hours": pytest.approx(2, abs=0.01),
            "requests": {"cpu_cores": 1.5, "memory_mib": 2048},
            "limits": {"cpu_cores": 4, "memory_mib": 3072},
            "usage": {"cpu_cores": 0.36, "memory_mib": 20},
        }
    ]
    assert worker["restarts"] == 1
    assert worker["reasons"] == [
        "Evicted",
        "setup · ImagePullBackOff",
        "spark · OOMKilled (exit 137)",
        "spark · previous Terminated (exit 1)",
    ]
    assert worker["sampled_at"] is None
    assert worker["containers"][0]["attempt_hours"] == 0.5
    core.read_namespaced_pod.assert_awaited_once_with(
        name="sales-driver", namespace="team", _request_timeout=5
    )
    core.list_namespaced_pod.assert_awaited_once_with(
        namespace="team",
        label_selector="spark-role=executor,spark-app-selector=sales",
        limit=20,
        _request_timeout=5,
    )
    metrics.assert_awaited_once_with(
        group="metrics.k8s.io",
        version="v1beta1",
        namespace="team",
        plural="pods",
        name="sales-driver",
        _request_timeout=2,
    )


def test_partial_snapshots_preserve_verified_rows_and_bound_reads(api):
    client, core, metrics, _ = api
    page = core.list_namespaced_pod.return_value
    page.metadata._continue = "another"
    page.items = [_pod("executor", f"exec-{i}") for i in range(24)]
    for index, item in enumerate(page.items):
        item.metadata.name += str(index)
    page.items[0].metadata.owner_references[0].uid = "replaced"
    page.items[1].metadata.owner_references = []
    page.items[2].metadata.namespace = "wrong"
    page.items[3].metadata.labels["spark-app-selector"] = "wrong"
    page.items[4].metadata.uid = None
    page.items[5].metadata.labels["spark-role"] = "driver"
    report = client.get(URL).json()
    assert report["incomplete"]
    assert [row["uid"] for row in report["pods"]] == ["driver-uid", *[f"exec-{i}" for i in range(6, 20)]]
    assert metrics.await_count == 15
    assert report["pods"][1]["sampled_at"] is None


@pytest.mark.parametrize("reason", ["no-selector", "bad-selector", "denied"])
def test_failed_executor_list_and_missing_metrics_are_not_zero(api, reason):
    client, core, metrics, _ = api
    driver = core.read_namespaced_pod.return_value
    if reason == "bad-selector":
        driver.metadata.labels["spark-app-selector"] = "sales,x=y"
    elif reason == "no-selector":
        del driver.metadata.labels["spark-app-id"]
    else:
        core.list_namespaced_pod.side_effect = k8s.ApiException(status=403, reason="private")
    metrics.side_effect = k8s.ApiException(status=403, reason="private")
    response = client.get(URL)
    assert response.status_code == 200 and "private" not in response.text
    assert response.json()["incomplete"]
    assert response.json()["pods"][0]["containers"][0]["usage"] is None
    assert core.list_namespaced_pod.await_count == int(reason == "denied")


@pytest.mark.parametrize(
    "change",
    [
        "wrong-name",
        "wrong-uid",
        "namespace",
        "old",
        "future",
        "restarted",
        "invalid",
        "window",
        "duplicate",
        "missing",
    ],
)
def test_reject_ambiguous_stale_or_malformed_metrics(api, change):
    client, core, metrics, _ = api
    data = metrics.return_value
    if change == "wrong-name":
        data["metadata"]["name"] = "other"
    elif change == "wrong-uid":
        data["metadata"]["uid"] = "old-uid"
    elif change == "namespace":
        data["metadata"]["namespace"] = "other"
    elif change in ("old", "future"):
        data["timestamp"] = (datetime.now(UTC) + timedelta(minutes=-3 if change == "old" else 3)).isoformat()
    elif change == "restarted":
        core.read_namespaced_pod.return_value.status.container_statuses[0].state.running.started_at = (
            datetime.now(UTC) - timedelta(seconds=10)
        )
    elif change == "invalid":
        data["containers"][0]["usage"] = {"cpu": "NaN", "memory": "-1"}
    elif change == "window":
        data["window"] = "3m0s"
    elif change == "duplicate":
        data["containers"] *= 2
    else:
        del data["timestamp"]
    row = client.get(URL).json()["pods"][0]
    assert row["sampled_at"] is None
    assert row["containers"][0]["usage"] is None


def test_sidecars_and_missing_data_do_not_distort_samples(api):
    client, core, metrics, _ = api
    driver = core.read_namespaced_pod.return_value
    driver.spec.containers.insert(0, k8s.V1Container(name="sidecar"))
    driver.status.container_statuses.append(
        _status(
            "sidecar", terminated=k8s.V1ContainerStateTerminated(exit_code=0, started_at=datetime.now(UTC))
        )
    )
    driver.spec.containers.append(k8s.V1Container(name="starting"))
    data = metrics.return_value
    data["metadata"]["uid"] = "driver-uid"
    data["containers"][0]["usage"] = {"cpu": "0", "memory": "invalid"}
    data["window"] = "1m0s"
    sidecar, spark, starting = client.get(URL).json()["pods"][0]["containers"]
    assert sidecar["attempt_hours"] is starting["attempt_hours"] is None
    assert sidecar["requests"] == {"cpu_cores": None, "memory_mib": None}
    assert sidecar["usage"] is starting["usage"] is None
    assert spark["usage"] == {"cpu_cores": 0, "memory_mib": None}


def test_metrics_deadline_preserves_requests(api, monkeypatch):
    client, _, metrics, _ = api

    async def stalled(**kwargs):
        await asyncio.sleep(10)

    metrics.side_effect = stalled
    timeout = asyncio.timeout
    monkeypatch.setattr(resources.asyncio, "timeout", lambda seconds: timeout(0))
    driver = client.get(URL).json()["pods"][0]
    assert driver["sampled_at"] is None
    assert driver["containers"][0]["requests"]["cpu_cores"] == 1.5


def test_namespace_and_target_checks_precede_client_acquisition(api, monkeypatch):
    client, _, _, acquire = api
    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_NAMESPACES", "team")
    assert client.get(URL.replace("/team/", "/other/")).status_code == 403
    assert client.get(URL.replace("sales-driver", "bad,name")).status_code == 400
    assert client.get(URL.split("?")[0]).status_code == 422
    acquire.assert_not_awaited()


@pytest.mark.parametrize(
    "failure,expected",
    [(k8s.ApiException(status=404, reason="private"), 404), (RuntimeError("private"), 502), (None, 409)],
)
def test_driver_errors_stop_collection(api, failure, expected):
    client, core, metrics, _ = api
    core.read_namespaced_pod.side_effect = failure
    core.read_namespaced_pod.return_value.metadata.uid = "replacement"
    response = client.get(URL)
    assert response.status_code == expected and "private" not in response.text
    core.list_namespaced_pod.assert_not_awaited()
    metrics.assert_not_awaited()


def test_selector_only_executor_metrics_and_unknown_pod_status(api):
    client, core, metrics, _ = api
    driver = core.read_namespaced_pod.return_value
    driver.metadata.labels = {"spark-role": "driver", "spark-app-selector": "sales"}
    driver.status = None
    executor = _pod("executor", "executor-uid")
    core.list_namespaced_pod.return_value.items = [executor]
    metrics.return_value["metadata"].update(name="sales-executor", uid="executor-uid")
    report = client.get(URL).json()
    assert not report["incomplete"]
    unknown, running = report["pods"]
    assert unknown["phase"] == "Unknown" and unknown["restarts"] is None
    assert unknown["containers"][0]["attempt_hours"] is None
    assert running["containers"][0]["usage"]["memory_mib"] == 20
    metrics.assert_awaited_once()
