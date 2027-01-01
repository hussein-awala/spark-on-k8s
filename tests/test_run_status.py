from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from unittest.mock import MagicMock, call, patch

import pytest
from kubernetes import client as k8s
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.utils.run import RunHandle
from spark_on_k8s.utils.spark_app_status import SparkAppStatus
from urllib3.exceptions import ReadTimeoutError

RUN = RunHandle(namespace="spark", app_id="daily-report", driver_pod="short-driver", driver_uid="saved-uid")


observations = pytest.mark.parametrize(
    "observe",
    [
        SparkOnK8S.run_status,
        SparkOnK8S.wait_run,
        SparkOnK8S.wait_run_deleted,
        SparkOnK8S.run_logs,
        SparkOnK8S.diagnose_run,
        SparkOnK8S.inspect_run,
    ],
)


@pytest.fixture
def client():
    return SparkOnK8S(k8s_client_manager=MagicMock())


@pytest.fixture
def clock():
    with patch("spark_on_k8s.utils.run.time") as clock:
        clock.monotonic.return_value = 0

        def advance(seconds):
            clock.monotonic.return_value += seconds

        clock.sleep.side_effect = advance
        yield clock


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
            spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="sidecar"), k8s.V1Container(name="driver")]),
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
@observations
def test_invalid_run_rejected_before_cluster_access(change, observe):
    manager = MagicMock()
    with pytest.raises(ValueError):
        observe(SparkOnK8S(k8s_client_manager=manager), replace(RUN, **change))
    manager.client.assert_not_called()


@pytest.mark.parametrize("timeout", [0, -1, float("inf"), float("nan"), True, None, "10"])
@observations
def test_invalid_timeout_rejected_before_cluster_access(timeout, observe):
    manager = MagicMock()
    with pytest.raises(ValueError, match="timeout"):
        observe(SparkOnK8S(k8s_client_manager=manager), RUN, timeout=timeout)
    manager.client.assert_not_called()


@observations
def test_stale_handle_stops_before_further_requests(client, api, observe):
    with pytest.raises(ValueError, match="identity"):
        observe(client, replace(RUN, driver_uid="old"))
    assert len(api.method_calls) == 1


@pytest.mark.parametrize(
    ("method", "options"),
    [
        (method, {"poll_interval": value})
        for method in ("wait_run", "wait_run_deleted")
        for value in (None, True, 0, -1, float("inf"), float("nan"))
    ]
    + [("run_logs", {"tail_lines": value}) for value in (True, 1.5, 0, 1001)]
    + [
        ("diagnose_run", {"event_limit": 201}),
        ("diagnose_run", {"pod_limit": 0}),
        ("diagnose_run", {"timeout": 31}),
    ],
)
def test_invalid_options_rejected_before_cluster_access(client, method, options):
    with pytest.raises(ValueError):
        getattr(client, method)(RUN, **options)
    client.k8s_client_manager.client.assert_not_called()


@pytest.mark.parametrize("final", [SparkAppStatus.Succeeded, SparkAppStatus.Failed])
def test_wait_verifies_every_phase_under_one_deadline(client, api, clock, final):
    driver = api.read_namespaced_pod.return_value
    pending = deepcopy(driver)
    pending.status.phase = "Pending"
    unknown = deepcopy(driver)
    unknown.status = None
    driver.status.phase = final.value
    api.read_namespaced_pod.side_effect = [
        pending,
        k8s.ApiException(status=429),
        unknown,
        ReadTimeoutError(None, None, "timeout"),
        driver,
    ]
    assert client.wait_run(RUN, timeout=12, poll_interval=2) is final
    assert api.method_calls == [
        call.read_namespaced_pod(name=RUN.driver_pod, namespace=RUN.namespace, _request_timeout=seconds)
        for seconds in (10, 10, 8, 6, 4)
    ]
    assert clock.sleep.call_args_list == [call(2)] * 4
    client.k8s_client_manager.client.assert_called_once()


@pytest.mark.parametrize("phase", ["Pending", "Running", "Unknown"])
def test_wait_expires_without_cancellation(client, api, clock, phase):
    api.read_namespaced_pod.return_value.status.phase = phase
    with pytest.raises(TimeoutError):
        client.wait_run(RUN, timeout=3, poll_interval=2)
    assert clock.sleep.call_args_list == [call(2), call(1)]
    assert api.method_calls == [
        call.read_namespaced_pod(name=RUN.driver_pod, namespace=RUN.namespace, _request_timeout=seconds)
        for seconds in (3, 1)
    ]


@pytest.mark.parametrize(("code", "attempts"), [(404, 1), (403, 1), (503, 5)])
def test_wait_preserves_read_failures(client, api, clock, code, attempts):
    failure = k8s.ApiException(status=code)
    api.read_namespaced_pod.side_effect = failure
    with pytest.raises(k8s.ApiException) as caught:
        client.wait_run(RUN)
    assert caught.value is failure
    assert api.read_namespaced_pod.call_count == attempts


def test_wait_deleted_only_accepts_named_pod_absence(client, api, clock):
    from datetime import UTC, datetime

    driver = api.read_namespaced_pod.return_value
    driver.metadata.deletion_timestamp = datetime.now(UTC)
    driver.status.phase = "Succeeded"
    api.read_namespaced_pod.side_effect = [driver, driver, k8s.ApiException(status=404)]
    assert client.wait_run_deleted(RUN, timeout=12, poll_interval=2) is None
    assert clock.sleep.call_args_list == [call(2)] * 2
    assert api.method_calls == [
        call.read_namespaced_pod(name=RUN.driver_pod, namespace=RUN.namespace, _request_timeout=seconds)
        for seconds in (10, 10, 8)
    ]


@pytest.mark.parametrize("late_404", [False, True])
def test_wait_deleted_expires_without_accepting_late_absence(client, api, clock, late_404):
    if late_404:

        def delayed(**kwargs):
            clock.monotonic.return_value += kwargs["_request_timeout"]
            raise k8s.ApiException(status=404)

        api.read_namespaced_pod.side_effect = delayed
    with pytest.raises(TimeoutError):
        client.wait_run_deleted(RUN, timeout=0.25)
    assert api.method_calls == [
        call.read_namespaced_pod(name=RUN.driver_pod, namespace=RUN.namespace, _request_timeout=0.25)
    ]


@pytest.mark.parametrize("method", ["wait_run", "wait_run_deleted", "run_logs"])
def test_replacement_during_observation_discards_result(client, api, clock, method):
    driver = api.read_namespaced_pod.return_value
    driver.status.phase = "Running"
    replacement = deepcopy(driver)
    replacement.metadata.uid = "new-uid"
    replacement.status.phase = "Succeeded"
    api.read_namespaced_pod.side_effect = [driver, replacement]
    response = api.read_namespaced_pod_log.return_value
    response.read.side_effect = [b"private", b""]
    with pytest.raises(ValueError, match="identity") as caught:
        getattr(client, method)(RUN)
    assert "private" not in str(caught.value)
    assert api.read_namespaced_pod.call_count == 2
    if method == "run_logs":
        response.close.assert_called_once()
        response.release_conn.assert_called_once()


def test_log_tail_preserves_text_and_rechecks_after_reading(client, api, clock):
    response = api.read_namespaced_pod_log.return_value

    def chunks(size):
        clock.sleep(1)
        return next(body)

    body = iter([b'{"success": true}\n\xe2', b"\x82\xac\xff\n", b""])
    response.read.side_effect = chunks
    assert client.run_logs(RUN, tail_lines=2) == '{"success": true}\n€\ufffd\n'
    assert api.method_calls == [
        call.read_namespaced_pod(name=RUN.driver_pod, namespace=RUN.namespace, _request_timeout=10),
        call.read_namespaced_pod_log(
            namespace=RUN.namespace,
            name=RUN.driver_pod,
            container="driver",
            tail_lines=2,
            limit_bytes=1024 * 1024 + 1,
            _preload_content=False,
            _request_timeout=10,
        ),
        call.read_namespaced_pod(name=RUN.driver_pod, namespace=RUN.namespace, _request_timeout=7),
    ]
    response.close.assert_called_once()
    response.release_conn.assert_called_once()


def test_missing_container_does_not_read_arbitrary_logs(client, api):
    api.read_namespaced_pod.return_value.spec = None
    with pytest.raises(ValueError, match="container"):
        client.run_logs(RUN)
    api.read_namespaced_pod_log.assert_not_called()


@pytest.mark.parametrize(
    ("chunks", "error"),
    [
        ([b"a" * 65536] * 16 + [b"x"], ValueError),
        ([b"partial", ReadTimeoutError(None, None, "timeout")], ReadTimeoutError),
    ],
)
def test_unusable_log_tail_is_closed_and_discarded(client, api, chunks, error):
    response = api.read_namespaced_pod_log.return_value
    response.read.side_effect = chunks
    with pytest.raises(error):
        client.run_logs(RUN)
    response.close.assert_called_once()
    response.release_conn.assert_called_once()


def test_diagnose_run_uses_verified_snapshot_and_filters_replacements(client, api, clock):
    other = deepcopy(api.read_namespaced_pod.return_value)
    other.metadata.owner_references = [
        k8s.V1OwnerReference(api_version="v1", kind="Pod", name=RUN.driver_pod, uid="other")
    ]
    api.list_namespaced_pod.return_value = k8s.V1PodList(items=[other])
    api.list_namespaced_event.return_value = k8s.CoreV1EventList(
        items=[
            k8s.CoreV1Event(
                metadata=k8s.V1ObjectMeta(name="different"),
                involved_object=k8s.V1ObjectReference(uid="other"),
            )
        ]
    )
    report = client.diagnose_run(RUN, pod_limit=3, event_limit=4, timeout=5)
    assert report.incomplete
    assert report.inspected_pods == 1 and report.inspected_events == 0
    assert report.app_id == RUN.app_id and report.driver_pod == RUN.driver_pod
    assert api.method_calls == [
        call.read_namespaced_pod(name=RUN.driver_pod, namespace=RUN.namespace, _request_timeout=5),
        call.list_namespaced_pod(
            namespace=RUN.namespace,
            label_selector=f"spark-role=executor,spark-app-selector={RUN.app_id}",
            limit=3,
            _request_timeout=5,
        ),
        call.list_namespaced_event(
            namespace=RUN.namespace,
            field_selector=f"involvedObject.uid={RUN.driver_uid}",
            limit=4,
            _request_timeout=5,
        ),
    ]


def test_expired_log_budget_closes_response_before_further_requests(client, api, clock):
    response = api.read_namespaced_pod_log.return_value

    def slow_chunk(size):
        clock.sleep(3)
        return b"partial"

    response.read.side_effect = slow_chunk
    with pytest.raises(TimeoutError):
        client.run_logs(RUN, timeout=3)
    response.read.assert_called_once()
    response.close.assert_called_once()
    response.release_conn.assert_called_once()
    api.read_namespaced_pod.assert_called_once()


def test_log_recheck_requires_positive_identity(client, api):
    missing = k8s.ApiException(status=404)
    api.read_namespaced_pod.side_effect = [api.read_namespaced_pod.return_value, missing]
    api.read_namespaced_pod_log.return_value.read.side_effect = [b"private", b""]
    with pytest.raises(k8s.ApiException) as caught:
        client.run_logs(RUN)
    assert caught.value is missing
