from __future__ import annotations

import asyncio
import json
from unittest import mock

import pytest

from conftest import AIRFLOW_INSTALLED

pytestmark = pytest.mark.skipif(not AIRFLOW_INSTALLED, reason="Airflow extra is not installed")


@pytest.fixture
def trigger_error_event():
    from spark_on_k8s.airflow.triggers import SparkOnK8STrigger

    trigger = SparkOnK8STrigger(driver_pod_name="application-driver", namespace="spark")

    async def collect():
        return [event.payload async for event in trigger.run()]

    with mock.patch(
        "spark_on_k8s.utils.async_app_manager.AsyncSparkAppManager.wait_for_app",
        new=mock.AsyncMock(side_effect=RuntimeError("Kubernetes connection lost")),
    ):
        events = asyncio.run(collect())
    assert len(events) == 1
    event = json.loads(json.dumps(events[0]))
    assert event["status"] == "error"
    assert event["error"] == "Kubernetes connection lost"
    assert "RuntimeError: Kubernetes connection lost" in event["stacktrace"]
    return event


@pytest.mark.parametrize("waiter", ["wait", "log"])
@pytest.mark.parametrize(
    "finish_action,should_delete", [("keep", False), ("delete", True), ("keep_if_failed", True)]
)
def test_trigger_error_skips_logs_and_preserves_cleanup_and_diagnostics(
    trigger_error_event, waiter, finish_action, should_delete
):
    from airflow.exceptions import AirflowException
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator
    from spark_on_k8s.utils.app_manager import SparkAppManager

    operator = SparkOnK8SOperator(
        task_id="trigger_failure",
        image="spark:test",
        app_path="local:///job.py",
        app_waiter=waiter,
        on_finish_action=finish_action,
        deferrable=True,
        spark_on_k8s_service_url="https://spark.example",
    )
    manager = mock.create_autospec(SparkAppManager, instance=True)
    # Replaying logs can fail for the same reason as the trigger, or wait indefinitely.
    manager.stream_logs.side_effect = RuntimeError("log endpoint unavailable")
    context = {"ti": mock.Mock()}
    with (
        mock.patch("spark_on_k8s.airflow.operators.SparkAppManager", return_value=manager),
        pytest.raises(AirflowException, match="SparkOnK8STrigger failed") as failure,
    ):
        operator.execute_complete(context, trigger_error_event)

    assert trigger_error_event["error"] in str(failure.value)
    assert trigger_error_event["stacktrace"] in str(failure.value)
    manager.stream_logs.assert_not_called()
    manager.wait_for_app.assert_not_called()
    if should_delete:
        manager.delete_app.assert_called_once_with(namespace="spark", pod_name="application-driver")
    else:
        manager.delete_app.assert_not_called()
    context["ti"].xcom_push.assert_called_once_with(
        key="spark_ui_link",
        value="https://spark.example/webserver/ui-history/history/application",
    )


@pytest.mark.parametrize("finish_action", ["delete", "keep_if_failed"])
def test_cleanup_failure_does_not_replace_trigger_error_diagnostics(trigger_error_event, finish_action):
    from airflow.exceptions import AirflowException
    from kubernetes.client import ApiException
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator
    from spark_on_k8s.utils.app_manager import SparkAppManager

    operator = SparkOnK8SOperator(
        task_id="trigger_failure_cleanup_failure",
        image="spark:test",
        app_path="local:///job.py",
        on_finish_action=finish_action,
        deferrable=True,
    )
    manager = mock.create_autospec(SparkAppManager, instance=True)
    # The trigger's stacktrace exists only in the event; a failed deletion must not discard it.
    cleanup_error = ApiException(status=503, reason="Kubernetes unavailable")
    manager.delete_app.side_effect = cleanup_error
    with (
        mock.patch("spark_on_k8s.airflow.operators.SparkAppManager", return_value=manager),
        pytest.raises(AirflowException, match="SparkOnK8STrigger failed") as failure,
    ):
        operator.execute_complete({"ti": mock.Mock()}, trigger_error_event)

    assert trigger_error_event["error"] in str(failure.value)
    assert trigger_error_event["stacktrace"] in str(failure.value)
    assert failure.value.__cause__ is cleanup_error
    manager.delete_app.assert_called_once_with(namespace="spark", pod_name="application-driver")


@pytest.mark.parametrize("status", ["Failed", "Unknown"])
def test_cleanup_failure_does_not_replace_terminal_status(status):
    from airflow.exceptions import AirflowException
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator

    operator = SparkOnK8SOperator(
        task_id="terminal_cleanup_failure",
        image="spark:test",
        app_path="local:///job.py",
        on_finish_action="delete",
        deferrable=True,
    )
    cleanup_error = RuntimeError("delete request failed")
    with mock.patch("spark_on_k8s.airflow.operators.SparkAppManager") as factory:
        factory.return_value.delete_app.side_effect = cleanup_error
        with pytest.raises(AirflowException, match=f"The job finished with status: {status}") as failure:
            operator.execute_complete(
                {}, {"namespace": "spark", "pod_name": "application-driver", "status": status}
            )
    assert failure.value.__cause__ is cleanup_error


def test_trigger_error_without_history_service_preserves_diagnostics(trigger_error_event):
    from airflow.exceptions import AirflowException
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator

    operator = SparkOnK8SOperator(
        task_id="trigger_failure_without_history",
        image="spark:test",
        app_path="local:///job.py",
        app_waiter="log",
        on_finish_action="keep",
        deferrable=True,
    )
    with mock.patch("spark_on_k8s.airflow.operators.SparkAppManager") as factory:
        with pytest.raises(AirflowException, match="Kubernetes connection lost"):
            operator.execute_complete({}, trigger_error_event)
    factory.return_value.stream_logs.assert_not_called()
    factory.return_value.delete_app.assert_not_called()


@pytest.mark.parametrize("status", ["Succeeded", "Failed"])
def test_terminal_status_still_replays_logs_before_cleanup(status):
    from airflow.exceptions import AirflowException
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator
    from spark_on_k8s.utils.spark_app_status import SparkAppStatus

    operator = SparkOnK8SOperator(
        task_id="terminal_logs",
        image="spark:test",
        app_path="local:///job.py",
        app_waiter="log",
        on_finish_action="delete",
        deferrable=True,
        # test_failure_postmortem.py covers the postmortem between log replay and cleanup.
        failure_diagnostics=False,
    )
    event = json.loads(
        json.dumps(
            {
                "namespace": "spark",
                "pod_name": "application-driver",
                "status": SparkAppStatus(status),
            }
        )
    )
    with mock.patch("spark_on_k8s.airflow.operators.SparkAppManager") as factory:
        if status == "Succeeded":
            assert operator.execute_complete({}, event) == "Succeeded"
        else:
            with pytest.raises(AirflowException, match="The job finished with status: Failed"):
                operator.execute_complete({}, event)
    assert factory.return_value.mock_calls == [
        mock.call.stream_logs(namespace="spark", pod_name="application-driver"),
        mock.call.delete_app(namespace="spark", pod_name="application-driver"),
    ]


def test_trigger_reports_the_status_the_wait_ended_with_without_reading_it_again():
    from kubernetes_asyncio.client import ApiException
    from spark_on_k8s.airflow.triggers import SparkOnK8STrigger
    from spark_on_k8s.utils.spark_app_status import SparkAppStatus

    trigger = SparkOnK8STrigger(driver_pod_name="application-driver", namespace="spark")

    async def collect():
        return [event.payload async for event in trigger.run()]

    # A second read could only fail transiently and turn a finished application into an error.
    with (
        mock.patch(
            "spark_on_k8s.utils.async_app_manager.AsyncSparkAppManager.wait_for_app",
            new=mock.AsyncMock(return_value=SparkAppStatus.Succeeded),
        ),
        mock.patch(
            "spark_on_k8s.utils.async_app_manager.AsyncSparkAppManager.app_status",
            new=mock.AsyncMock(side_effect=ApiException(status=503, reason="Service Unavailable")),
        ) as app_status,
    ):
        events = asyncio.run(collect())

    assert [event["status"] for event in events] == ["Succeeded"]
    app_status.assert_not_called()


@pytest.mark.parametrize("status", ["Succeeded", "Failed", "Unknown"])
@pytest.mark.parametrize("finish_action", ["delete", "keep_if_failed"])
def test_log_replay_failure_does_not_replace_terminal_status_or_skip_cleanup(status, finish_action):
    from airflow.exceptions import AirflowException
    from kubernetes.client import ApiException
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator

    operator = SparkOnK8SOperator(
        task_id="terminal_log_replay_failure",
        image="spark:test",
        app_path="local:///job.py",
        app_waiter="log",
        on_finish_action=finish_action,
        deferrable=True,
        failure_diagnostics=False,
        failure_log_tail_lines=0,
    )
    event = {"namespace": "spark", "pod_name": "application-driver", "status": status}
    # The driver or its node can disappear between the trigger event and the task resuming.
    replay_error = ApiException(status=500, reason="kubelet unreachable")
    replay_error.body = '{"message": "do-not-log"}'
    with (
        mock.patch("spark_on_k8s.airflow.operators.SparkAppManager") as factory,
        mock.patch.object(SparkOnK8SOperator, "log", new_callable=mock.PropertyMock) as log,
    ):
        factory.return_value.stream_logs.side_effect = replay_error
        if status == "Succeeded":
            assert operator.execute_complete({}, event) == "Succeeded"
        else:
            with pytest.raises(
                AirflowException, match=f"^The job finished with status: {status}$"
            ) as failure:
                operator.execute_complete({}, event)
            assert failure.value.__cause__ is None
    if finish_action == "keep_if_failed" and status == "Failed":
        factory.return_value.delete_app.assert_not_called()
    else:
        factory.return_value.delete_app.assert_called_once_with(
            namespace="spark", pod_name="application-driver"
        )
    (warning,) = log.return_value.warning.call_args_list
    assert warning.args[0] % warning.args[1:] == (
        "Could not replay the driver log of spark/application-driver (ApiException 500); "
        f"continuing with the reported status {status}."
    )


@pytest.mark.parametrize("finish_action", ["delete", "keep_if_failed"])
def test_driver_already_deleted_does_not_fail_a_succeeded_application(finish_action):
    from kubernetes.client import ApiException
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator

    operator = SparkOnK8SOperator(
        task_id="succeeded_driver_already_deleted",
        image="spark:test",
        app_path="local:///job.py",
        on_finish_action=finish_action,
        deferrable=True,
    )
    event = {"namespace": "spark", "pod_name": "application-driver", "status": "Succeeded"}
    # Pod garbage collection or a removed node can delete a finished driver before the task resumes.
    with mock.patch("spark_on_k8s.airflow.operators.SparkAppManager") as factory:
        factory.return_value.delete_app.side_effect = ApiException(status=404, reason="Not Found")
        assert operator.execute_complete({}, event) == "Succeeded"
    factory.return_value.delete_app.assert_called_once_with(namespace="spark", pod_name="application-driver")


def test_driver_already_deleted_is_not_reported_as_a_cleanup_failure():
    from airflow.exceptions import AirflowException
    from kubernetes.client import ApiException
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator

    operator = SparkOnK8SOperator(
        task_id="failed_driver_already_deleted",
        image="spark:test",
        app_path="local:///job.py",
        on_finish_action="delete",
        deferrable=True,
        failure_diagnostics=False,
        failure_log_tail_lines=0,
    )
    event = {"namespace": "spark", "pod_name": "application-driver", "status": "Failed"}
    with mock.patch("spark_on_k8s.airflow.operators.SparkAppManager") as factory:
        factory.return_value.delete_app.side_effect = ApiException(status=404, reason="Not Found")
        with pytest.raises(AirflowException, match="^The job finished with status: Failed$") as failure:
            operator.execute_complete({}, event)
    assert failure.value.__cause__ is None


@pytest.mark.parametrize(
    "fields",
    [
        {"status": "Succeeded", "driver_uid": None},
        {"status": "startup_timeout", "driver_uid": " "},
        {"status": "Pending"},
        {"status": "Running"},
        {"status": "success"},
        {"status": None},
        {"status": ["Failed"]},
        {"status": "Failed", "namespace": ""},
        {"status": "Succeeded", "pod_name": None},
        {"status": "startup_timeout", "pod_name": "  "},
        {"status": "error", "error": "log unavailable"},
        {"status": "error", "error": None, "stacktrace": "trace"},
        {"status": "error", "error": "log unavailable", "stacktrace": []},
        {"status": "deleted"},
        {},
    ],
)
def test_invalid_trigger_outcome_never_replays_logs_or_deletes_an_active_driver(fields):
    from airflow.exceptions import AirflowException
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator

    task = SparkOnK8SOperator(
        task_id="invalid_outcome",
        image="spark:test",
        app_path="local:///app.py",
        deferrable=True,
        app_waiter="log",
        on_finish_action="delete",
    )
    event = {"namespace": "spark", "pod_name": "application-driver", **fields}
    ti = mock.Mock()
    with (
        mock.patch("spark_on_k8s.airflow.operators.SparkAppManager") as factory,
        pytest.raises(AirflowException, match="Invalid SparkOnK8STrigger event"),
    ):
        task.execute_complete({"ti": ti}, event)

    factory.assert_not_called()
    ti.xcom_pull.assert_not_called()
    ti.xcom_push.assert_not_called()
    assert task._driver_pod_name is None


@pytest.mark.parametrize(
    "event", [None, [], {"namespace": "spark", "pod_name": "new-driver", "status": "Pending"}]
)
def test_invalid_trigger_event_forgets_previous_driver_before_cancellation(event):
    from airflow.exceptions import AirflowException
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator

    task = SparkOnK8SOperator(
        task_id="invalid_resumption",
        image="spark:test",
        app_path="local:///app.py",
        deferrable=True,
        on_kill_action="delete",
        failure_diagnostics=False,
        failure_log_tail_lines=0,
    )
    task._driver_pod_name = "previous-driver"
    task._spark_app_id = "previous-full-id"
    task._driver_log_streamed = True
    with (
        mock.patch("spark_on_k8s.airflow.operators.SparkAppManager") as completion,
        mock.patch("spark_on_k8s.utils.app_manager.SparkAppManager") as cancellation,
        mock.patch("spark_on_k8s.airflow.operators.get_current_context", return_value={}),
    ):
        with pytest.raises(AirflowException, match="Invalid SparkOnK8STrigger event"):
            task.execute_complete({}, event)
        task.on_kill()

    completion.assert_not_called()
    cancellation.assert_not_called()
    assert task._driver_pod_name is None
    assert task._spark_app_id is None
    assert not task._driver_log_streamed
