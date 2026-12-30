"""A driver may run even when Spark submission fails after creating the pod."""

from __future__ import annotations

import json
from unittest import mock

import pytest
from kubernetes import client as k8s

from conftest import AIRFLOW_INSTALLED

pytestmark = pytest.mark.skipif(not AIRFLOW_INSTALLED, reason="Airflow extra is not installed")


@pytest.fixture
def cluster():
    api = mock.Mock()
    api.list_namespaced_pod.return_value = k8s.V1PodList(items=[])

    def created_driver(namespace, body):
        body.metadata.uid = "created-uid"
        return body

    api.create_namespaced_pod.side_effect = created_driver
    api.create_namespaced_config_map.return_value = k8s.V1ConfigMap(metadata=k8s.V1ObjectMeta(uid="cm-uid"))
    with (
        mock.patch("spark_on_k8s.airflow.operators._AirflowKubernetesClientManager", mock.MagicMock()),
        mock.patch("kubernetes.client.CoreV1Api", return_value=api),
    ):
        yield api


def task_and_context(*, sql=False):
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator, SparkSqlOnK8SOperator

    options = {
        "task_id": "job",
        "image": "spark:test",
        "namespace": "analytics",
        "app_name": "report",
        "app_id_suffix": "-batch",
        "on_finish_action": "delete",
        "spark_on_k8s_service_url": "https://spark.example",
        "deferrable": True,
    }
    if sql:
        task = SparkSqlOnK8SOperator(sql="SELECT 1", **options)
    else:
        task = SparkOnK8SOperator(app_path="local:///app.py", **options)
    ti = mock.Mock(
        dag_id="reports",
        task_id="job",
        run_id="manual__run",
        map_index=2,
        try_number=1,
        region_id=None,
        region_index=None,
    )
    xcom = {}
    ti.xcom_pull.side_effect = lambda **kwargs: xcom.get(kwargs["key"])
    ti.xcom_push.side_effect = lambda key, value: xcom.update({key: value})
    return task, {"ti": ti}, xcom


@pytest.mark.parametrize("sql", [False, True])
def test_partial_submission_preserves_confirmed_driver_and_original_error(cluster, sql):
    from airflow.exceptions import AirflowException
    from spark_on_k8s.airflow.ui_config import CONSOLE_XCOM_KEY

    task, context, xcom = task_and_context(sql=sql)
    failure = k8s.ApiException(status=409, reason="private detail")
    if sql:
        cluster.patch_namespaced_config_map.side_effect = failure
    else:
        cluster.create_namespaced_service.side_effect = failure

    with pytest.raises(k8s.ApiException) as raised:
        task.execute(context)

    assert raised.value is failure
    cluster.create_namespaced_pod.assert_called_once()
    cluster.delete_namespaced_pod.assert_not_called()
    if sql:
        cluster.create_namespaced_service.assert_not_called()
    assert json.loads(json.dumps(xcom)) == {
        CONSOLE_XCOM_KEY: {
            "version": 1,
            "namespace": "analytics",
            "driver_pod": "report-batch-driver",
            "driver_uid": "created-uid",
            "app_id": "report-batch",
            "try_number": 1,
            "service_url": "https://spark.example",
            "submission_phase": "driver_created",
        }
    }

    # Even if the task tab's XCom is retained, a retry must still look for the actual driver.
    context["ti"].try_number = 2
    cluster.list_namespaced_pod.side_effect = ConnectionError("cluster unavailable")

    with pytest.raises(AirflowException, match="refusing to submit another application"):
        task.execute(context)
    assert cluster.list_namespaced_pod.call_count == 2
    cluster.read_namespaced_pod.assert_not_called()
    cluster.create_namespaced_pod.assert_called_once()
    cluster.delete_namespaced_pod.assert_not_called()


def test_failed_xcom_write_does_not_replace_submission_failure(cluster):
    task, context, _ = task_and_context()
    failure = TimeoutError("service creation timed out")
    cluster.create_namespaced_service.side_effect = failure
    context["ti"].xcom_push.side_effect = RuntimeError("private xcom detail")
    with (
        mock.patch.object(task.log, "warning") as warn,
        pytest.raises(TimeoutError) as raised,
    ):
        task.execute(context)
    assert raised.value is failure
    context["ti"].xcom_push.assert_called_once()
    messages = [call.args[0] % call.args[1:] for call in warn.call_args_list]
    assert any("analytics/report-batch-driver" in m and "created-uid" in m for m in messages)
    assert any("XCom (RuntimeError)" in m for m in messages)
    assert "private xcom detail" not in str(messages)
    cluster.delete_namespaced_pod.assert_not_called()


def test_unconfirmed_driver_creation_does_not_publish_a_guessed_identity(cluster):
    task, context, xcom = task_and_context()
    cluster.create_namespaced_pod.side_effect = TimeoutError("unknown creation outcome")
    with pytest.raises(TimeoutError, match="unknown creation outcome"):
        task.execute(context)
    assert not xcom
    assert task._driver_pod_name is None
    cluster.create_namespaced_service.assert_not_called()
    cluster.delete_namespaced_pod.assert_not_called()
