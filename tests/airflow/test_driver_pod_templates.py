from __future__ import annotations

import json
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from conftest import AIRFLOW_INSTALLED

pytestmark = pytest.mark.skipif(not AIRFLOW_INSTALLED, reason="Airflow extra is not installed")


@pytest.mark.parametrize("template_kind", ["mapping", "yaml", "path"])
def test_operator_renders_and_submits_driver_template(template_kind, monkeypatch, tmp_path):
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator
    from spark_on_k8s.airflow.ui_config import CONSOLE_XCOM_KEY
    from spark_on_k8s.client import SparkOnK8S
    from spark_on_k8s.utils.console_models import AIRFLOW_TASK_ANNOTATION

    template = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"labels": {"team": "{{ team }}"}},
        "spec": {"containers": [{"name": "{{ container }}"}]},
    }
    expected = {
        "apiVersion": "v1",
        "kind": "Pod",
        "metadata": {"labels": {"team": "analytics"}},
        "spec": {"containers": [{"name": "spark-main"}]},
    }
    if template_kind == "yaml":
        import yaml

        template, expected = yaml.safe_dump(template), yaml.safe_dump(expected)
    elif template_kind == "path":
        template = str(tmp_path / "{{ team }}-driver.yaml")
        expected = str(tmp_path / "analytics-driver.yaml")
    submit = MagicMock(return_value="report-driver")
    monkeypatch.setattr(SparkOnK8S, "submit_app", submit)
    monkeypatch.setattr(SparkOnK8SOperator, "_list_task_drivers", MagicMock(return_value=[]))
    operator = SparkOnK8SOperator(
        task_id="report",
        image="spark:v1",
        app_path="local:///job.py",
        app_waiter="no_wait",
        driver_pod_template=template,
        driver_container_name="{{ container }}",
    )
    context = {
        "team": "analytics",
        "container": "spark-main",
        "ti": MagicMock(
            dag_id="driver_templates",
            run_id="manual__template",
            task_id="report",
            map_index=-1,
            try_number=2,
            region_id=None,
            region_index=None,
        ),
    }
    context["ti"].xcom_pull.return_value = None
    operator.render_template_fields(context)
    operator.execute(context)

    actual = submit.call_args.kwargs["driver_pod_template"]
    if template_kind == "yaml":
        assert yaml.safe_load(actual) == yaml.safe_load(expected)
    else:
        assert actual == expected
    assert submit.call_args.kwargs["driver_container_name"] == "spark-main"
    assert json.loads(submit.call_args.kwargs["driver_annotations"][AIRFLOW_TASK_ANNOTATION]) == {
        "dag_id": "driver_templates",
        "run_id": "manual__template",
        "task_id": "report",
        "map_index": -1,
        "try_number": 2,
    }
    pushed = {call.kwargs["key"]: call.kwargs["value"] for call in context["ti"].xcom_push.call_args_list}
    assert pushed["driver_pod_name"] == "report-driver"
    assert pushed["driver_pod_namespace"] == operator.namespace
    assert pushed[CONSOLE_XCOM_KEY]["driver_pod"] == "report-driver"
    assert pushed[CONSOLE_XCOM_KEY]["try_number"] == 2


def test_driver_template_survives_dag_serialization_for_application_and_sql():
    from airflow.serialization import serialized_objects
    from spark_on_k8s.airflow._compat import DAG
    from spark_on_k8s.airflow.operators import SparkOnK8SOperator, SparkSqlOnK8SOperator

    template = {"apiVersion": "v1", "kind": "Pod", "spec": {"containers": [{"name": "{{ driver }}"}]}}
    with DAG(dag_id="driver_templates", schedule=None, start_date=datetime(2026, 1, 1, tzinfo=UTC)) as dag:
        tasks = [
            SparkOnK8SOperator(
                task_id="application",
                image="spark:v1",
                app_path="local:///job.py",
                driver_pod_template=template,
                driver_container_name="{{ driver }}",
            ),
            SparkSqlOnK8SOperator(
                task_id="sql",
                image="spark:v1",
                sql="SELECT 1",
                driver_pod_template=template,
                driver_container_name="{{ driver }}",
            ),
        ]
    for task in tasks:
        task.render_template_fields({"driver": "spark-main"})
    serializer = (
        serialized_objects.DagSerialization
        if hasattr(serialized_objects, "DagSerialization")
        else serialized_objects.SerializedDAG
    )
    restored = serializer.from_dict(json.loads(json.dumps(serializer.to_dict(dag))))
    for task in restored.tasks:
        assert task.driver_container_name == "spark-main"
        assert task.driver_pod_template["spec"]["containers"] == [{"name": "spark-main"}]


@pytest.mark.parametrize("path", ["/configmap", "/tmp/../configmap/queries.json", "/configmap/spark_sql.py"])
def test_explicit_sql_driver_mount_cannot_shadow_the_generated_files(path, monkeypatch):
    from kubernetes import client as k8s
    from spark_on_k8s.airflow.operators import SparkSqlOnK8SOperator
    from spark_on_k8s.client import SparkOnK8S

    submit = MagicMock(return_value="sql-driver")
    monkeypatch.setattr(SparkOnK8S, "submit_app", submit)
    task = SparkSqlOnK8SOperator(
        task_id="sql_mount",
        image="spark:test",
        sql="SELECT 1",
        app_waiter="no_wait",
        driver_volume_mounts=[k8s.V1VolumeMount(name="settings", mount_path=path)],
    )
    ti = MagicMock()
    ti.xcom_pull.return_value = None
    with pytest.raises(ValueError, match="/configmap"):
        task.execute({"ti": ti})
    submit.assert_not_called()


@pytest.mark.parametrize(
    "container,path,blocked",
    [
        ("main", "/configmap/queries.json", True),
        ("main", "/configmap/", True),
        ("main", "/configmap", False),
        ("sidecar", "/configmap/queries.json", False),
    ],
)
def test_sql_driver_mount_checks_only_the_selected_rendered_template_container(
    container, path, blocked, monkeypatch
):
    from spark_on_k8s.airflow.operators import SparkSqlOnK8SOperator
    from spark_on_k8s.client import SparkOnK8S

    submit = MagicMock(return_value="sql-driver")
    monkeypatch.setattr(SparkOnK8S, "submit_app", submit)
    containers = [{"name": "sidecar", "image": "logging:test"}, {"name": "main"}]
    target = next(item for item in containers if item["name"] == container)
    target["volumeMounts"] = [{"name": "settings", "mountPath": "{{ path }}"}]
    template = {"apiVersion": "v1", "kind": "Pod", "spec": {"containers": containers}}
    task = SparkSqlOnK8SOperator(
        task_id="sql_template",
        image="spark:test",
        sql="SELECT 1",
        app_waiter="no_wait",
        driver_container_name="{{ driver }}",
        driver_pod_template=template,
    )
    task.render_template_fields({"driver": "main", "path": path})
    ti = MagicMock()
    ti.xcom_pull.return_value = None
    if blocked:
        with pytest.raises(ValueError, match="/configmap"):
            task.execute({"ti": ti})
        submit.assert_not_called()
    else:
        task.execute({"ti": ti})
        submit.assert_called_once()


def test_sql_rechecks_a_template_file_only_on_new_submissions(tmp_path, monkeypatch):
    from spark_on_k8s.airflow.operators import SparkSqlOnK8SOperator
    from spark_on_k8s.client import SparkOnK8S

    template = tmp_path / "driver.yaml"
    task = SparkSqlOnK8SOperator(
        task_id="sql_retry",
        image="spark:test",
        sql="SELECT 1",
        app_waiter="no_wait",
        driver_pod_template=str(template),
    )
    submit = MagicMock(side_effect=RuntimeError("submission rejected"))
    monkeypatch.setattr(SparkOnK8S, "submit_app", submit)
    monkeypatch.setattr(task, "_try_to_adopt_job", MagicMock(side_effect=[True, False, False]))
    ti = MagicMock()
    task.execute({"ti": ti})  # An existing driver does not need the local file.
    template.write_text("apiVersion: v1\nkind: Pod\nspec: {containers: [{name: driver}]}")
    with pytest.raises(RuntimeError, match="submission rejected"):
        task.execute({"ti": ti})
    assert submit.call_args.kwargs["driver_pod_template"]["kind"] == "Pod"
    assert task.driver_pod_template == str(template)
    template.write_text(
        "apiVersion: v1\nkind: Pod\nspec:\n  containers:\n  - name: driver\n"
        "    volumeMounts: [{name: user, mountPath: /configmap/spark_sql.py}]"
    )
    with pytest.raises(ValueError, match="/configmap"):
        task.execute({"ti": ti})
    submit.assert_called_once()
