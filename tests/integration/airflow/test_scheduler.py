"""Reject partial, cross-attempt or synthetic scheduler evidence."""

from __future__ import annotations

import runpy
from pathlib import Path
from unittest.mock import Mock

import pytest
from kubernetes import client as k8s
from spark_on_k8s.utils.console_models import (
    AIRFLOW_TASK_ANNOTATION,
    AIRFLOW_TASK_KEY_LABEL,
    AirflowTaskContext,
)

HERE = Path(__file__).parent


def test_process_probe_does_not_inherit_the_host_airflow_database(monkeypatch, tmp_path):
    runner = runpy.run_path(str(HERE / "deployed" / "run_scheduler.py"))
    monkeypatch.setenv("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "postgresql://other")
    monkeypatch.setenv("AIRFLOW_CONN_KUBERNETES_DEFAULT", "host-connection")
    monkeypatch.setenv("AIRFLOW_CONFIG", "/other/airflow.cfg")
    env = runner["environment"](tmp_path, 31234, False)
    assert env["AIRFLOW_HOME"] == str(tmp_path)
    assert env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] == f"sqlite:///{tmp_path}/airflow.db"
    assert "AIRFLOW_CONFIG" not in env and "AIRFLOW_CONN_KUBERNETES_DEFAULT" not in env
    assert env["AIRFLOW__CORE__EXECUTOR"] == "LocalExecutor"


@pytest.mark.parametrize(
    "fault",
    [
        "none",
        "wrong-run",
        "wrong-attempt",
        "wrong-key",
        "replacement",
        "duplicate",
        "probe",
        "executor",
        "logs",
    ],
)
def test_retained_driver_proves_one_launch_and_original_owner(monkeypatch, fault):
    verify = runpy.run_path(str(HERE / "run_kubernetes.py"))["verify_driver"]
    owner = AirflowTaskContext(
        dag_id="spark_worker_loss",
        run_id="different" if fault == "wrong-run" else "scheduled",
        task_id="spark",
        try_number=2 if fault == "wrong-attempt" else 1,
    )
    driver = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name="job",
            uid="uid",
            labels={
                "spark-role": "driver",
                AIRFLOW_TASK_KEY_LABEL: "wrong" if fault == "wrong-key" else owner.task_key(),
            },
            annotations={AIRFLOW_TASK_ANNOTATION: owner.model_dump_json()},
        ),
        status=k8s.V1PodStatus(phase="Succeeded"),
    )
    executor = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            labels={"spark-role": "executor"},
            owner_references=[
                k8s.V1OwnerReference(
                    api_version="v1", kind="Pod", name="job", uid="stale" if fault == "executor" else "uid"
                )
            ],
        )
    )
    api = Mock()
    api.list_namespaced_pod.return_value.items = [driver, executor] + (
        [driver] if fault == "duplicate" else []
    )
    result = {
        "trigger": "DateTimeTrigger"
        if fault == "probe"
        else "spark_on_k8s.airflow.triggers.SparkOnK8STrigger",
        "driver_uid": "other" if fault == "replacement" else "uid",
        "run_id": "scheduled",
        "task_try_number": 2,
        "submission_task_instance": "first",
        "resumed_task_instance": "second",
        "submission_worker_signal": "SIGKILL",
    }
    logs = "AIRFLOW_SPARK_EXECUTORS_OK []\nAIRFLOW_SPARK_SUCCESS\n"
    monkeypatch.setitem(verify.__globals__, "read_logs", Mock(return_value="" if fault == "logs" else logs))
    if fault != "none":
        with pytest.raises(AssertionError):
            verify(api, "isolated", result)
    else:
        verify(api, "isolated", result)
        assert result["executors"] == result["driver_try_number"] == 1
        assert result["task_key"] == owner.task_key()
