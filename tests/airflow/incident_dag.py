"""Airflow DAG.test worker smoke test with no Kubernetes client or external IO."""

from __future__ import annotations

import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import patch

from spark_on_k8s.airflow._compat import DAG
from spark_on_k8s.airflow.operators import SparkOnK8SOperator
from spark_on_k8s.utils.app_manager import SparkAppManager
from spark_on_k8s.utils.spark_app_status import SparkAppStatus

from airflow import settings

OUTPUT = Path(os.environ["AIRFLOW_HOME"]) / "incidents"


def collect(target, event):
    path = OUTPUT / f"{target.task.task_id}-{target.task.try_number}"
    with path.open("x", encoding="utf-8") as file:
        json.dump({"driver_uid": target.driver_uid, "event": event, "key": target.task.task_key()}, file)


class SimulatedSubmit(SparkOnK8SOperator):
    """Simulate a submission. A cleanup error forces Airflow to perform one real retry."""

    def _submit_new_job(self, context):
        self._driver_uid = "attempt-" + str(context["ti"].try_number)
        self._driver_pod_name = "driver-" + self._driver_uid
        self._spark_app_id = self._driver_uid

    def execute(self, context):
        with (
            patch.object(SparkAppManager, "wait_for_app", return_value=SparkAppStatus.Succeeded),
            patch.object(SparkAppManager, "delete_app", side_effect=RuntimeError("test cleanup failed")),
        ):
            return super().execute(context)


with DAG(
    dag_id="test_incidents",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
) as dag:
    for waiter in ("wait", "no_wait"):
        SimulatedSubmit(
            task_id=waiter,
            image="spark:test",
            app_path="local:///app.py",
            app_waiter=waiter,
            on_finish_action="delete",
            reattach_by_label=False,
            on_spark_incident=collect,
            retries=1,
            retry_delay=timedelta(seconds=0),
        )


if __name__ == "__main__":
    OUTPUT.mkdir()
    run = dag.test()
    if hasattr(settings, "dispose_async_engine"):
        asyncio.run(settings.dispose_async_engine())
    states = {task.task_id: task.state for task in run.get_task_instances()}
    assert states == {"wait": "failed", "no_wait": "success"}, states
    records = {path.name: json.loads(path.read_text(encoding="utf-8")) for path in OUTPUT.iterdir()}
    assert set(records) == {"wait-1", "wait-2", "no_wait-1"}, records
    assert records["wait-1"]["key"] == records["wait-2"]["key"]
    for task, record in records.items():
        assert record["driver_uid"] == "attempt-" + task[-1]
        assert record["event"]["inspection"] is None
        assert record["event"]["outcome"] == (
            "detached" if task.startswith("no_wait") else "cleanup_failed_after_success"
        )
    print("AIRFLOW_INCIDENTS_OK")
