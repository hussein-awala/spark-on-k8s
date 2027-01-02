"""Private DAG installed by run_scheduler.py into a fresh, disposable Airflow home."""

from __future__ import annotations

import json
import os
import signal
from datetime import UTC, datetime, timedelta
from pathlib import Path

from airflow.providers.standard.triggers.temporal import DateTimeTrigger
from airflow.sdk import DAG, BaseOperator
from spark_on_k8s.airflow.operators import SparkOnK8SOperator
from spark_on_k8s.client import ExecutorInstances, PodResources

HOME = Path(os.environ["SPARK_QUALIFICATION_HOME"])


def record(stage, context, uid):
    ti = context["ti"]
    assert HOME == Path(os.environ["AIRFLOW_HOME"]) and ti.dag_id == "spark_worker_loss"
    assert ti.task_id == "spark" and ti.map_index == -1
    assert ti.try_number == (1 if stage == "submitted" else 2) and uid
    # Exclusive creation detects duplicate launches/resumes. The retry never reads this evidence.
    with (HOME / stage).open("x") as stream:
        json.dump(
            {
                "dag_id": ti.dag_id,
                "id": str(ti.id),
                "task_id": ti.task_id,
                "run_id": ti.run_id,
                "map_index": ti.map_index,
                "try_number": ti.try_number,
                "worker": os.getpid(),
                "driver_uid": uid,
            },
            stream,
        )


def lose_worker(context, uid):
    record("submitted", context, uid)
    os.kill(os.getpid(), signal.SIGKILL)


class LostWorker(SparkOnK8SOperator):
    """Kill the actual executor task process before the operator writes its adoption XCom."""

    def _submit_new_job(self, context):
        if context["ti"].try_number != 1:
            raise RuntimeError("The retry attempted to launch a second Spark application")
        super()._submit_new_job(context)
        lose_worker(context, self._driver_uid)

    def execute_complete(self, context, event, **kwargs):
        result = super().execute_complete(context, event, **kwargs)
        record("resumed", context, event["driver_uid"])
        return result


class ProcessProbe(BaseOperator):
    """Exercise the real Airflow processes locally without making Spark or Kubernetes claims."""

    def execute(self, context):
        if context["ti"].try_number == 1:
            lose_worker(context, "probe")
        self.defer(trigger=DateTimeTrigger(moment=datetime.now(UTC)), method_name="execute_complete")

    def execute_complete(self, context, event):
        record("resumed", context, "probe")


with DAG(
    dag_id="spark_worker_loss",
    schedule="@once",
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=1),
        "execution_timeout": timedelta(minutes=5),
    },
) as dag:
    if os.environ["SPARK_QUALIFICATION_MODE"] == "process-only":
        ProcessProbe(task_id="spark")
    else:
        LostWorker(
            task_id="spark",
            namespace=os.environ["AIRFLOW_K8S_NAMESPACE"],
            image=os.environ["AIRFLOW_K8S_SPARK_IMAGE"],
            image_pull_policy="Never",
            app_path="local:///opt/spark/work-dir/airflow_job.py",
            app_name="airflow-scheduler",
            app_arguments=[os.environ["AIRFLOW_K8S_SPARK_VERSION"], "success"],
            service_account="spark",
            driver_resources=PodResources(cpu=1, memory=768, memory_overhead=384),
            executor_resources=PodResources(cpu=1, memory=768, memory_overhead=384),
            executor_instances=ExecutorInstances(initial=1),
            spark_conf={
                "spark.ui.enabled": "false",
                "spark.sql.shuffle.partitions": "2",
                "spark.kubernetes.executor.request.cores": "0.5",
                "spark.kubernetes.executor.deleteOnTermination": "false",
                "spark.kubernetes.driverEnv.AIRFLOW_SPARK_ROLE": "driver-property",
                "spark.executorEnv.AIRFLOW_SPARK_ROLE": "executor-property",
                "spark.kubernetes.driverEnv.AIRFLOW_SPARK_DRIVER_ONLY": "driver-only",
                "spark.kubernetes.driverEnv.AIRFLOW_SPARK_EMPTY": "",
                "spark.kubernetes.driverEnv.AIRFLOW_SPARK_NUMBER": 42,
            },
            app_waiter="wait",
            deferrable=True,
            reattach_succeeded=True,
            poll_interval=1,
            startup_timeout=120,
            on_finish_action="keep",
        )
