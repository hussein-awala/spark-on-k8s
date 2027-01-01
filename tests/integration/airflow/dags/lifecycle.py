"""A real DAG.test run, including Airflow's inline trigger execution and resumption.

This deliberately does not claim scheduler, executor or separate triggerer coverage.
The module is also parsed by Airflow 3's local DAG bundle loader.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

from airflow.exceptions import AirflowException
from kubernetes import client as k8s, config
from spark_on_k8s.airflow.operators import SparkOnK8SOperator
from spark_on_k8s.client import ExecutorInstances, PodResources
from spark_on_k8s.utils.console_models import AirflowTaskContext

from airflow import DAG

if version("apache-airflow").startswith("2."):
    from airflow.exceptions import AirflowFailException
else:
    from airflow.sdk.exceptions import AirflowFailException

CASE = os.environ["AIRFLOW_K8S_CASE"]
NAMESPACE = os.environ["AIRFLOW_K8S_NAMESPACE"]
MODE, OUTCOME = CASE.split("-", 1)
WORKER_LOSS = CASE == "worker-reattach"
if WORKER_LOSS:
    OUTCOME = "success"
TIMEOUT = 15
REQUEST_TIMEOUT = (5, 15)


def save_incident(target, event):
    """Test-only sink. DAG.test and the resumed worker share a disposable directory."""
    path = Path(os.environ["AIRFLOW_K8S_INCIDENT_DIR"]) / f"{target.task.task_key()}-{target.task.try_number}"
    with path.open("x", encoding="utf-8") as file:
        json.dump({"driver_uid": target.driver_uid, "event": event}, file)


class LoseSubmissionWorker(SparkOnK8SOperator):
    """Keep DAG.test alive to retry when the process submitting the driver dies before XCom."""

    def _submit_new_job(self, context):
        identity = self._task_identity(context)
        if not identity or identity.try_number != 1:
            raise AirflowFailException("Retry tried to submit a second driver")
        # A fresh interpreter avoids forking Airflow's DB sessions and the observer thread.
        try:
            worker = subprocess.run(
                [sys.executable, "-I", __file__, "--submit-worker"],
                input=identity.model_dump_json(),
                text=True,
                timeout=90,
            )
        except subprocess.TimeoutExpired as error:
            raise AirflowFailException("Submission worker timed out before confirming its loss") from error
        receipt = Path(os.environ["AIRFLOW_K8S_WORKER_RECEIPT"])
        if worker.returncode != -signal.SIGKILL or not receipt.is_file():
            raise AirflowFailException(f"Expected SIGKILL after driver creation, got {worker.returncode}")
        receipt.rename(receipt.with_suffix(".verified"))
        raise AirflowException("Submission worker died by SIGKILL before the driver XCom write")


with DAG(
    dag_id="spark_kubernetes_" + CASE.replace("-", "_"),
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    schedule=None,
    catchup=False,
    default_args={"retries": 1 if WORKER_LOSS else 0, "retry_delay": timedelta(seconds=0)},
) as dag:
    operator = LoseSubmissionWorker if WORKER_LOSS else SparkOnK8SOperator
    operator(
        task_id="spark",
        namespace=NAMESPACE,
        image=os.environ["AIRFLOW_K8S_SPARK_IMAGE"],
        image_pull_policy="Never",
        app_path="local:///opt/spark/work-dir/airflow_job.py",
        app_name="airflow-" + CASE,
        app_id_suffix="-integration",
        app_arguments=[os.environ["AIRFLOW_K8S_SPARK_VERSION"], OUTCOME],
        service_account="spark",
        driver_resources=PodResources(cpu=1, memory=768, memory_overhead=384),
        executor_resources=PodResources(cpu=1, memory=768, memory_overhead=384),
        executor_instances=ExecutorInstances(initial=1),
        driver_labels={"airflow-integration-case": CASE},
        driver_node_selector={"spark-on-k8s.invalid/unschedulable": "true"} if OUTCOME == "timeout" else None,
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
        deferrable=MODE == "deferred",
        poll_interval=1,
        startup_timeout=TIMEOUT if OUTCOME == "timeout" else 120,
        execution_timeout=timedelta(seconds=300),
        on_finish_action="keep",
        on_spark_incident=save_incident,
        reattach_succeeded=WORKER_LOSS,
    )


def submit_worker():
    # Only the public task identity crosses the process boundary. This DAG has no templates.
    identity = AirflowTaskContext.model_validate_json(sys.stdin.read())
    assert WORKER_LOSS and identity.try_number == 1
    task = dag.get_task("spark")
    SparkOnK8SOperator._submit_new_job(task, {"ti": identity})
    config.load_incluster_config()
    driver = k8s.CoreV1Api().read_namespaced_pod(
        task._driver_pod_name, NAMESPACE, _request_timeout=REQUEST_TIMEOUT
    )
    assert driver.metadata.labels["spark-on-k8s.io/airflow-task-key"] == identity.task_key()
    assert driver.metadata.uid
    Path(os.environ["AIRFLOW_K8S_WORKER_RECEIPT"]).write_text(driver.metadata.uid)
    os.kill(os.getpid(), signal.SIGKILL)


def recovery_evidence(task, owner, observed, final_uid):
    receipt = Path(os.environ["AIRFLOW_K8S_WORKER_RECEIPT"]).with_suffix(".verified")
    original_uid = receipt.read_text()
    assert owner.try_number == 1 and task.try_number == 2, (owner.try_number, task.try_number)
    assert original_uid == final_uid and set(observed) == {original_uid}, "Driver replaced after worker loss"
    return {
        "submission_worker_signal": "SIGKILL",
        "submitted_driver_uid": original_uid,
        "task_try_number": task.try_number,
    }


def main():
    config.load_incluster_config()
    api = k8s.CoreV1Api()
    selector = "airflow-integration-case=" + CASE
    observed = {}
    stop = threading.Event()
    observer_errors = []

    def observe():
        while not stop.is_set():
            try:
                pods = api.list_namespaced_pod(
                    NAMESPACE, label_selector=selector, _request_timeout=REQUEST_TIMEOUT
                )
                for pod in pods.items:
                    observed[pod.metadata.uid] = pod
            except Exception as error:
                observer_errors.append(type(error).__name__)
            stop.wait(0.5)

    observer = threading.Thread(target=observe, daemon=True)
    observer.start()
    started = time.monotonic()
    try:
        run = dag.test()
    finally:
        elapsed = time.monotonic() - started
        stop.set()
        observer.join(timeout=20)
    expected = "success" if OUTCOME == "success" else "failed"
    assert run.state == expected, (CASE, run.state, expected)
    task_instances = run.get_task_instances()
    assert len(task_instances) == 1 and task_instances[0].state == expected, [
        ti.state for ti in task_instances
    ]
    assert observed, f"No real driver observed; observer errors: {observer_errors}"
    assert len(observed) == 1, f"Unexpected duplicate drivers: {list(observed)}"
    driver = next(iter(observed.values()))
    assert driver.spec.service_account_name == "spark"
    owner = driver.metadata.annotations.get("spark-on-k8s.io/airflow-task")
    assert owner, "Missing real task attribution"
    # Retries select earlier attempts' drivers by this label; the operator listed it before submitting.
    owner = AirflowTaskContext.model_validate_json(owner)
    task_key = owner.task_key()
    assert driver.metadata.labels.get("spark-on-k8s.io/airflow-task-key") == task_key, "Missing task key"
    incidents = list(Path(os.environ["AIRFLOW_K8S_INCIDENT_DIR"]).iterdir())
    if OUTCOME == "success":
        assert not incidents
    else:
        assert [path.name for path in incidents] == [f"{task_key}-1"]
        record = json.loads(incidents[0].read_text(encoding="utf-8"))
        assert record["driver_uid"] == driver.metadata.uid
        incident = record["event"]
        assert incident["outcome"] == ("startup_timeout" if OUTCOME == "timeout" else "driver_failed")
        assert incident["inspection"]["driver_phase"] == ("Pending" if OUTCOME == "timeout" else "Failed")
        assert driver.metadata.uid not in json.dumps(incident)
    driver_container = next(container for container in driver.spec.containers if container.name == "driver")
    # The Kubernetes API may omit value="" while retaining the environment entry.
    driver_env = {item.name: item.value or "" for item in driver_container.env or []}
    expected_driver_env = {
        "AIRFLOW_SPARK_ROLE": "driver-property",
        "AIRFLOW_SPARK_DRIVER_ONLY": "driver-only",
        "AIRFLOW_SPARK_EMPTY": "",
        "AIRFLOW_SPARK_NUMBER": "42",
    }
    assert {name: driver_env.get(name) for name in expected_driver_env} == expected_driver_env
    remaining = api.list_namespaced_pod(
        NAMESPACE, label_selector=selector, _request_timeout=REQUEST_TIMEOUT
    ).items
    executor_count = 0
    environment = None
    if OUTCOME == "timeout":
        assert elapsed < TIMEOUT + 60, f"Unbounded startup timeout: {elapsed}"
        assert driver.status.phase == "Pending", driver.status.phase
        assert any(condition.reason == "Unschedulable" for condition in driver.status.conditions or []), (
            "Driver did not reach the intended unschedulable condition"
        )
        # Timeout cleanup is part of the operator's public lifecycle, even with keep.
        deadline = time.monotonic() + 30
        while remaining and time.monotonic() < deadline:
            time.sleep(1)
            remaining = api.list_namespaced_pod(
                NAMESPACE, label_selector=selector, _request_timeout=REQUEST_TIMEOUT
            ).items
        assert not remaining, "Operator did not delete the startup-timeout driver"
    else:
        assert len(remaining) == 1
        driver = remaining[0]
        expected_phase = "Succeeded" if OUTCOME == "success" else "Failed"
        assert driver.status.phase == expected_phase, driver.status.phase
        response = api.read_namespaced_pod_log(
            driver.metadata.name,
            NAMESPACE,
            container="driver",
            _request_timeout=REQUEST_TIMEOUT,
            _preload_content=False,
        )
        try:
            logs = response.data.decode("utf-8", errors="replace")
        finally:
            response.close()
            response.release_conn()
        print("AIRFLOW_SPARK_LOG_BEGIN " + CASE, flush=True)
        print(logs, flush=True)
        print("AIRFLOW_SPARK_LOG_END " + CASE, flush=True)
        assert "AIRFLOW_SPARK_EXECUTORS_OK" in logs, "No actual executor work"
        environment_prefix = "AIRFLOW_SPARK_ENVIRONMENT_OK "
        environment_records = [
            json.loads(line.removeprefix(environment_prefix))
            for line in logs.splitlines()
            if line.startswith(environment_prefix)
        ]
        assert len(environment_records) == 1, "Missing actual driver/executor environment checks"
        environment = environment_records[0]
        assert environment["driver"] == expected_driver_env
        marker = "AIRFLOW_SPARK_SUCCESS" if OUTCOME == "success" else "AIRFLOW_SPARK_EXPECTED_FAILURE"
        assert marker in logs, f"Missing {marker}"
        if OUTCOME == "failure":
            assert "AIRFLOW_SPARK_SUCCESS" not in logs
        executors = [
            pod
            for pod in api.list_namespaced_pod(
                NAMESPACE, label_selector="spark-role=executor", _request_timeout=REQUEST_TIMEOUT
            ).items
            if any(owner.uid == driver.metadata.uid for owner in pod.metadata.owner_references or [])
        ]
        executor_count = len(executors)
        assert executor_count > 0
        for executor in executors:
            executor_container = next(
                container
                for container in executor.spec.containers
                if container.name == "spark-kubernetes-executor"
            )
            executor_env = {item.name: item.value or "" for item in executor_container.env or []}
            assert {name: executor_env.get(name) for name in expected_driver_env} == environment["executors"][
                0
            ]
    recovery = (
        recovery_evidence(task_instances[0], owner, observed, driver.metadata.uid) if WORKER_LOSS else {}
    )
    if remaining:
        api.delete_namespaced_pod(driver.metadata.name, NAMESPACE, _request_timeout=REQUEST_TIMEOUT)
    app_id = driver.metadata.labels["spark-app-id"]
    cleanup_deadline = time.monotonic() + 90
    while True:
        leftovers = []
        for reader in (
            api.list_namespaced_pod,
            api.list_namespaced_service,
            api.list_namespaced_secret,
            api.list_namespaced_config_map,
        ):
            leftovers.extend(
                item
                for item in reader(NAMESPACE, _request_timeout=REQUEST_TIMEOUT).items
                if (item.metadata.labels or {}).get("spark-app-id") == app_id
                or any(owner.uid == driver.metadata.uid for owner in item.metadata.owner_references or [])
            )
        if not leftovers:
            break
        if time.monotonic() >= cleanup_deadline:
            raise TimeoutError(f"Spark resources for {CASE} were not garbage collected")
        time.sleep(1)
    print(
        "AIRFLOW_K8S_CASE_RESULT "
        + json.dumps(
            {
                "scenario": CASE,
                "airflow": version("apache-airflow"),
                "state": run.state,
                "task_state": task_instances[0].state,
                "driver_uid": driver.metadata.uid,
                **recovery,
                "driver_phase": driver.status.phase,
                "driver_conditions": [
                    {"type": condition.type, "status": condition.status, "reason": condition.reason}
                    for condition in driver.status.conditions or []
                ],
                "resources_garbage_collected": True,
                "executors": executor_count,
                "driver_pod_environment": expected_driver_env,
                "runtime_environment": environment,
                "elapsed_seconds": round(elapsed, 2),
                "passed": True,
                "execution": "dag.test in Kubernetes pod; real inline trigger, no scheduler",
            }
        ),
        flush=True,
    )


if __name__ == "__main__":
    if sys.argv[1:] == ["--submit-worker"]:
        submit_worker()
    else:
        with TemporaryDirectory() as directory, TemporaryDirectory() as incident_dir:
            os.environ["AIRFLOW_K8S_WORKER_RECEIPT"] = str(Path(directory) / "driver")
            os.environ["AIRFLOW_K8S_INCIDENT_DIR"] = incident_dir
            main()
