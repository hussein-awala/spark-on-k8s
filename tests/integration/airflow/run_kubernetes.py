"""Run Airflow's DAG test engine inside a disposable kind namespace."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path
from uuid import uuid4

from kubernetes import client as k8s, config

REQUEST_TIMEOUT = (5, 20)
PREFIX = "AIRFLOW_K8S_CASE_RESULT "
CASES = {
    "sync-success",
    "sync-failure",
    "deferred-success",
    "deferred-failure",
    "sync-timeout",
    "deferred-timeout",
    "mapped-deferred",
    "mapped-reattach",
    "worker-reattach",
}


def read_logs(api, namespace, pod_name, **kwargs):
    # Read bytes directly: the Kubernetes client's str deserializer can stringify
    # a byte body as b'...\\n...', losing actual line boundaries in the receipt stream.
    response = api.read_namespaced_pod_log(
        pod_name, namespace, _preload_content=False, _request_timeout=REQUEST_TIMEOUT, **kwargs
    )
    try:
        return response.data.decode("utf-8", errors="replace")
    finally:
        response.close()
        response.release_conn()


def diagnostics(api, namespace, destination):
    destination.mkdir(parents=True, exist_ok=True)
    for resource, reader in (("pods", api.list_namespaced_pod), ("events", api.list_namespaced_event)):
        try:
            objects = reader(namespace, _request_timeout=REQUEST_TIMEOUT)
            (destination / f"{resource}.json").write_text(
                json.dumps(api.api_client.sanitize_for_serialization(objects), indent=2)
            )
            if resource == "pods":
                for pod in objects.items:
                    for container in pod.spec.containers:
                        try:
                            logs = read_logs(api, namespace, pod.metadata.name, container=container.name)
                        except k8s.ApiException as error:
                            logs = f"Logs unavailable: {error.status}"
                        (destination / f"{pod.metadata.name}-{container.name}.log").write_text(logs)
        except Exception as error:
            (destination / f"{resource}-error.txt").write_text(str(error))


def verify_driver(api, namespace, result):
    from spark_on_k8s.utils.console_models import (
        AIRFLOW_TASK_ANNOTATION,
        AIRFLOW_TASK_KEY_LABEL,
        AirflowTaskContext,
    )

    assert result["trigger"] == "spark_on_k8s.airflow.triggers.SparkOnK8STrigger"
    assert result["task_try_number"] == 2 and result["submission_worker_signal"] == "SIGKILL"
    assert result["submission_task_instance"] != result["resumed_task_instance"]
    pods = api.list_namespaced_pod(namespace, _request_timeout=REQUEST_TIMEOUT).items
    drivers = [pod for pod in pods if (pod.metadata.labels or {}).get("spark-role") == "driver"]
    assert len(drivers) == 1, "Expected exactly one retained driver"
    driver = drivers[0]
    assert driver.metadata.uid and driver.metadata.uid == result["driver_uid"]
    assert driver.status.phase == "Succeeded"
    owner = AirflowTaskContext.model_validate_json(driver.metadata.annotations[AIRFLOW_TASK_ANNOTATION])
    expected = AirflowTaskContext(
        dag_id="spark_worker_loss", run_id=result["run_id"], task_id="spark", try_number=1
    )
    assert owner.try_number == 1 and owner.owns_same_task(expected)
    assert driver.metadata.labels[AIRFLOW_TASK_KEY_LABEL] == expected.task_key()
    executors = [
        pod
        for pod in pods
        if (pod.metadata.labels or {}).get("spark-role") == "executor"
        and any(ref.uid == driver.metadata.uid for ref in pod.metadata.owner_references or [])
    ]
    assert executors, "No executor owned by the submitted driver"
    logs = read_logs(api, namespace, driver.metadata.name, container="driver")
    assert logs.count("AIRFLOW_SPARK_EXECUTORS_OK ") == 1 and logs.count("AIRFLOW_SPARK_SUCCESS") == 1
    result.update(executors=len(executors), driver_try_number=owner.try_number, task_key=owner.task_key())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--context", default="kind-airflow-compat")
    parser.add_argument("--airflow-image", required=True)
    parser.add_argument("--airflow-version", required=True, choices=["2.11.2", "3.4.1"])
    parser.add_argument("--spark-image", required=True)
    parser.add_argument("--spark-version", default="4.0.5")
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=1500)
    parser.add_argument("--scheduler", action="store_true", help="Run the Airflow 3.4.1 lost-worker case")
    args = parser.parse_args()
    if args.scheduler and (args.airflow_version != "3.4.1" or not __debug__):
        parser.error("--scheduler requires Airflow 3.4.1 and Python assertions")
    contexts, _ = config.list_kube_config_contexts(config_file=args.kubeconfig)
    selected = next(context for context in contexts if context["name"] == args.context)
    assert args.context.startswith("kind-") and selected["context"]["cluster"].startswith("kind-"), (
        "Only a disposable kind context is supported"
    )
    config.load_kube_config(config_file=args.kubeconfig, context=args.context)
    args.artifacts.mkdir(parents=True, exist_ok=True)
    summary = {
        "airflow": args.airflow_version,
        "spark": args.spark_version,
        "execution": "LocalExecutor and separate triggerer"
        if args.scheduler
        else "Airflow DAG.test in a Kubernetes pod with service account",
        "scheduler_coverage": args.scheduler,
        "mocked_triggers": False,
        "results": [],
        "passed": False,
    }
    output = args.artifacts / "result.json"
    output.write_text(json.dumps(summary, indent=2) + "\n")
    namespace = "airflow-compat-" + uuid4().hex[:8]
    with k8s.ApiClient() as client:
        api = k8s.CoreV1Api(client)
        api.create_namespace(
            k8s.V1Namespace(metadata=k8s.V1ObjectMeta(name=namespace)), _request_timeout=REQUEST_TIMEOUT
        )
        try:
            api.create_namespaced_service_account(
                namespace,
                k8s.V1ServiceAccount(metadata=k8s.V1ObjectMeta(name="spark")),
                _request_timeout=REQUEST_TIMEOUT,
            )
            k8s.RbacAuthorizationV1Api(client).create_namespaced_role_binding(
                namespace,
                k8s.V1RoleBinding(
                    metadata=k8s.V1ObjectMeta(name="spark"),
                    role_ref=k8s.V1RoleRef(
                        api_group="rbac.authorization.k8s.io", kind="ClusterRole", name="edit"
                    ),
                    subjects=[k8s.RbacV1Subject(kind="ServiceAccount", name="spark", namespace=namespace)],
                ),
                _request_timeout=REQUEST_TIMEOUT,
            )
            api.create_namespaced_pod(
                namespace,
                k8s.V1Pod(
                    metadata=k8s.V1ObjectMeta(name="airflow-runner"),
                    spec=k8s.V1PodSpec(
                        restart_policy="Never",
                        service_account_name="spark",
                        active_deadline_seconds=args.timeout,
                        containers=[
                            k8s.V1Container(
                                name="airflow",
                                image=args.airflow_image,
                                command=[
                                    "python",
                                    "-I",
                                    "/opt/airflow/tests/deployed/run_scheduler.py",
                                    "--in-cluster",
                                ]
                                if args.scheduler
                                else None,
                                image_pull_policy="Never",
                                resources=k8s.V1ResourceRequirements(
                                    requests={"cpu": "250m", "memory": "1Gi" if args.scheduler else "512Mi"},
                                    limits={"cpu": "2", "memory": "3Gi" if args.scheduler else "1536Mi"},
                                ),
                                env=[
                                    k8s.V1EnvVar(name=name, value=value)
                                    for name, value in {
                                        "AIRFLOW_K8S_NAMESPACE": namespace,
                                        "AIRFLOW_K8S_SPARK_IMAGE": args.spark_image,
                                        "AIRFLOW_K8S_SPARK_VERSION": args.spark_version,
                                        "AIRFLOW_CONN_KUBERNETES_DEFAULT": json.dumps(
                                            {"conn_type": "kubernetes", "extra": {"in_cluster": True}}
                                        ),
                                    }.items()
                                ],
                            )
                        ],
                    ),
                ),
                _request_timeout=REQUEST_TIMEOUT,
            )
            deadline = time.monotonic() + args.timeout + 30
            while time.monotonic() < deadline:
                pod = api.read_namespaced_pod("airflow-runner", namespace, _request_timeout=REQUEST_TIMEOUT)
                if pod.status.phase in {"Succeeded", "Failed"}:
                    break
                time.sleep(3)
            else:
                raise TimeoutError("Airflow integration pod exceeded its deadline")
            logs = read_logs(api, namespace, "airflow-runner")
            (args.artifacts / "airflow.log").write_text(logs)
            for line in logs.splitlines():
                if line.startswith(PREFIX):
                    summary["results"].append(json.loads(line.removeprefix(PREFIX)))
                    output.write_text(json.dumps(summary, indent=2) + "\n")
            assert pod.status.phase == "Succeeded", "Airflow runner failed; inspect airflow.log"
            results = summary["results"]
            cases = {"scheduler-reattach"} if args.scheduler else CASES
            assert len(results) == len(cases) and {item["scenario"] for item in results} == cases, results
            assert all(item["passed"] and item["airflow"] == args.airflow_version for item in results), (
                results
            )
            if args.scheduler:
                verify_driver(api, namespace, results[0])
            summary["passed"] = True
            print(json.dumps(summary), flush=True)
        except Exception as error:
            summary["error"] = {"type": type(error).__name__, "message": str(error)}
            raise
        finally:
            try:
                # Partial cases remain available in logs even when the runner deadline expires.
                diagnostics(api, namespace, args.artifacts / "cluster")
                runner_log = args.artifacts / "cluster" / "airflow-runner-airflow.log"
                if runner_log.exists() and not summary["results"]:
                    summary["results"] = [
                        json.loads(line.removeprefix(PREFIX))
                        for line in runner_log.read_text().splitlines()
                        if line.startswith(PREFIX)
                    ]
                output.write_text(json.dumps(summary, indent=2) + "\n")
            finally:
                api.delete_namespace(namespace, _request_timeout=REQUEST_TIMEOUT)


if __name__ == "__main__":
    main()
