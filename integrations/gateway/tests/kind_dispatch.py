"""Submit one SparkPi application despite two batch workers and a duplicate HTTP request."""

from __future__ import annotations

import argparse
import json
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

from fastapi.testclient import TestClient
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.contracts import Principal
from spark_on_k8s_gateway.dispatch import Scheduler, SchedulerConfig, Worker


def exercise(api, store, profile, client_factory):
    spec = {k: v for k, v in profile.compute.items() if k != "server_jar"}
    spec.update(
        app_path="local:///opt/spark/examples/jars/spark-examples_2.13-4.3.0.jar",
        class_name="org.apache.spark.examples.SparkPi",
        app_arguments=["4"],
        max_runtime=150,
    )
    job = {
        "apiVersion": "spark-on-k8s/v1",
        "kind": "SparkJob",
        "metadata": {"name": "batch-pi"},
        "spec": spec,
    }
    cfg = SchedulerConfig(
        templates={"pi": {"revision": "v1", "principals": ["runner"], "profile": profile.name, "job": job}},
        max_running=2,
        max_per_principal=2,
        max_queued=4,
        max_queued_per_principal=2,
        cpu_millis=5000,
        memory_mib=8192,
    )
    queue = Scheduler(store, cfg)
    queue.configure()
    user = Principal("runner", profile.name)
    app = make_app(store, {profile.name: profile}, lambda _: user, scheduler=queue)
    payload = {"template": "pi", "revision": "v1", "request_id": str(uuid4())}
    with TestClient(app, headers={"authorization": "Bearer test"}) as http:
        first = http.post("/v1/jobs", json=payload).raise_for_status().json()
        workers = [Worker(Scheduler(store, cfg), client_factory) for _ in range(2)]
        with ThreadPoolExecutor(max_workers=2) as pool:
            assert sum(pool.map(lambda worker: worker.step(), workers)) == 1
        duplicate = http.post("/v1/jobs", json=payload).raise_for_status().json()
        assert duplicate["id"] == first["id"] and duplicate["state"] == "running", duplicate
        # A fresh worker with no in-memory state finishes the monitoring.
        observer = Worker(Scheduler(store, cfg), client_factory)
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            observer.step()
            result = http.get("/v1/jobs/" + first["id"]).raise_for_status().json()
            if result["state"] != "running":
                break
            time.sleep(1)
        namespace = spec["namespace"]
        [driver] = api.list_namespaced_pod(
            namespace, label_selector="spark-role=driver", _request_timeout=(5, 15)
        ).items
        assert driver.metadata.uid == result["driver_uid"]
        assert driver.metadata.labels["spark-on-k8s.io/scheduler-job"] == first["id"]
        log = api.read_namespaced_pod_log(
            driver.metadata.name, namespace, tail_lines=2000, _request_timeout=(5, 15)
        )
        assert result["state"] == "succeeded" and "Pi is roughly" in log, result
        return {
            "driver_uid": result["driver_uid"],
            "state": result["state"],
            "driver_count": 1,
            "claimants": 2,
            "duplicate_resolved": True,
            "spark_pi_verified": True,
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--artifacts", type=Path, required=True)
    args = parser.parse_args()
    args.artifacts.mkdir(parents=True, exist_ok=True)
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from kind_smoke import cluster, manager, policy, registry

    with registry() as store, cluster(args) as (api, namespace):
        result = exercise(
            api, store, policy(args, namespace), lambda: SparkOnK8S(k8s_client_manager=manager(args))
        )
    result.update(namespace=namespace, namespace_deleted=True, schema_deleted=True)
    (args.artifacts / "dispatch.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
