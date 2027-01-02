"""Check quota rejection and receipt-less recovery on disposable kind with GATEWAY_TEST_DSN."""

from __future__ import annotations

import argparse
import json
import secrets
import sys
import time
from pathlib import Path
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
from kubernetes import client as k8s
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.contracts import Principal
from spark_on_k8s_gateway.controller import Controller, DriverNotCreated, KubernetesBackend

REQUEST = (5, 15)


def block_pods(api, namespace, image):
    quota = {"metadata": {"name": "no-pods"}, "spec": {"hard": {"count/pods": "0"}}}
    api.create_namespaced_resource_quota(namespace, quota, _request_timeout=REQUEST)
    # Wait for the admission plugin to observe the new quota before submitting.
    pod = {
        "metadata": {"name": "quota-probe"},
        "spec": {"serviceAccountName": "spark", "containers": [{"name": "probe", "image": image}]},
    }
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            api.create_namespaced_pod(namespace, pod, dry_run="All", _request_timeout=REQUEST)
        except k8s.ApiException as error:
            if error.status == 403 and "exceeded quota: no-pods" in str(error.body):
                return
            if error.status != 403 or "status unknown" not in str(error.body):
                raise
        time.sleep(0.5)
    raise TimeoutError("Zero-Pod quota did not take effect")


class ObservedBackend(KubernetesBackend):
    """Distinguish a real admission rejection from an unrelated setup failure."""

    quota_rejected = False

    def create(self, *args, **kwargs):
        try:
            return super().create(*args, **kwargs)
        except DriverNotCreated as error:
            cause = error.__cause__.__cause__
            self.quota_rejected = (
                isinstance(cause, k8s.ApiException)
                and cause.status == 403
                and "exceeded quota: no-pods" in str(cause.body)
            )
            raise


def exercise(api, namespace, store, profile, backend):
    block_pods(api, namespace, profile.compute["image"])
    assert profile.max_drivers == 1
    policies = {profile.name: profile}
    controller = Controller(store, policies, backend)
    client = Principal("client", profile.name)
    first = store.acquire(client, profile, str(uuid4()), 1)
    assert controller.step() and backend.quota_rejected
    assert store.get(client, first["id"])["state"] == "failed"
    assert store.snapshot()["counts"]["drivers"] == 0
    second = store.acquire(client, profile, str(uuid4()), 1)
    driver = second["driver_id"]
    assert driver != first["driver_id"]

    # Simulate the missing receipt without performing a second submission.
    # This process is the only worker, so there is no outstanding SDK call.
    task = store.next_task()
    assert task.driver_id == driver and task.action == "create"
    uid = api.read_namespace(namespace, _request_timeout=REQUEST).metadata.uid
    store.submitting(task, uid)
    store.failed(task, uncertain=True)
    name = "possible-owner-" + UUID(driver).hex[:16]
    marker = api.create_namespaced_config_map(
        namespace, {"metadata": {"name": name}}, _request_timeout=REQUEST
    )
    auth = {
        "Bearer " + secrets.token_hex(32): Principal("operator", "", operator=True),
        "Bearer " + secrets.token_hex(32): client,
    }
    operator, workload = ({"Authorization": token} for token in auth)
    path = f"/v1/drivers/{driver}/reconcile"
    body = {"action": "verify_absence", "namespace_uid": uid, "fenced": True}
    with TestClient(make_app(store, policies, auth.__getitem__)) as web:
        assert web.post(path, headers=workload, json=body).status_code == 403
        assert web.post(path, headers=operator, json={**body, "fenced": False}).status_code == 409
        assert (
            web.post(path, headers=operator, json={**body, "namespace_uid": str(uuid4())}).status_code == 409
        )
        assert web.post(path, headers=operator, json=body).status_code == 202
        assert controller.step()
        intent = {"request_id": str(uuid4()), "slots": 1}
        assert web.post("/v1/leases", headers=workload, json=intent).status_code == 429
        # A marker can block recovery but never authorizes the controller to delete it.
        api.delete_namespaced_config_map(
            name,
            namespace,
            body=k8s.V1DeleteOptions(preconditions=k8s.V1Preconditions(uid=marker.metadata.uid)),
            _request_timeout=REQUEST,
        )
        assert web.post(path, headers=operator, json=body).status_code == 202
        assert store.snapshot()["counts"]["drivers"] == 1
        assert controller.step()
        assert store.snapshot()["counts"]["drivers"] == 0
        assert all(row["state"] == "gone" for row in store.snapshot()["drivers"])
    assert not api.list_namespaced_pod(namespace, _request_timeout=REQUEST).items
    assert not api.list_namespaced_service(namespace, _request_timeout=REQUEST).items


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--context", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--artifacts", required=True, type=Path)
    args = parser.parse_args()
    args.artifacts.mkdir(parents=True, exist_ok=True)
    # Isolated Python omits the script directory. Load only the sibling fixtures.
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    from kind_smoke import cluster, manager, policy, registry

    with registry() as store, cluster(args) as (api, namespace):
        backend = ObservedBackend(client_factory=lambda: SparkOnK8S(k8s_client_manager=manager(args)))
        exercise(api, namespace, store, policy(args, namespace), backend)
    result = {
        "namespace": namespace,
        "quota_rejection": 403,
        "capacity_reused": True,
        "refused_with_marker": True,
        "verified_absent": True,
        "namespace_deleted": True,
        "schema_deleted": True,
    }
    (args.artifacts / "recovery.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
