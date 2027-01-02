"""Install batch workers only for a complete and isolated operator configuration."""

from __future__ import annotations

import json
import subprocess

import pytest
from spark_on_k8s_gateway.config import Settings
from spark_on_k8s_gateway.dispatch import Scheduler
from test_gateway_chart import HELM, one, render, workloads


def settings(**overrides):
    spec = {"image": "spark:4.3.0", "app_path": "local:///opt/job.py", "max_runtime": 600}
    template = {
        "profile": "analytics",
        "principals": ["caller"],
        "revision": "v1",
        "job": {
            "apiVersion": "spark-on-k8s/v1",
            "kind": "SparkJob",
            "metadata": {"name": "batch"},
            "spec": {**spec, **overrides},
        },
    }
    return [
        "--set",
        "scheduler.enabled=true",
        "--set-json",
        "scheduler.policy.templates=" + json.dumps({"daily": template}),
    ]


def test_batch_worker_is_opt_in():
    docs = render()
    assert "scheduler" not in workloads(docs)
    assert "scheduler" not in json.loads(one(docs, "ConfigMap")["data"]["config.json"])
    assert not any(d["metadata"].get("namespace") == "spark-batch" for d in docs)


def test_scheduler_service_account_and_migrations():
    docs = render(*settings())
    config = Settings.model_validate_json(one(docs, "ConfigMap")["data"]["config.json"])
    assert Scheduler(None, config.scheduler).envelopes["daily"]["max_runtime"] == 600
    spec = config.scheduler.templates["daily"].job["spec"]
    assert spec["namespace"] == "spark-batch"
    assert spec["service_account"] == "spark-batch-driver"
    pods = workloads(docs)
    migration = pods["migrate"]["spec"]
    assert not migration["automountServiceAccountToken"]
    assert migration["initContainers"][0]["args"][0] == "migrate"
    assert migration["containers"][0]["args"][0] == "scheduler-configure"

    worker = pods["scheduler"]["spec"]
    assert worker["serviceAccountName"] == "gw-analytics-scheduler"
    assert worker["terminationGracePeriodSeconds"] >= 90
    assert worker["automountServiceAccountToken"]
    assert worker["initContainers"][0]["args"][0] == "check"
    for role in ("scheduler", "serve"):
        assert pods[role]["spec"]["initContainers"][0]["args"][-1] == "--wait-scheduler"
    assert "--wait-scheduler" not in pods["controller"]["spec"]["initContainers"][0]["args"]
    (container,) = worker["containers"]
    assert container["args"] == ["scheduler", "--config", "/etc/gateway/config.json"]
    assert container["resources"]["requests"] == {"cpu": "100m", "memory": "512Mi"}
    assert "ports" not in container
    secrets = [v["secret"] for v in worker["volumes"] if "secret" in v]
    assert len(secrets) == 1
    assert {item["key"] for item in secrets[0]["items"]} == {"database", "identities.json"}
    assert len(worker["topologySpreadConstraints"]) == 2

    role_docs = [d for d in docs if d["metadata"]["name"] == "gw-analytics-scheduler"]
    assert one(role_docs, "Deployment")["spec"]["replicas"] == 2
    assert one(role_docs, "PodDisruptionBudget")["spec"]["maxUnavailable"] == 1
    assert one(role_docs, "ServiceAccount")["metadata"]["namespace"] == "spark-gateway"
    role = one(role_docs, "Role")
    assert role["metadata"]["namespace"] == "spark-batch"
    assert role["rules"] == [
        {"apiGroups": [""], "resources": ["pods"], "verbs": ["create", "get", "delete"]},
        {"apiGroups": [""], "resources": ["services"], "verbs": ["create"]},
    ]
    binding = one(role_docs, "RoleBinding")
    assert binding["metadata"]["namespace"] == "spark-batch"
    assert binding["roleRef"]["name"] == "gw-analytics-scheduler"
    assert binding["subjects"] == [
        {"kind": "ServiceAccount", "name": "gw-analytics-scheduler", "namespace": "spark-gateway"}
    ]
    assert not any(d["kind"].startswith("Cluster") for d in role_docs)


@pytest.mark.parametrize(
    ("args", "message"),
    [
        (["--set", "scheduler.enabled=true"], "scheduler.policy.templates is required"),
        (["--set-string", "scheduler.enabled=false"], "must be a boolean"),
        ([*settings(), "--set", "scheduler.namespace=spark"], "must be separate"),
        ([*settings(), "--set", "scheduler.namespace=spark-gateway"], "must be separate"),
        ([*settings(), "--set", "scheduler.replicas=0"], "positive integer"),
        ([*settings(), "--set", "scheduler.policy.templates.daily.profile=other"], "Unknown profile"),
        (settings(namespace="other"), "controlled by the chart"),
        (settings(service_account="other"), "controlled by the chart"),
        (settings(max_runtime=None), "require max_runtime"),
    ],
)
def test_invalid_scheduler_settings_are_rejected(args, message):
    result = subprocess.run([*HELM, *args], text=True, capture_output=True)
    assert result.returncode and message in result.stderr
