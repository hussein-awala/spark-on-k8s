"""Flight SQL is optional, pinned to one service and isolated from driver and database access."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
import yaml

CHART = Path(__file__).resolve().parents[1]
HELM = ["helm", "template", "analytics", str(CHART), "--namespace", "spark-gateway"]
ENABLED = (
    "flight.enabled=true,flight.tlsSecret=flight-tls,flight.identitySecret=flight-ids,"
    "flight.gatewayCAConfigMap=gateway-ca,flight.clientNamespace=dbt"
)
NAME = "gw-analytics-flight"


def render(*settings):
    result = subprocess.run([*HELM, *settings], capture_output=True, check=True, text=True)
    return list(yaml.safe_load_all(result.stdout))


def test_disabled_by_default():
    assert not any(doc["metadata"]["name"] == NAME for doc in render())


def test_fixed_private_listener_with_no_cluster_or_db_credentials():
    docs = render("--set", ENABLED + ",flight.capacity=4,flight.querySeconds=75,flight.ticketSeconds=12")
    resources = {doc["kind"]: doc for doc in docs if doc["metadata"]["name"] == NAME}
    assert set(resources) == {"Service", "Deployment", "NetworkPolicy"}
    assert all(r["metadata"]["namespace"] == "spark-gateway" for r in resources.values())
    deploy = resources["Deployment"]["spec"]
    assert deploy["replicas"] == 1 and deploy["strategy"] == {"type": "Recreate"}
    labels = deploy["template"]["metadata"]["labels"]
    assert deploy["selector"]["matchLabels"] == labels
    pod = deploy["template"]["spec"]
    assert pod["serviceAccountName"] == "gw-analytics"
    assert pod["automountServiceAccountToken"] is False
    assert "initContainers" not in pod and "database" not in str(pod)
    assert pod["securityContext"]["runAsNonRoot"] is True
    secrets = {
        v["secret"]["secretName"]: [item["key"] for item in v["secret"]["items"]]
        for v in pod["volumes"]
        if "secret" in v
    }
    assert secrets == {"flight-ids": ["identities.json"], "flight-tls": ["tls.crt", "tls.key"]}
    volumes = {v["name"]: v for v in pod["volumes"]}
    assert volumes["upstream"]["configMap"] == {
        "name": "gateway-ca",
        "items": [{"key": "ca.crt", "path": "ca.crt"}],
    }
    (container,) = pod["containers"]
    assert container["command"] == ["python", "-m", "spark_on_k8s_gateway.flight"]
    assert container["securityContext"]["readOnlyRootFilesystem"]
    assert all(m.get("readOnly") or m["name"] == "tmp" for m in container["volumeMounts"])
    args = dict(zip(container["args"][::2], container["args"][1::2], strict=True))
    assert args == {
        "--config": "/etc/gateway/config.json",
        "--host": "0.0.0.0",
        "--port": "31337",
        "--gateway": "gw-analytics.spark-gateway.svc:15002",
        "--gateway-ca": "/etc/flight/upstream/ca.crt",
        "--capacity": "4",
        "--ticket-seconds": "12",
        "--query-seconds": "75",
    }
    assert container["readinessProbe"]["exec"]["command"] == [
        "python",
        "-m",
        "spark_on_k8s_gateway.flight_probe",
        "gw-analytics-flight.spark-gateway.svc",
        "gw-analytics.spark-gateway.svc",
    ]
    service = resources["Service"]["spec"]
    assert service["type"] == "ClusterIP" and service["selector"] == labels
    assert service["ports"] == [{"name": "flight-grpcs", "port": 31337, "targetPort": "flight-grpcs"}]
    assert container["ports"] == [{"name": "flight-grpcs", "containerPort": 31337}]


def test_ingress_needs_both_labels_and_egress_targets_only_dns_and_this_gateway():
    docs = render("--set", ENABLED)
    (policy,) = (
        doc["spec"] for doc in docs if doc["kind"] == "NetworkPolicy" and doc["metadata"]["name"] == NAME
    )
    services = {d["metadata"]["name"]: d["spec"]["selector"] for d in docs if d["kind"] == "Service"}
    assert policy["podSelector"]["matchLabels"] == services[NAME]
    assert set(policy["policyTypes"]) == {"Ingress", "Egress"}
    (ingress,) = policy["ingress"]
    assert ingress["ports"] == [{"protocol": "TCP", "port": 31337}]
    (client,) = ingress["from"]
    assert client["namespaceSelector"]["matchLabels"] == {"kubernetes.io/metadata.name": "dbt"}
    assert client["podSelector"]["matchLabels"] == {"spark-on-k8s.io/flight-client": "analytics"}
    gateway, dns = policy["egress"]
    assert gateway["to"] == [{"podSelector": {"matchLabels": services["gw-analytics"]}}]
    assert gateway["ports"] == [{"protocol": "TCP", "port": 15002}]
    (nameserver,) = dns["to"]
    assert nameserver["namespaceSelector"]["matchLabels"] == {"kubernetes.io/metadata.name": "kube-system"}
    assert nameserver["podSelector"]["matchLabels"] == {"k8s-app": "kube-dns"}
    assert {(p["protocol"], p["port"]) for p in dns["ports"]} == {("TCP", 53), ("UDP", 53)}


@pytest.mark.parametrize(
    ("setting", "message"),
    [
        ("tlsSecret=", "flight.tlsSecret is required"),
        ("identitySecret=", "flight.identitySecret is required"),
        ("identitySecret=gateway-credentials", "separate workload"),
        ("tlsSecret=gateway-tls", "separate workload"),
        ("gatewayCAConfigMap=", "flight.gatewayCAConfigMap is required"),
        ("clientNamespace=", "flight.clientNamespace is required"),
        ("replicas=2", "one replica"),
        ("gateway=unrelated", "fixed upstream"),
        ("capacity=0", "flight.capacity must"),
        ("querySeconds=3601", "flight.querySeconds must"),
        ("ticketSeconds=121", "flight.ticketSeconds must"),
    ],
)
def test_unsafe_configuration_rejected(setting, message):
    result = subprocess.run(
        [*HELM, "--set", ENABLED, "--set", "flight." + setting], capture_output=True, text=True
    )
    assert result.returncode != 0 and message in result.stderr
