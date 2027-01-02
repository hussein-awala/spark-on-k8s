"""Render the standalone gateway chart and check it against the installed gateway."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
import yaml
from spark_on_k8s_gateway.config import Settings

CHART = Path(__file__).resolve().parents[1]
HELM = ["helm", "template", "analytics", str(CHART), "--namespace", "spark-gateway"]


def render(*settings):
    result = subprocess.run([*HELM, *settings], capture_output=True, check=True, text=True)
    return list(yaml.safe_load_all(result.stdout))


def one(docs, kind):
    (doc,) = (doc for doc in docs if doc["kind"] == kind)
    return doc


def workloads(docs):
    return {
        doc["spec"]["template"]["metadata"]["labels"]["app.kubernetes.io/component"]: doc["spec"]["template"]
        for doc in docs
        if doc["kind"] in {"Deployment", "Job"}
    }


def test_default_config_loads_in_gateway_and_rolls_out_on_revision_change():
    docs = render()
    config = Settings.model_validate_json(one(docs, "ConfigMap")["data"]["config.json"])
    assert config.database_file == "/etc/gateway/secrets/database"
    assert config.identity_file == "/etc/gateway/secrets/identities.json"
    assert config.cert_file == "/etc/gateway/tls/tls.crt"
    assert config.key_file == "/etc/gateway/tls/tls.key"
    policy = config.policies()["analytics"]
    assert policy.revision == "1"
    assert policy.compute["namespace"] == "spark"
    assert policy.compute["service_account"] == "spark-driver"
    assert policy.compute["spark_conf"]["spark.driver.blockManager.port"] == "7078"
    changed = workloads(render("--set-string", "profiles.analytics.revision=2"))
    for name, template in workloads(docs).items():
        assert (
            template["metadata"]["annotations"]["checksum/config"]
            != changed[name]["metadata"]["annotations"]["checksum/config"]
        )


def test_private_service_targets_only_tls_servers_and_checks_https_health():
    docs = render()
    service = one(docs, "Service")["spec"]
    assert service["type"] == "ClusterIP"
    assert {port["targetPort"]: port["port"] for port in service["ports"]} == {"https": 8443, "grpcs": 15002}
    pods = workloads(docs)
    assert service["selector"] == pods["serve"]["metadata"]["labels"]
    container = pods["serve"]["spec"]["containers"][0]
    assert {port["name"]: port["containerPort"] for port in container["ports"]} == {
        "https": 8443,
        "grpcs": 15002,
    }
    for probe, path in (("livenessProbe", "/healthz"), ("readinessProbe", "/readyz")):
        assert container[probe]["httpGet"] == {"scheme": "HTTPS", "port": "https", "path": path}
    assert container["readinessProbe"]["failureThreshold"] == 1
    assert container["readinessProbe"]["periodSeconds"] == 2
    assert pods["serve"]["spec"]["terminationGracePeriodSeconds"] >= 45
    for deployment in (doc["spec"] for doc in docs if doc["kind"] == "Deployment"):
        assert deployment["strategy"]["rollingUpdate"] == {"maxUnavailable": 0, "maxSurge": 1}
        assert deployment["minReadySeconds"] >= 5


def test_only_controller_gets_kubernetes_access_and_only_server_gets_credentials_and_tls():
    docs = render("--set", "existingSecret=custom,tlsSecret=external-tls")
    assert all(doc["kind"] != "Secret" for doc in docs)
    pods = workloads(docs)
    assert set(pods) == {"controller", "serve", "migrate"}
    assert pods["migrate"]["spec"]["restartPolicy"] == "Never"
    for role, template in pods.items():
        spec = template["spec"]
        assert spec["automountServiceAccountToken"] is (role == "controller")
        assert spec["serviceAccountName"] == (
            "gw-analytics-controller" if role == "controller" else "gw-analytics"
        )
        assert spec["securityContext"]["runAsNonRoot"] is True
        (container,) = spec["containers"]
        assert container["command"] == ["spark-on-k8s-gateway"]
        assert container["args"] == [role, "--config", "/etc/gateway/config.json"]
        assert container["securityContext"]["readOnlyRootFilesystem"]
        assert container["securityContext"]["allowPrivilegeEscalation"] is False
        assert container["securityContext"]["capabilities"]["drop"] == ["ALL"]
        volumes = {volume["name"]: volume["secret"] for volume in spec["volumes"] if "secret" in volume}
        assert volumes["database"]["secretName"] == "custom"
        keys = [item["key"] for item in volumes["database"]["items"]]
        if role == "serve":
            assert keys == ["database", "identities.json"]
            assert volumes["tls"]["secretName"] == "external-tls"
            assert {item["key"] for item in volumes["tls"]["items"]} == {"tls.crt", "tls.key"}
        else:
            assert keys == ["database"]
            assert "tls" not in volumes
        if role != "migrate":
            (check,) = spec["initContainers"]
            assert check["args"] == ["check", "--config", "/etc/gateway/config.json"]
            mounts = {mount["name"]: mount for mount in check["volumeMounts"]}
            assert mounts["database"]["subPath"] == "database"
            assert "tls" not in mounts


def test_compute_permissions_and_ingress_are_namespace_scoped():
    docs = render("--set", "spark.namespace=isolated,spark.apiServerCIDRs[0]=192.0.2.5/32")
    for kind in ("RoleBinding", "ClusterRoleBinding"):
        assert one(docs, kind)["subjects"] == [
            {"kind": "ServiceAccount", "namespace": "spark-gateway", "name": "gw-analytics-controller"}
        ]
    for kind in ("Role", "RoleBinding", "NetworkPolicy"):
        assert one(docs, kind)["metadata"]["namespace"] == "isolated"
    assert one(docs, "ClusterRole")["rules"] == [
        {"apiGroups": [""], "resources": ["namespaces"], "resourceNames": ["isolated"], "verbs": ["get"]}
    ]
    grants = {name: rule["verbs"] for rule in one(docs, "Role")["rules"] for name in rule["resources"]}
    assert grants == {
        "pods": ["get", "list", "create", "delete"],
        "services": ["get", "list", "create", "delete"],
        "pods/proxy": ["get"],
        "configmaps": ["list"],
        "endpointslices": ["list"],
    }
    policy = one(docs, "NetworkPolicy")["spec"]
    assert policy["podSelector"]["matchLabels"] == {
        "spark-on-k8s.io/connect-server": "true",
        "spark-role": "driver",
    }
    connect, executors, ui = policy["ingress"]
    assert connect["ports"] == [{"protocol": "TCP", "port": 15002}]
    (peer,) = connect["from"]
    assert peer["namespaceSelector"]["matchLabels"] == {"kubernetes.io/metadata.name": "spark-gateway"}
    assert peer["podSelector"]["matchLabels"]["app.kubernetes.io/instance"] == "analytics"
    assert peer["podSelector"]["matchExpressions"] == [
        {"key": "app.kubernetes.io/component", "operator": "In", "values": ["serve", "controller"]}
    ]
    assert executors["from"] == [{"podSelector": {"matchLabels": {"spark-role": "executor"}}}]
    assert [port["port"] for port in executors["ports"]] == [7077, 7078]
    assert ui == {
        "from": [{"ipBlock": {"cidr": "192.0.2.5/32"}}],
        "ports": [{"protocol": "TCP", "port": 4040}],
    }


def test_executor_template_permissions_are_conditional():
    docs = render("--set", "profiles.analytics.compute.executor_tolerations[0].operator=Exists")
    (rule,) = (rule for rule in one(docs, "Role")["rules"] if rule["resources"] == ["configmaps"])
    assert rule["verbs"] == ["list", "create", "patch", "delete"]


@pytest.mark.parametrize(
    ("setting", "message"),
    [
        ("spark.namespace=spark-gateway", "must be separate"),
        ("profiles.analytics.compute.namespace=other", "controlled by the chart"),
        ("profiles.analytics.compute.service_account=other", "controlled by the chart"),
        ("profiles.analytics.compute.port=4567", "controlled by the chart"),
        (r"profiles.analytics.compute.spark_conf.spark\.driver\.blockManager\.port=9000", "NetworkPolicy"),
    ],
)
def test_chart_rejects_namespace_and_port_overrides(setting, message):
    result = subprocess.run([*HELM, "--set", setting], capture_output=True, text=True)
    assert result.returncode != 0 and message in result.stderr


@pytest.mark.parametrize(("servers", "controllers"), [(1, 1), (2, 1), (3, 2)])
def test_spread_and_disruption_budgets_are_scoped_to_each_role(servers, controllers):
    docs = render("--set", f"serve.replicas={servers},controller.replicas={controllers}")
    pods = workloads(docs)
    budgets = [doc["spec"] for doc in docs if doc["kind"] == "PodDisruptionBudget"]
    assert len(budgets) == sum(n > 1 for n in (servers, controllers))
    assert "topologySpreadConstraints" not in pods["migrate"]["spec"]
    for role, replicas in (("serve", servers), ("controller", controllers)):
        labels = pods[role]["metadata"]["labels"]
        constraints = pods[role]["spec"]["topologySpreadConstraints"]
        assert {rule["topologyKey"] for rule in constraints} == {
            "kubernetes.io/hostname",
            "topology.kubernetes.io/zone",
        }
        for rule in constraints:
            assert rule["whenUnsatisfiable"] == "ScheduleAnyway"
            assert rule["labelSelector"]["matchLabels"] == labels and rule["maxSkew"] == 1
        assert ({"maxUnavailable": 1, "selector": {"matchLabels": labels}} in budgets) is (replicas > 1)


def test_capacity_overlay_sets_bounded_reclamation_and_parallel_controllers():
    docs = render("-f", str(CHART / "capacity-values.yaml"))
    policy = Settings.model_validate_json(one(docs, "ConfigMap")["data"]["config.json"]).policies()[
        "analytics"
    ]
    assert policy.reclaim_idle_seconds == 60 < policy.idle_seconds
    for role, expected in (("serve", 2), ("controller", 3)):
        [deployment] = [
            d for d in docs if d["kind"] == "Deployment" and d["metadata"]["name"].endswith("-" + role)
        ]
        assert deployment["spec"]["replicas"] == expected
        assert deployment["spec"]["strategy"]["rollingUpdate"] == {"maxUnavailable": 0, "maxSurge": 1}
