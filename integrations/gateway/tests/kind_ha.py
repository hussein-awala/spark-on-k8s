"""Install and disrupt the gateway chart in a fresh disposable single-worker kind cluster."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import subprocess
import tempfile
import time
from contextlib import ExitStack, suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NODE = "kindest/node:v1.35.8@sha256:07b2536e30b803ed61d1677a79df6115f798ce64c80f9e22f6ed45afd09323c0"
SPARK = (
    "apache/spark:4.3.0-scala2.13-java21-python3-ubuntu@sha256:"
    "3dedc5c8665a6f472e2f0a3a828207a79a30785090ef325d3af219cb90a73d63"
)
POSTGRES = "postgres:17.12-bookworm@sha256:b05ed042e6779f57c6a9b67eb475035c254a7ac8b6dfb1280491aa5bd83da3b8"
DEPLOYMENTS = ("deployment/gw-ha-serve", "deployment/gw-ha-controller")


def run(*cmd, data=None, timeout=360, private=False):
    return subprocess.run(
        cmd,
        input=data,
        check=True,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE if private else None,
        timeout=timeout,
    ).stdout.strip()


def load(node, image, platform):
    # Stream one platform into the private node, avoiding a multi-GB host tar file.
    with subprocess.Popen(
        ["docker", "image", "save", "--platform", platform, image], stdout=subprocess.PIPE
    ) as source:
        try:
            subprocess.run(
                ["docker", "exec", "-i", node, "ctr", "-n", "k8s.io", "images", "import", "-"],
                stdin=source.stdout,
                check=True,
                timeout=360,
                stdout=subprocess.DEVNULL,
            )
            assert source.wait(timeout=30) == 0
        finally:
            if source.poll() is None:
                source.kill()


class Cluster:
    def __init__(self, path):
        self.path = path
        self.name = "gateway-ha-" + secrets.token_hex(8)
        self.context = "kind-" + self.name
        self.config = path / "kubeconfig"
        self.image = self.name + ":test"
        self.spark = self.name + "-spark:test"
        self.postgres = self.name + "-postgres:test"
        self.password = secrets.token_hex(24)
        self.tokens = {key: secrets.token_hex(32) for key in ("old", "new", "operator")}

    def kube(self, *args, namespace="gateway", **kwargs):
        return run(
            "kubectl",
            "--kubeconfig",
            self.config,
            "--context",
            self.context,
            "-n",
            namespace,
            *args,
            **kwargs,
        )

    def start(self, cleanup):
        print(f"Creating disposable cluster {self.name}", flush=True)
        os.environ["KUBECONFIG"] = str(self.config)
        os.environ["KIND_EXPERIMENTAL_PROVIDER"] = "docker"
        run("docker", "build", "--tag", self.image, ROOT, timeout=1200)
        cleanup.callback(run, "docker", "image", "rm", self.image)
        cluster = ["cluster", "--name", self.name, "--kubeconfig", self.config]
        cleanup.callback(run, "kind", "delete", *cluster)
        # A separate worker leaves room for a whole Spark driver core on small engines.
        config = {
            "kind": "Cluster",
            "apiVersion": "kind.x-k8s.io/v1alpha4",
            "nodes": [{"role": "control-plane"}, {"role": "worker"}],
        }
        run(
            "kind",
            "create",
            *cluster,
            "--image",
            NODE,
            "--wait",
            "120s",
            "--config",
            "-",
            data=json.dumps(config),
        )
        assert run("kubectl", "--kubeconfig", self.config, "config", "current-context") == self.context
        node = json.loads(self.kube("get", "node", self.name + "-control-plane", "-ojson"))
        self.node_ip = next(a["address"] for a in node["status"]["addresses"] if a["type"] == "InternalIP")
        platform = "linux/" + node["status"]["nodeInfo"]["architecture"]
        for image, tag in ((SPARK, self.spark), (POSTGRES, self.postgres)):
            run("docker", "pull", "--platform", platform, image, timeout=600)
            run("docker", "tag", image, tag)
            cleanup.callback(run, "docker", "image", "rm", tag)
        for tag in (self.image, self.spark, self.postgres):
            print(f"Loading {tag} into worker", flush=True)
            load(self.name + "-worker", tag, platform)
        for ns in ("gateway", "spark"):
            self.kube("create", "namespace", ns)
        self.kube("create", "serviceaccount", "spark-driver", namespace="spark")
        self.kube(
            "create",
            "role",
            "spark-driver",
            "--resource=pods,services,configmaps",
            "--verb=get,list,watch,create,delete,patch,update",
            namespace="spark",
        )
        self.kube(
            "create",
            "rolebinding",
            "spark-driver",
            "--role=spark-driver",
            "--serviceaccount=spark:spark-driver",
            namespace="spark",
        )

    def create(self, kind, name, *, replace=False, **fields):
        manifest = {"apiVersion": "v1", "kind": kind, "metadata": {"name": name}, **fields}
        self.kube(
            "replace" if replace else "create",
            "-f",
            "-",
            data=json.dumps(manifest),
            private=kind == "Secret",
        )

    def credentials(self, *active, replace=False):
        expires = (datetime.now(UTC) + timedelta(hours=2)).isoformat()
        records = [
            {"name": "analyst", "profile": "analytics", "token": self.tokens[key], "expires_at": expires}
            for key in active
        ]
        records.append(
            {"name": "ops", "operator": True, "token": self.tokens["operator"], "expires_at": expires}
        )
        self.create(
            "Secret",
            "gateway-credentials",
            replace=replace,
            stringData={
                "database": f"host=postgres user=postgres password={self.password} dbname=postgres",
                "identities.json": json.dumps({"identities": records}),
            },
        )

    def dependencies(self):
        key, crt = self.path / "key", self.path / "crt"
        run(
            "openssl",
            "req",
            "-x509",
            "-nodes",
            "-newkey",
            "rsa:2048",
            "-days",
            "1",
            "-subj",
            "/CN=gw-ha.gateway.svc",
            "-addext",
            "subjectAltName=DNS:gw-ha.gateway.svc",
            "-keyout",
            key,
            "-out",
            crt,
            private=True,
        )
        self.credentials("old")
        self.create(
            "Secret", "gateway-tls", stringData={"tls.crt": crt.read_text(), "tls.key": key.read_text()}
        )
        self.create("Secret", "postgres", stringData={"POSTGRES_PASSWORD": self.password})
        self.create("Secret", "client", stringData={"ca.pem": crt.read_text(), **self.tokens})
        postgres = {
            "name": "postgres",
            "image": self.postgres,
            "imagePullPolicy": "Never",
            "envFrom": [{"secretRef": {"name": "postgres"}}],
            "readinessProbe": {"exec": {"command": ["pg_isready", "-h", "127.0.0.1", "-U", "postgres"]}},
        }
        self.create("Pod", "postgres", spec={"automountServiceAccountToken": False, "containers": [postgres]})
        self.kube("label", "pod/postgres", "app=postgres")
        self.kube("expose", "pod/postgres", "--port=5432", "--target-port=5432")
        client = {
            "name": "client",
            "image": self.image,
            "imagePullPolicy": "Never",
            "command": ["python", "-c", "import time; time.sleep(3600)"],
            "env": [{"name": "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH", "value": "/client/ca.pem"}],
            "volumeMounts": [{"name": "client", "mountPath": "/client", "readOnly": True}],
        }
        self.create(
            "Pod",
            "client",
            spec={
                "automountServiceAccountToken": False,
                "containers": [client],
                "volumes": [{"name": "client", "secret": {"secretName": "client"}}],
            },
        )
        self.kube("wait", "--for=condition=Ready", "pod/postgres", "pod/client", "--timeout=120s")

    def install(self):
        values = {
            "image": self.image,
            "imagePullPolicy": "Never",
            "serve": {"replicas": 2, "resources": {"requests": {"cpu": "25m"}}},
            "controller": {"replicas": 2, "resources": {"requests": {"cpu": "25m"}}},
            "spark": {"apiServerCIDRs": [self.node_ip + "/32"]},
            "profiles": {
                "analytics": {
                    "max_drivers": 1,
                    "lease_seconds": 600,
                    "startup_seconds": 200,
                    "compute": {
                        "image": self.spark,
                        "image_pull_policy": "Never",
                        "driver_resources": {"cpu": 1, "memory": 768, "memory_overhead": 512},
                        "executor_resources": {"cpu": 1, "memory": 512, "memory_overhead": 384},
                        "executor_instances": {"initial": 1},
                        "spark_conf": {
                            "spark.sql.shuffle.partitions": "2",
                            "spark.default.parallelism": "2",
                            "spark.kubernetes.executor.request.cores": "0.25",
                        },
                    },
                }
            },
        }
        run(
            "helm",
            "install",
            "ha",
            ROOT / "chart",
            "--kubeconfig",
            self.config,
            "--kube-context",
            self.context,
            "-n",
            "gateway",
            "--values",
            "-",
            "--wait",
            "--wait-for-jobs",
            "--timeout",
            "5m",
            data=json.dumps(values),
        )

    def ready(self, replicas):
        for deployment in DEPLOYMENTS:
            self.kube("rollout", "status", deployment, "--timeout=180s")
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            groups = {}
            for role in ("serve", "controller"):
                selector = "app.kubernetes.io/component=" + role
                pods = json.loads(self.kube("get", "pods", "-l", selector, "-ojson"))["items"]
                groups[role] = {pod["metadata"]["uid"]: pod["status"].get("podIP") for pod in pods}
            slices = json.loads(
                self.kube("get", "endpointslices", "-l", "kubernetes.io/service-name=gw-ha", "-ojson")
            )
            serving = {
                ep["targetRef"]["uid"]
                for item in slices["items"]
                for ep in item["endpoints"]
                if ep["conditions"]["ready"]
            }
            if serving == groups["serve"].keys() and all(len(g) == replicas for g in groups.values()):
                return groups
            time.sleep(1)
        raise TimeoutError("Replica or Service endpoint count did not converge")

    def client(self, step, *args):
        source = Path(__file__).with_name("kind_ha_client.py").read_text()
        print(f"Running {step} through the installed gateway", flush=True)
        return self.kube("exec", "-i", "client", "--", "python", "-I", "-", step, *args, data=source)

    def exercise(self):
        before = self.ready(2)
        resources = "pods,services,endpointslices,configmaps"

        def compute_objects():
            return set(self.kube("get", resources, "-oname", namespace="spark").splitlines())

        # Ignore the namespace's default CA, but catch leaked executor templates.
        baseline = compute_objects()
        self.client("acquire")
        (driver,) = json.loads(
            self.kube("get", "pods", "-l", "spark-role=driver", "-ojson", namespace="spark")
        )["items"]
        for stage, active in (("overlap", ("old", "new")), ("revoked", ("new",))):
            self.credentials(*active, replace=True)
            self.kube(
                "annotate",
                "pods",
                "-l",
                "app.kubernetes.io/component=serve",
                "ha-rotation=" + stage,
                "--overwrite",
            )
            self.client(stage, *before["serve"].values())
        assert before == self.ready(2)
        self.kube("scale", *DEPLOYMENTS, "--replicas=1")
        survivors = self.ready(1)
        for role, pods in before.items():
            assert survivors[role].keys() < pods.keys()
        self.client("query")
        self.kube("scale", *DEPLOYMENTS, "--replicas=2")
        self.ready(2)
        self.kube("rollout", "restart", *DEPLOYMENTS)
        after = self.ready(2)
        for role, pods in before.items():
            assert pods.keys().isdisjoint(after[role])
        self.client("query")
        evidence = json.loads(self.client("release"))
        assert evidence["driver_uid"] == driver["metadata"]["uid"]
        deadline = time.monotonic() + 60
        while leaked := compute_objects() - baseline:
            if time.monotonic() >= deadline:
                raise AssertionError(f"Leaked compute resources: {sorted(leaked)}")
            time.sleep(1)
        return evidence


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", required=True, type=Path)
    args = parser.parse_args()
    if not __debug__:
        parser.error("Tests require Python assertions")
    with tempfile.TemporaryDirectory() as path, ExitStack() as cleanup:
        cluster = Cluster(Path(path))
        cluster.start(cleanup)
        try:
            cluster.dependencies()
            print("Installing gateway chart", flush=True)
            cluster.install()
            evidence = cluster.exercise()
        except Exception:
            for namespace in ("gateway", "spark"):
                with suppress(subprocess.SubprocessError):
                    print(cluster.kube("get", "pods", namespace=namespace, timeout=10), flush=True)
            raise
    args.artifacts.mkdir(parents=True, exist_ok=True)
    evidence.update({"replicas": [2, 1, 2], "rotation": "verified", "cluster": "deleted"})
    (args.artifacts / "kind-ha.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print("HA exercise and disposable cluster cleanup passed")


if __name__ == "__main__":
    main()
