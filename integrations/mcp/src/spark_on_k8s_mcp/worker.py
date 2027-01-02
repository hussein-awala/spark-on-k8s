"""Private live reader. The parent supplies only an integer slot index after startup."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

POD_LIMIT = 10


def _regular(path: Path):
    if path.is_symlink() or not path.is_file():
        raise ValueError("Expected a regular file")


def _named(items, name, key):
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Expected an explicit name")
    (selected,) = [item[key] for item in items if item["name"] == name]
    return selected


def _configuration(path: Path, context: str, certs: str):
    import yaml
    from kubernetes import client, config

    _regular(path)
    with path.open("rb") as stream:
        raw = stream.read(1024 * 1024 + 1)
    if len(raw) > 1024 * 1024:
        raise ValueError("Oversized kubeconfig")

    class StaticLoader(yaml.SafeLoader):
        def compose_node(self, parent, index):
            if self.check_event(yaml.AliasEvent):
                raise ValueError("Kubeconfig aliases are unsupported")
            return super().compose_node(parent, index)

        def construct_mapping(self, node, deep=False):
            if not isinstance(node, yaml.MappingNode):
                raise ValueError("Invalid kubeconfig mapping")
            result = {}
            for key_node, value_node in node.value:
                key = self.construct_object(key_node, deep=deep)
                if not isinstance(key, str) or key in result:
                    raise ValueError("Kubeconfig keys must be unique strings")
                result[key] = self.construct_object(value_node, deep=deep)
            return result

    doc = yaml.load(raw, Loader=StaticLoader)
    selected = _named(doc["contexts"], context, "context")
    cluster = _named(doc["clusters"], selected["cluster"], "cluster")
    user = _named(doc["users"], selected["user"], "user")
    # Pass only static, embedded material to the loader. No exec/auth-provider,
    # credential file, proxy or fallback to an ambient context.
    if set(user) not in ({"token"}, {"client-certificate-data", "client-key-data"}) or not all(
        isinstance(value, str) and value.strip() for value in user.values()
    ):
        raise ValueError("Expected static credentials")
    if set(cluster) - {"server", "certificate-authority-data", "tls-server-name", "insecure-skip-tls-verify"}:
        raise ValueError("Unsupported cluster settings")
    server = cluster["server"]
    endpoint = urlsplit(server)
    # urlsplit folds the scheme to lowercase, but the Kubernetes loader only
    # attaches TLS material to a literal lowercase https URL.
    if (
        not endpoint.hostname
        or endpoint.port == 0
        or endpoint.username is not None
        or endpoint.netloc.endswith(":")
        or endpoint.path not in {"", "/"}
        or endpoint.geturl() != server
        or endpoint.query
        or endpoint.fragment
        or "\\" in server
        or any(c.isspace() or not c.isprintable() for c in server)
        or cluster.get("insecure-skip-tls-verify", False) is not False
    ):
        raise ValueError("Expected a canonical API origin")
    if endpoint.scheme != "https" and not (
        endpoint.scheme == "http"
        and endpoint.hostname in {"127.0.0.1", "::1"}
        and "token" in user
        and set(cluster) == {"server"}
    ):
        raise ValueError("Expected HTTPS or a token-only loopback test")
    configuration = client.Configuration()
    config.load_kube_config_from_dict(
        doc, context=context, client_configuration=configuration, persist_config=False, temp_file_path=certs
    )
    if "token" in user:
        if configuration.api_key.get("BearerToken") != "Bearer " + user["token"]:
            raise ValueError("Missing selected token")
    elif not configuration.cert_file or not configuration.key_file:
        raise ValueError("Missing client certificate or key")
    if "certificate-authority-data" in cluster and not configuration.ssl_ca_cert:
        raise ValueError("Missing cluster CA")
    # The Kubernetes client inherits proxy variables independently of kubeconfig.
    configuration.proxy = configuration.no_proxy = configuration.proxy_headers = None
    return configuration


def setup(certs: str, kubeconfig: Path, context: str, namespace: str, receipts: list[Path]):
    from kubernetes import client
    from spark_on_k8s.client import SparkOnK8S
    from spark_on_k8s.k8s.sync_client import KubernetesClientManager
    from spark_on_k8s.utils.run import RunHandle, valid_driver_uid

    from spark_on_k8s_mcp.live import MAX_RECEIPTS

    if not hasattr(SparkOnK8S, "inspect_run") or not 1 <= len(receipts) <= MAX_RECEIPTS:
        raise ValueError("Live inspection unavailable")
    runs = []
    for path in receipts:
        _regular(path)
        run = RunHandle.from_receipt(path)
        if run.namespace != namespace or not valid_driver_uid(run.driver_uid):
            raise ValueError("Invalid run binding")
        runs.append(run)
    if len({run.driver_uid for run in runs}) != len(runs):
        raise ValueError("Duplicate run")

    drivers = {run.driver_pod for run in runs}

    class ReadOnlyClient(client.ApiClient):
        # One driver GET, one executor list and at most one event list per Pod.
        remaining = POD_LIMIT + 3

        def call_api(self, resource_path, method, path_params=None, *args, **kwargs):
            if (
                method != "GET"
                or kwargs.get("_host") is not None
                or not self.remaining
                or not path_params
                or path_params.get("namespace") != namespace
                or resource_path
                not in {
                    "/api/v1/namespaces/{namespace}/pods/{name}",
                    "/api/v1/namespaces/{namespace}/pods",
                    "/api/v1/namespaces/{namespace}/events",
                }
                or (resource_path.endswith("/{name}") and path_params.get("name") not in drivers)
            ):
                raise RuntimeError("Read outside the approved scope")
            self.remaining -= 1
            return super().call_api(resource_path, method, path_params, *args, **kwargs)

    class PinnedManager(KubernetesClientManager):
        def create_client(self):
            # Never reload the kubeconfig or follow a changed context between calls.
            return ReadOnlyClient(configuration=self.client_configuration)

    manager = PinnedManager(
        config_file=str(kubeconfig),
        context=context,
        client_configuration=_configuration(kubeconfig, context, certs),
        in_cluster=False,
    )
    return SparkOnK8S(k8s_client_manager=manager), runs


def observe(spark, run):
    from kubernetes.client import ApiException
    from spark_on_k8s.utils.run import is_transport_timeout
    from spark_on_k8s.utils.spark_app_status import DriverIdentityMismatch

    from spark_on_k8s_mcp.live import failure
    from spark_on_k8s_mcp.reports import Incident

    try:
        report = spark.inspect_run(run, timeout=8, pod_limit=POD_LIMIT, event_limit=20)
        return Incident.model_validate(report)
    except DriverIdentityMismatch:
        return failure("identity_mismatch")
    except ApiException as error:
        return failure("not_found" if error.status == 404 else "api_error")
    except Exception as error:
        if isinstance(error, TimeoutError) or is_transport_timeout(error):
            return failure("timeout")
        return failure("operation_error")


def main():
    # Keep only this private descriptor for replies. SDK and native library
    # diagnostics on either standard output stream go to the null device.
    with os.fdopen(os.dup(1), "wb") as replies:
        os.dup2(2, 1)
        certs, kubeconfig, context, namespace, *paths = sys.argv[1:]
        spark, runs = setup(certs, Path(kubeconfig), context, namespace, list(map(Path, paths)))
        replies.write(b"ready\n")
        replies.flush()
        for line in sys.stdin.buffer:
            index = int(line)
            if not 0 <= index < len(runs):
                raise ValueError("Invalid slot")
            result = observe(spark, runs[index])
            replies.write(result.model_dump_json().encode() + b"\n")
            replies.flush()


if __name__ == "__main__":
    main()
