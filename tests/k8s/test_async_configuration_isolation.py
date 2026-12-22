from __future__ import annotations

import asyncio
import json

import pytest
from kubernetes_asyncio import client as k8s
from spark_on_k8s.k8s import async_client


@pytest.mark.parametrize("from_environment", [False, True])
def test_async_contexts_leave_open_clients_and_process_defaults_unchanged(
    monkeypatch, tmp_path, from_environment
):
    kubeconfig = tmp_path / "config"
    names = ("first", "second")
    kubeconfig.write_text(
        json.dumps(
            {
                "clusters": [
                    {"name": name, "cluster": {"server": f"https://{name}.example"}} for name in names
                ],
                "contexts": [{"name": name, "context": {"cluster": name, "user": "test"}} for name in names],
                "users": [{"name": "test", "user": {}}],
                "current-context": "first",
            }
        )
    )
    default = k8s.Configuration(host="https://default.example")
    monkeypatch.setattr(k8s.Configuration, "_default", default)
    template = k8s.Configuration(host="https://template.example") if from_environment else None
    if template is not None:
        template.connection_pool_maxsize = 7
    monkeypatch.setattr(async_client.Configuration, "SPARK_ON_K8S_ASYNC_CLIENT_CONFIG", template)

    def manager(context):
        return async_client.KubernetesAsyncClientManager(
            config_file=str(kubeconfig), context=context, in_cluster=False
        )

    async def open_clients():
        async with manager("first").client() as first, manager("second").client() as second:
            assert first.configuration.host == "https://first.example"
            assert second.configuration.host == "https://second.example"
            assert k8s.Configuration.get_default_copy().host == "https://default.example"
            if template is not None:
                assert first.configuration.connection_pool_maxsize == 7
                assert template.host == "https://template.example"

    asyncio.run(open_clients())


def test_in_cluster_retry_starts_from_the_original_environment_template(monkeypatch):
    template = k8s.Configuration(host="https://template.example", api_key={"sample": "initial"})
    monkeypatch.setattr(async_client.Configuration, "SPARK_ON_K8S_ASYNC_CLIENT_CONFIG", template)
    # The API singleton passes the shared template explicitly and reuses the manager.
    manager = async_client.KubernetesAsyncClientManager(client_configuration=template, in_cluster=True)
    attempts = iter(["failure", "success"])

    def load_config(*, client_configuration):
        assert client_configuration.api_key == {"sample": "initial"}
        attempt = next(attempts)
        client_configuration.api_key["sample"] = attempt
        if attempt == "failure":
            raise OSError("incomplete in-cluster configuration")

    monkeypatch.setattr(async_client.config, "load_incluster_config", load_config)

    async def retry():
        with pytest.raises(OSError, match="incomplete"):
            await manager.create_client()
        async with manager.client() as client:
            assert client.configuration.api_key == {"sample": "success"}
        assert template.api_key == {"sample": "initial"}

    asyncio.run(retry())
