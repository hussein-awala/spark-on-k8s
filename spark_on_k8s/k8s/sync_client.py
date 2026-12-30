from __future__ import annotations

from contextlib import contextmanager
from copy import copy

from kubernetes import client as k8s, config

from spark_on_k8s.utils.configuration import Configuration
from spark_on_k8s.utils.types import NOTSET, ArgNotSet


def single_attempt_api(client: k8s.ApiClient) -> k8s.CoreV1Api:
    """Keep urllib3 retries from restarting a bounded request's timeout."""
    # A caller may share this client with concurrent operations. Copy only the
    # path to the pool defaults. urllib3 includes retries in its pool key, so
    # the shared cache keeps existing connections and retry policies separate.
    local = copy(client)
    local.rest_client = copy(client.rest_client)
    pool = copy(client.rest_client.pool_manager)
    pool.connection_pool_kw = {**pool.connection_pool_kw, "retries": 0}
    local.rest_client.pool_manager = pool
    return k8s.CoreV1Api(local)


class KubernetesClientManager:
    """Kubernetes client manager.

    Args:
        config_file (str, optional): Path to the Kubernetes configuration file. Defaults to None.
        context (str, optional): Kubernetes context. Defaults to None.
        client_configuration (k8s.Configuration, optional): Kubernetes client configuration.
            Defaults to None.
    """

    def __init__(
        self,
        config_file: str | ArgNotSet = NOTSET,
        context: str | ArgNotSet = NOTSET,
        client_configuration: k8s.Configuration | ArgNotSet = NOTSET,
        in_cluster: bool | ArgNotSet = NOTSET,
    ) -> None:
        self.config_file = (
            config_file if config_file is not NOTSET else Configuration.SPARK_ON_K8S_CONFIG_FILE
        )
        self.context = context if context is not NOTSET else Configuration.SPARK_ON_K8S_CONTEXT
        self.client_configuration = (
            client_configuration
            if client_configuration is not NOTSET
            else Configuration.SPARK_ON_K8S_CLIENT_CONFIG
        )
        self.in_cluster = in_cluster if in_cluster is not NOTSET else Configuration.SPARK_ON_K8S_IN_CLUSTER

    @contextmanager
    def client(self) -> k8s.ApiClient:
        """Create a Kubernetes client in a context manager.

        Examples:
            >>> from spark_on_k8s.k8s.sync_client import KubernetesClientManager
            >>> with KubernetesClientManager().client() as client:
            ...     api = k8s.CoreV1Api(client)
            ...     namespaces = [ns.metadata.name for ns in api.list_namespace().items]
            ...     print(namespaces)
            ['default', 'kube-node-lease', 'kube-public', 'kube-system', 'spark']

        Yields:
            k8s.ApiClient: Kubernetes client.
        """
        _client = None
        try:
            _client = self.create_client()
            yield _client
        finally:
            if _client:
                _client.close()

    def create_client(self) -> k8s.ApiClient:
        """Load the Kubernetes configuration and create a Kubernetes client.

        This method could be overridden to create a Kubernetes client in a different way without
        overriding the client method.

        Returns:
            k8s.ApiClient: Kubernetes client.
        """
        if not self.in_cluster:
            config.load_kube_config(
                config_file=self.config_file,
                context=self.context,
                client_configuration=self.client_configuration,
            )
        else:
            config.load_incluster_config(client_configuration=self.client_configuration)
        return k8s.ApiClient(configuration=self.client_configuration)
