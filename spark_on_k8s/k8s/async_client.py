from __future__ import annotations

from contextlib import asynccontextmanager
from copy import deepcopy

from kubernetes_asyncio import client as k8s, config

from spark_on_k8s.utils.configuration import Configuration
from spark_on_k8s.utils.types import NOTSET, ArgNotSet


class KubernetesAsyncClientManager:
    """Kubernetes async client manager.

    Args:
        config_file (str, optional): Path to the Kubernetes configuration file. Defaults to None.
        context (str, optional): Kubernetes context. Defaults to None.
        client_configuration (k8s.Configuration, optional): Kubernetes client configuration.
            Defaults to None.
        in_cluster (bool, optional): Whether to load the in-cluster config. Defaults to False.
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
            else Configuration.SPARK_ON_K8S_ASYNC_CLIENT_CONFIG
        )
        self.in_cluster = in_cluster if in_cluster is not NOTSET else Configuration.SPARK_ON_K8S_IN_CLUSTER

    @asynccontextmanager
    async def client(self) -> k8s.ApiClient:
        """Create a Kubernetes client in a context manager.

        Examples:
            >>> import asyncio
            >>> from spark_on_k8s.k8s.async_client import KubernetesAsyncClientManager
            >>> async def get_namespaces():
            >>>     async with KubernetesAsyncClientManager().client() as async_client:
            ...         api = k8s.CoreV1Api(async_client)
            ...         namespaces = [ns.metadata.name for ns in await api.list_namespace().items]
            ...         print(namespaces)
            >>> asyncio.run(get_namespaces())
            ['default', 'kube-node-lease', 'kube-public', 'kube-system', 'spark']

        Yields:
            k8s.ApiClient: Kubernetes client.
        """
        import asyncio

        async_client = await self.create_client()
        failure = None
        try:
            yield async_client
        except BaseException as error:
            failure = error

        # A disconnect can cancel the caller during close, even after a clean log EOF.
        closing = asyncio.gather(async_client.close(), return_exceptions=True)
        while not closing.done():
            try:
                await asyncio.shield(closing)
            except asyncio.CancelledError as cancelled:
                if failure is None:
                    failure = cancelled
        [cleanup_error] = closing.result()
        if isinstance(cleanup_error, BaseException):
            if failure is None:
                raise cleanup_error
            failure.add_note(f"Kubernetes client cleanup also failed ({type(cleanup_error).__name__})")
        if failure is not None:
            raise failure

    async def create_client(self) -> k8s.ApiClient:
        """Load the Kubernetes configuration and create a Kubernetes client.

        This method could be overridden to create a Kubernetes client in a different way without
        overriding the client method.

        Returns:
            k8s.ApiClient: Kubernetes client.
        """
        # Both loaders mutate their input, or the process default when given None.
        # Preserve explicitly supplied client objects and isolate shared defaults per client.
        configuration = self.client_configuration
        if configuration is None:
            configuration = k8s.Configuration()
        elif configuration is Configuration.SPARK_ON_K8S_ASYNC_CLIENT_CONFIG:
            configuration = deepcopy(configuration)

        if not self.in_cluster:
            await config.load_kube_config(
                config_file=self.config_file,
                context=self.context,
                client_configuration=configuration,
            )
        else:
            config.load_incluster_config(client_configuration=configuration)
        return k8s.ApiClient(configuration=configuration)
