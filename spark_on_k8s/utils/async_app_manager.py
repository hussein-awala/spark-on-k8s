from __future__ import annotations

import asyncio
import json
import logging
import time

import aiohttp
from kubernetes_asyncio import client as k8s_async, watch
from kubernetes_asyncio.client import ApiException
from kubernetes_asyncio.stream import WsApiClient
from kubernetes_asyncio.stream.ws_client import ERROR_CHANNEL

from spark_on_k8s.k8s.async_client import KubernetesAsyncClientManager
from spark_on_k8s.utils.logging_mixin import LoggingMixin
from spark_on_k8s.utils.spark_app_status import (
    TRANSIENT_STATUS_READ_ATTEMPTS,
    SparkAppDeletedError,
    SparkAppStartupTimeoutError,
    SparkAppStatus,
    SparkAppTargetError,
    check_observed_driver,
    driver_container_name,
    driver_pod_selector,
    get_app_status,
    is_transient_status_code,
    require_driver_uid,
    select_driver_pod,
)


async def _check_kill_status(websocket: aiohttp.ClientWebSocketResponse) -> None:
    """Require the Kubernetes v4 exec status, which preloaded responses discard."""
    async for message in websocket:
        if message.type == aiohttp.WSMsgType.ERROR:
            break
        data = message.data
        if message.type != aiohttp.WSMsgType.BINARY or len(data) <= 1 or data[0] != ERROR_CHANNEL:
            continue
        try:
            status = json.loads(data[1:])
        except (ValueError, RecursionError):
            break
        if isinstance(status, dict) and status.get("status") == "Success":
            return
        if isinstance(status, dict) and status.get("status") == "Failure":
            raise RuntimeError("Kubernetes reported that the driver kill command failed")
        break
    raise RuntimeError("Kubernetes did not confirm the driver kill command")


class AsyncSparkAppManager(LoggingMixin):
    """Manage Spark apps on Kubernetes asynchronously.

    Args:
        k8s_client_manager (KubernetesClientManager, optional): Kubernetes client manager. Defaults to None.
        logger_name (str, optional): logger name. Defaults to "SparkAppManager".
    """

    def __init__(
        self,
        *,
        k8s_client_manager: KubernetesAsyncClientManager | None = None,
        logger_name: str | None = None,
    ):
        super().__init__(logger_name=logger_name or "SparkAppManager")
        self.k8s_client_manager = k8s_client_manager or KubernetesAsyncClientManager()

    async def app_status(
        self,
        *,
        namespace: str,
        pod_name: str | None = None,
        app_id: str | None = None,
        client: k8s_async.CoreV1Api | None = None,
        expected_driver_uid: str | None = None,
    ) -> SparkAppStatus:
        """Get app status asynchronously.

        Args:
            namespace (str): Namespace.
            pod_name (str): Pod name. Defaults to None.
            app_id (str): App ID. Defaults to None.
            expected_driver_uid: Reject a replacement before reading the driver phase.
            client (k8s.CoreV1Api, optional): Kubernetes client. Defaults to None.

        Returns:
            SparkAppStatus: App status.

        Raises:
            ValueError: If neither identifier is provided or the app ID matches multiple drivers.
            ApiException: If no matching pod exists (404), or the Kubernetes request fails.
        """

        async def _app_status(_client: k8s_async.CoreV1Api) -> SparkAppStatus:
            if pod_name is None and app_id is None:
                raise ValueError("Either pod_name or app_id must be specified")
            if pod_name is not None:
                _pod = await _client.read_namespaced_pod(
                    namespace=namespace,
                    name=pod_name,
                )
            else:
                pods = (
                    await _client.list_namespaced_pod(
                        namespace=namespace,
                        label_selector=driver_pod_selector(app_id),
                    )
                ).items
                if not pods:
                    raise ApiException(status=404, reason=f"No pods found for app {app_id}")
                _pod = select_driver_pod(pods, app_id)
            check_observed_driver(_pod, expected_driver_uid)
            return get_app_status(_pod)

        if client is None:
            async with self.k8s_client_manager.client() as client:
                api = k8s_async.CoreV1Api(client)
                return await _app_status(api)
        return await _app_status(client)

    async def wait_for_app(
        self,
        *,
        namespace: str,
        pod_name: str | None = None,
        app_id: str | None = None,
        poll_interval: float = 10,
        should_print: bool = False,
        startup_deadline: float | None = None,
        expected_driver_uid: str | None = None,
    ) -> SparkAppStatus | None:
        """Wait for a Spark app to finish asynchronously.

        Args:
            namespace (str): Namespace.
            pod_name (str): Pod name.
            app_id (str): App ID.
            expected_driver_uid: Require the original driver UID on every status read.
            poll_interval (float, optional): Poll interval in seconds. Defaults to 10.
            should_print (bool, optional): Whether to print logs instead of logging them.
            startup_deadline (float, optional): Absolute Unix timestamp after which a Pending
                driver times out. Defaults to None (no startup timeout). Running applications
                are not limited by this deadline.

        Returns:
            The final status.

        Raises:
            SparkAppDeletedError: The driver disappeared before a final status was observed.
        """
        termination_statuses = {SparkAppStatus.Succeeded, SparkAppStatus.Failed, SparkAppStatus.Unknown}
        target = f"Pod {pod_name}" if pod_name is not None else f"App {app_id}"
        async with self.k8s_client_manager.client() as client:
            api = k8s_async.CoreV1Api(client)
            failed_reads = 0
            while True:
                sleep_interval = poll_interval
                try:
                    status = await self.app_status(
                        namespace=namespace,
                        pod_name=pod_name,
                        app_id=app_id,
                        client=api,
                        expected_driver_uid=expected_driver_uid,
                    )
                except (ApiException, aiohttp.ClientError, TimeoutError) as e:
                    if isinstance(e, ApiException) and e.status == 404:
                        # Uncertain status is not absence: a vanished driver is not a completed one.
                        raise SparkAppDeletedError(
                            f"{target} was deleted, or does not exist, before a final status was observed; "
                            "its outcome is unknown"
                        ) from None
                    failed_reads += 1
                    transient = not isinstance(e, ApiException) or is_transient_status_code(e.status)
                    if not transient or failed_reads >= TRANSIENT_STATUS_READ_ATTEMPTS:
                        raise
                    detail = f"HTTP {e.status}" if isinstance(e, ApiException) else type(e).__name__
                    self.log(
                        msg=f"Could not read the status of {target} ({detail}), retry in {sleep_interval}s",
                        level=logging.WARNING,
                        should_print=should_print,
                    )
                    await asyncio.sleep(sleep_interval)
                    continue
                # SparkAppStartupTimeoutError is also a TimeoutError. Check the deadline outside read retries.
                failed_reads = 0
                if status in termination_statuses:
                    break
                if status == SparkAppStatus.Pending and startup_deadline is not None:
                    remaining = startup_deadline - time.time()
                    if remaining <= 0:
                        raise SparkAppStartupTimeoutError("App startup timeout")
                    sleep_interval = min(poll_interval, remaining)
                self.log(
                    msg=f"{target} status is {status}, sleep {sleep_interval}s",
                    level=logging.INFO,
                    should_print=should_print,
                )
                await asyncio.sleep(sleep_interval)
            self.log(
                msg=f"{target} finished with status {status.value}",
                level=logging.INFO,
                should_print=should_print,
            )
            return status

    async def logs_streamer(
        self,
        *,
        namespace: str,
        pod_name: str | None = None,
        app_id: str | None = None,
        tail_lines: int = -1,
        expected_driver_uid: str | None = None,
    ):
        """Stream logs from a Spark app asynchronously.

        Args:
            namespace (str): Namespace.
            pod_name (str): Pod name.
            app_id (str): App ID.
            tail_lines (int, optional): Number of lines to tail. Defaults to -1.
            expected_driver_uid: Verify this UID before opening the name-based log request.
        """
        if pod_name is None and app_id is None:
            raise ValueError("Either pod_name or app_id must be specified")
        if pod_name is None:
            async with self.k8s_client_manager.client() as client:
                api = k8s_async.CoreV1Api(client)
                pods = (
                    await api.list_namespaced_pod(
                        namespace=namespace,
                        label_selector=driver_pod_selector(app_id),
                    )
                ).items
                selected = select_driver_pod(pods, app_id)
                check_observed_driver(selected, expected_driver_uid)
                pod_name = selected.metadata.name
                # Even an unpinned link must not follow a replacement between LIST and GET.
                expected_driver_uid = getattr(selected.metadata, "uid", None)

        async with self.k8s_client_manager.client() as client:
            api = k8s_async.CoreV1Api(client)
            while True:
                pod = await api.read_namespaced_pod(
                    namespace=namespace,
                    name=pod_name,
                )
                check_observed_driver(pod, expected_driver_uid)
                if pod.status.phase != "Pending":
                    break
                if expected_driver_uid is None:
                    expected_driver_uid = getattr(getattr(pod, "metadata", None), "uid", None)
                await asyncio.sleep(5)

            async with watch.Watch() as watcher:
                log_streamer = watcher.stream(
                    api.read_namespaced_pod_log,
                    namespace=namespace,
                    name=pod_name,
                    container=driver_container_name(pod),
                    tail_lines=tail_lines if tail_lines > 0 else None,
                    follow=True,
                )
                async for line in log_streamer:
                    # Unlike the synchronous client, the asynchronous one returns a streamed response
                    # without checking its status: a rejected request must not be yielded as log text.
                    status = getattr(watcher.resp, "status", None)
                    if isinstance(status, int) and not 200 <= status <= 299:
                        error = ApiException(status=status, reason=watcher.resp.reason)
                        error.body = line
                        raise error
                    yield line

    async def kill_app(
        self,
        namespace: str,
        pod_name: str | None = None,
        app_id: str | None = None,
        *,
        expected_driver_uid: str | None = None,
    ):
        """Kill an app asynchronously.

        Args:
            namespace (str): Namespace.
            pod_name (str): Pod name.
            app_id (str): App ID.
            expected_driver_uid: Reject a different driver before exec. Kubernetes exec
                addresses the pod by name and cannot enforce an atomic UID precondition.

        Raises:
            RuntimeError: Kubernetes reported failure or did not confirm the command within
                10 seconds of connecting. The signal may already have reached the driver.
        """
        if pod_name is None and app_id is None:
            raise ValueError("Either pod_name or app_id must be specified")
        async with self.k8s_client_manager.client() as client:
            api = k8s_async.CoreV1Api(client)
            if pod_name is None:
                pods = (
                    await api.list_namespaced_pod(
                        namespace=namespace,
                        label_selector=driver_pod_selector(app_id),
                    )
                ).items
                pod = select_driver_pod(pods, app_id)
            else:
                pod = await api.read_namespaced_pod(
                    namespace=namespace,
                    name=pod_name,
                )
            if expected_driver_uid is not None:
                require_driver_uid(pod, expected_driver_uid)
            container_name = driver_container_name(pod)
            if pod.status.phase != "Running":
                raise SparkAppTargetError(f"Pod {pod.metadata.name} is not running")
            async with WsApiClient(configuration=client.configuration) as websocket_client:
                v1_ws = k8s_async.CoreV1Api(api_client=websocket_client)
                response = await v1_ws.connect_get_namespaced_pod_exec(
                    pod.metadata.name,
                    namespace,
                    command=["/bin/sh", "-c", "kill 1"],
                    container=container_name,
                    stderr=True,
                    stdin=False,
                    stdout=True,
                    tty=False,
                    _preload_content=False,
                )
                async with response as websocket:
                    try:
                        async with asyncio.timeout(10):
                            await _check_kill_status(websocket)
                    except TimeoutError:
                        raise RuntimeError(
                            "Kubernetes did not confirm the driver kill command within 10 seconds"
                        ) from None

    async def delete_app(
        self,
        namespace: str,
        pod_name: str | None = None,
        app_id: str | None = None,
        force: bool = False,
        *,
        expected_driver_uid: str | None = None,
    ):
        """Delete an app asynchronously.

        Args:
            namespace (str): Namespace.
            pod_name (str): Pod name.
            app_id (str): App ID.
            force (bool, optional): Whether to force delete the app. Defaults to False.
            expected_driver_uid: Require this driver UID, including on forced deletion.
        """
        if pod_name is None and app_id is None:
            raise ValueError("Either pod_name or app_id must be specified")
        async with self.k8s_client_manager.client() as client:
            api = k8s_async.CoreV1Api(client)
            uid = expected_driver_uid
            if app_id:
                # we don't use `delete_collection_namespaced_pod` to know if the app exists or not
                pods = (
                    await api.list_namespaced_pod(
                        namespace=namespace,
                        label_selector=driver_pod_selector(app_id),
                    )
                ).items
                pod = select_driver_pod(pods, app_id)
                pod_name = pod.metadata.name
                # Delete exactly the selected driver, not a replacement created after the lookup.
                uid = require_driver_uid(pod, expected_driver_uid)
            await api.delete_namespaced_pod(
                name=pod_name,
                namespace=namespace,
                body=k8s_async.V1DeleteOptions(
                    grace_period_seconds=0 if force else None,
                    propagation_policy="Foreground",
                    preconditions=k8s_async.V1Preconditions(uid=uid) if uid is not None else None,
                ),
            )
