from __future__ import annotations

import hashlib
import json
import logging
import re
import time
from contextlib import closing
from datetime import UTC, datetime
from threading import Event, Timer
from typing import TYPE_CHECKING, Any, Literal

from kubernetes import client as k8s, watch
from kubernetes.client import ApiException
from kubernetes.stream import stream
from kubernetes.stream.ws_client import ERROR_CHANNEL, WSClient
from urllib3.exceptions import HTTPError
from websocket import WebSocketException

from spark_on_k8s.k8s.sync_client import KubernetesClientManager, single_attempt_api
from spark_on_k8s.utils.logging_mixin import LoggingMixin
from spark_on_k8s.utils.run import RunHandle, WaitDeadline
from spark_on_k8s.utils.spark_app_status import (
    TRANSIENT_STATUS_READ_ATTEMPTS,
    SparkAppDeletedError,
    SparkAppStartupTimeoutError,
    SparkAppStatus,
    check_observed_driver,
    driver_container_name,
    driver_pod_selector,
    get_app_status,
    is_transient_status_code,
    require_driver_uid,
    select_driver_pod,
)
from spark_on_k8s.utils.warnings import LongAppNameWarning, WarningCache

if TYPE_CHECKING:
    from spark_on_k8s.utils.types import ConfigMap, ConfigMapSource


_MAX_CONFIGMAP_BYTES = 1024 * 1024


def _configmap_data(name: str, sources: list[ConfigMapSource]) -> dict[str, str]:
    # Preserve the last value for each key and the original key order. Only
    # the values sent to Kubernetes count toward the per-ConfigMap limit.
    by_name = {s["name"]: s for s in sources if "text" in s or "text_path" in s}
    remaining = _MAX_CONFIGMAP_BYTES
    data = {}
    for key, source in by_name.items():
        if "text" in source:
            value = source["text"]
        else:
            with open(source["text_path"], encoding="utf-8") as file:
                value = file.read(remaining + 1)
        if not isinstance(value, str):
            raise ValueError(f"ConfigMap {name} data must be UTF-8 text")
        # Each character needs at least one byte. Bound encoding for large inline strings too.
        remaining -= len(value[: remaining + 1].encode("utf-8"))
        if remaining < 0:
            raise ValueError(f"ConfigMap {name} data exceeds 1 MiB")
        data[key] = value
    return data


def _pending_poll_interval(start_time: float, startup_timeout: float, interval: float) -> float:
    """Recheck the driver at the startup deadline before declaring it still Pending."""
    if not startup_timeout:
        return interval
    remaining = start_time + startup_timeout - time.monotonic()
    if remaining <= 0:
        raise SparkAppStartupTimeoutError("App startup timeout")
    return min(interval, remaining)


def _check_kill_status(session: WSClient) -> None:
    """Wait for the exec status channel, ignoring stdout and stderr."""
    deadline = WaitDeadline(10)
    while session.is_open():
        try:
            timeout = deadline.remaining()
        except TimeoutError:
            raise ValueError("Driver kill command did not report an exit status within 10 seconds") from None
        # A v5 peer can close just the status channel. Keep polling the socket
        # because read_channel returns immediately for a closed channel.
        session.update(timeout=timeout)
        payload = session.read_channel(ERROR_CHANNEL)
        if not payload:
            continue
        # WSClient.returncode can interpret the first failure detail as zero.
        # Only an explicit Success status confirms the command.
        try:
            status = json.loads(payload)
        except (ValueError, RecursionError):
            break
        if isinstance(status, dict) and status.get("status") == "Success":
            return
        if isinstance(status, dict) and status.get("status") == "Failure":
            try:
                code = status["details"]["causes"][0]["message"]
            except (LookupError, TypeError):
                code = None
            if isinstance(code, str) and re.fullmatch(r"[1-9][0-9]{0,2}", code):
                raise ValueError(f"Driver kill command failed with exit code {code}")
            raise ValueError("Driver kill command failed")
        break
    raise ValueError("Driver kill command returned no valid exit status")


class SparkAppManager(LoggingMixin):
    """Manage Spark apps on Kubernetes.

    Examples:
        >>> from spark_on_k8s.utils.app_manager import SparkAppManager
        >>> app_manager = SparkAppManager()
        >>> app_manager.stream_logs(
        ...     namespace="spark",
        ...     pod_name="20240114225118-driver",
        ...     should_print=True,
        ... )

    Args:
        k8s_client_manager (KubernetesClientManager, optional): Kubernetes client manager. Defaults to None.
        logger_name (str, optional): logger name. Defaults to "SparkAppManager".
    """

    def __init__(
        self,
        *,
        k8s_client_manager: KubernetesClientManager | None = None,
        logger_name: str | None = None,
    ):
        super().__init__(logger_name=logger_name or "SparkAppManager")
        self.k8s_client_manager = k8s_client_manager or KubernetesClientManager()

    @staticmethod
    def _get_pod_name(*, app_id: str) -> str:
        if len(app_id) > 56:
            WarningCache.warn(
                message="The used app name or app id suffix is too long,"
                " pod name will be shortened with a hash of the app id",
                category=LongAppNameWarning,
                stacklevel=2,
                warning_id=app_id,
            )
        # Plain truncation would drop the distinguishing suffix, so reruns could collide.
        return SparkAppManager._resource_name(app_id=app_id, suffix="-driver")

    @staticmethod
    def _resource_name(*, app_id: str, suffix: str) -> str:
        """Name an application resource within a 63-character DNS label, such as a Pod volume name."""
        name = f"{app_id}{suffix}"
        if len(name) <= 63:
            return name
        # Hash the full ID so truncating the readable prefix preserves uniqueness.
        digest = hashlib.sha256(app_id.encode("utf-8")).hexdigest()[:32]
        return f"{app_id[: 63 - len(digest) - len(suffix) - 1]}-{digest}{suffix}"

    def app_status(
        self,
        *,
        namespace: str,
        pod_name: str | None = None,
        app_id: str | None = None,
        client: k8s.CoreV1Api | None = None,
        request_timeout: float | None = None,
        expected_driver_uid: str | None = None,
    ) -> SparkAppStatus:
        """Get app status.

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

        def _app_status(_client: k8s.CoreV1Api) -> SparkAppStatus:
            if pod_name is None and app_id is None:
                raise ValueError("Either pod_name or app_id must be specified")
            if pod_name is not None:
                _pod = _client.read_namespaced_pod(
                    namespace=namespace,
                    name=pod_name,
                    **({"_request_timeout": request_timeout} if request_timeout is not None else {}),
                )
            else:
                pods = _client.list_namespaced_pod(
                    namespace=namespace,
                    label_selector=driver_pod_selector(app_id),
                    **({"_request_timeout": request_timeout} if request_timeout is not None else {}),
                ).items
                if not pods:
                    raise ApiException(status=404, reason=f"No pods found for app {app_id}")
                _pod = select_driver_pod(pods, app_id)
            check_observed_driver(_pod, expected_driver_uid)
            return get_app_status(_pod)

        if client is None:
            with self.k8s_client_manager.client() as client:
                api = k8s.CoreV1Api(client)
                return _app_status(api)
        return _app_status(client)

    def wait_for_app(
        self,
        *,
        namespace: str,
        pod_name: str | None = None,
        app_id: str | None = None,
        poll_interval: float = 10,
        should_print: bool = False,
        startup_timeout: float = 0,
        timeout: float | None = None,
        expected_driver_uid: str | None = None,
    ) -> SparkAppStatus:
        """Wait for a Spark app to finish and return the observed status.

        Args:
            namespace (str): Namespace.
            pod_name (str): Pod name.
            app_id (str): App ID.
            expected_driver_uid: Require the original driver UID on every status read.
            poll_interval (float, optional): Poll interval in seconds. Defaults to 10.
            startup_timeout (float, optional): Timeout in seconds to wait for the app to start.
                Defaults to 0 (no timeout).
            timeout (float, optional): Overall observation deadline in seconds, including running jobs.
                None disables the deadline. Expiration never stops or deletes the application.
            should_print (bool, optional): Whether to print logs instead of logging them.
        """
        deadline = WaitDeadline(timeout)
        start_time = time.monotonic()
        termination_statuses = {SparkAppStatus.Succeeded, SparkAppStatus.Failed, SparkAppStatus.Unknown}
        target = f"Pod {pod_name}" if pod_name is not None else f"App {app_id}"
        with self.k8s_client_manager.client() as client:
            api = k8s.CoreV1Api(client)
            failed_reads = 0
            status = None
            while True:
                try:
                    status = self.app_status(
                        namespace=namespace,
                        pod_name=pod_name,
                        app_id=app_id,
                        client=api,
                        expected_driver_uid=expected_driver_uid,
                        **({"request_timeout": deadline.remaining()} if timeout is not None else {}),
                    )
                    failed_reads = 0
                    # A final status read within the budget is the outcome, not a timeout.
                    if status in termination_statuses:
                        break
                    deadline.remaining()
                    sleep_interval = poll_interval
                    if status == SparkAppStatus.Pending:
                        sleep_interval = _pending_poll_interval(start_time, startup_timeout, poll_interval)

                except (ApiException, HTTPError) as e:
                    if isinstance(e, ApiException) and e.status == 404:
                        # Uncertain status is not absence: a vanished driver is not a completed one.
                        raise SparkAppDeletedError(
                            f"{target} was deleted, or does not exist, before a final status was observed; "
                            "its outcome is unknown"
                        ) from None
                    failed_reads += 1
                    transient = isinstance(e, HTTPError) or is_transient_status_code(e.status)
                    if not transient or failed_reads >= TRANSIENT_STATUS_READ_ATTEMPTS:
                        raise
                    detail = f"HTTP {e.status}" if isinstance(e, ApiException) else type(e).__name__
                    # Retry by the startup deadline. Only a fresh Pending observation can time out.
                    retry_interval = poll_interval
                    if startup_timeout and status != SparkAppStatus.Running:
                        remaining = start_time + startup_timeout - time.monotonic()
                        if remaining > 0:
                            retry_interval = min(poll_interval, remaining)
                    self.log(
                        msg=f"Could not read the status of {target} ({detail}), retry in {retry_interval}s",
                        level=logging.WARNING,
                        should_print=should_print,
                    )
                    deadline.sleep(retry_interval)
                    continue
                self.log(
                    msg=f"{target} status is {status}, sleep {sleep_interval}s",
                    level=logging.INFO,
                    should_print=should_print,
                )
                deadline.sleep(sleep_interval)
            self.log(
                msg=f"{target} finished with status {status.value}",
                level=logging.INFO,
                should_print=should_print,
            )
            return status

    def stream_logs(
        self,
        *,
        namespace: str,
        pod_name: str | None = None,
        app_id: str | None = None,
        startup_timeout: float = 0,
        timeout: float | None = None,
        should_print: bool = False,
        expected_driver_uid: str | None = None,
    ):
        """Stream logs from a Spark app.

        Args:
            namespace (str): Namespace.
            pod_name (str): Pod name.
            app_id (str): App ID.
            expected_driver_uid: Verify the driver UID before opening the log stream.
            startup_timeout (float, optional): Timeout in seconds to wait for the app to start.
                Defaults to 0 (no timeout).
            timeout (float, optional): Overall observation deadline in seconds, including running jobs.
                None disables the deadline. Expiration never stops or deletes the application.
            should_print (bool, optional): Whether to print logs instead of logging them.
        """
        deadline = WaitDeadline(timeout)
        start_time = time.monotonic()
        if pod_name is None and app_id is None:
            raise ValueError("Either pod_name or app_id must be specified")
        if pod_name is None:
            with self.k8s_client_manager.client() as client:
                api = k8s.CoreV1Api(client)
                pods = api.list_namespaced_pod(
                    namespace=namespace,
                    label_selector=driver_pod_selector(app_id),
                    **deadline.request_options(),
                ).items
                pod_name = select_driver_pod(pods, app_id).metadata.name
        with self.k8s_client_manager.client() as client:
            api = k8s.CoreV1Api(client)
            while True:
                pod = api.read_namespaced_pod(
                    namespace=namespace,
                    name=pod_name,
                    **deadline.request_options(),
                )
                check_observed_driver(pod, expected_driver_uid)
                if pod.status.phase != "Pending":
                    break
                deadline.sleep(_pending_poll_interval(start_time, startup_timeout, 5))
            watcher = watch.Watch()
            expired = Event()
            timer = None
            if timeout is not None:

                def expire():
                    expired.set()
                    watcher.stop()

                timer = Timer(deadline.remaining(), expire)
                timer.daemon = True
                timer.start()
            retries = 3
            received = False
            stream = None
            try:
                while True:
                    try:
                        stream = watcher.stream(
                            api.read_namespaced_pod_log,
                            namespace=namespace,
                            name=pod_name,
                            container=driver_container_name(pod),
                            **deadline.request_options(),
                        )
                        for line in stream:
                            deadline.remaining()
                            self.log(msg=line, level=logging.INFO, should_print=should_print)
                            received = True
                        deadline.remaining()
                        break
                    except ApiException as error:
                        if error.status == 400 and pod.status.phase in ("Succeeded", "Failed"):
                            # The kubelet rejects log requests for a container that never started.
                            # The pod's outcome is final, so retrying or raising would only hide it.
                            self.log(
                                msg=f"No logs are available for {pod.status.phase} driver pod {pod_name}: "
                                f"{error.reason}",
                                level=logging.WARNING,
                                should_print=should_print,
                            )
                            break
                        if received or retries == 0:
                            raise
                        self.log(
                            msg=f"Failed to connect to the pod log stream: {error}. Retrying in 5s",
                            level=logging.WARNING,
                            should_print=should_print,
                        )
                        retries -= 1
                        deadline.sleep(5)
                        if expected_driver_uid is not None:
                            pod = api.read_namespaced_pod(
                                namespace=namespace, name=pod_name, **deadline.request_options()
                            )
                            check_observed_driver(pod, expected_driver_uid)
                    finally:
                        close = getattr(stream, "close", None)
                        if close is not None:
                            close()
            finally:
                if timer is not None:
                    timer.cancel()
                    timer.join()
                watcher.stop()
                if expired.is_set():
                    raise TimeoutError("Application wait timeout exceeded")

    def _driver_pods(self, namespace: str, selector: str):
        """Page through one Kubernetes snapshot. Callers finish selection before returning or acting."""
        cursor = version = None
        seen = set()
        with self.k8s_client_manager.client() as client:
            api = k8s.CoreV1Api(client)
            while True:
                page = api.list_namespaced_pod(
                    namespace=namespace, label_selector=selector, limit=200, _continue=cursor
                )
                if page.metadata is None or not isinstance(page.items, list):
                    raise ValueError("Kubernetes returned an invalid driver list")
                if cursor and version != page.metadata.resource_version:
                    raise ValueError("Kubernetes changed the driver list resource version during pagination")
                version = page.metadata.resource_version
                for pod in page.items:
                    if not pod.metadata or pod.metadata.namespace != namespace:
                        raise ValueError("Kubernetes returned a driver outside the requested namespace")
                    yield pod
                cursor = page.metadata._continue
                if not cursor:
                    return
                if cursor in seen:
                    raise ValueError("Kubernetes repeated a driver list continuation token")
                seen.add(cursor)
                del page

    def _applications(self, namespace: str, status: str | None):
        for pod in self._driver_pods(namespace, "spark-role=driver"):
            # Other launchers also label drivers but may not have an application ID.
            labels = pod.metadata.labels or {}
            if "spark-app-id" in labels:
                phase = get_app_status(pod) if pod.status else SparkAppStatus.Unknown
                if status is None or phase == status:
                    yield labels["spark-app-id"], phase, pod

    def list_apps(self, namespace: str, *, status: str | None = None) -> list[str]:
        """List application IDs in Kubernetes order, optionally restricted to one driver phase."""
        return [app_id for app_id, _, _ in self._applications(namespace, status)]

    def list_app_details(self, namespace: str, *, status: str | None = None) -> list[dict[str, Any]]:
        """Include driver identity and observed phase without fetching individual pods."""
        return [
            {
                "namespace": namespace,
                "app_id": app_id,
                "driver_pod": pod.metadata.name,
                "driver_uid": pod.metadata.uid,
                "phase": phase.value,
                "reason": pod.status.reason if pod.status else None,
            }
            for app_id, phase, pod in self._applications(namespace, status)
        ]

    def kill_app(
        self,
        namespace: str,
        pod_name: str | None = None,
        app_id: str | None = None,
        should_print: bool = False,
        *,
        expected_driver_uid: str | None = None,
    ):
        """Signal a running driver and check the exec command's exit status.

        A successful signal does not establish a final application status. An
        unconfirmed signal may already have reached the driver.

        Args:
            namespace (str): Namespace.
            pod_name (str): Pod name.
            app_id (str): App ID.
            expected_driver_uid: Verify the driver UID before the name-based exec request.
            should_print (bool, optional): Whether to print logs instead of logging them.

        Raises:
            ValueError: Kubernetes reported failure or did not confirm the command
                within 10 seconds of connecting.
        """
        if pod_name is None and app_id is None:
            raise ValueError("Either pod_name or app_id must be specified")
        with self.k8s_client_manager.client() as client:
            api = k8s.CoreV1Api(client)
            if pod_name is None:
                pods = api.list_namespaced_pod(
                    namespace=namespace,
                    label_selector=driver_pod_selector(app_id),
                ).items
                pod = select_driver_pod(pods, app_id)
            else:
                pod = api.read_namespaced_pod(
                    namespace=namespace,
                    name=pod_name,
                )
            if expected_driver_uid is not None:
                require_driver_uid(pod, expected_driver_uid)
            container_name = driver_container_name(pod)
            if pod.status.phase != "Running":
                self.log(
                    f"App is not running, it is {get_app_status(pod).value}",
                    level=logging.INFO,
                    should_print=should_print,
                )
                return
            session = stream(
                api.connect_get_namespaced_pod_exec,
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
            try:
                with closing(session):
                    _check_kill_status(session)
            except (OSError, WebSocketException):
                raise ValueError("Kubernetes did not confirm the driver kill command") from None

    def cancel_run(self, run: RunHandle, *, force: bool = False, timeout: float | None = None) -> None:
        """Cancel a UID-bearing run without deleting a replacement or another application."""
        if not isinstance(run.driver_uid, str) or not run.driver_uid:
            raise ValueError("Cancellation requires a receipt with a driver UID")
        deadline = WaitDeadline(timeout)
        with self.k8s_client_manager.client() as client:
            api = single_attempt_api(client) if timeout is not None else k8s.CoreV1Api(client)
            pod = api.read_namespaced_pod(
                name=run.driver_pod, namespace=run.namespace, **deadline.request_options()
            )
            labels = pod.metadata.labels or {}
            if (
                pod.metadata.uid != run.driver_uid
                or labels.get("spark-app-id") != run.app_id
                or labels.get("spark-role") != "driver"
            ):
                raise ValueError("The recorded driver identity does not match the current pod")
            api.delete_namespaced_pod(
                name=run.driver_pod,
                namespace=run.namespace,
                body=k8s.V1DeleteOptions(
                    grace_period_seconds=0 if force else None,
                    propagation_policy="Foreground",
                    preconditions=k8s.V1Preconditions(uid=run.driver_uid),
                ),
                **deadline.request_options(),
            )
            deadline.remaining()

    def delete_app(
        self,
        namespace: str,
        pod_name: str | None = None,
        app_id: str | None = None,
        force: bool = False,
        *,
        expected_driver_uid: str | None = None,
    ):
        """Delete an app.

        Args:
            namespace (str): Namespace.
            pod_name (str): Pod name.
            app_id (str): App ID.
            expected_driver_uid: Require this UID as a Kubernetes deletion precondition.
            force (bool, optional): Whether to force delete the app. Defaults to False.
        """
        if pod_name is None and app_id is None:
            raise ValueError("Either pod_name or app_id must be specified")
        with self.k8s_client_manager.client() as client:
            api = k8s.CoreV1Api(client)
            uid = expected_driver_uid
            if app_id:
                # we don't use `delete_collection_namespaced_pod` to know if the app exists or not
                pods = api.list_namespaced_pod(
                    namespace=namespace,
                    label_selector=driver_pod_selector(app_id),
                ).items
                pod = select_driver_pod(pods, app_id)
                pod_name = pod.metadata.name
                # Delete exactly the selected driver, not a replacement created after the lookup.
                uid = require_driver_uid(pod, expected_driver_uid)
            api.delete_namespaced_pod(
                name=pod_name,
                namespace=namespace,
                body=k8s.V1DeleteOptions(
                    grace_period_seconds=0 if force else None,
                    propagation_policy="Foreground",
                    preconditions=k8s.V1Preconditions(uid=uid) if uid is not None else None,
                ),
            )

    def find_prunable_drivers(
        self,
        *,
        namespace: str,
        older_than: float = 0,
        include_active: bool = False,
    ) -> dict[str, Any]:
        """Select drivers created by this client for cleanup, without changing anything.

        Only pods labeled ``spark-role=driver`` with a ``spark-app-id`` whose name is the driver
        name this client derives from that ID are considered. Terminal (Succeeded or Failed)
        drivers created at least ``older_than`` seconds ago are selected; ``include_active`` also
        selects Pending, Running and Unknown drivers, whose deletion stops the application.

        Args:
            namespace (str): Namespace.
            older_than (float, optional): Minimum age in seconds since pod creation. Defaults to 0.
            include_active (bool, optional): Also select non-terminal drivers. Defaults to False.

        Returns:
            dict: ``items``, one identity/status mapping per selected driver, and ``excluded``,
            the number of other matching pods by reason (``active``, ``recent``, ``deleting``,
            ``unverified``).
        """
        if isinstance(older_than, bool) or not isinstance(older_than, int | float) or not older_than >= 0:
            raise ValueError("older_than must be a nonnegative number of seconds")
        if include_active and older_than <= 0:
            raise ValueError("Selecting active drivers requires a positive older_than")
        now = datetime.now(UTC)
        items = []
        excluded = dict.fromkeys(("active", "recent", "deleting", "unverified"), 0)
        for pod in self._driver_pods(namespace, "spark-role=driver,spark-app-id"):
            app_id = (pod.metadata.labels or {}).get("spark-app-id")
            created = pod.metadata.creation_timestamp
            # Older releases truncated long IDs instead of hashing them; both names are this client's.
            if (
                not isinstance(app_id, str)
                or not re.fullmatch(r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?", app_id)
                or pod.metadata.name
                not in {self._resource_name(app_id=app_id, suffix="-driver"), f"{app_id[:56]}-driver"}
                or not pod.metadata.uid
                or not isinstance(created, datetime)
            ):
                excluded["unverified"] += 1
                continue
            if pod.metadata.deletion_timestamp is not None:
                excluded["deleting"] += 1
                continue
            phase = (pod.status.phase if pod.status else None) or SparkAppStatus.Unknown.value
            if phase not in {SparkAppStatus.Succeeded, SparkAppStatus.Failed} and not include_active:
                excluded["active"] += 1
                continue
            age = (now - (created if created.tzinfo else created.replace(tzinfo=UTC))).total_seconds()
            if age < older_than:
                excluded["recent"] += 1
                continue
            items.append(
                {
                    "app_id": app_id,
                    "driver_pod": pod.metadata.name,
                    "driver_uid": pod.metadata.uid,
                    "phase": phase,
                    "reason": pod.status.reason if pod.status else None,
                    "created_at": created.isoformat(),
                    "age_seconds": max(int(age), 0),
                }
            )
        return {"items": items, "excluded": excluded}

    def delete_prunable_driver(self, *, namespace: str, item: dict[str, Any]) -> str:
        """Request deletion of one selected driver, guarded by its recorded identity.

        Owned executors, Services, ConfigMaps and Secrets are removed by Kubernetes garbage
        collection after the driver. Returns ``deletion_requested``, ``absent`` when the driver
        no longer exists, or ``replaced`` when a different pod now has its name (not deleted).
        Other failures raise.
        """
        run = RunHandle(
            namespace=namespace,
            app_id=item["app_id"],
            driver_pod=item["driver_pod"],
            driver_uid=item["driver_uid"],
        )
        try:
            self.cancel_run(run)
        except ApiException as error:
            if error.status == 404:
                return "absent"
            if error.status == 409:
                return "replaced"
            raise
        except ValueError:
            return "replaced"
        return "deletion_requested"

    @staticmethod
    def create_spark_pod_spec(
        *,
        app_name: str,
        app_id: str,
        image: str,
        namespace: str = "default",
        service_account: str = "spark",
        container_name: str = "driver",
        env_variables: dict[str, str] | None = None,
        pod_resources: dict[str, dict[str, str]] | None = None,
        args: list[str] | None = None,
        image_pull_policy: Literal["Always", "Never", "IfNotPresent"] = "IfNotPresent",
        extra_labels: dict[str, str] | None = None,
        annotations: dict[str, str] | None = None,
        env_from_secrets: list[str] | None = None,
        volumes: list[k8s.V1Volume] | None = None,
        volume_mounts: list[k8s.V1VolumeMount] | None = None,
        node_selector: dict[str, str] | None = None,
        tolerations: list[k8s.V1Toleration] | None = None,
        init_containers: list[k8s.V1Container] | None = None,
        host_aliases: list[k8s.V1HostAlias] | None = None,
        active_deadline_seconds: int | None = None,
    ) -> k8s.V1PodTemplateSpec:
        """Create a pod spec for a Spark application

        Args:
            app_name: Name of the Spark application
            app_id: ID of the Spark application
            image: Docker image to use for the Spark driver and executors
            namespace: Kubernetes namespace to use, defaults to "default"
            service_account: Kubernetes service account to use for the Spark driver, defaults to "spark"
            container_name: Name of the container, defaults to "driver"
            env_variables: Dictionary of environment variables to pass to the container
            pod_resources: Dictionary of resources to request for the container
            args: List of arguments to pass to the container
            image_pull_policy: Image pull policy for the driver and executors, defaults to "IfNotPresent"
            extra_labels: Dictionary of extra labels to add to the pod template
            annotations: Dictionary of annotations to add to the pod template
            env_from_secrets: List of secrets to load environment variables from
            volumes: List of volumes to mount in the pod
            volume_mounts: List of volume mounts to mount in the container
            node_selector: Node selector to use for the pod
            tolerations: List of tolerations to use for the pod
            init_containers: List of init containers to run before the main container
            host_aliases: List of host aliases to add to the pod
            active_deadline_seconds: Seconds after pod start before Kubernetes stops the pod and
                marks it Failed (DeadlineExceeded). None sets no deadline.

        Returns:
            Pod template spec for the Spark application
        """
        pod_metadata = k8s.V1ObjectMeta(
            name=SparkAppManager._get_pod_name(app_id=app_id),
            namespace=namespace,
            labels=SparkAppManager.spark_app_labels(
                app_name=app_name,
                app_id=app_id,
                extra_labels=extra_labels,
            ),
            annotations=annotations,
        )
        pod_spec = k8s.V1PodSpec(
            service_account_name=service_account,
            restart_policy="Never",
            containers=[
                SparkAppManager.create_driver_container(
                    image=image,
                    container_name=container_name,
                    env_variables=env_variables,
                    pod_resources=pod_resources,
                    args=args,
                    image_pull_policy=image_pull_policy,
                    env_from_secrets=env_from_secrets,
                    volume_mounts=volume_mounts,
                )
            ],
            volumes=volumes,
            node_selector=node_selector,
            tolerations=tolerations,
            init_containers=init_containers,
            host_aliases=host_aliases,
            active_deadline_seconds=active_deadline_seconds,
        )
        template = k8s.V1PodTemplateSpec(
            metadata=pod_metadata,
            spec=pod_spec,
        )
        return template

    @staticmethod
    def create_driver_container(
        *,
        image: str,
        container_name: str = "driver",
        env_variables: dict[str, str] | None = None,
        pod_resources: dict[str, dict[str, str]] | None = None,
        args: list[str] | None = None,
        image_pull_policy: Literal["Always", "Never", "IfNotPresent"] = "IfNotPresent",
        env_from_secrets: list[str] | None = None,
        volume_mounts: list[k8s.V1VolumeMount] | None = None,
    ) -> k8s.V1Container:
        """Create a container spec for the Spark driver

        Args:
            image: Docker image to use for the Spark driver and executors
            container_name: Name of the container, defaults to "driver"
            env_variables: Dictionary of environment variables to pass to the container
            pod_resources: Dictionary of resources to request for the container
            args: List of arguments to pass to the container
            image_pull_policy: Image pull policy for the driver and executors, defaults to "IfNotPresent"
            env_from_secrets: List of secrets to load environment variables from
            volume_mounts: List of volume mounts to mount in the container

        Returns:
            Container spec for the Spark driver
        """
        return k8s.V1Container(
            name=container_name,
            image=image,
            image_pull_policy=image_pull_policy,
            env=[k8s.V1EnvVar(name=key, value=value) for key, value in (env_variables or {}).items()]
            + [
                k8s.V1EnvVar(
                    name="SPARK_DRIVER_BIND_ADDRESS",
                    value_from=k8s.V1EnvVarSource(
                        field_ref=k8s.V1ObjectFieldSelector(
                            field_path="status.podIP",
                        )
                    ),
                ),
            ],
            resources=k8s.V1ResourceRequirements(
                **(pod_resources or {}),
            ),
            args=args or [],
            ports=[
                k8s.V1ContainerPort(
                    container_port=7077,
                    name="driver-port",
                ),
                k8s.V1ContainerPort(
                    container_port=4040,
                    name="ui-port",
                ),
            ],
            env_from=[
                k8s.V1EnvFromSource(
                    secret_ref=k8s.V1SecretEnvSource(
                        name=secret_name,
                    ),
                )
                for secret_name in (env_from_secrets or [])
            ],
            volume_mounts=volume_mounts,
        )

    @staticmethod
    def spark_app_labels(
        *,
        app_name: str,
        app_id: str,
        extra_labels: dict[str, str] | None = None,
    ) -> dict[str, str]:
        """Create labels for a Spark application

        Args:
            app_name: Name of the Spark application
            app_id: ID of the Spark application
            extra_labels: Dictionary of extra labels to add to the labels

        Returns:
            Dictionary of labels for the Spark application resources
        """
        return {
            "spark-app-name": app_name,
            "spark-app-id": app_id,
            "spark-role": "driver",
            **(extra_labels or {}),
        }

    @staticmethod
    def create_headless_service_object(
        *,
        app_name: str,
        app_id: str,
        namespace: str = "default",
        pod_owner_uid: str | None = None,
        extra_labels: dict[str, str] | None = None,
    ) -> k8s.V1Service:
        """Create a headless service for a Spark application

        Args:
            app_name: Name of the Spark application
            app_id: ID of the Spark application
            namespace: Kubernetes namespace to use, defaults to "default"
            pod_owner_uid: UID of the pod to use as owner reference for the service
            extra_labels: Dictionary of extra labels to add to the service

        Returns:
            The created headless service for the Spark application
        """
        labels = SparkAppManager.spark_app_labels(
            app_name=app_name,
            app_id=app_id,
            extra_labels=extra_labels,
        )
        owner = (
            [
                k8s.V1OwnerReference(
                    api_version="v1",
                    kind="Pod",
                    name=SparkAppManager._get_pod_name(app_id=app_id),
                    uid=pod_owner_uid,
                )
            ]
            if pod_owner_uid
            else None
        )
        return k8s.V1Service(
            metadata=k8s.V1ObjectMeta(
                name=app_id,
                labels=labels,
                namespace=namespace,
                owner_references=owner,
            ),
            spec=k8s.V1ServiceSpec(
                selector=labels,
                ports=[
                    k8s.V1ServicePort(
                        port=7077,
                        name="driver-port",
                    ),
                    k8s.V1ServicePort(
                        port=4040,
                        name="ui-port",
                    ),
                ],
                type="ClusterIP",
                cluster_ip="None",
            ),
        )

    @staticmethod
    def create_secret_object(
        *,
        app_name: str,
        app_id: str,
        secrets_values: dict[str, str],
        namespace: str = "default",
    ) -> k8s.V1Secret:
        """Create a secret for a Spark application to store secrets values

        Args:
            app_name: Name of the Spark application
            app_id: ID of the Spark application
            secrets_values: Dictionary of secrets values
            namespace: Kubernetes namespace to use, defaults to "default"

        Returns:
            The created secret for the Spark application
        """
        return k8s.V1Secret(
            metadata=k8s.V1ObjectMeta(
                name=app_id,
                namespace=namespace,
                labels=SparkAppManager.spark_app_labels(
                    app_name=app_name,
                    app_id=app_id,
                ),
            ),
            string_data=secrets_values,
        )

    @staticmethod
    def create_configmap_objects(
        *,
        app_name: str,
        app_id: str,
        configmaps: list[ConfigMap],
        namespace: str = "default",
    ) -> list[k8s.V1ConfigMap]:
        """Create configmaps for a Spark application to mount in the driver
         and executors containers as volumes

        Args:
            app_name: Name of the Spark application
            app_id: ID of the Spark application
            configmaps: List of configmaps to create
            namespace: Kubernetes namespace to use, defaults to "default"

        Returns:
            The created configmaps objects for the Spark application
        """
        k8s_configmaps = []
        configmap_names = set()
        configmap_mount_paths = set()
        for index, configmap in enumerate(configmaps):
            configmap_name = (
                configmap["name"]
                if "name" in configmap
                else SparkAppManager._resource_name(app_id=app_id, suffix=f"-{index}")
            )
            if configmap_name in configmap_names:
                raise ValueError(f"Configmap name {configmap_name} is duplicated")
            configmap_mount_path = configmap["mount_path"]
            if configmap_mount_path in configmap_mount_paths:
                raise ValueError(f"Configmap mount path {configmap_mount_path} is duplicated")
            configmap_names.add(configmap_name)
            configmap_mount_paths.add(configmap_mount_path)
            k8s_configmaps.append(
                k8s.V1ConfigMap(
                    metadata=k8s.V1ObjectMeta(
                        name=configmap_name,
                        namespace=namespace,
                        labels=SparkAppManager.spark_app_labels(
                            app_name=app_name,
                            app_id=app_id,
                        ),
                    ),
                    data=_configmap_data(configmap_name, configmap["sources"]),
                )
            )
        return k8s_configmaps
