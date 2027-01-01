from __future__ import annotations

from enum import StrEnum
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import kubernetes.client as k8s
    import kubernetes_asyncio.client as k8s_async


class SparkAppStatus(StrEnum):
    """Spark app status."""

    Pending = "Pending"
    Running = "Running"
    Succeeded = "Succeeded"
    Failed = "Failed"
    Unknown = "Unknown"


class DriverIdentityMismatch(ValueError):
    """The pod no longer matches the original Spark driver."""


class SparkAppTargetError(ValueError):
    """The selected driver cannot be acted on. No mutation was attempted."""


class SparkAppDeletedError(LookupError):
    """The driver disappeared before a final status was observed, so the outcome is unknown."""


class SparkAppStartupTimeoutError(TimeoutError):
    """A Spark driver remained Pending beyond its startup deadline."""


# Consecutive failed status reads a wait accepts when each failure may clear on its own
# (throttling, a server error or a lost connection) before it reports the last one.
TRANSIENT_STATUS_READ_ATTEMPTS = 5


def is_transient_status_code(status: int | None) -> bool:
    """Whether a Kubernetes API response status may clear on its own."""
    return status == 429 or (status is not None and 500 <= status <= 599)


def get_app_status(pod: k8s.V1Pod | k8s_async.V1Pod) -> SparkAppStatus:
    """Get app status."""
    if pod.status.phase == "Pending":
        return SparkAppStatus.Pending
    elif pod.status.phase == "Running":
        return SparkAppStatus.Running
    elif pod.status.phase == "Succeeded":
        return SparkAppStatus.Succeeded
    elif pod.status.phase == "Failed":
        return SparkAppStatus.Failed
    else:
        return SparkAppStatus.Unknown


def driver_pod_selector(app_id: str) -> str:
    """Select only driver pods: other pods may carry an application's ID label."""
    return f"spark-app-id={app_id},spark-role=driver"


def select_driver_pod(pods: list, app_id: str):
    """Return the only driver for an application ID instead of acting on an arbitrary match."""
    if len(pods) == 0:
        raise SparkAppTargetError(f"No pods found for app {app_id}")
    if len(pods) > 1:
        raise SparkAppTargetError(f"Multiple driver pods found for app {app_id}; use a run receipt")
    return pods[0]


def check_observed_driver(pod: k8s.V1Pod | k8s_async.V1Pod, expected_uid: str | None) -> None:
    """A replacement means the recorded driver disappeared, even if the name still resolves."""
    if expected_uid is not None and getattr(pod.metadata, "uid", None) != expected_uid:
        raise SparkAppDeletedError(
            f"Pod {pod.metadata.name} no longer matches the recorded driver UID; its outcome is unknown"
        )


def require_driver_uid(pod: k8s.V1Pod | k8s_async.V1Pod, expected: str | None = None) -> str:
    """Require the selected driver's identity before acting on it by name."""
    uid = getattr(pod.metadata, "uid", None)
    if not isinstance(uid, str) or not uid.strip():
        raise SparkAppTargetError("Deletion by application ID requires a driver UID")
    if expected is not None and expected != uid:
        raise SparkAppTargetError("The Spark driver has changed since it was observed")
    return uid


def driver_container_name(pod: k8s.V1Pod | k8s_async.V1Pod) -> str:
    """Name the submitted driver container, even if an admission webhook prepended a sidecar."""
    names = [container.name for container in pod.spec.containers]
    metadata = getattr(pod, "metadata", None)
    selected = (getattr(metadata, "annotations", None) or {}).get("kubectl.kubernetes.io/default-container")
    for candidate in (selected, "driver"):
        if candidate in names:
            return candidate
    return names[0]


def driver_container_image(pod: k8s.V1Pod | k8s_async.V1Pod) -> str | None:
    """Use the same driver as log streaming, allowing sparse display metadata."""
    if not pod.spec or not pod.spec.containers:
        return None
    name = driver_container_name(pod)
    return next(container.image for container in pod.spec.containers if container.name == name)
