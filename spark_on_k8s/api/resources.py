"""Bounded, read-only resource snapshots for the standalone application view."""

from __future__ import annotations

import asyncio
import re
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Query, Response
from kubernetes.utils.quantity import parse_quantity
from kubernetes_asyncio import client as k8s
from pydantic import BaseModel

from spark_on_k8s.api import KubernetesClientSingleton
from spark_on_k8s.api.namespace_scope import namespace_scope
from spark_on_k8s.api.utils import kubernetes_error
from spark_on_k8s.diagnostics import validate_target

router = APIRouter(prefix="/webserver/api", tags=["console"])
_EXECUTOR_LIMIT = 20


class _Resources(BaseModel):
    cpu_cores: float | None = None
    memory_mib: float | None = None


class _Container(BaseModel):
    name: str
    requests: _Resources
    limits: _Resources
    usage: _Resources | None = None
    attempt_hours: float | None = None


class _Pod(BaseModel):
    name: str
    uid: str
    role: Literal["driver", "executor"]
    phase: str
    node: str | None
    reasons: list[str]
    restarts: int | None
    containers: list[_Container]
    sampled_at: datetime | None = None
    window_seconds: float | None = None


class _Snapshot(BaseModel):
    namespace: str
    observed_at: datetime
    pods: list[_Pod]
    incomplete: bool


def _resources(values: dict | None) -> _Resources:
    def quantity(key: str, divisor: int = 1) -> float | None:
        try:
            number = parse_quantity((values or {})[key])
            if number.is_finite() and 0 <= number <= 2**63 - 1:
                return float(number / divisor)
        except (KeyError, ArithmeticError, ValueError):
            pass
        return None

    return _Resources(cpu_cores=quantity("cpu"), memory_mib=quantity("memory", 2**20))


def _attempt_hours(state, now: datetime) -> float | None:
    attempt = state and (state.running or state.terminated)
    if not attempt or not attempt.started_at:
        return None
    end = now if state.running else attempt.finished_at
    if end and attempt.started_at <= end <= now:
        return (end - attempt.started_at).total_seconds() / 3600
    return None


def _describe(pod: k8s.V1Pod, now: datetime) -> _Pod:
    status = pod.status or k8s.V1PodStatus()
    statuses = status.container_statuses or []
    states = {item.name: item.state for item in statuses}
    reasons = [status.reason] if status.reason else []
    restarts = 0
    for item in (status.init_container_statuses or []) + statuses:
        restarts += item.restart_count
        for state, prefix in ((item.state, ""), (item.last_state, "previous ")):
            if state and state.waiting and state.waiting.reason:
                reasons.append(f"{item.name} · {state.waiting.reason}")
            if state and state.terminated:
                exit_code = state.terminated.exit_code
                reason = state.terminated.reason or "Terminated"
                if exit_code or reason == "OOMKilled":
                    reasons.append(f"{item.name} · {prefix}{reason} (exit {exit_code})")

    return _Pod(
        name=pod.metadata.name,
        uid=pod.metadata.uid,
        role=pod.metadata.labels["spark-role"],
        phase=status.phase or "Unknown",
        node=pod.spec.node_name,
        reasons=reasons,
        restarts=restarts if statuses or status.init_container_statuses else None,
        containers=[
            _Container(
                name=item.name,
                requests=_resources(item.resources and item.resources.requests),
                limits=_resources(item.resources and item.resources.limits),
                attempt_hours=_attempt_hours(states.get(item.name), now),
            )
            for item in pod.spec.containers
        ],
    )


def _attach_metrics(row: _Pod, pod: k8s.V1Pod, data: dict, before: datetime) -> None:
    metadata = data["metadata"]
    if (
        metadata["namespace"] != pod.metadata.namespace
        or metadata["name"] != row.name
        or metadata.get("uid", row.uid) != row.uid
    ):
        return
    # Some metrics servers omit the UID. Require the entire sample to fit inside
    # the current container attempts, strictly before our initial pod read.
    timestamp = datetime.fromisoformat(data["timestamp"])
    window = re.fullmatch(r"(?:(\d+)m)?(\d+(?:\.\d+)?)s", data["window"])
    if not window or not before - timedelta(minutes=2) <= timestamp <= before:
        return
    seconds = 60 * int(window[1] or "0") + float(window[2])
    if not 0 < seconds <= 120:
        return
    start = timestamp - timedelta(seconds=seconds)
    states = {item.name: item.state for item in pod.status.container_statuses or []}
    by_name = {item["name"]: item["usage"] for item in data["containers"]}
    if len(by_name) != len(data["containers"]):
        return
    for container in row.containers:
        state = states.get(container.name)
        if state and state.running and state.running.started_at and state.running.started_at < start:
            usage = _resources(by_name.get(container.name))
            if usage.cpu_cores is not None or usage.memory_mib is not None:
                container.usage = usage
                row.sampled_at = timestamp
                row.window_seconds = seconds


async def _metrics(client, pods: list, snapshot: _Snapshot) -> None:
    api = k8s.CustomObjectsApi(client)
    slots = asyncio.Semaphore(4)

    async def read(pod, row):
        if row.phase != "Running":
            return
        try:
            async with slots:
                data = await api.get_namespaced_custom_object(
                    group="metrics.k8s.io",
                    version="v1beta1",
                    namespace=snapshot.namespace,
                    plural="pods",
                    name=row.name,
                    _request_timeout=2,
                )
            _attach_metrics(row, pod, data, snapshot.observed_at)
        except Exception:
            # Metrics are optional. Never return raw upstream errors or infer zero use.
            return

    try:
        async with asyncio.timeout(4):
            await asyncio.gather(*(read(pod, row) for pod, row in zip(pods, snapshot.pods, strict=True)))
    except TimeoutError:
        pass


@router.get("/apps/{namespace}/pods/{driver_pod}/resources")
async def application_resources(
    namespace: str,
    driver_pod: str,
    driver_uid: Annotated[str, Query(min_length=1, max_length=128)],
    response: Response,
) -> _Snapshot:
    """Inspect one driver and one page of executors verified by owner UID."""
    namespace_scope().require(namespace)
    try:
        validate_target(namespace, driver_pod)
    except ValueError as error:
        raise HTTPException(400, detail=str(error)) from error

    try:
        client = await KubernetesClientSingleton.client()
        core = k8s.CoreV1Api(client)
        now = datetime.now(UTC)
        driver = await core.read_namespaced_pod(namespace=namespace, name=driver_pod, _request_timeout=5)
    except k8s.ApiException as error:
        raise kubernetes_error(error) from error
    except Exception as error:
        raise HTTPException(502, detail="Kubernetes is unavailable.") from error

    metadata = driver.metadata
    labels = metadata.labels or {}
    if (
        metadata.namespace != namespace
        or metadata.name != driver_pod
        or metadata.uid != driver_uid
        or labels.get("spark-role") != "driver"
    ):
        raise HTTPException(409, detail="Driver identity changed. Refresh the application snapshot.")
    pods = [driver]
    selector = labels.get("spark-app-selector") or labels.get("spark-app-id")
    try:
        validate_target(namespace, selector, label=True)
        page = await core.list_namespaced_pod(
            namespace=namespace,
            label_selector=f"spark-role=executor,spark-app-selector={selector}",
            limit=_EXECUTOR_LIMIT,
            _request_timeout=5,
        )
        incomplete = bool(page.metadata and page.metadata._continue) or len(page.items) > _EXECUTOR_LIMIT
        for pod in page.items[:_EXECUTOR_LIMIT]:
            meta = pod.metadata
            if (
                meta.namespace == namespace
                and meta.uid
                and (meta.labels or {}).get("spark-role") == "executor"
                and meta.labels.get("spark-app-selector") == selector
                and any(
                    owner.kind == "Pod" and owner.name == driver_pod and owner.uid == driver_uid
                    for owner in meta.owner_references or []
                )
            ):
                pods.append(pod)
            else:
                incomplete = True
    except Exception:
        incomplete = True

    snapshot = _Snapshot(
        namespace=namespace,
        observed_at=now,
        pods=[_describe(pod, now) for pod in pods],
        incomplete=incomplete,
    )
    await _metrics(client, pods, snapshot)
    response.headers["Cache-Control"] = "no-store"
    return snapshot
