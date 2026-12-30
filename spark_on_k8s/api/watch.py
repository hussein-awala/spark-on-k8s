"""Short, namespace-scoped watches for complete standalone console snapshots."""

from __future__ import annotations

from collections.abc import AsyncIterator  # noqa: TC003 - FastAPI resolves this at runtime.
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from fastapi.sse import EventSourceResponse, ServerSentEvent
from kubernetes_asyncio import client as k8s
from kubernetes_asyncio.watch import Watch

from spark_on_k8s.api import KubernetesClientSingleton, logger
from spark_on_k8s.api.audit import count_kubernetes_error
from spark_on_k8s.api.configuration import APIConfiguration
from spark_on_k8s.api.console import _application_from_pod
from spark_on_k8s.api.namespace_scope import namespace_scope

router = APIRouter(prefix="/webserver/api", tags=["console"])

# Leave space in the worker's shared Kubernetes connection pool for lists and actions.
_MAX_WATCHES = 32
_WATCH_SECONDS = 60
_active: set[Watch] = set()


async def _open_watch(
    response: Response,
    namespace: Annotated[
        str, Query(min_length=1, max_length=63, pattern=r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$")
    ],
    resource_version: Annotated[str, Query(min_length=1, max_length=256, pattern=r"^[!-~]+$")],
) -> AsyncIterator[tuple[Watch, str, str]]:
    # Validate in a dependency, before FastAPI sends the SSE response headers.
    if not APIConfiguration.SPARK_ON_K8S_API_WATCH_ENABLED:
        raise HTTPException(404, "Application watches are disabled.")
    namespace_scope().require(namespace)
    if resource_version == "0":
        raise HTTPException(400, "A snapshot resource version is required.")
    if len(_active) >= _MAX_WATCHES:
        raise HTTPException(429, "Too many application watches.")
    response.headers["Cache-Control"] = "no-store"
    # Request-scoped teardown also runs on disconnect while the producer is
    # waiting for a slow browser to consume a previously yielded event.
    async with Watch(return_type="V1Pod") as watch:
        _active.add(watch)
        try:
            yield watch, namespace, resource_version
        finally:
            _active.remove(watch)


@router.get("/apps/watch", response_class=EventSourceResponse)
async def watch_applications(
    subscription: Annotated[tuple[Watch, str, str], Depends(_open_watch)],
) -> AsyncIterator[ServerSentEvent]:
    """Stream console metadata only. Every stream ends with a fresh list or polling."""
    watch, namespace, resource_version = subscription
    try:
        api = k8s.CoreV1Api(await KubernetesClientSingleton.client())
        async for event in watch.stream(
            api.list_namespaced_pod,
            namespace=namespace,
            label_selector="spark-role=driver",
            resource_version=resource_version,
            timeout_seconds=_WATCH_SECONDS,
            _request_timeout=_WATCH_SECONDS + 5,
        ):
            kind = event["type"]
            if kind == "BOOKMARK":
                continue
            pod = event["object"]
            if (
                kind not in {"ADDED", "MODIFIED", "DELETED"}
                or pod.metadata.namespace != namespace
                or not pod.metadata.uid
                or (pod.metadata.labels or {}).get("spark-role") != "driver"
            ):
                yield ServerSentEvent(event="fallback", data={})
                return
            app = _application_from_pod(pod, namespace)
            yield ServerSentEvent(data={"type": kind, "app": app.model_dump(mode="json")})
    except k8s.ApiException as error:
        count_kubernetes_error(error)
        yield ServerSentEvent(event="reset" if error.status == 410 else "fallback", data={})
    except Exception as error:
        # Kubernetes errors and malformed watch lines can contain raw pod data.
        logger.warning("Application watch failed (%s)", type(error).__name__)
        yield ServerSentEvent(event="fallback", data={})
    else:
        yield ServerSentEvent(event="reset", data={})
