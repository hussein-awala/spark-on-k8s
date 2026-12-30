"""Opt-in standalone console for receipt-managed Spark Connect servers."""

from __future__ import annotations

import asyncio
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query, Request
from kubernetes_asyncio import client as k8s
from starlette.concurrency import run_in_threadpool
from starlette.requests import ClientDisconnect
from starlette.responses import JSONResponse

from spark_on_k8s.api import KubernetesClientSingleton
from spark_on_k8s.api.audit import count_kubernetes_error, note
from spark_on_k8s.api.configuration import APIConfiguration
from spark_on_k8s.api.namespace_scope import namespace_scope
from spark_on_k8s.api.submission_policy import get_submission_settings, parse_json
from spark_on_k8s.api.utils import kubernetes_error
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.connect_activity import connect_server_activity
from spark_on_k8s.connect_server import (
    _SERVER_LABEL,
    ConnectServerHandle,
    ConnectServerOwnershipError,
    _listed_servers,
)

router = APIRouter(prefix="/webserver/api/connect", tags=["console"])


def _require_enabled(namespace: str) -> None:
    if not APIConfiguration.SPARK_ON_K8S_API_CONNECT_ENABLED:
        raise HTTPException(404, "The Spark Connect console is disabled.")
    namespace_scope().require(namespace)


def _can_delete(request: Request, namespace: str) -> bool:
    settings = get_submission_settings()
    return (
        APIConfiguration.SPARK_ON_K8S_API_WEBSERVER_APPS_DELETE_BUTTON
        and request.scope.get("spark_on_k8s.remote_authenticated") is True
        and settings.enabled
        and settings.policy is not None
        and namespace in settings.policy.namespaces
    )


@router.get("")
async def list_servers(
    request: Request,
    namespace: Annotated[str, Query(max_length=63, pattern=r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$")],
    continue_from: str = "",
):
    """One bounded page of labeled drivers. This does not probe any Spark endpoints."""
    _require_enabled(namespace)
    try:
        api = k8s.CoreV1Api(await KubernetesClientSingleton.client())
        pods = await api.list_namespaced_pod(
            namespace=namespace,
            label_selector=f"spark-role=driver,{_SERVER_LABEL}=true",
            limit=50,
            _continue=continue_from or None,
            _request_timeout=10,
        )
        items = _listed_servers(pods.items, namespace)
    except k8s.ApiException as error:
        raise kubernetes_error(
            error, invalid_cursor=bool(continue_from) and error.status in {400, 422}
        ) from None
    except Exception:
        raise HTTPException(502, "Cannot list Spark Connect drivers.") from None
    return JSONResponse(
        {
            "items": items,
            "next_cursor": pods.metadata._continue or None,
            "allow_delete": _can_delete(request, namespace),
        },
        headers={"Cache-Control": "no-store"},
    )


async def _receipt(request: Request, namespace: str, app_id: str) -> ConnectServerHandle:
    if request.headers.get("content-type", "").partition(";")[0].strip().lower() != "application/json":
        raise HTTPException(415, "Send a JSON server receipt.")
    data = bytearray()
    try:
        async with asyncio.timeout(15):
            async for chunk in request.stream():
                if len(data) + len(chunk) > 65536:
                    raise HTTPException(413, "A Connect server receipt cannot exceed 64 KiB.")
                data.extend(chunk)
        document = parse_json(data)
        if (
            not isinstance(document, dict)
            or set(document) != {"schema_version", "server"}
            or type(document["schema_version"]) is not int
            or document["schema_version"] != 1
        ):
            raise ValueError
        handle = ConnectServerHandle.from_dict(document["server"])
    except TimeoutError:
        raise HTTPException(408, "The server receipt was not received in time.") from None
    except (ValueError, RecursionError, ClientDisconnect):
        raise HTTPException(400, "Provide a valid version 1 Connect server receipt.") from None
    run = handle.run
    if (run.namespace, run.app_id, run.driver_uid) != (
        namespace,
        app_id,
        request.headers.get("X-Spark-Driver-Uid"),
    ):
        raise HTTPException(409, "The receipt does not match the selected driver.")
    note(**run.to_dict())
    return handle


def _inspect(handle: ConnectServerHandle):
    client = SparkOnK8S()
    status = client.connect_server_status(handle)
    activity = None
    if status["status"] == "running":
        try:
            observation = connect_server_activity(client, handle, timeout=5)
            activity = {key: observation[key] for key in ("active_sessions", "active_operations")}
        except ConnectServerOwnershipError:
            # Activity rechecks the UIDs. A confirmed replacement invalidates the first snapshot.
            raise
        except Exception as error:
            # Spark may not expose these counters. An unknown count must never imply idle.
            count_kubernetes_error(error)
    return {**status, "activity": activity}


@router.post("/{namespace}/{app_id}/status")
@router.delete("/{namespace}/{app_id}")
async def inspect_or_delete(request: Request, namespace: str, app_id: str):
    """Use the SDK to verify current resource identities, including immediately before deletion."""
    _require_enabled(namespace)
    delete = request.method == "DELETE"
    if delete and (
        not _can_delete(request, namespace) or request.headers.get("X-Spark-Confirm-Delete") != app_id
    ):
        raise HTTPException(403, "Deleting this server requires an authorized, confirmed request.")
    handle = await _receipt(request, namespace, app_id)
    try:
        if delete:
            result = await run_in_threadpool(SparkOnK8S().delete_connect_server, handle)
        else:
            result = await run_in_threadpool(_inspect, handle)
    except ConnectServerOwnershipError:
        raise HTTPException(409, "The driver or its Services no longer match the receipt.") from None
    except Exception as error:
        count_kubernetes_error(error)
        # Multiple UID-conditional requests can partially succeed. Never expose upstream bodies.
        message = (
            "Deletion may be partial. Check the server and its Services before retrying."
            if delete
            else "Cannot verify the current Spark Connect server resources."
        )
        raise HTTPException(502, message) from None
    return JSONResponse(result, headers={"Cache-Control": "no-store"})
