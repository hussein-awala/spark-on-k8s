from __future__ import annotations

from typing import Annotated

from aiohttp import WSServerHandshakeError
from fastapi import APIRouter, Header, HTTPException, Response
from kubernetes_asyncio.client import ApiException

from spark_on_k8s.api import KubernetesClientSingleton
from spark_on_k8s.api.audit import count_kubernetes_error
from spark_on_k8s.api.namespace_scope import namespace_scope
from spark_on_k8s.api.utils import handle_exception
from spark_on_k8s.utils.async_app_manager import AsyncSparkAppManager
from spark_on_k8s.utils.console_models import expected_driver_uid
from spark_on_k8s.utils.spark_app_status import SparkAppTargetError

router = APIRouter(
    prefix="/app",
    tags=["spark-app"],
)

_DriverUidHeader = Annotated[
    list[str] | None,
    Header(
        alias="X-Spark-Driver-Uid", description="Require the driver UID from the observed pod. Send once."
    ),
]


def _driver_uid(values: list[str] | None) -> str | None:
    try:
        return expected_driver_uid(values)
    except ValueError as error:
        raise HTTPException(400, detail={"code": "invalid_request", "message": str(error)}) from error


_TARGET_ERRORS = {
    # Kubernetes refuses an identifier it cannot use as a label selector value: nothing changed.
    400: ("invalid_request", "Kubernetes rejected the application identifier."),
    422: ("invalid_request", "Kubernetes rejected the application identifier."),
    403: ("forbidden", "Access to the Spark application is forbidden."),
    404: ("application_not_found", "The Spark application was not found."),
    409: ("application_state", "The Spark application cannot be changed in its current state."),
    429: ("too_many_requests", "Kubernetes is busy. Retry the request shortly."),
}


def _target_error(e: Exception) -> HTTPException | None:
    """Count Kubernetes errors and report rejected actions without exposing upstream details."""
    # The pod exec upgrade reports throttling through aiohttp. Treat it
    # like a rejected REST call for both the counter and the response.
    if isinstance(e, WSServerHandshakeError) and e.status == 429:
        rejected = ApiException(status=e.status)
        rejected.headers = e.headers
        e = rejected
    count_kubernetes_error(e)
    # Kubernetes response decoding can raise ValueError after a mutation was accepted.
    status = e.status if isinstance(e, ApiException) else 409 if isinstance(e, SparkAppTargetError) else None
    if status not in _TARGET_ERRORS:
        return None
    code, message = _TARGET_ERRORS[status]
    headers = {}
    if isinstance(e, ApiException) and status == 429:
        # Kubernetes can supply a delay in seconds. Leave any retry to the caller.
        delay = (e.headers or {}).get("Retry-After", "")
        if delay.isascii() and delay.isdigit():
            headers["Retry-After"] = delay
    return HTTPException(
        status_code=400 if status == 422 else status,
        detail={"code": code, "message": message},
        headers=headers,
    )


@router.patch(
    "/{namespace}/{app_id}",
    summary="Kill a spark application",
    response_class=Response,
)
async def kill_app(namespace: str, app_id: str, driver_uid: _DriverUidHeader = None):
    """This endpoint kills a spark application by its app_id.

    It sends a SIGTERM to the init process of the driver pod (PID 1).
    """
    namespace_scope().require(namespace)
    uid = _driver_uid(driver_uid)
    async_spark_app_manager = AsyncSparkAppManager(
        k8s_client_manager=KubernetesClientSingleton.client_manager
    )
    try:
        await async_spark_app_manager.kill_app(namespace=namespace, app_id=app_id, expected_driver_uid=uid)
        return Response(status_code=200)
    except Exception as e:
        if (error := _target_error(e)) is not None:
            raise error from e
        return handle_exception(e, 500)


@router.delete(
    "/{namespace}/{app_id}",
    summary="Delete a spark application",
    response_class=Response,
)
async def delete_app(namespace: str, app_id: str, force: bool = False, driver_uid: _DriverUidHeader = None):
    """This endpoint deletes a spark application by its app_id.

    It deletes the driver pod, then the Kubernetes garbage collector
    will delete the executor pods and the other resources.
    """
    namespace_scope().require(namespace)
    uid = _driver_uid(driver_uid)
    async_spark_app_manager = AsyncSparkAppManager(
        k8s_client_manager=KubernetesClientSingleton.client_manager
    )
    try:
        await async_spark_app_manager.delete_app(
            namespace=namespace, app_id=app_id, force=force, expected_driver_uid=uid
        )
        return Response(status_code=200)
    except Exception as e:
        if (error := _target_error(e)) is not None:
            raise error from e
        return handle_exception(e, 500)
