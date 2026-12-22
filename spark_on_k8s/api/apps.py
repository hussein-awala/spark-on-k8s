from __future__ import annotations

from fastapi import APIRouter

# ruff: noqa: TCH002
from fastapi.responses import Response
from kubernetes_asyncio.client import ApiException, CoreV1Api, V1Pod
from pydantic import BaseModel

from spark_on_k8s.api import KubernetesClientSingleton
from spark_on_k8s.api.namespace_scope import namespace_scope
from spark_on_k8s.api.utils import kubernetes_error
from spark_on_k8s.utils.app_manager import SparkAppStatus, get_app_status

router = APIRouter(
    prefix="/apps",
    tags=["spark-apps"],
    responses={
        200: {
            "headers": {
                "X-Continue": {
                    "description": "Pass this token as continue_from unless its value is no-more-items.",
                    "required": True,
                    "schema": {"type": "string"},
                }
            }
        }
    },
)


class SparkApp(BaseModel):
    """App status."""

    app_id: str
    status: SparkAppStatus
    driver_logs: bool = False
    spark_ui_proxy: bool = False
    spark_history_proxy: bool = False


def _app_from_pod(pod: V1Pod) -> SparkApp:
    labels = pod.metadata.labels or {}
    app_id = labels.get("spark-app-id")
    return SparkApp(
        app_id=app_id or pod.metadata.name,
        status=get_app_status(pod) if pod.status else SparkAppStatus.Unknown,
        # The pod name can identify a row, but log and UI routes need the application ID.
        driver_logs=bool(app_id),
        spark_ui_proxy=bool(app_id) and labels.get("spark-ui-proxy", "").lower() == "true",
    )


async def _list_apps(namespace: str, max_per_page: int, continue_from: str) -> tuple[str, list[SparkApp]]:
    no_more_items = "no-more-items"
    if continue_from == no_more_items:
        return no_more_items, []
    core_client = CoreV1Api(await KubernetesClientSingleton.client())
    search_params = {
        "namespace": namespace,
        "label_selector": "spark-role=driver",
    }
    if max_per_page > 0:
        search_params["limit"] = max_per_page
    if continue_from:
        search_params["_continue"] = continue_from
    try:
        driver_pods = await core_client.list_namespaced_pod(**search_params)
    except ApiException as error:
        # Preserve the list endpoint's 400 for both malformed and expired tokens.
        invalid_cursor = bool(continue_from) and error.status in {400, 410, 422}
        raise kubernetes_error(error, invalid_cursor=invalid_cursor) from None
    return (
        driver_pods.metadata._continue if driver_pods.metadata._continue else no_more_items,
        [_app_from_pod(pod) for pod in driver_pods.items],
    )


@router.get("/list_apps")
async def list_apps_default_namespace(
    response: Response, max_per_page: int = 10, continue_from: str = ""
) -> list[SparkApp]:
    """List spark apps in the default namespace."""
    continue_from, apps = await _list_apps(
        namespace=namespace_scope().default,
        max_per_page=max_per_page,
        continue_from=continue_from,
    )
    response.headers["X-Continue"] = continue_from
    return apps


@router.get("/list_apps/{namespace}")
async def list_apps(
    response: Response, namespace: str, max_per_page: int = 10, continue_from: str = ""
) -> list[SparkApp]:
    """List spark apps in a namespace."""
    continue_from, apps = await _list_apps(
        namespace=namespace_scope().require(namespace),
        max_per_page=max_per_page,
        continue_from=continue_from,
    )
    response.headers["X-Continue"] = continue_from
    return apps
