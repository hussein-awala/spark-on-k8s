from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated

import httpx
from fastapi import APIRouter, Header, HTTPException, Query, Response
from kubernetes_asyncio import client as k8s
from pydantic import BaseModel, Field, TypeAdapter, ValidationError

from spark_on_k8s.api import AsyncHttpClientSingleton, KubernetesClientSingleton, logger
from spark_on_k8s.api.configuration import APIConfiguration
from spark_on_k8s.api.namespace_scope import namespace_scope
from spark_on_k8s.api.utils import kubernetes_error
from spark_on_k8s.utils.console_models import (
    AIRFLOW_TASK_ANNOTATION,
    AirflowTaskContext,
    ConsoleApplication,
    ConsoleApplicationsPage,
    ConsoleDiagnostics,
    ConsoleDiagnosticsWithIncident,
    ConsoleHistory,
    IncidentReport,
    expected_driver_uid,
)
from spark_on_k8s.utils.spark_app_status import SparkAppStatus, driver_container_name, get_app_status

if TYPE_CHECKING:
    from spark_on_k8s.diagnostics import Diagnosis

router = APIRouter(prefix="/webserver/api", tags=["console"])


class _ConsoleCapabilities(BaseModel):
    history_configured: bool


@router.get("/capabilities", response_model=_ConsoleCapabilities)
async def console_capabilities() -> _ConsoleCapabilities:
    """Expose configuration, without probing history availability or application data."""
    return _ConsoleCapabilities(history_configured=bool(APIConfiguration.SPARK_ON_K8S_API_SPARK_HISTORY_HOST))


class _HistoryAttempt(BaseModel):
    startTime: str | None = None
    startTimeEpoch: int | None = None
    endTime: str | None = None
    endTimeEpoch: int | None = None
    appSparkVersion: str | None = None


class _HistoryApplication(BaseModel):
    id: str = Field(min_length=1)
    name: str | None = None
    attempts: list[_HistoryAttempt] = Field(default_factory=list)


def _application_from_pod(pod: k8s.V1Pod, namespace: str) -> ConsoleApplication:
    labels = pod.metadata.labels or {}
    app_id = labels.get("spark-app-id")
    task_context = None
    annotation = (pod.metadata.annotations or {}).get(AIRFLOW_TASK_ANNOTATION)
    if annotation:
        try:
            task_context = AirflowTaskContext.model_validate_json(annotation)
        except ValidationError:
            pass
    container = state = None
    if pod.spec and pod.spec.containers:
        name = driver_container_name(pod)
        container = next(item for item in pod.spec.containers if item.name == name)
        statuses = pod.status.container_statuses if pod.status else None
        state = next((item.state for item in statuses or [] if item.name == name), None)
    requests = container.resources.requests or {} if container and container.resources else {}
    finished = state.terminated if state else None
    execution = finished or (state.running if state else None)
    return ConsoleApplication(
        app_id=app_id or pod.metadata.name,
        name=labels.get("spark-app-name") or app_id or pod.metadata.name,
        namespace=pod.metadata.namespace or namespace,
        status=get_app_status(pod) if pod.status else SparkAppStatus.Unknown,
        created_at=pod.metadata.creation_timestamp,
        driver_pod=pod.metadata.name,
        driver_uid=pod.metadata.uid,
        driver_cpu_request=requests.get("cpu"),
        driver_memory_request=requests.get("memory"),
        started_at=execution.started_at if execution else None,
        finished_at=finished.finished_at if finished else None,
        image=container.image if container else None,
        spark_version=labels.get("spark-version"),
        node_name=pod.spec.node_name if pod.spec else None,
        # Existing log/action endpoints target spark-app-id, not a pod-name fallback.
        driver_logs=bool(app_id),
        spark_ui_proxy=bool(app_id) and labels.get("spark-ui-proxy", "").lower() == "true",
        source="kubernetes",
        task_context=task_context,
    )


@router.get("/apps", response_model=ConsoleApplicationsPage)
async def list_applications(
    namespace: Annotated[
        str | None, Query(min_length=1, max_length=63, pattern=r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$")
    ] = None,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
    continue_from: str = "",
) -> ConsoleApplicationsPage:
    """List one Kubernetes page without requiring cluster-wide namespace access."""
    if continue_from == "no-more-items":
        return ConsoleApplicationsPage(items=[])
    scope = namespace_scope()
    namespace = scope.require(namespace or scope.default)
    try:
        client = k8s.CoreV1Api(await KubernetesClientSingleton.client())
        options = {"namespace": namespace, "label_selector": "spark-role=driver", "limit": limit}
        if continue_from:
            options["_continue"] = continue_from
        pods = await client.list_namespaced_pod(**options)
    except k8s.ApiException as error:
        # A malformed token is a client error. Keep the existing 410 for an expired page.
        if continue_from and error.status in {400, 422}:
            raise kubernetes_error(error, invalid_cursor=True) from None
        logger.exception("Console Kubernetes application listing failed")
        raise kubernetes_error(error) from error
    except Exception as error:
        logger.exception("Console Kubernetes client failed")
        raise HTTPException(
            status_code=502,
            detail={"code": "kubernetes_unavailable", "message": "Kubernetes is unavailable."},
        ) from error
    return ConsoleApplicationsPage(
        items=[_application_from_pod(pod, namespace) for pod in pods.items],
        next_cursor=pods.metadata._continue or None,
        resource_version=(
            pods.metadata.resource_version if APIConfiguration.SPARK_ON_K8S_API_WATCH_ENABLED else None
        ),
    )


def _history_time(epoch: int | None, value: str | None) -> datetime | None:
    try:
        if epoch is not None:
            return datetime.fromtimestamp(epoch / 1000, tz=UTC) if epoch >= 0 else None
        if value:
            timestamp = value.removesuffix("GMT")
            parsed = datetime.fromisoformat(timestamp)
            return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    except (ValueError, OverflowError, OSError):
        pass
    return None


@router.get("/history", response_model=ConsoleHistory)
async def list_history() -> ConsoleHistory:
    """List completed history records independently of live Kubernetes applications."""
    host = APIConfiguration.SPARK_ON_K8S_API_SPARK_HISTORY_HOST
    if not host:
        raise HTTPException(
            status_code=412,
            detail={"code": "history_not_configured", "message": "Spark History Server is not configured."},
        )
    base_url = host if "://" in host else f"http://{host}"
    try:
        response = await AsyncHttpClientSingleton.client().get(
            f"{base_url.rstrip('/')}/api/v1/applications", params={"status": "completed"}
        )
        response.raise_for_status()
        applications = TypeAdapter(list[_HistoryApplication]).validate_python(response.json())
    except (httpx.HTTPError, httpx.InvalidURL, ValueError) as error:
        logger.exception("Console Spark History Server listing failed")
        raise HTTPException(
            status_code=502,
            detail={"code": "history_unavailable", "message": "Spark History Server is unavailable."},
        ) from error
    items = []
    for application in applications:
        attempt = application.attempts[0] if application.attempts else None
        started = _history_time(attempt.startTimeEpoch, attempt.startTime) if attempt else None
        finished = _history_time(attempt.endTimeEpoch, attempt.endTime) if attempt else None
        items.append(
            ConsoleApplication(
                app_id=application.id,
                name=application.name or application.id,
                status=SparkAppStatus.Unknown,
                created_at=started,
                started_at=started,
                finished_at=finished if not started or not finished or finished >= started else None,
                spark_version=attempt.appSparkVersion if attempt else None,
                spark_history_proxy=True,
                source="history",
            )
        )
    return ConsoleHistory(items=items)


@router.get("/apps/{namespace}/pods/{driver_pod}", response_model=ConsoleApplication)
async def get_application_by_pod(namespace: str, driver_pod: str) -> ConsoleApplication:
    """Resolve an existing driver reference without deriving a potentially truncated app ID."""
    namespace_scope().require(namespace)
    try:
        client = k8s.CoreV1Api(await KubernetesClientSingleton.client())
        pod = await client.read_namespaced_pod(namespace=namespace, name=driver_pod)
    except k8s.ApiException as error:
        logger.exception("Console Kubernetes driver lookup failed")
        raise kubernetes_error(error) from error
    except Exception as error:
        logger.exception("Console Kubernetes client failed")
        raise HTTPException(
            status_code=502,
            detail={"code": "kubernetes_unavailable", "message": "Kubernetes is unavailable."},
        ) from error
    if (pod.metadata.labels or {}).get("spark-role") != "driver":
        raise HTTPException(
            status_code=404,
            detail={"code": "application_not_found", "message": "The Spark driver was not found."},
        )
    return _application_from_pod(pod, namespace)


_DriverUidHeader = Annotated[list[str] | None, Header(alias="X-Spark-Driver-Uid")]


def _diagnostic_uid(namespace: str, values: list[str] | None, *, required: bool = False) -> str | None:
    namespace_scope().require(namespace)
    try:
        uid = expected_driver_uid(values)
        if required and uid is None:
            raise ValueError("Provide the observed X-Spark-Driver-Uid header.")
    except ValueError as error:
        raise HTTPException(400, detail={"code": "invalid_request", "message": str(error)}) from error
    return uid


@router.get(
    "/apps/{namespace}/pods/{driver_pod}/diagnostics",
    response_model=ConsoleDiagnosticsWithIncident | ConsoleDiagnostics,
)
async def diagnose_application(
    namespace: str,
    driver_pod: str,
    response: Response,
    pod_limit: Annotated[int, Query(ge=1, le=50)] = 20,
    event_limit: Annotated[int, Query(ge=1, le=200)] = 100,
    driver_uid: _DriverUidHeader = None,
) -> ConsoleDiagnostics:
    """Return display metadata and diagnostics. A matching UID also enables incident export."""
    uid = _diagnostic_uid(namespace, driver_uid)
    pod, report = await _collect(namespace, driver_pod, uid, pod_limit, event_limit)
    response.headers["Cache-Control"] = "no-store"
    application = _application_from_pod(pod, namespace)
    if uid is not None:
        return ConsoleDiagnosticsWithIncident(
            application=application, diagnosis=report, incident=report.incident_report()
        )
    return ConsoleDiagnostics(application=application, diagnosis=report)


@router.get("/apps/{namespace}/pods/{driver_pod}/incident", response_model=IncidentReport)
async def inspect_incident(
    namespace: str,
    driver_pod: str,
    response: Response,
    driver_uid: _DriverUidHeader = None,
    omit_time: bool = False,
    pod_limit: Annotated[int, Query(ge=1, le=50)] = 20,
    event_limit: Annotated[int, Query(ge=1, le=200)] = 100,
) -> dict:
    """Return only the redacted snapshot for the driver matching X-Spark-Driver-Uid."""
    uid = _diagnostic_uid(namespace, driver_uid, required=True)
    _, report = await _collect(namespace, driver_pod, uid, pod_limit, event_limit)
    response.headers["Cache-Control"] = "no-store"
    return report.incident_report(include_time=not omit_time)


async def _collect(
    namespace: str, driver_pod: str, uid: str | None, pod_limit: int, event_limit: int
) -> tuple[k8s.V1Pod, Diagnosis]:
    from spark_on_k8s.diagnostics import collect_diagnosis_async, validate_target

    try:
        validate_target(namespace, driver_pod)
    except ValueError as error:
        raise HTTPException(400, detail={"code": "invalid_target", "message": str(error)}) from error
    try:
        client = k8s.CoreV1Api(await KubernetesClientSingleton.client())
        pod = await client.read_namespaced_pod(namespace=namespace, name=driver_pod, _request_timeout=5)
        if (pod.metadata.labels or {}).get("spark-role") != "driver":
            raise HTTPException(
                404, detail={"code": "application_not_found", "message": "The Spark driver was not found."}
            )
        if uid is not None and (
            pod.metadata.uid != uid or pod.metadata.name != driver_pod or pod.metadata.namespace != namespace
        ):
            raise HTTPException(
                409, detail={"code": "identity_mismatch", "message": "The driver identity changed."}
            )
        report = await collect_diagnosis_async(
            client,
            pod,
            namespace=namespace,
            pod_limit=pod_limit,
            event_limit=event_limit,
        )
    except k8s.ApiException as error:
        raise kubernetes_error(error) from error
    except ValueError as error:
        raise HTTPException(
            409,
            detail={
                "code": "identity_unavailable",
                "message": "The driver has no usable Spark application identity.",
            },
        ) from error
    except HTTPException:
        raise
    except Exception as error:
        raise HTTPException(
            502,
            detail={"code": "diagnostics_unavailable", "message": "Kubernetes diagnostics are unavailable."},
        ) from error
    return pod, report
