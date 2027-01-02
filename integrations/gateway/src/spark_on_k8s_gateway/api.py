"""Authenticated, bounded control endpoints for the Spark Connect gateway."""

from __future__ import annotations

import asyncio
import json
import logging
from typing import TYPE_CHECKING, Annotated, Literal
from uuid import UUID  # noqa: TC003 - runtime validation of HTTP paths and JSON

from fastapi import APIRouter, Depends, FastAPI, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, ValidationError

from spark_on_k8s_gateway.contracts import GatewayError, Principal
from spark_on_k8s_gateway.named import install_named
from spark_on_k8s_gateway.placement import Placement, placement
from spark_on_k8s_gateway.telemetry import Fleet

if TYPE_CHECKING:
    from collections.abc import Callable

    from spark_on_k8s_gateway.contracts import Policy
    from spark_on_k8s_gateway.store import Store

_LOGGER = logging.getLogger(__name__)
_STATUS = {
    "invalid": 400,
    "unauthenticated": 401,
    "forbidden": 403,
    "conflict": 409,
    "lost": 410,
    "busy": 429,
    "unavailable": 503,
    "deadline": 504,
}


class _ControlRoute(APIRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def handle(request: Request) -> Response:
            try:
                response = await handler(request)
            except RequestValidationError:
                # FastAPI's default validation response includes the submitted values.
                response = JSONResponse({"detail": "Invalid request."}, 400)
            except GatewayError as error:
                response = JSONResponse({"detail": str(error)}, _STATUS.get(error.code, 503))
                if response.status_code == 401:
                    response.headers["WWW-Authenticate"] = "Bearer"
                if response.status_code == 429:
                    response.headers["Retry-After"] = "1"
            except Exception:
                # Never propagate a database error, private receipt or DSN to ASGI logs.
                _LOGGER.error("Gateway control request failed on %s", self.path)
                response = JSONResponse({"detail": "Gateway unavailable."}, 503)
            response.headers["Cache-Control"] = "no-store"
            return response

        return handle


class _Acquire(BaseModel):
    model_config = ConfigDict(extra="forbid")
    request_id: UUID
    slots: StrictInt = Field(gt=0)


class _Release(BaseModel):
    model_config = ConfigDict(extra="forbid")
    success: StrictBool


class _Reconcile(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["retry_delete", "verify_absence"]
    namespace_uid: UUID | None = None
    fenced: StrictBool = False


def _unique_fields(pairs):
    # A release with conflicting success flags must never authorize reuse.
    values = dict(pairs)
    if len(values) != len(pairs):
        raise ValueError
    return values


async def _body(request: Request) -> dict:
    if request.headers.get("content-type", "").partition(";")[0].strip().lower() != "application/json":
        raise GatewayError("invalid", "Send an application/json body.")
    buffer = bytearray()
    try:
        async with asyncio.timeout(10):
            async for chunk in request.stream():
                if len(buffer) + len(chunk) > 1024:
                    raise GatewayError("invalid", "Request exceeds 1 KiB.")
                buffer.extend(chunk)
    except TimeoutError:
        raise GatewayError("deadline", "Request body timed out.") from None
    try:
        value = json.loads(buffer, object_pairs_hook=_unique_fields)
        if not isinstance(value, dict):
            raise ValueError
    except ValueError:
        raise GatewayError("invalid", "Send one JSON object with unique fields.") from None
    return value


# Explicit response fields keep private receipts, backend addresses and credential
# references out of both the lease API and the operator console.
class _Lease(BaseModel):
    id: UUID
    request_id: UUID
    driver_id: UUID
    state: Literal["starting", "ready", "released", "failed", "expired"]
    app_id: str | None
    expires_at: str
    slots: int


class _OperatorLease(_Lease):
    driver_uid: str | None
    created_at: str
    ended_at: str | None
    principal: str
    profile: str


class _Driver(BaseModel):
    driver_uid: str | None
    id: UUID
    profile: str
    principal: str
    state: str
    app_id: str | None
    created_at: str
    updated_at: str
    draining: bool
    recovery: Literal["retry_delete", "verify_absence"] | None = None


class _Session(BaseModel):
    id: UUID
    lease_id: UUID
    state: str
    created_at: str


class _Run(BaseModel):
    lease: _OperatorLease
    sessions: list[_Session]
    next_after: UUID | None


class _Counts(BaseModel):
    drivers: int
    leases: int
    sessions: int


class _Overview(BaseModel):
    drivers: list[_Driver]
    leases: list[_OperatorLease]
    sessions: list[_Session]
    counts: _Counts
    telemetry: Fleet | None = None
    scheduler_enabled: bool = False


def make_app(
    store: Store, policies: dict[str, Policy], authenticate: Callable[[str], Principal], *, scheduler=None
) -> FastAPI:
    """Expose the lease lifecycle and operator views independently of the SQL listener."""
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, redirect_slashes=False)
    router = APIRouter(route_class=_ControlRoute)

    def authorize(request: Request, *, operator: bool = False) -> Principal:
        headers = request.headers.getlist("authorization")
        if len(headers) != 1 or not headers[0].startswith("Bearer ") or "," in headers[0]:
            raise GatewayError("unauthenticated", "A single bearer credential is required.")
        principal = authenticate(headers[0])
        if principal.operator != operator or (not operator and principal.profile not in policies):
            raise GatewayError("forbidden", "Access denied.")
        return principal

    @router.get("/healthz")
    def health():
        return {"status": "ok"}

    @router.get("/readyz")
    def ready():
        store.ping()
        return {"status": "ok"}

    @router.post("/v1/leases", response_model=_Lease)
    def acquire(request: Request, body: Annotated[dict, Depends(_body)]):
        principal = authorize(request)
        policy = policies[principal.profile]
        try:
            intent = _Acquire.model_validate(body)
        except ValidationError:
            raise GatewayError(
                "invalid", "Expected request_id (UUID) and slots (positive integer)."
            ) from None
        if intent.slots > policy.max_sessions:
            raise GatewayError("invalid", "Requested slots exceed the profile limit.")
        return store.acquire(principal, policy, str(intent.request_id), intent.slots)

    @router.get("/v1/leases/{lease_id}", response_model=_Lease)
    def status(request: Request, lease_id: UUID):
        return store.get(authorize(request), str(lease_id))

    @router.post("/v1/leases/{lease_id}/renew", response_model=_Lease)
    def renew(request: Request, lease_id: UUID):
        return store.renew(authorize(request), str(lease_id))

    @router.post("/v1/leases/{lease_id}/release", response_model=_Lease)
    def release(request: Request, lease_id: UUID, body: Annotated[dict, Depends(_body)]):
        principal = authorize(request)
        try:
            result = _Release.model_validate(body)
        except ValidationError:
            raise GatewayError("invalid", "Expected a boolean success field.") from None
        return store.release(principal, str(lease_id), success=result.success)

    @router.get("/v1/runs/{lease_id}", response_model=_Run)
    def run(request: Request, lease_id: UUID, after: UUID | None = None):
        authorize(request, operator=True)
        return store.run(str(lease_id), str(after) if after else None)

    @router.get("/v1/overview", response_model=_Overview)
    def overview(request: Request):
        authorize(request, operator=True)
        return {**store.snapshot(limit=100, policies=policies), "scheduler_enabled": scheduler is not None}

    @router.get("/v1/drivers/{driver_id}/placement", response_model=Placement)
    def inspect_placement(request: Request, driver_id: UUID):
        authorize(request, operator=True)
        return placement(store, policies, str(driver_id))

    @router.post("/v1/drivers/{driver_id}/drain", status_code=204)
    def drain(request: Request, driver_id: UUID):
        authorize(request, operator=True)
        store.drain(str(driver_id))
        return Response(status_code=204)

    @router.post("/v1/drivers/{driver_id}/reconcile", status_code=202)
    def reconcile(request: Request, driver_id: UUID, body: Annotated[dict, Depends(_body)]):
        operator = authorize(request, operator=True)
        try:
            intent = _Reconcile.model_validate(body)
        except ValidationError:
            raise GatewayError("invalid", "Invalid quarantine recovery request.") from None
        store.reconcile(
            operator,
            str(driver_id),
            intent.action,
            namespace_uid=str(intent.namespace_uid) if intent.namespace_uid else None,
            fenced=intent.fenced,
        )
        return Response(status_code=202)

    @router.get("/metrics")
    def metrics(request: Request):
        authorize(request, operator=True)
        snapshot = store.snapshot(limit=1, policies=policies)
        values = _Counts.model_validate(snapshot["counts"]).model_dump()
        if snapshot.get("telemetry") is not None:
            values.update(Fleet.model_validate(snapshot["telemetry"]).model_dump(exclude_none=True))
        lines = []
        for field, value in values.items():
            name = f"spark_gateway_{field}"
            lines.extend([f"# TYPE {name} gauge", f"{name} {value}"])
        return PlainTextResponse("\n".join(lines) + "\n", media_type="text/plain; version=0.0.4")

    install_named(router, store, policies, authorize, _body)
    if scheduler is not None:
        from spark_on_k8s_gateway.dispatch_api import mount

        mount(router, scheduler, authorize, _body)

    app.include_router(router)
    return app
