"""Authenticated batch scheduler routes. The approved document never crosses this boundary."""

from __future__ import annotations

from typing import Literal
from uuid import UUID  # noqa: TC003

from fastapi import Depends, Request  # noqa: TC002 - FastAPI
from pydantic import AwareDatetime, BaseModel, ValidationError

from spark_on_k8s_gateway.contracts import GatewayError
from spark_on_k8s_gateway.dispatch import Intent, Series


class _HeldJob(BaseModel):
    id: UUID
    state: Literal["dispatching", "running", "cancelling", "unknown"]
    since: AwareDatetime
    cpu_millis: int
    memory_mib: int


class _Queue(BaseModel):
    observed_at: AwareDatetime
    queued: int
    scheduled: int
    max_queued: int
    active: int
    unresolved: int
    max_running: int
    held_cpu_millis: int
    held_memory_mib: int
    cpu_millis: int
    memory_mib: int
    jobs: list[_HeldJob]
    next_after: UUID | None


def mount(router, queue, authorize, body):
    payload = Depends(body)

    @router.get("/v1/templates/{template}")
    def details(request: Request, template: str):
        user = authorize(request)
        queue.check()
        return queue.template(user, template)

    @router.post("/v1/jobs")
    def submit(request: Request, data: dict = payload):
        user = authorize(request)
        try:
            intent = Intent.model_validate(data)
        except ValidationError:
            raise GatewayError("invalid", "Invalid job request.") from None
        return queue.submit(user, intent)

    @router.post("/v1/jobs/series")
    def submit_series(request: Request, data: dict = payload):
        user = authorize(request)
        try:
            series = Series.model_validate(data)
        except ValidationError:
            raise GatewayError("invalid", "Invalid job series.") from None
        return queue.series(user, series)

    @router.get("/v1/jobs")
    def recent(request: Request):
        return queue.recent(authorize(request))

    @router.get("/v1/jobs/{job_id}")
    def status(request: Request, job_id: UUID):
        return queue.get(authorize(request), str(job_id))

    @router.post("/v1/jobs/{job_id}/cancel")
    def cancel(request: Request, job_id: UUID):
        return queue.get(authorize(request), str(job_id), cancel=True)

    @router.get("/v1/operator/queue", response_model=_Queue)
    def inspect_queue(
        request: Request, view: Literal["unknown", "active"] = "unknown", after: UUID | None = None
    ):
        authorize(request, operator=True)
        return queue.snapshot(unknown=view == "unknown", after=str(after) if after else "")

    @router.get("/v1/operator/jobs/unknown")
    def unknown(request: Request):
        authorize(request, operator=True)
        return queue.unresolved()

    @router.post("/v1/operator/jobs/{job_id}/reconcile", status_code=204)
    def reconcile(request: Request, job_id: UUID, proof: dict = payload):
        operator = authorize(request, operator=True)
        if set(proof) != {"worker_fenced", "resources_absent"} or any(v is not True for v in proof.values()):
            raise GatewayError("invalid", "Fence the worker and confirm cleanup before reconciliation.")
        queue.reconcile(operator, str(job_id))
