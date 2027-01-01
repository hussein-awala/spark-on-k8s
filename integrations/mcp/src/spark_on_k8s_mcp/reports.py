"""Closed projections of redacted_report and the experimental run inspect response."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, field_validator, model_validator

Count = Annotated[int, Field(ge=0, lt=2**53)]


class ClosedModel(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid", allow_inf_nan=False)


class Finding(ClosedModel):
    code: Literal[
        "cause_unknown",
        "collection_incomplete",
        "container_failed",
        "crash_loop",
        "deadline_exceeded",
        "image_pull_failed",
        "insufficient_resources",
        "oom_killed",
        "permission_denied",
        "pvc_missing",
        "taint_mismatch",
        "unschedulable",
        "unknown",
    ]
    severity: Literal["info", "warning", "error", "unknown"]
    count: Annotated[int, Field(gt=0, lt=2**53)]


class Summary(ClosedModel):
    """0.14 summary, with no evidence of phase, role, time or output."""

    incomplete: bool
    inspected_pods: Count | None
    inspected_events: Count | None
    findings: list[Finding] = Field(max_length=52)


class LocatedFinding(Finding):
    pod_role: Literal["driver", "executor", "unknown"]
    container_class: Literal["main", "init", "other", "unknown"]
    attempt: Literal["current", "previous", "unknown"]


Gap = Literal[
    "events_denied",
    "events_unavailable",
    "events_limit",
    "executors_denied",
    "executors_unavailable",
    "executors_limit",
    "executor_ownership",
    "unknown",
]
Check = Literal[
    "verify_image_access",
    "check_scheduler",
    "check_permissions",
    "check_volume",
    "check_memory",
    "check_runtime",
    "inspect_termination",
    "check_coverage",
    "collect_evidence",
]


class Coverage(ClosedModel):
    pods: Count | None
    events: Count | None
    incomplete: bool
    gaps: list[Gap] = Field(max_length=8)

    @model_validator(mode="after")
    def check_gaps(self):
        if self.incomplete != bool(self.gaps) or self.gaps != sorted(set(self.gaps)):
            raise ValueError("Inconsistent coverage")
        return self


class Inspection(ClosedModel):
    schema_version: int = Field(ge=1, le=1)
    operation: Literal["run_inspect"]


class Incident(Inspection):
    error: None
    captured_at: str | None
    driver_phase: Literal["Pending", "Running", "Failed", "Succeeded", "Unknown"]
    output_verification: Literal["unknown"]
    coverage: Coverage
    findings: list[LocatedFinding] = Field(max_length=256)
    next_checks: list[Check] = Field(max_length=9)

    @field_validator("captured_at")
    @classmethod
    def check_utc(cls, value: str | None) -> str | None:
        if value is not None and (
            not value.endswith("+00:00") or datetime.fromisoformat(value).isoformat() != value
        ):
            raise ValueError("Expected a UTC timestamp")
        return value


class InspectionError(ClosedModel):
    code: Literal["identity_mismatch", "not_found", "timeout", "interrupted", "api_error", "operation_error"]


class FailedInspection(Inspection):
    error: InspectionError


REPORT = TypeAdapter(Summary | Incident | FailedInspection)
