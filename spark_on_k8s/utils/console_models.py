from __future__ import annotations

import hashlib
import json
from collections import Counter
from datetime import datetime
from typing import Literal
from uuid import UUID  # noqa: TC003 - Pydantic resolves this type at runtime.

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from spark_on_k8s.diagnostics import _CHECKS, _GAPS, _REPORT_CODES, Diagnosis
from spark_on_k8s.utils.run import valid_driver_uid
from spark_on_k8s.utils.spark_app_status import SparkAppStatus  # noqa: TC001 - Runtime model field.

AIRFLOW_TASK_ANNOTATION = "spark-on-k8s.io/airflow-task"
# Selectable digest of one task instance, shared by all of its attempts.
AIRFLOW_TASK_KEY_LABEL = "spark-on-k8s.io/airflow-task-key"
# Readable, possibly altered values for people and dashboards; never used to select a driver.
AIRFLOW_DAG_ID_LABEL = "spark-on-k8s.io/airflow-dag-id"
AIRFLOW_TASK_ID_LABEL = "spark-on-k8s.io/airflow-task-id"


def expected_driver_uid(values: list[str] | None) -> str | None:
    """Parse one opaque UID, rejecting duplicate headers even when joined by a proxy."""
    if not values:
        return None
    if len(values) != 1 or not valid_driver_uid(values[0]):
        raise ValueError("Provide exactly one valid X-Spark-Driver-Uid header.")
    return values[0]


class AirflowTaskContext(BaseModel):
    """Non-secret task identity recorded on an operator-created driver pod."""

    dag_id: str = Field(min_length=1, max_length=250)
    run_id: str = Field(min_length=1, max_length=250)
    task_id: str = Field(min_length=1, max_length=250)
    map_index: int = Field(default=-1, ge=-1, strict=True)
    try_number: int = Field(ge=1, strict=True)
    region_id: UUID | None = None
    region_index: int | None = Field(default=None, ge=-1, strict=True)

    def owns_same_task(self, other: AirflowTaskContext) -> bool:
        # An Airflow retry may legitimately adopt its previous attempt's running pod.
        # Region identity disambiguates dynamic mappings that share a public map index.
        return (
            self.dag_id == other.dag_id
            and self.run_id == other.run_id
            and self.task_id == other.task_id
            and self.map_index == other.map_index
            and (self.region_id or UUID(int=0)) == (other.region_id or UUID(int=0))
            and (self.region_index if self.region_index is not None else self.map_index)
            == (other.region_index if other.region_index is not None else other.map_index)
        )

    def task_key(self) -> str:
        """Digest the identity compared by owns_same_task into a Kubernetes label value.

        Every attempt of one task instance has the same key, so a retry can select the
        drivers of earlier attempts. The try number is deliberately excluded.
        """
        identity = [
            self.dag_id,
            self.run_id,
            self.task_id,
            self.map_index,
            str(self.region_id or UUID(int=0)),
            self.region_index if self.region_index is not None else self.map_index,
        ]
        return hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()[:32]


class ConsoleApplication(BaseModel):
    """Display metadata shared by the standalone console and embedded clients."""

    app_id: str
    name: str
    namespace: str | None = None
    status: SparkAppStatus
    created_at: datetime | None = None
    driver_uid: str | None = None
    driver_cpu_request: str | None = None
    driver_memory_request: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None
    driver_pod: str | None = None
    image: str | None = None
    spark_version: str | None = None
    node_name: str | None = None
    driver_logs: bool = False
    spark_ui_proxy: bool = False
    spark_history_proxy: bool = False
    source: Literal["kubernetes", "history"]
    task_context: AirflowTaskContext | None = None


class ConsoleApplicationsPage(BaseModel):
    items: list[ConsoleApplication]
    next_cursor: str | None = None
    resource_version: str | None = None


class ConsoleHistory(BaseModel):
    items: list[ConsoleApplication]


class ConsoleDiagnostics(BaseModel):
    """Diagnosis and ownership metadata from the same inspected driver."""

    application: ConsoleApplication
    diagnosis: Diagnosis


class _IncidentFinding(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    code: Literal[*sorted(_REPORT_CODES | {"unknown"})]
    severity: Literal["info", "warning", "error", "unknown"]
    pod_role: Literal["driver", "executor", "unknown"]
    container_class: Literal["main", "init", "other", "unknown"]
    attempt: Literal["current", "previous", "unknown"]
    count: int = Field(ge=1, lt=2**53)


class _IncidentCoverage(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    pods: int | None = Field(ge=0, lt=2**53)
    events: int | None = Field(ge=0, lt=2**53)
    incomplete: bool
    gaps: list[Literal[*sorted(_GAPS)]] = Field(max_length=len(_GAPS))


class IncidentReport(BaseModel):
    """Only finite categories, counts and a UTC capture time may cross the task proxy."""

    model_config = ConfigDict(strict=True, extra="forbid")

    schema_version: Literal[1]
    operation: Literal["run_inspect"]
    error: None
    captured_at: str | None = Field(
        pattern=r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,6})?\+00:00$"
    )
    driver_phase: Literal["Pending", "Running", "Failed", "Succeeded", "Unknown"]
    output_verification: Literal["unknown"]
    coverage: _IncidentCoverage
    # At most one group per code, severity, role, container class and attempt.
    findings: list[_IncidentFinding] = Field(max_length=(len(_REPORT_CODES) + 1) * 4 * 3 * 4 * 3)
    next_checks: list[Literal[*sorted(set(_CHECKS.values()))]] = Field(max_length=len(set(_CHECKS.values())))

    @field_validator("captured_at")
    @classmethod
    def validate_time(cls, value: str | None) -> str | None:
        if value is not None:
            datetime.fromisoformat(value)
        return value


class ConsoleDiagnosticsWithIncident(ConsoleDiagnostics):
    incident: IncidentReport

    @model_validator(mode="after")
    def same_snapshot(self):
        report, incident = self.diagnosis, self.incident
        counts = Counter()
        for item in incident.findings:
            counts[item.code, item.severity] += item.count
        expected = {
            (item["code"], item["severity"]): item["count"] for item in report.redacted_report()["findings"]
        }
        if (
            self.application.status != incident.driver_phase
            or report.collected_at != incident.captured_at
            or report.inspected_pods != incident.coverage.pods
            or report.inspected_events != incident.coverage.events
            or report.incomplete != incident.coverage.incomplete
            or bool(incident.coverage.gaps) != report.incomplete
            or counts != expected
        ):
            raise ValueError("The incident report and diagnostics describe different snapshots.")
        return self
