"""Offline comparison of two operator-selected private Spark evidence files."""

from __future__ import annotations

from typing import TYPE_CHECKING, Annotated, Literal

from pydantic import AfterValidator, ConfigDict, Field

from spark_on_k8s_mcp.reports import ClosedModel, Incident

if TYPE_CHECKING:
    from pathlib import Path

Stamp = Annotated[str, AfterValidator(Incident.check_utc)]
Number = Annotated[float, Field(ge=0, lt=2**53)]
Count = Annotated[int, Field(ge=0, lt=2**53)]
Fact = Literal[
    "driver_cpu_request_cores",
    "driver_cpu_limit_cores",
    "driver_memory_request_mib",
    "driver_memory_limit_mib",
    "max_runtime_seconds",
    "app_name_sha256",
    "app_path_sha256",
    "driver_image_sha256",
    "driver_image_id_sha256",
    "spark.driver.memory",
    "spark.executor.cores",
    "spark.executor.memory",
    "spark.executor.memoryOverhead",
    "spark.executor.instances",
    "spark.dynamicAllocation.enabled",
    "spark.dynamicAllocation.minExecutors",
    "spark.dynamicAllocation.initialExecutors",
    "spark.dynamicAllocation.maxExecutors",
    "spark.sql.adaptive.enabled",
    "spark.sql.shuffle.partitions",
]


class Facts(ClosedModel):
    # Preserve the SDK's literal property keys in both the schema and the result.
    model_config = ConfigDict(serialize_by_alias=True)

    driver_cpu_request_cores: Number | None
    driver_cpu_limit_cores: Number | None
    driver_memory_request_mib: Number | None
    driver_memory_limit_mib: Number | None
    max_runtime_seconds: Count | None
    driver_memory: Number | None = Field(alias="spark.driver.memory")
    executor_cores: Count | None = Field(alias="spark.executor.cores")
    executor_memory: Number | None = Field(alias="spark.executor.memory")
    executor_overhead: Number | None = Field(alias="spark.executor.memoryOverhead")
    executor_instances: Count | None = Field(alias="spark.executor.instances")
    dynamic: bool | None = Field(alias="spark.dynamicAllocation.enabled")
    initial: Count | None = Field(alias="spark.dynamicAllocation.initialExecutors")
    minimum: Count | None = Field(alias="spark.dynamicAllocation.minExecutors")
    maximum: Count | None = Field(alias="spark.dynamicAllocation.maxExecutors")
    adaptive: bool | None = Field(alias="spark.sql.adaptive.enabled")
    shuffle: Count | None = Field(alias="spark.sql.shuffle.partitions")


class Provenance(ClosedModel):
    source: Literal["kubernetes"]
    started_at: Stamp
    completed_at: Stamp
    driver_created_at: Stamp | None
    driver_finished_at: Stamp | None
    pod_limit: int = Field(ge=1, le=50)
    event_limit: int = Field(ge=1, le=200)


class OwnerCheck(ClosedModel):
    source: Literal["commit_manifest", "catalog_transaction", "dataset_validation"]
    checked_at: Stamp
    result: Literal["passed", "failed"]


class Observation(ClosedModel):
    incident: Incident
    facts: Facts
    provenance: Provenance
    output_check: OwnerCheck | None


class Comparison(ClosedModel):
    schema_version: int = Field(ge=1, le=1)
    operation: Literal["run_compare"]
    error: None
    same_recorded_identity: bool
    changed_facts: list[Fact] = Field(max_length=20)
    unknown_facts: list[Fact] = Field(max_length=20)
    before: Observation
    after: Observation


def compare_spark_runs(before_bundle: Path, after_bundle: Path) -> Comparison:
    """Load once at startup. Existing report and plan tools require no core install."""
    try:
        from spark_on_k8s.evidence import compare_runs, load_bundle
    except ImportError:
        raise ValueError("Run comparison requires a core with evidence support") from None
    result = compare_runs(load_bundle(before_bundle), load_bundle(after_bundle))
    return Comparison.model_validate(result)
