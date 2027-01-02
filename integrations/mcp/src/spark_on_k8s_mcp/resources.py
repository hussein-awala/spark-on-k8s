"""Closed output schema for the optional SDK resource analysis."""

from __future__ import annotations

from typing import Annotated, Generic, Literal, TypeVar

from pydantic import Field

from spark_on_k8s_mcp.plans import Counts, Delta, Executors, Quantity, Requests
from spark_on_k8s_mcp.reports import ClosedModel

_T = TypeVar("_T")


class _Totals(ClosedModel, Generic[_T]):
    minimum: _T | None
    initial: _T | None
    maximum: _T | None


class _Limits(ClosedModel):
    cpu_cores: float | None = Field(gt=0)
    memory_mib: float | None = Field(gt=0)


class _Budget(ClosedModel):
    limits: _Limits
    passed: bool


class _Plan(ClosedModel):
    driver_requests: Requests | None
    executor_requests: Executors | None
    executor_counts: Counts | None
    total_requests: _Totals[Requests]
    budget: _Budget | None


class _ExecutorDelta(Delta):
    heap_mib: float
    overhead_mib: float
    off_heap_mib: float
    pyspark_mib: float


_SignedCount = Annotated[int, Field(gt=-(2**53), lt=2**53)]


class _CountDelta(ClosedModel):
    minimum: _SignedCount
    initial: _SignedCount
    maximum: _SignedCount | None


class _PlanDelta(ClosedModel):
    driver_requests: Delta | None
    executor_requests: _ExecutorDelta | None
    executor_counts: _CountDelta | None
    total_requests: _Totals[Delta]


class _PeakScenario(ClosedModel):
    baseline_seconds: float = Field(gt=0)
    candidate_seconds: float = Field(gt=0)
    cpu_core_hour_usd: Quantity
    memory_gib_hour_usd: Quantity
    baseline_usd: Quantity | None
    candidate_usd: Quantity | None
    delta_usd: float | None


class _Observed(ClosedModel):
    baseline_usd: Quantity
    candidate_usd: Quantity
    delta_usd: float


class _Cost(ClosedModel):
    peak_scenario: _PeakScenario | None
    observed: _Observed | None


class _Incident(ClosedModel):
    driver_phase: Literal["Pending", "Running", "Failed", "Succeeded", "Unknown"]
    incomplete: bool
    current_main_oom_roles: list[Literal["driver", "executor"]] = Field(max_length=2)
    previous_oom: bool
    other_oom: bool
    scheduling_pressure: bool


_Check = Literal[
    "resolve_unknown_peak",
    "align_budgets",
    "check_candidate_budget",
    "confirm_incident_matches_baseline",
    "collect_missing_evidence",
    "review_previous_oom",
    "identify_oom_container",
    "inspect_driver_retained_data",
    "inspect_executor_skew_and_overhead",
    "driver_memory_not_increased",
    "executor_memory_not_increased",
    "verify_scheduler_headroom",
    "check_executor_task_concurrency",
    "inspect_memory_tradeoff",
    "compare_executor_occupancy",
]
_Benchmark = Literal[
    "hold_input_code_and_cluster_constant",
    "isolate_one_change",
    "alternate_repeated_trials",
    "measure_duration_cpu_memory_spill_and_retries",
    "verify_output_equivalence",
    "compare_cost_per_successful_unit",
]


class ResourceAnalysis(ClosedModel):
    schema_version: int = Field(ge=1, le=1)
    operation: Literal["analyze_spark_resources"]
    error: None
    baseline: _Plan
    candidate: _Plan
    delta: _PlanDelta
    cost: _Cost
    incident: _Incident | None
    checks: list[_Check] = Field(max_length=15)
    benchmark: list[_Benchmark] = Field(max_length=6)


def analyze(
    baseline: dict, candidate: dict, *, incident: dict | None = None, costs: dict | None = None
) -> ResourceAnalysis:
    """Load the SDK only when the operator opts in to resource analysis."""
    try:
        from spark_on_k8s.tuning import analyze_spark_resources
    except ImportError:
        raise ValueError("Resource analysis requires an SDK with tuning support.") from None

    try:
        result = analyze_spark_resources(baseline, candidate, incident=incident, costs=costs)
        return ResourceAnalysis.model_validate(result)
    except ValueError:
        # Validation errors can contain arbitrary values from an incompatible SDK.
        raise ValueError("Cannot validate the Spark resource analysis.") from None
