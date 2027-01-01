"""Project two offline job plans onto numeric capacity and evaluate their common ceiling."""

from __future__ import annotations

from typing import Annotated

from pydantic import Field, model_validator

from spark_on_k8s_mcp.reports import ClosedModel, Count

Quantity = Annotated[float, Field(ge=0)]


class Requests(ClosedModel):
    cpu_cores: Quantity
    memory_mib: Quantity


class Budget(ClosedModel):
    cpu_cores: float = Field(gt=0)
    memory_mib: float = Field(gt=0)


class Executors(Requests):
    heap_mib: Quantity
    overhead_mib: Quantity
    off_heap_mib: Quantity
    pyspark_mib: Quantity

    @model_validator(mode="after")
    def check_memory(self):
        # Match resource_envelope's floating-point addition order, even for an unknown peak.
        if self.memory_mib != self.heap_mib + self.overhead_mib + self.off_heap_mib + self.pyspark_mib:
            raise ValueError("Inconsistent executor memory")
        return self


class Counts(ClosedModel):
    minimum: Count
    initial: Count
    maximum: Count | None

    @model_validator(mode="after")
    def check_range(self):
        if self.minimum > self.initial or (self.maximum is not None and self.initial > self.maximum):
            raise ValueError("Inconsistent executor counts")
        return self


class Plan(ClosedModel):
    driver_requests: Requests | None
    executor_requests: Executors | None
    executor_counts: Counts | None
    peak: Requests | None
    passed: bool


class Delta(ClosedModel):
    cpu_cores: float
    memory_mib: float


class Comparison(ClosedModel):
    limits: Budget
    baseline: Plan
    candidate: Plan
    peak_delta: Delta | None


def _project(raw: dict) -> tuple[Budget, Plan]:
    # The full manifest and explanations can contain arbitrary operator data.
    # Select fields explicitly and never carry free text into the result.
    version = raw["schema_version"]
    if type(version) is not int or version != 1 or raw["preview"] is not True:
        raise ValueError("Expected a v1 preview")
    capacity, budget = raw["capacity"], raw["budget"]
    limits = Budget.model_validate(budget["limits"])
    plan = Plan(
        driver_requests=capacity["driver_requests"],
        executor_requests=capacity["executor_requests"],
        executor_counts=capacity["executor_counts"],
        peak=capacity["total_requests"]["maximum"],
        passed=budget["passed"],
    )
    if not isinstance(capacity["unknown"], list) or bool(capacity["unknown"]) != (plan.peak is None):
        raise ValueError("Inconsistent capacity")
    driver, executor, counts = plan.driver_requests, plan.executor_requests, plan.executor_counts
    if plan.peak is not None:
        if driver is None or executor is None or counts is None or counts.maximum is None:
            raise ValueError("Missing peak inputs")
        if plan.peak != Requests(
            cpu_cores=driver.cpu_cores + executor.cpu_cores * counts.maximum,
            memory_mib=driver.memory_mib + executor.memory_mib * counts.maximum,
        ):
            raise ValueError("Inconsistent peak")
    passed = (
        plan.peak is not None
        and plan.peak.cpu_cores <= limits.cpu_cores
        and plan.peak.memory_mib <= limits.memory_mib
    )
    violations = budget["violations"]
    if plan.passed != passed or not isinstance(violations, list) or bool(violations) == passed:
        raise ValueError("Inconsistent budget")
    return limits, plan


def compare(baseline: dict, candidate: dict) -> Comparison:
    limits, before = _project(baseline)
    other_limits, after = _project(candidate)
    if limits != other_limits:
        raise ValueError("Budgets must match")
    delta = None
    if before.peak is not None and after.peak is not None:
        delta = Delta(
            cpu_cores=after.peak.cpu_cores - before.peak.cpu_cores,
            memory_mib=after.peak.memory_mib - before.peak.memory_mib,
        )
    return Comparison(limits=limits, baseline=before, candidate=after, peak_delta=delta)
