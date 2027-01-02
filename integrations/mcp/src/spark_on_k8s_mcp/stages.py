"""One fixed Spark History Server selection, exposed as a no-argument MCP read."""

from __future__ import annotations

import asyncio
import threading
import time
from typing import TYPE_CHECKING, Annotated, Literal

from pydantic import Field, model_validator

from spark_on_k8s_mcp.reports import ClosedModel, Count

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Sequence

    from spark_on_k8s.utils.run import RunHandle

MAX_READS = 60
Metric = Annotated[float, Field(ge=0, lt=2**53)]
StageId = Annotated[int, Field(ge=0, lt=2**31)]
Hint = Literal[
    "stage_failed",
    "stage_retry",
    "task_failures",
    "spill",
    "gc_pressure",
    "duration_tail",
    "possible_input_skew",
    "possible_shuffle_read_skew",
]
Gap = Literal["stage_not_found", "stage_unfinished_or_unknown", "counters_missing", "task_summary_missing"]


class Distribution(ClosedModel):
    p50: Metric
    p95: Metric
    max: Metric

    @model_validator(mode="after")
    def ordered(self):
        if not self.p50 <= self.p95 <= self.max:
            raise ValueError("Inconsistent quantiles")
        return self


class Stage(ClosedModel):
    stage_id: StageId
    attempt_id: StageId
    status: Literal["ACTIVE", "COMPLETE", "FAILED", "PENDING", "SKIPPED", "UNKNOWN"]
    num_tasks: Count | None
    completed_tasks: Count | None
    failed_tasks: Count | None
    killed_tasks: Count | None
    executor_run_ms: Count | None
    gc_ms: Count | None
    memory_spill_bytes: Count | None
    disk_spill_bytes: Count | None
    shuffle_read_bytes: Count | None
    shuffle_write_bytes: Count | None
    task_duration_ms: Distribution | None
    task_input_bytes: Distribution | None
    task_shuffle_read_bytes: Distribution | None
    hints: list[Hint] = Field(max_length=8)
    gaps: list[Gap] = Field(max_length=4)


class StageReport(ClosedModel):
    schema_version: int = Field(ge=1, le=1)
    operation: Literal["run_stages"]
    error: None
    application_phase: Literal["completed", "incomplete"]
    correlation: Literal["application_id", "application_attempt"]
    driver_uid_verified: Literal[False]
    incomplete: bool
    stages: list[Stage] = Field(min_length=1, max_length=10)

    @model_validator(mode="after")
    def coverage(self):
        if self.incomplete != (
            self.application_phase == "incomplete" or any(row.gaps for row in self.stages)
        ):
            raise ValueError("Inconsistent coverage")
        return self


def bind_stages(
    run: RunHandle,
    *,
    history_url: str,
    stages: Sequence[str],
    application_attempt_id: str | None = None,
    timeout: float = 10,
) -> Callable[[], Awaitable[StageReport]]:
    """Bind immutable operator input without loading the SDK in offline-only installations."""
    try:
        from spark_on_k8s.stage_analysis import (
            StageAnalysisError,
            analyze_stages,
            parse_stage,
            validate_stage_request,
        )
    except ImportError:
        raise ValueError("Stage analysis requires a compatible spark-on-k8s installation.") from None

    if not 1 <= len(stages) <= 10:
        raise ValueError("Select one to ten stage attempts.")
    pairs = tuple(parse_stage(token) for token in stages)
    options = {"history_url": history_url, "stages": pairs, "application_attempt_id": application_attempt_id}
    validate_stage_request(run, timeout=timeout, **options)
    busy = threading.Lock()
    reads_left = MAX_READS

    def collect(deadline):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError
        try:
            result = analyze_stages(run, timeout=min(timeout, remaining), **options)
            report = StageReport.model_validate(result)
            if tuple((row.stage_id, row.attempt_id) for row in report.stages) != pairs:
                raise ValueError
            return report
        except StageAnalysisError as error:
            if error.code == "timeout":
                raise TimeoutError from None
            raise ValueError(error.code) from None
        except Exception:
            # Validation errors can contain arbitrary values from the HTTP response.
            raise ValueError("Invalid stage report.") from None

    def finished(future):
        busy.release()
        if not future.cancelled():
            future.exception()  # Drain errors even if the caller cancelled or timed out.

    async def read():
        nonlocal reads_left
        if not busy.acquire(blocking=False):
            raise ValueError("A stage read is already in progress.")
        try:
            if not reads_left:
                raise ValueError("Stage read limit reached.")
            reads_left -= 1
            pending = asyncio.get_running_loop().run_in_executor(None, collect, time.monotonic() + timeout)
        except BaseException:
            busy.release()
            raise
        try:
            # A timeout must not cancel the underlying work or log its late errors.
            if not pending.done():
                done, _ = await asyncio.wait({pending}, timeout=timeout)
                if not done:
                    raise TimeoutError
            return pending.result()
        finally:
            # Awaiting an already finished result need not yield to scheduled callbacks.
            if pending.done():
                finished(pending)
            else:
                # A cancelled or timed-out caller leaves the worker holding the slot.
                pending.add_done_callback(finished)

    return read
