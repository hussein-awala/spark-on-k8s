"""An offline catalog preview with no execution capability."""

from __future__ import annotations

from typing import Literal

from spark_on_k8s_mcp.reports import ClosedModel, Count
from spark_on_k8s_mcp.tools import Tool


class Request(ClosedModel):
    check: Literal["embedding_coverage", "duplicate_ids", "null_fields"]
    dataset_ref: Literal["support_docs"]
    snapshot_ref: Literal["last_closed", "reconciled"]


class Limits(ClosedModel):
    cpu_cores: Literal[2]
    memory_mib: Literal[3072]


class CheckPlan(Request):
    state: Literal["planned"]
    max_requests: Limits
    max_runtime: Count
    create_seconds: Count
    ready_seconds: Count
    query_seconds: Count
    input_rows: Count
    output: Literal["one synthetic aggregate"]
    effects_if_executed: list[
        Literal["temporary private Connect server", "private receipts and aggregate manifest"]
    ]


def planning_tools() -> dict[str, Tool]:
    from spark_on_k8s.workspace import plan_check

    async def plan(args):
        return CheckPlan.model_validate(plan_check(args))

    return {
        "plan_spark_check": Tool(
            "Preview one named synthetic check offline. This does not verify data, authorize "
            "execution or contact Spark. Execution requires a separate operator decision.",
            CheckPlan.model_json_schema(),
            plan,
            request_model=Request,
        )
    }
