"""Serve approved Spark artifacts or live receipt-bound observations over MCP stdio."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
from pathlib import Path
from typing import TYPE_CHECKING

from mcp import types
from mcp.server import Server
from mcp.server.stdio import stdio_server

from spark_on_k8s_mcp.bundles import compare_spark_runs
from spark_on_k8s_mcp.plans import compare
from spark_on_k8s_mcp.reports import REPORT
from spark_on_k8s_mcp.resources import analyze
from spark_on_k8s_mcp.tools import Tool

if TYPE_CHECKING:
    from pydantic import BaseModel

DESCRIPTIONS = {
    "analyze_spark_resources": (
        "Review requested resources and optional operator-supplied incident and cost assumptions. "
        "Check unresolved constraints before benchmarking. No run, price lookup or promotion."
    ),
    "compare_spark_runs": (
        "Compare two approved saved run observations. Unknown facts cannot establish a change. "
        "Owner assertions do not verify a data commit. No live lookup."
    ),
    "inspect_spark_run": (
        "Read one saved Spark inspection or 0.14 summary. No live lookup. A summary lacks role and phase. "
        "Neither report verifies data output, run identity or scheduler state."
    ),
    "compare_spark_plans": (
        "Compare two approved offline previews under the same CPU and MiB budget. "
        "Peak delta is candidate minus baseline. Null peak is unknown. No admission or usage data."
    ),
}


def _unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON keys")
    return result


def _finite(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Non-finite number")
    return number


def _load(path: Path, limit: int) -> dict:
    if path.is_symlink() or not path.is_file():
        raise ValueError("Expected a regular file")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("Oversized input")
    obj = json.loads(data.decode(), object_pairs_hook=_unique, parse_float=_finite, parse_constant=_finite)
    if not isinstance(obj, dict):
        raise ValueError("Expected a JSON object")
    return obj


def saved_tools(results: dict[str, BaseModel]) -> dict[str, Tool]:
    def saved(name, result):
        async def read(_args):
            return result

        return Tool(DESCRIPTIONS[name], type(result).model_json_schema(), read)

    return {name: saved(name, result) for name, result in results.items()}


async def serve(tools: dict[str, Tool]) -> None:
    async def list_tools(_context, _params):
        return types.ListToolsResult(tools=[tool.definition(name) for name, tool in tools.items()])

    async def call_tool(_context, params):
        tool = tools.get(params.name)
        args = params.arguments or {}
        if tool is None or not tool.accepts(args):
            return types.CallToolResult(
                isError=True,
                content=[
                    types.TextContent(type="text", text="Use a configured tool with its declared inputs.")
                ],
            )
        try:
            result = await tool.invoke(args)
        except Exception:
            # Never include arguments, validation errors or worker exceptions in protocol errors.
            return types.CallToolResult(
                isError=True,
                content=[types.TextContent(type="text", text="Tool unavailable. Ask the operator to check.")],
            )
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=result.model_dump_json())],
            structuredContent=result.model_dump(mode="json"),
        )

    server = Server("spark-on-k8s-mcp", on_list_tools=list_tools, on_call_tool=call_tool)
    async with stdio_server() as (reader, writer):
        await server.run(reader, writer, server.create_initialization_options())


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, "Invalid Spark MCP configuration. See --help.\n")


async def _serve_live(args) -> None:
    from spark_on_k8s_mcp.live import live_tools

    async with live_tools(args.kubeconfig, args.context, args.namespace, args.receipt) as tools:
        await serve(tools)


def _history_tools(args) -> dict[str, Tool]:
    from spark_on_k8s.utils.run import RunHandle

    from spark_on_k8s_mcp.stages import StageReport, bind_stages

    path = args.receipt[0]
    if path.is_symlink() or not path.is_file():
        raise ValueError("Invalid receipt file")
    read = bind_stages(
        RunHandle.from_receipt(path),
        history_url=args.history_url,
        stages=args.stage,
        application_attempt_id=args.application_attempt_id,
    )

    async def invoke(_args):
        return await read()

    return {
        "analyze_spark_stages": Tool(
            "Read selected stage metrics from one approved Spark History Server. "
            "Correlation by application and attempt does not verify driver UID or output.",
            StageReport.model_json_schema(),
            invoke,
            remote=True,
        )
    }


def main() -> None:
    parser = _Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--report", type=Path, help="Saved inspection or 0.14 redacted report")
    parser.add_argument("--baseline", type=Path, help="Baseline job plan JSON with both budgets")
    parser.add_argument("--candidate", type=Path, help="Candidate job plan JSON with the same budgets")
    parser.add_argument("--preview", action="store_true", help="Print the tool results and exit")
    parser.add_argument("--before-bundle", type=Path, help="Private evidence bundle for the earlier run")
    parser.add_argument("--after-bundle", type=Path, help="Private evidence bundle for the later run")
    parser.add_argument("--analyze-resources", action="store_true", help="Analyze both selected plans")
    parser.add_argument(
        "--costs", type=Path, help="Pricing assumptions or observed costs for resource analysis"
    )
    live = parser.add_argument_group("live mode (separate from saved artifacts)")
    live.add_argument("--live", action="store_true", help="Enable receipt-bound live inspection")
    live.add_argument("--kubeconfig", type=Path, help="Trusted static kubeconfig with embedded credentials")
    live.add_argument("--context", help="Exact kubeconfig context")
    live.add_argument("--namespace", help="Required namespace for all approved receipts")
    parser.add_argument(
        "--receipt", type=Path, action="append", help="Approved receipt, repeat up to 10 times"
    )
    history = parser.add_argument_group("history mode (one receipt, separate from Kubernetes)")
    history.add_argument("--history-url", help="Trusted Spark History Server base URL")
    history.add_argument("--stage", action="append", help="Stage ID:attempt ID, repeat up to 10 times")
    history.add_argument("--application-attempt-id", help="Exact Spark application attempt, if present")
    parser.add_argument("--plan-checks", action="store_true", help="Plan named synthetic checks offline")
    args = parser.parse_args()
    live_args = (args.kubeconfig, args.context, args.namespace, args.receipt)
    saved = any(
        (
            args.report,
            args.baseline,
            args.candidate,
            args.before_bundle,
            args.after_bundle,
            args.analyze_resources,
            args.costs,
        )
    )
    history_selected = any(v is not None for v in (args.history_url, args.stage, args.application_attempt_id))
    if args.plan_checks:
        if saved or args.live or args.preview or history_selected or any(v is not None for v in live_args):
            parser.error("Workspace planning requires its own session.")
        from spark_on_k8s_mcp.checks import planning_tools

        try:
            tools = planning_tools()
        except ImportError:
            parser.exit(2, "Workspace planning requires a matching SDK.\n")
        asyncio.run(serve(tools))
        return
    if history_selected:
        if (
            saved
            or args.preview
            or args.live
            or not args.history_url
            or not args.stage
            or any(v is not None for v in live_args[:-1])
            or len(args.receipt or []) != 1
        ):
            parser.error("Use exactly one receipt with History Server inputs.")
        try:
            tools = _history_tools(args)
        except (ImportError, OSError, ValueError, TypeError, RecursionError, OverflowError):
            parser.error("Check the installed SDK and approved stage inputs.")
        asyncio.run(serve(tools))
        return
    if args.live:
        if not all(live_args) or saved or args.preview:
            parser.error("Live mode requires its own inputs.")
        try:
            asyncio.run(_serve_live(args))
        except (OSError, RuntimeError, ValueError, TimeoutError):
            parser.exit(2, "Cannot start live inspection. Check the installed SDK and approved inputs.\n")
        return
    if any(value is not None for value in live_args):
        parser.error("Live flags require --live.")
    if not saved or bool(args.before_bundle) != bool(args.after_bundle):
        parser.error("Select saved artifacts. Run comparisons require both bundles.")
    if bool(args.baseline) != bool(args.candidate):
        parser.error("Provide --report and/or the pair --baseline and --candidate.")

    if (args.costs and not args.analyze_resources) or (args.analyze_resources and not args.baseline):
        parser.error("Resource analysis requires a pair of plans. Costs require resource analysis.")

    results = {}
    try:
        if args.before_bundle:
            results["compare_spark_runs"] = compare_spark_runs(args.before_bundle, args.after_bundle)
        report = _load(args.report, 64 * 1024) if args.report else None
        if report is not None:
            results["inspect_spark_run"] = REPORT.validate_python(report)
        if args.baseline:
            baseline = _load(args.baseline, 1024 * 1024)
            candidate = _load(args.candidate, 1024 * 1024)
            results["compare_spark_plans"] = compare(baseline, candidate)
            if args.analyze_resources:
                costs = _load(args.costs, 64 * 1024) if args.costs else None
                results["analyze_spark_resources"] = analyze(
                    baseline, candidate, incident=report, costs=costs
                )
    except (OSError, KeyError, TypeError, ValueError, RecursionError, OverflowError):
        # Validation errors can contain private fields, identifiers or raw manifest text.
        parser.error("Cannot load the selected Spark artifacts. Check formats, budgets and size limits.")
    if args.preview:
        print(json.dumps({name: result.model_dump() for name, result in results.items()}, indent=2))
    else:
        asyncio.run(serve(saved_tools(results)))
