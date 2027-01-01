"""Serve preselected Spark artifacts locally over MCP stdio."""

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

from spark_on_k8s_mcp.plans import compare
from spark_on_k8s_mcp.reports import REPORT

if TYPE_CHECKING:
    from pydantic import BaseModel

DESCRIPTIONS = {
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


async def serve(results: dict[str, BaseModel]) -> None:
    # Register only configured tools. A client cannot add arguments or trigger another file read.
    tools = [
        types.Tool(
            name=name,
            description=DESCRIPTIONS[name],
            inputSchema={"type": "object", "properties": {}, "additionalProperties": False},
            outputSchema=type(result).model_json_schema(),
            annotations=types.ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
        )
        for name, result in results.items()
    ]

    async def list_tools(_context, _params):
        return types.ListToolsResult(tools=tools)

    async def call_tool(_context, params):
        if params.name not in results or params.arguments:
            return types.CallToolResult(
                isError=True,
                content=[
                    types.TextContent(type="text", text="Expected a configured tool with no arguments.")
                ],
            )
        result = results[params.name]
        return types.CallToolResult(
            content=[types.TextContent(type="text", text=result.model_dump_json())],
            structuredContent=result.model_dump(mode="json"),
        )

    server = Server("spark-on-k8s-mcp", on_list_tools=list_tools, on_call_tool=call_tool)
    async with stdio_server() as (reader, writer):
        await server.run(reader, writer, server.create_initialization_options())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--report", type=Path, help="Saved inspection or 0.14 redacted report")
    parser.add_argument("--baseline", type=Path, help="Baseline job plan JSON with both budgets")
    parser.add_argument("--candidate", type=Path, help="Candidate job plan JSON with the same budgets")
    parser.add_argument("--preview", action="store_true", help="Print the tool results and exit")
    args = parser.parse_args()
    if bool(args.baseline) != bool(args.candidate) or not (args.report or args.baseline):
        parser.error("Provide --report and/or the pair --baseline and --candidate.")

    results = {}
    try:
        if args.report:
            results["inspect_spark_run"] = REPORT.validate_python(_load(args.report, 64 * 1024))
        if args.baseline:
            results["compare_spark_plans"] = compare(
                _load(args.baseline, 1024 * 1024), _load(args.candidate, 1024 * 1024)
            )
    except (OSError, KeyError, TypeError, ValueError, RecursionError, OverflowError):
        # Validation errors can contain private fields, identifiers or raw manifest text.
        parser.error("Cannot load the selected Spark artifacts. Check formats, budgets and size limits.")
    if args.preview:
        print(json.dumps({name: result.model_dump() for name, result in results.items()}, indent=2))
    else:
        asyncio.run(serve(results))
