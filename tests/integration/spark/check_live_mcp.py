"""Verify the installed live MCP adapter against one UID-bound synthetic SQL failure."""

from __future__ import annotations

import asyncio
import json
import sys
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from mcp import Client, StdioServerParameters
from spark_on_k8s.utils.run import RunHandle


async def check(kubeconfig, context, receipt):
    run = RunHandle.from_receipt(receipt)
    with TemporaryDirectory() as directory:
        stale = Path(directory) / "stale.json"
        replace(run, driver_uid="replaced-uid").save_receipt(stale)
        server = StdioServerParameters(
            command=sys.executable,
            args=[
                "-I",
                "-m",
                "spark_on_k8s_mcp",
                "--live",
                "--kubeconfig",
                str(kubeconfig),
                "--context",
                context,
                "--namespace",
                run.namespace,
                "--receipt",
                str(receipt),
                "--receipt",
                str(stale),
            ],
        )
        async with Client(server, read_timeout_seconds=45) as connection:
            tools = (await connection.list_tools()).tools
            assert {tool.name for tool in tools} == {
                "list_spark_runs",
                "inspect_spark_run",
                "explain_spark_failure",
            }
            assert all(
                tool.annotations.read_only_hint and not tool.annotations.destructive_hint for tool in tools
            )
            listing = await connection.call_tool("list_spark_runs", {})
            assert not listing.is_error and listing.structured_content["slots"] == ["run-1", "run-2"]
            refused = await connection.call_tool(
                "inspect_spark_run", {"slot": "run-1", "namespace": run.namespace}
            )
            assert refused.is_error
            mismatched = await connection.call_tool("inspect_spark_run", {"slot": "run-2"})
            assert mismatched.structured_content["error"] == {"code": "identity_mismatch"}
            result = await connection.call_tool("inspect_spark_run", {"slot": "run-1"})
            incident = result.structured_content
            assert not result.is_error and incident == json.loads(result.content[0].text)
            assert incident["driver_phase"] == "Failed" and incident["output_verification"] == "unknown"
            assert any(
                item["code"] == "container_failed" and item["pod_role"] == "driver"
                for item in incident["findings"]
            )
            decision = await connection.call_tool("explain_spark_failure", {"slot": "run-1"})
            assert (
                not decision.is_error and decision.structured_content["evidence"]["driver_phase"] == "Failed"
            )
            exposed = str([listing, refused, mismatched, result, decision])
            assert all(
                value not in exposed
                for value in (*run.to_dict().values(), "missing_column", "UNRESOLVED_COLUMN")
            )
            print("SPARK_LIVE_MCP_OK")


if __name__ == "__main__":
    asyncio.run(check(*sys.argv[1:]))
