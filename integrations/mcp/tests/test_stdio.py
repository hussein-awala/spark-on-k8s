"""Run an actual MCP stdio client against the installed adapter without a cluster or model."""

from __future__ import annotations

import asyncio
import io
import json
import subprocess
import sys
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from mcp import Client, StdioServerParameters
from spark_on_k8s_mcp.server import main

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
INSPECT = "inspect_spark_run"
COMPARE = "compare_spark_plans"


def client(*args):
    server = StdioServerParameters(
        command=sys.executable, args=["-I", "-m", "spark_on_k8s_mcp", *map(str, args)]
    )
    return Client(server, read_timeout_seconds=20)


def plan(*options, status=0):
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-m",
            "spark_on_k8s.cli",
            "job",
            "plan",
            EXAMPLES / "job.yaml",
            "--output",
            "json",
            "--max-cpu",
            "4",
            "--max-memory-mib",
            "5120",
            *options,
        ],
        capture_output=True,
        timeout=30,
    )
    if result.returncode != status:
        raise AssertionError(result.stderr)
    return json.loads(result.stdout)


class TestStdio(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.file = Path(directory.name) / "private-report.json"
        self.other = self.file.with_name("private-plan.json")

    async def tools(self, connection, names):
        tools = (await connection.list_tools()).tools
        self.assertCountEqual([tool.name for tool in tools], names)
        for tool in tools:
            self.assertTrue(tool.annotations.read_only_hint)
            self.assertFalse(tool.annotations.destructive_hint)
            self.assertFalse(tool.annotations.open_world_hint)
            self.assertFalse(tool.input_schema["additionalProperties"])
            self.assertEqual(tool.input_schema["properties"], {})
            self.assertFalse(tool.output_schema["additionalProperties"])

    async def read(self, connection, name):
        reply = await connection.call_tool(name, {})
        self.assertFalse(reply.is_error)
        self.assertEqual(json.loads(reply.content[0].text), reply.structured_content)
        return reply.structured_content

    def test_selected_reports_only(self):
        async def run():
            for case in [*"ABCDEFGHIJK", "summary"]:
                source = (EXAMPLES / f"{case}.json").read_bytes()
                self.file.write_bytes(source)
                async with client("--report", self.file) as connection:
                    await self.tools(connection, [INSPECT])
                    # No path resolution or additional access after startup.
                    self.file.write_bytes(b"private-data")
                    self.assertEqual(await self.read(connection, INSPECT), json.loads(source))
                    refused = await connection.call_tool(INSPECT, {"path": "private-path"})
                    self.assertTrue(refused.is_error)
                    self.assertNotIn("private-", str(refused))
                    self.assertTrue((await connection.call_tool(COMPARE, {})).is_error)

        asyncio.run(run())

    def test_profile_comparison_and_inspection(self):
        before = plan()
        after = plan("--profile", "more-overhead", status=1)
        self.file.write_text(json.dumps(before))
        self.other.write_text(json.dumps(after))
        report = EXAMPLES / "A.json"
        args = ["--report", report, "--baseline", self.file, "--candidate", self.other]
        preview = subprocess.run(
            [sys.executable, "-I", "-m", "spark_on_k8s_mcp", *args, "--preview"],
            capture_output=True,
            check=True,
            timeout=30,
        )
        expected = json.loads(preview.stdout)
        self.assertEqual(expected[INSPECT], json.loads(report.read_bytes()))
        self.assertNotIn(b"manifest-audit", preview.stdout)
        data = expected[COMPARE]
        self.assertEqual(data, json.loads((EXAMPLES / "comparison.json").read_bytes()))
        self.assertEqual(set(data), {"baseline", "candidate", "limits", "peak_delta"})
        self.assertEqual(data["limits"], {"cpu_cores": 4, "memory_mib": 5120})
        self.assertTrue(data["baseline"]["passed"])
        self.assertFalse(data["candidate"]["passed"])
        self.assertEqual(data["baseline"]["peak"]["memory_mib"], 4608)
        self.assertEqual(data["candidate"]["peak"]["memory_mib"], 5632)
        self.assertEqual(data["peak_delta"], {"cpu_cores": 0, "memory_mib": 1024})

        async def run():
            async with client(*args) as connection:
                await self.tools(connection, [COMPARE, INSPECT])
                self.assertEqual(await self.read(connection, COMPARE), data)
                self.assertEqual(await self.read(connection, INSPECT), expected[INSPECT])
                refused = await connection.call_tool(COMPARE, {"profile": "private-profile"})
                self.assertTrue(refused.is_error)

        asyncio.run(run())

    def test_unknown_peak_is_never_zero_or_a_pass(self):
        before = plan()
        self.file.write_text(json.dumps(before))
        before["capacity"]["total_requests"]["maximum"] = None
        before["capacity"]["executor_counts"]["maximum"] = None
        before["capacity"]["unknown"] = ["private-text"]
        before["budget"].update(passed=False, violations=["private-text"])
        self.other.write_text(json.dumps(before))

        async def run():
            async with client("--baseline", self.file, "--candidate", self.other) as connection:
                await self.tools(connection, [COMPARE])
                data = await self.read(connection, COMPARE)
                self.assertIsNone(data["candidate"]["peak"])
                self.assertIsNone(data["peak_delta"])
                self.assertFalse(data["candidate"]["passed"])
                self.assertNotIn("private-", str(data))

        asyncio.run(run())

        # An unknown peak still exposes per-executor values and the count range.
        raw = json.dumps(before)
        for invalid in [
            raw.replace('"heap_mib": 1024.0', '"heap_mib": 512.0'),
            raw.replace('"minimum": 2', '"minimum": 3'),
        ]:
            self.other.write_text(invalid)
            self.refused("--baseline", self.file, "--candidate", self.other)

    def refused(self, *args):
        stdout, stderr = io.StringIO(), io.StringIO()
        argv = ["spark-on-k8s-mcp", "--preview", *map(str, args)]
        with patch.object(sys, "argv", argv), redirect_stdout(stdout), redirect_stderr(stderr):
            with self.assertRaises(SystemExit) as failure:
                main()
            self.assertEqual(failure.exception.code, 2)
        self.assertEqual(stdout.getvalue(), "")
        self.assertNotIn("private-", stderr.getvalue())

    def test_rejects_bad_inputs_without_echoing_content(self):
        self.refused()
        self.refused("--baseline", self.file)
        self.refused("--report", self.file)
        self.refused("--report", EXAMPLES)
        raw = (EXAMPLES / "A.json").read_bytes()
        for data in [
            b'{"error":"private-error"}',
            b"private-raw",
            b" " * 65537 + raw,
            b"[" * 2000,
            raw.replace(b'"count": 1', b'"count": true'),
            raw.replace(b'"count": 1', b'"count": NaN'),
            raw.replace(b'"count": 1', b'"count": 9007199254740992'),
            raw.replace(b'"count": 1', b'"count": 1, "message": "private-message"'),
            raw.replace(b'"pods": 2', b'"pods": 2, "pods": 1'),
            raw.replace(b'"captured_at": null', b'"captured_at": "private-utc"'),
            raw.replace(b'"schema_version": 1', b'"schema_version": 1.0'),
            raw.replace(b"oom_killed", b"private-finding"),
            raw.replace(b'"incomplete": false', b'"incomplete": true'),
            (EXAMPLES / "summary.json").read_bytes().replace(b"oom_killed", b"private-code"),
        ]:
            self.file.write_bytes(data)
            self.refused("--report", self.file)
        self.other.symlink_to(EXAMPLES / "A.json")
        self.refused("--report", self.other)

    def test_invalid_budget_or_capacity_blocks_all_tools(self):
        raw = json.dumps(plan())
        self.file.write_text(raw)
        for invalid in [
            raw.replace('"cpu_cores": 4.0', '"cpu_cores": 8.0'),
            raw.replace('"cpu_cores": 4.0', '"cpu_cores": 1e500'),
            raw.replace('"memory_mib": 4608.0', '"memory_mib": 1.0'),
            raw.replace('"overhead_mib": 512.0', '"overhead_mib": 1024.0'),
            raw.replace('"violations": []', '"violations": ["private-text"]'),
            raw.replace('"passed": true', '"passed": false'),
            raw.replace('"passed": true', '"passed": 1'),
            raw.replace('"maximum": 2', '"maximum": "private-count"'),
            raw.replace('"preview": true', '"preview": false'),
        ]:
            self.other.write_text(invalid)
            self.refused("--baseline", self.file, "--candidate", self.other, "--report", EXAMPLES / "A.json")

    def test_operator_selected_resource_review(self):
        from importlib.util import find_spec

        tool = "analyze_spark_resources"
        report = EXAMPLES / "A.json"
        costs = self.file.with_name("private-prices.json")
        costs.write_text(json.dumps({"baseline_observed_usd": 3.25, "candidate_observed_usd": 4.5}))
        pair = ["--baseline", self.file, "--candidate", self.other]
        self.file.write_text(json.dumps(plan()))
        self.other.write_text(json.dumps(plan("--profile", "more-overhead", status=1)))
        self.refused(*pair, "--costs", costs)
        self.refused("--report", report, "--analyze-resources")
        args = [*pair, "--report", report, "--analyze-resources", "--costs", costs]
        if find_spec("spark_on_k8s.tuning") is None:
            self.refused(*args)
            return

        async def exercise():
            async with client(*args) as connection:
                await self.tools(connection, [INSPECT, COMPARE, tool])
                costs.unlink()
                answer = await connection.call_tool(tool, {})
                self.assertFalse(answer.is_error)
                analysis = answer.structured_content
                self.assertIn("driver_memory_not_increased", analysis["checks"])
                self.assertFalse(analysis["candidate"]["budget"]["passed"])
                self.assertEqual(analysis["cost"]["observed"]["delta_usd"], 1.25)
                self.assertIsNone(analysis["cost"]["peak_scenario"])
                self.assertNotIn("private-", str(answer))

        asyncio.run(exercise())
