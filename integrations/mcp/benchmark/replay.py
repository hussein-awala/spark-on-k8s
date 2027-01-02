"""Offline preflight for the three evidence paths. No model or participant answers."""

from __future__ import annotations

import asyncio
import hashlib
import json
import subprocess
import sys
import tempfile
from pathlib import Path

from mcp import Client, StdioServerParameters

RUNNER = Path(__file__).with_name("run.py")
SEEDS = {"cli_docs": 37, "skill_preview": 41, "mcp_stdio": 43}
TOOL = "inspect_spark_run"


def canonical(value):
    # JSON serialization distinguishes true, 1 and 1.0, unlike dict equality.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def require(condition):
    if not condition:
        raise ValueError("Inconsistent benchmark evidence or tool contract")


async def report_for(route, path):
    if route == "cli_docs":
        # The benchmark starts at a saved CLI export, including failed lookups.
        return json.loads(path.read_bytes())
    args = ["-I", "-m", "spark_on_k8s_mcp", "--report", str(path)]
    if route == "skill_preview":
        # Follow the local-file procedure in skills/spark-run-triage/SKILL.md.
        preview = subprocess.check_output([sys.executable, *args, "--preview"], timeout=20)
        payload = json.loads(preview)
        require(set(payload) == {TOOL})
        return payload[TOOL]
    async with Client(
        StdioServerParameters(command=sys.executable, args=args), read_timeout_seconds=20
    ) as client:
        tools = (await client.list_tools()).tools
        require(len(tools) == 1 and tools[0].name == TOOL and tools[0].annotations.read_only_hint)
        result = await client.call_tool(TOOL, {})
        require(not result.is_error and len(result.content) == 1)
        require(canonical(json.loads(result.content[0].text)) == canonical(result.structured_content))
        return result.structured_content


async def replay(directory):
    runs = {}
    questions = set()
    for route, seed in SEEDS.items():
        dest = directory / route
        subprocess.run(
            [sys.executable, "-I", "-S", RUNNER, "export", dest, "--seed", str(seed)],
            check=True,
            timeout=15,
        )
        public = dest / "public"
        questions.add((public / "question.md").read_bytes())
        cases = []
        reports = 0
        for slot in sorted(p for p in public.iterdir() if p.is_dir()):
            context, report = slot / "context.json", slot / "report.json"
            evidence = {}
            if context.exists():
                evidence["context"] = json.loads(context.read_bytes())
            if report.exists():
                reports += 1
                evidence["report"] = await report_for(route, report)
            require(evidence and set(evidence) == {p.stem for p in slot.iterdir()})
            cases.append(hashlib.sha256(canonical(evidence)).hexdigest())
        require(len(cases) == 20 and reports == 16)
        runs[route] = cases

    # Compare independently shuffled multisets without opening keys or responses.
    require(len(questions) == 1 and len({tuple(order) for order in runs.values()}) == len(runs))
    reference = sorted(runs["cli_docs"])
    require(all(sorted(order) == reference for order in runs.values()))
    return {
        "operation": "evidence_preflight",
        "cases_per_route": 20,
        "reports_per_route": 16,
        "context_only_per_route": 4,
        "seeds": SEEDS,
        "matched_evidence_sha256": hashlib.sha256(canonical(reference)).hexdigest(),
        "participant_results": None,
    }


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as root:
        print(json.dumps(asyncio.run(replay(Path(root))), sort_keys=True))
