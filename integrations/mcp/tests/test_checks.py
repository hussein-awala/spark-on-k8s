"""Verify the offline planning boundary through the installed stdio server."""

from __future__ import annotations

import asyncio
import sys
from importlib.util import find_spec

import pytest
from mcp import Client, StdioServerParameters
from spark_on_k8s_mcp.server import main

REQUEST = {"check": "duplicate_ids", "dataset_ref": "support_docs", "snapshot_ref": "last_closed"}


@pytest.mark.parametrize(
    "extra",
    [
        ["--preview"],
        ["--receipt", "private-receipt"],
        ["--live"],
        ["--stage", "0:0"],
        ["--report", "private-file"],
        ["--analyze-resources"],
    ],
)
def test_planning_is_standalone(monkeypatch, capsys, extra):
    monkeypatch.setattr(sys, "argv", ["mcp", "--plan-checks", *extra])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2 and "private-" not in capsys.readouterr().err


def test_planning_only(monkeypatch, capsys):
    if find_spec("spark_on_k8s.workspace") is None:
        monkeypatch.setattr(sys, "argv", ["mcp", "--plan-checks"])
        with pytest.raises(SystemExit) as exc:
            main()
        assert exc.value.code == 2 and "matching SDK" in capsys.readouterr().err
        return

    from spark_on_k8s.workspace import plan_check

    async def exercise():
        server = StdioServerParameters(
            command=sys.executable,
            args=["-I", "-m", "spark_on_k8s_mcp", "--plan-checks"],
        )
        async with Client(server, read_timeout_seconds=30) as client:
            (tool,) = (await client.list_tools()).tools
            assert tool.name == "plan_spark_check" and tool.annotations.read_only_hint
            assert not tool.annotations.open_world_hint
            assert set(tool.input_schema["required"]) == set(REQUEST)
            assert tool.input_schema["additionalProperties"] is False
            for invalid in (
                {},
                {**REQUEST, "query": "private-query"},
                {**REQUEST, "check": "private-op"},
                {**REQUEST, "snapshot_ref": True},
                {**REQUEST, "dataset_ref": "private-path"},
            ):
                result = await client.call_tool(tool.name, invalid)
                assert result.is_error and "private-" not in str(result)
            assert (await client.call_tool("execute_spark_check", REQUEST)).is_error
            for check in ("embedding_coverage", "duplicate_ids", "null_fields"):
                for snapshot in ("last_closed", "reconciled"):
                    args = {**REQUEST, "check": check, "snapshot_ref": snapshot}
                    result = await client.call_tool(tool.name, args)
                    assert not result.is_error and result.structured_content == plan_check(args)
                    assert result.structured_content["state"] == "planned"

    asyncio.run(exercise())
