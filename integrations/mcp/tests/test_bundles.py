"""The optional comparison projection remains independent of host credentials."""

from __future__ import annotations

import json
import sys
from importlib.util import find_spec
from pathlib import Path
from unittest.mock import patch

import pytest
from spark_on_k8s_mcp.bundles import Comparison, compare_spark_runs

BUNDLE = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "evidence.json"


def test_core_absence_never_opens_private_files():
    with patch.dict(sys.modules, {"spark_on_k8s.evidence": None}):
        with pytest.raises(ValueError, match="requires a core with evidence support"):
            compare_spark_runs(BUNDLE, BUNDLE)


def test_comparison_requires_support_and_uses_closed_projection(tmp_path):
    if find_spec("spark_on_k8s.evidence") is None:
        # The release-compatibility job actually installs 0.14.
        with pytest.raises(ValueError, match="requires a core with evidence support"):
            compare_spark_runs(BUNDLE, BUNDLE)
        return
    from spark_on_k8s.evidence import compare_runs, load_bundle

    before = load_bundle(BUNDLE)
    after = load_bundle(BUNDLE)
    after["facts"].update(driver_memory_request_mib=2048, driver_image_sha256="b" * 64)
    after["run"]["driver_uid"] = "private-replacement"
    after["output_check"] = None
    private = tmp_path / "private-file"
    private.write_text(json.dumps(after))
    result = compare_spark_runs(BUNDLE, private)
    assert result.model_dump() == compare_runs(before, after)
    assert "private" not in result.model_dump_json()
    assert before["facts"]["driver_image_sha256"] not in result.model_dump_json()
    assert "b" * 64 not in result.model_dump_json()
    assert result.changed_facts == ["driver_image_sha256", "driver_memory_request_mib"]
    schema = result.model_json_schema()
    for model in [schema, *schema["$defs"].values()]:
        assert model["additionalProperties"] is False
    for extra in [{"driver_uid": "private"}, {"spark.driver.memory": True}]:
        invalid = result.model_dump()
        invalid["before"]["facts"].update(extra)
        with pytest.raises(ValueError):
            Comparison.model_validate(invalid)
    after["incident"]["evidence"] = "private"
    private.write_text(json.dumps(after))
    with pytest.raises(ValueError):
        compare_spark_runs(BUNDLE, private)


def test_compare_approved_pair_over_stdio(tmp_path):
    import asyncio

    from mcp import Client, StdioServerParameters

    if find_spec("spark_on_k8s.evidence") is None:
        pytest.skip("Run comparison requires the checkout SDK")
    second = tmp_path / "private-bundle"
    bundle = json.loads(BUNDLE.read_bytes())
    bundle["run"]["driver_uid"] = "private-replacement"
    bundle["output_check"] = None
    second.write_text(json.dumps(bundle))
    expected = compare_spark_runs(BUNDLE, second).model_dump(mode="json")

    async def exercise():
        server = StdioServerParameters(
            command=sys.executable,
            args=[
                "-I",
                "-m",
                "spark_on_k8s_mcp",
                "--before-bundle",
                str(BUNDLE),
                "--after-bundle",
                str(second),
            ],
        )
        async with Client(server, read_timeout_seconds=30) as client:
            second.unlink()
            refused = await client.call_tool("compare_spark_runs", {"path": "private-file"})
            assert refused.is_error and "private-" not in str(refused)
            answer = await client.call_tool("compare_spark_runs", {})
            assert not answer.is_error and answer.structured_content == expected
            assert not answer.structured_content["same_recorded_identity"]
            assert "private-" not in str(answer)
            assert bundle["facts"]["driver_image_sha256"] not in str(answer)

    asyncio.run(exercise())
