"""Check the closed adapter boundary independently of the installed Spark CLI version."""

from __future__ import annotations

import sys
from unittest.mock import Mock, patch

import pytest
from spark_on_k8s_mcp.resources import ResourceAnalysis, analyze


def _range(value):
    return {"minimum": value, "initial": value, "maximum": value}


def _plan(count):
    return {
        "driver_requests": {"cpu_cores": 1, "memory_mib": 1024},
        "executor_requests": {
            "cpu_cores": 1,
            "memory_mib": 1536,
            "heap_mib": 1024,
            "overhead_mib": 512,
            "off_heap_mib": 0,
            "pyspark_mib": 0,
        },
        "executor_counts": _range(count),
        "total_requests": _range({"cpu_cores": 1 + count, "memory_mib": 1024 + 1536 * count}),
        "budget": {"limits": {"cpu_cores": 3, "memory_mib": 4096}, "passed": True},
    }


@pytest.fixture
def result():
    baseline = _plan(2)
    return {
        "schema_version": 1,
        "operation": "analyze_spark_resources",
        "error": None,
        "baseline": baseline,
        "candidate": _plan(1),
        "delta": {
            "driver_requests": dict.fromkeys(baseline["driver_requests"], 0),
            "executor_requests": dict.fromkeys(baseline["executor_requests"], 0),
            "executor_counts": _range(-1),
            "total_requests": _range({"cpu_cores": -1, "memory_mib": -1536}),
        },
        "cost": {
            "peak_scenario": None,
            "observed": {"baseline_usd": 10, "candidate_usd": 9, "delta_usd": -1},
        },
        "incident": {
            "driver_phase": "Failed",
            "incomplete": False,
            "current_main_oom_roles": ["driver"],
            "previous_oom": False,
            "other_oom": False,
            "scheduling_pressure": False,
        },
        "checks": ["driver_memory_not_increased", "compare_executor_occupancy"],
        "benchmark": ["verify_output_equivalence"],
    }


def test_adapter_forwards_operator_inputs_and_publishes_only_validated_output(result):
    sdk = Mock()
    sdk.analyze_spark_resources.return_value = result
    args = ({"name": "private-baseline"}, {"name": "private-candidate"})
    kwargs = {
        "incident": {"captured_at": None},
        "costs": {"baseline_observed_usd": 10, "candidate_observed_usd": 9},
    }
    with patch.dict(sys.modules, {"spark_on_k8s.tuning": sdk}):
        report = analyze(*args, **kwargs)
    sdk.analyze_spark_resources.assert_called_once_with(*args, **kwargs)
    assert report.model_dump(mode="json") == result
    assert "private-" not in report.model_dump_json()
    schema = report.model_json_schema()
    assert not schema["additionalProperties"]
    assert all(not model["additionalProperties"] for model in schema["$defs"].values())


def test_unknown_capacity_and_estimates_stay_null(result):
    candidate = result["candidate"]
    candidate["executor_counts"]["maximum"] = candidate["total_requests"]["maximum"] = None
    candidate["budget"]["passed"] = False
    result["delta"]["executor_counts"]["maximum"] = result["delta"]["total_requests"]["maximum"] = None
    result["cost"]["peak_scenario"] = {
        "baseline_seconds": 3600,
        "candidate_seconds": 1200,
        "cpu_core_hour_usd": 0.1,
        "memory_gib_hour_usd": 0.05,
        "baseline_usd": 0.5,
        "candidate_usd": None,
        "delta_usd": None,
    }
    result["checks"] = ["resolve_unknown_peak"]
    result["incident"] = None
    assert ResourceAnalysis.model_validate(result).model_dump(mode="json") == result


@pytest.mark.parametrize(
    "section,key,value",
    [
        (None, "checks", ["private-message"]),
        (None, "benchmark", ["private-command"]),
        ("baseline", "resources", ["private-manifest"]),
        ("candidate", "driver_requests", {"cpu_cores": 1, "memory_mib": float("inf")}),
        ("delta", "executor_counts", _range(True)),
        ("incident", "current_main_oom_roles", ["private-container"]),
        ("cost", "observed", {"baseline_usd": 1, "candidate_usd": 0, "delta_usd": "private-amount"}),
    ],
)
def test_incompatible_sdk_responses_cannot_reach_the_client(result, section, key, value):
    target = result if section is None else result[section]
    target[key] = value
    sdk = Mock()
    sdk.analyze_spark_resources.return_value = result
    with patch.dict(sys.modules, {"spark_on_k8s.tuning": sdk}), pytest.raises(ValueError) as failure:
        analyze({}, {})
    assert "private-" not in str(failure.value)


def test_analysis_reports_unavailable_when_the_optional_sdk_module_is_missing():
    with patch.dict(sys.modules, {"spark_on_k8s.tuning": None}), pytest.raises(ValueError, match="SDK"):
        analyze({}, {})
