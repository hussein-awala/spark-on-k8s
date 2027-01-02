from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
from spark_on_k8s.client import ExecutorInstances, SparkOnK8S
from spark_on_k8s.resource_plan import check_budget
from spark_on_k8s.tuning import analyze_spark_resources

EXAMPLES = Path(__file__).resolve().parents[1] / "integrations/mcp/examples"
PRICES = {
    "baseline_seconds": 3600,
    "candidate_seconds": 1800,
    "cpu_core_hour_usd": 0.1,
    "memory_gib_hour_usd": 0.01,
}
OBSERVED = {"baseline_observed_usd": 3.25, "candidate_observed_usd": 4.5}


def plan(*, budget=False, **settings):
    result = (
        SparkOnK8S().plan_app(image="private:spark", app_path="local:///private.py", **settings).to_dict()
    )
    if budget:
        result["budget"] = check_budget(result["capacity"], max_cpu=4, max_memory_mib=5120)
    return result


def example(case):
    return json.loads((EXAMPLES / f"{case}.json").read_text())


def test_overhead_increase_costs_more_at_peak_and_does_not_target_the_driver():
    before = plan(budget=True)
    after = plan(budget=True, spark_conf={"spark.executor.memoryOverhead": "1g"})
    before["capacity"]["scope"] = "private instruction"
    after["budget"]["violations"] = ["private budget"]
    evidence = example("A")
    evidence["findings"][0]["message"] = "private evidence"
    original = copy.deepcopy((before, after, evidence))
    result = analyze_spark_resources(before, after, incident=evidence, costs={**PRICES, **OBSERVED})
    assert (before, after, evidence) == original
    assert "private" not in json.dumps(result)
    assert result["baseline"]["budget"]["passed"] is True
    assert result["candidate"]["budget"]["passed"] is False
    assert result["delta"]["driver_requests"]["memory_mib"] == 0
    assert result["delta"]["executor_requests"]["overhead_mib"] == 512
    assert result["delta"]["total_requests"]["maximum"] == {"cpu_cores": 0, "memory_mib": 1024}
    assert result["incident"]["current_main_oom_roles"] == ["driver"]
    assert {"check_candidate_budget", "driver_memory_not_increased", "inspect_memory_tradeoff"} <= set(
        result["checks"]
    )
    assert "inspect_executor_skew_and_overhead" not in result["checks"]
    assert "verify_output_equivalence" in result["benchmark"]
    assert result["cost"]["observed"] == {"baseline_usd": 3.25, "candidate_usd": 4.5, "delta_usd": 1.25}
    assert result["cost"]["peak_scenario"] == pytest.approx(
        {**PRICES, "baseline_usd": 0.345, "candidate_usd": 0.1775, "delta_usd": -0.1675}
    )


def test_known_starting_requests_do_not_fill_in_an_unknown_peak():
    unbounded = plan(executor_instances=ExecutorInstances(min=1, initial=2), budget=True)
    result = analyze_spark_resources(plan(), unbounded, costs=PRICES)
    assert result["candidate"]["budget"]["passed"] is False
    assert result["delta"]["executor_counts"] == {"minimum": -1, "initial": 0, "maximum": None}
    assert result["delta"]["total_requests"] == {
        "minimum": {"cpu_cores": -1, "memory_mib": -1536},
        "initial": {"cpu_cores": 0, "memory_mib": 0},
        "maximum": None,
    }
    assert "resolve_unknown_peak" in result["checks"]
    assert "compare_executor_occupancy" in result["checks"]
    assert "align_budgets" in result["checks"]
    assert result["incident"] is None
    scenario = result["cost"]["peak_scenario"]
    assert scenario["candidate_usd"] is scenario["delta_usd"] is result["cost"]["observed"] is None
    assert scenario["baseline_usd"] == pytest.approx(0.345)


def test_partial_memory_budget_unknown_templates_and_observed_costs_stay_separate():
    before = plan(executor_pod_template_path="local:///private.yaml")
    before["budget"] = check_budget(before["capacity"], max_memory_mib=10000)
    after = plan(spark_conf={"spark.executor.memory": "invalid"})
    after["budget"] = check_budget(after["capacity"], max_memory_mib=10000)
    result = analyze_spark_resources(before, after, costs=OBSERVED)
    assert result["baseline"]["budget"]["limits"] == {"cpu_cores": None, "memory_mib": 10000}
    assert result["delta"]["executor_requests"] is None
    assert result["delta"]["executor_counts"] is None
    assert all(value is None for value in result["delta"]["total_requests"].values())
    assert result["cost"]["peak_scenario"] is None
    assert result["cost"]["observed"]["delta_usd"] == 1.25
    assert "align_budgets" not in result["checks"]


def test_executor_cpu_request_change_does_not_establish_a_memory_improvement():
    result = analyze_spark_resources(
        plan(), plan(spark_conf={"spark.kubernetes.executor.request.cores": "500m"}), incident=example("B")
    )
    assert result["cost"] == {"observed": None, "peak_scenario": None}
    assert result["delta"]["executor_requests"]["cpu_cores"] == -0.5
    assert result["incident"]["driver_phase"] == "Running"
    assert result["incident"]["current_main_oom_roles"] == ["executor"]
    assert {"executor_memory_not_increased", "check_executor_task_concurrency"} <= set(result["checks"])
    assert "driver_memory_not_increased" not in result["checks"]
    assert (
        "executor_memory_not_increased"
        not in analyze_spark_resources(
            plan(), plan(spark_conf={"spark.executor.memoryOverhead": "1g"}), incident=example("B")
        )["checks"]
    )


def test_past_sidecar_and_incomplete_findings_do_not_trigger_main_container_advice():
    evidence = example("C")
    sidecar = {**example("B")["findings"][0], "container_class": "other"}
    scheduling = {**sidecar, "code": "insufficient_resources"}
    evidence["findings"].extend([sidecar, scheduling, *example("I")["findings"]])
    result = analyze_spark_resources(plan(), plan(), incident=evidence)
    assert result["incident"]["current_main_oom_roles"] == []
    assert set(result["checks"]) == {
        "align_budgets",
        "confirm_incident_matches_baseline",
        "collect_missing_evidence",
        "review_previous_oom",
        "identify_oom_container",
        "verify_scheduler_headroom",
    }


@pytest.mark.parametrize(
    "change",
    [
        lambda p: p.update(schema_version=True),
        lambda p: p.update(preview=1),
        lambda p: p["capacity"]["executor_requests"].update(overhead_mib=0),
        lambda p: p["capacity"]["driver_requests"].update(cpu_cores="1"),
        lambda p: p["capacity"]["executor_counts"].update(initial=True),
        lambda p: p["capacity"]["executor_counts"].update(maximum=1),
        lambda p: p["capacity"]["total_requests"]["initial"].update(memory_mib=-1),
        lambda p: p["capacity"]["total_requests"]["maximum"].update(cpu_cores=0),
        lambda p: p["capacity"]["total_requests"].update(maximum=None),
        lambda p: p["capacity"].update(unknown=["private"]),
        lambda p: p["budget"].update(passed=False),
        lambda p: p["budget"]["limits"].update(cpu_cores=float("inf")),
        lambda p: p["budget"]["limits"].update(memory_mib=0),
    ],
)
def test_inconsistent_plans_cannot_support_a_comparison(change):
    altered = plan(budget=True)
    change(altered)
    with pytest.raises(ValueError, match="^Invalid resource analysis input.$"):
        analyze_spark_resources(plan(), altered)


@pytest.mark.parametrize(
    "extra",
    [
        {"costs": {}},
        {"costs": {**PRICES, "candidate_seconds": 0}},
        {"costs": {**PRICES, "candidate_seconds": 2**53}},
        {"costs": {**PRICES, "cpu_core_hour_usd": True}},
        {"costs": {**PRICES, "cpu_core_hour_usd": -0.01}},
        {"costs": {**OBSERVED, "source": "private"}},
        {"costs": {**OBSERVED, "candidate_observed_usd": float("nan")}},
        {"costs": {"baseline_observed_usd": 1}},
        {"incident": example("F")},
        {"incident": example("summary")},
        {"incident": {**example("B"), "captured_at": "private"}},
        {"incident": {**example("B"), "driver_phase": "private"}},
        {"incident": {**example("B"), "findings": example("B")["findings"] * 257}},
    ],
)
def test_incomplete_costs_and_malformed_evidence_fail_without_input_details(extra):
    with pytest.raises(ValueError, match="^Invalid resource analysis input.$"):
        analyze_spark_resources(plan(), plan(), **extra)
