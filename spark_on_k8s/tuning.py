"""Experimental, offline comparison of Spark job request envelopes."""

from __future__ import annotations

from datetime import datetime

from spark_on_k8s.diagnostics import _CHECKS, _GAPS, _REPORT_CODES
from spark_on_k8s.resource_plan import check_budget
from spark_on_k8s.utils.spark_app_status import SparkAppStatus

_REQUESTS = ("cpu_cores", "memory_mib")
_MEMORY = ("heap_mib", "overhead_mib", "off_heap_mib", "pyspark_mib")
_PHASES = ("minimum", "initial", "maximum")
_PRICES = ("baseline_seconds", "candidate_seconds", "cpu_core_hour_usd", "memory_gib_hour_usd")
_OBSERVED = ("baseline_observed_usd", "candidate_observed_usd")
_BENCHMARK = (
    "hold_input_code_and_cluster_constant",
    "isolate_one_change",
    "alternate_repeated_trials",
    "measure_duration_cpu_memory_spill_and_retries",
    "verify_output_equivalence",
    "compare_cost_per_successful_unit",
)


def _require(condition):
    if not condition:
        raise ValueError("Invalid resource analysis input.")


def _quantity(value):
    # Reject booleans, numeric strings, infinities and integers a JSON client could round.
    _require(type(value) in (float, int) and 0 <= value < 2**53)
    return value


def _count(value):
    _require(type(value) is int)
    return _quantity(value)


def _requests(value, *, executor=False):
    if value is None:
        return None
    keys = _REQUESTS + _MEMORY if executor else _REQUESTS
    _require(type(value) is dict and value.keys() == set(keys))
    result = {key: _quantity(value[key]) for key in keys}
    if executor:
        # Match the order of floating point additions in resource_envelope.
        heap, overhead, off_heap, pyspark = (result[key] for key in _MEMORY)
        _require(result["memory_mib"] == heap + overhead + off_heap + pyspark)
    return result


def _budget(raw, totals):
    limits = raw["limits"]
    _require(type(limits) is dict and limits and limits.keys() <= set(_REQUESTS))
    selected = {key: _quantity(limits[key]) if key in limits else None for key in _REQUESTS}
    expected = check_budget(
        {"total_requests": totals},
        max_cpu=selected["cpu_cores"],
        max_memory_mib=selected["memory_mib"],
    )
    _require(raw["passed"] is expected["passed"])
    _require(type(raw["violations"]) is list and bool(raw["violations"]) != raw["passed"])
    return {"limits": selected, "passed": expected["passed"]}


def _plan(raw):
    # Ignore all manifest contents, generated identifiers and free-form explanations.
    _require(type(raw) is dict and _count(raw["schema_version"]) == 1 and raw["preview"] is True)
    capacity = raw["capacity"]
    driver = _requests(capacity["driver_requests"])
    executor = _requests(capacity["executor_requests"], executor=True)
    counts = capacity["executor_counts"]
    if counts is not None:
        counts = {
            "minimum": _count(counts["minimum"]),
            "initial": _count(counts["initial"]),
            "maximum": None if counts["maximum"] is None else _count(counts["maximum"]),
        }
        _require(counts["minimum"] <= counts["initial"])
        _require(counts["maximum"] is None or counts["initial"] <= counts["maximum"])

    totals = {phase: _requests(capacity["total_requests"][phase]) for phase in _PHASES}
    unknown = capacity["unknown"]
    _require(type(unknown) is list and bool(unknown) == (totals["maximum"] is None))
    for phase, total in totals.items():
        if total is None:
            _require(unknown)
            continue
        _require(driver and executor and counts and counts[phase] is not None)
        for key in _REQUESTS:
            _require(total[key] == driver[key] + executor[key] * counts[phase])
    return {
        "driver_requests": driver,
        "executor_requests": executor,
        "executor_counts": counts,
        "total_requests": totals,
        "budget": _budget(raw["budget"], totals) if "budget" in raw else None,
    }


def _difference(before, after):
    """Subtract only corresponding, already projected values. Preserve unknown components."""
    if before is None or after is None:
        return None
    if isinstance(before, dict):
        return {key: _difference(before[key], after[key]) for key in before}
    return after - before


def _cost_pair(before, after):
    return {"baseline_usd": before, "candidate_usd": after, "delta_usd": _difference(before, after)}


def _costs(raw, before, after):
    result = {"observed": None, "peak_scenario": None}
    if raw is None:
        return result
    _require(type(raw) is dict and raw and raw.keys() <= set(_PRICES + _OBSERVED))
    if raw.keys() & set(_OBSERVED):
        result["observed"] = _cost_pair(*(_quantity(raw[key]) for key in _OBSERVED))
    if raw.keys() & set(_PRICES):
        prices = {key: _quantity(raw[key]) for key in _PRICES}
        _require(prices["baseline_seconds"] > 0 and prices["candidate_seconds"] > 0)

        def estimate(plan, seconds):
            peak = plan["total_requests"]["maximum"]
            if peak is None:
                return None
            hourly = (
                peak["cpu_cores"] * prices["cpu_core_hour_usd"]
                + peak["memory_mib"] / 1024 * prices["memory_gib_hour_usd"]
            )
            return _quantity(hourly * seconds / 3600)

        pair = _cost_pair(
            estimate(before, prices["baseline_seconds"]), estimate(after, prices["candidate_seconds"])
        )
        result["peak_scenario"] = {**prices, **pair}
    return result


def _incident(raw):
    if raw is None:
        return None
    _require(type(raw) is dict and _count(raw["schema_version"]) == 1)
    _require(raw["operation"] == "run_inspect" and raw["error"] is None)
    _require(raw["output_verification"] == "unknown")
    _require(raw["driver_phase"] in {phase.value for phase in SparkAppStatus})
    stamp = raw["captured_at"]
    if stamp is not None:
        _require(isinstance(stamp, str) and len(stamp) <= 32 and stamp.endswith("+00:00"))
        _require(datetime.fromisoformat(stamp).isoformat() == stamp)
    coverage = raw["coverage"]
    for key in ("pods", "events"):
        if coverage[key] is not None:
            _count(coverage[key])
    gaps = coverage["gaps"]
    _require(type(gaps) is list and len(gaps) <= len(_GAPS) and set(gaps) <= _GAPS)
    _require(gaps == sorted(set(gaps)) and coverage["incomplete"] is bool(gaps))
    checks = raw["next_checks"]
    _require(type(checks) is list and len(checks) <= len(_CHECKS) and set(checks) <= set(_CHECKS.values()))
    findings = raw["findings"]
    _require(type(findings) is list and len(findings) <= 256)
    current = set()
    previous = other = scheduling = False
    for item in findings:
        code, role = item["code"], item["pod_role"]
        kind, attempt = item["container_class"], item["attempt"]
        _require(code in _REPORT_CODES or code == "unknown")
        _require(item["severity"] in {"error", "warning", "info", "unknown"} and _count(item["count"]) > 0)
        _require(role in {"driver", "executor", "unknown"})
        _require(kind in {"main", "init", "other", "unknown"})
        _require(attempt in {"current", "previous", "unknown"})
        if code == "oom_killed":
            if attempt == "previous":
                previous = True
            elif attempt == "current" and kind == "main" and role != "unknown":
                current.add(role)
            else:
                other = True
        if code in {"unschedulable", "insufficient_resources"}:
            scheduling = True
    return {
        "driver_phase": raw["driver_phase"],
        "incomplete": coverage["incomplete"],
        "current_main_oom_roles": sorted(current),
        "previous_oom": previous,
        "other_oom": other,
        "scheduling_pressure": scheduling,
    }


def _checks(before, after, delta, incident):
    checks = []
    if delta["total_requests"]["maximum"] is None:
        checks.append("resolve_unknown_peak")
    if any(not plan["budget"] for plan in (before, after)) or (
        before["budget"]["limits"] != after["budget"]["limits"]
    ):
        checks.append("align_budgets")
    if after["budget"] and not after["budget"]["passed"]:
        checks.append("check_candidate_budget")
    if incident:
        checks.append("confirm_incident_matches_baseline")
        if incident["incomplete"]:
            checks.append("collect_missing_evidence")
        if incident["previous_oom"]:
            checks.append("review_previous_oom")
        if incident["other_oom"]:
            checks.append("identify_oom_container")
        for role in incident["current_main_oom_roles"]:
            checks.append(
                "inspect_driver_retained_data" if role == "driver" else "inspect_executor_skew_and_overhead"
            )
            change = delta[f"{role}_requests"]
            if change and change["memory_mib"] <= 0:
                checks.append(f"{role}_memory_not_increased")
        if incident["scheduling_pressure"]:
            checks.append("verify_scheduler_headroom")
    executor = delta["executor_requests"]
    if executor and executor["cpu_cores"]:
        checks.append("check_executor_task_concurrency")
    if executor and any(executor[key] for key in _MEMORY):
        checks.append("inspect_memory_tradeoff")
    if before["executor_counts"] != after["executor_counts"]:
        checks.append("compare_executor_occupancy")
    return checks


def analyze_spark_resources(
    baseline: dict, candidate: dict, *, incident: dict | None = None, costs: dict | None = None
) -> dict:
    """Compare two parsed v1 job plans offline. Deltas are candidate minus baseline.

    Inputs are caller-selected evidence. They cannot establish workload identity,
    equivalent results, actual billing or a causal improvement. No changes are applied.
    """
    try:
        before, after = _plan(baseline), _plan(candidate)
        evidence = _incident(incident)
        cost = _costs(costs, before, after)
        delta = {
            key: _difference(before[key], after[key])
            for key in ("driver_requests", "executor_requests", "executor_counts", "total_requests")
        }
        return {
            "schema_version": 1,
            "operation": "analyze_spark_resources",
            "error": None,
            "baseline": before,
            "candidate": after,
            "delta": delta,
            "cost": cost,
            "incident": evidence,
            "checks": _checks(before, after, delta, evidence),
            "benchmark": list(_BENCHMARK),
        }
    except (ValueError, KeyError, TypeError, OverflowError):
        raise ValueError("Invalid resource analysis input.") from None
