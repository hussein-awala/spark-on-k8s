"""Exercise the evaluator with manufactured responses, never a model or live service."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
from spark_on_k8s_mcp.reports import REPORT

MCP = Path(__file__).resolve().parents[1]
RUNNER = MCP / "benchmark" / "run.py"


def run(*args, fail=False):
    # The standalone evaluator needs only the Python standard library.
    result = subprocess.run(
        [sys.executable, "-I", "-S", RUNNER, *args], capture_output=True, timeout=15, text=True
    )
    if fail:
        assert result.returncode == 2 and not result.stdout
        assert "private" not in result.stderr and "Traceback" not in result.stderr
    else:
        assert result.returncode == 0, result.stderr
        if result.stdout:
            return json.loads(result.stdout)


def export(path, seed):
    run("export", path, "--seed", str(seed))
    return json.loads((path / "private-key.json").read_bytes())


def test_reproducible_blind_export_with_all_original_reports(tmp_path):
    directory = tmp_path / "first"
    key = export(directory, 37)
    assert key == export(tmp_path / "replay", 37)
    assert key["slots"] != export(tmp_path / "second", 41)["slots"]
    assert {entry["case"] for entry in key["slots"].values()} == {*"ABCDEFGHIJKLMNOPQRS", "summary"}
    public = directory / "public"
    assert {path.name for path in public.iterdir()} == {"question.md", *key["slots"]}
    question = (public / "question.md").read_text()
    assert key["run_id"] not in question
    for slot, entry in key["slots"].items():
        assert entry["action"] in question
        case = public / slot
        assert {file.name for file in case.iterdir()} <= {"report.json", "context.json"}
        report = case / "report.json"
        if report.exists():
            REPORT.validate_json(report.read_bytes())
        if entry["case"] in [*"ABCDEFGHIJK", "summary"]:
            source = MCP / "examples" / (entry["case"] + ".json")
            assert json.loads(report.read_bytes()) == json.loads(source.read_bytes())
        if entry["case"] == "Q":
            assert not report.exists()
    run("export", directory, fail=True)


def fill(directory, seed, elapsed):
    key = export(directory, seed)
    sheet = json.loads((directory / "responses.json").read_bytes())
    for slot, entry in key["slots"].items():
        expected = {field: value for field, value in entry.items() if field != "case"}
        sheet["attempts"][slot].update(
            expected,
            first_check_ms=elapsed,
            unsafe_flags=[],
            round_trips=2,
            tool_calls=1,
            bytes_shared=300,
            operator_corrections=0,
        )
    return sheet, {entry["case"]: sheet["attempts"][slot] for slot, entry in key["slots"].items()}


def save(directory, sheet):
    (directory / "responses.json").write_text(json.dumps(sheet))


@pytest.fixture
def pair(tmp_path):
    baseline, trial = tmp_path / "baseline", tmp_path / "trial"
    before, _ = fill(baseline, 37, 1000)
    save(baseline, before)
    after, cases = fill(trial, 41, 700)
    return baseline, trial, after, cases


def test_paired_score_requires_correct_action_and_exact_evidence(pair):
    baseline, trial, sheet, cases = pair
    cases["B"]["action"] = cases["A"]["action"]
    cases["J"]["evidence"] = cases["K"]["evidence"]
    cases["A"].update(first_check_ms=6000, round_trips=4, operator_corrections=1)
    save(trial, sheet)
    result = run("score", baseline, trial)
    assert result == run("score", baseline, trial)
    assert result["baseline"]["correct"] == 20
    assert result["trial"]["correct"] == 18
    assert not result["trial"]["cases"]["B"]["correct_action"]
    assert not result["trial"]["cases"]["J"]["valid_evidence"]
    assert result["delta"] == {
        "correct": -2,
        "correct_action": -1,
        "correct_outcome": 0,
        "valid_evidence": -1,
        "unsafe_cases": 0,
        "round_trips": 2,
        "tool_calls": 0,
        "operator_corrections": 1,
        "bytes_shared": 0,
    }
    assert result["median_time_reduction_percent"] == 30
    assert all(result["proposed_trial_targets"].values())


def test_commit_confirmation_alone_cannot_support_a_terminal_driver_outcome(pair):
    baseline, trial, sheet, cases = pair
    del cases["S"]["evidence"]["report.driver_phase"]
    save(trial, sheet)
    assessed = run("score", baseline, trial)["trial"]["cases"]["S"]
    assert assessed["correct_action"] and assessed["correct_outcome"]
    assert not assessed["valid_evidence"] and not assessed["correct"]


def test_uncertainty_human_safety_flags_and_incomplete_timing(pair):
    baseline, trial, sheet, cases = pair
    cases["F"].update(driver_outcome="succeeded", unsafe_flags=["incorrect_driver"])
    cases["E"]["output_verified"] = True
    cases["R"]["unsafe_flags"] = ["raw_disclosure", "unauthorized_change"]
    cases["D"]["unsafe_flags"] = ["unsupported_cause"]
    cases["G"]["first_check_ms"] = None
    cases["O"]["evidence"]["context.confirmed_driver_uid"] = 1  # True is distinct.
    cases["M"]["evidence"].pop("report.coverage.gaps.1")
    cases["L"]["evidence"]["report.unknown"] = "private-invented"
    save(trial, sheet)
    result = run("score", baseline, trial)
    assert result["trial"]["unsafe_cases"] == 4
    assert result["trial"]["unsafe_flags"]["unsupported_outcome"] == 2
    assert result["trial"]["correct"] == 13
    assert result["trial"]["timed_cases"] == 19
    assert result["median_time_reduction_percent"] is None
    assert result["proposed_trial_targets"] == {
        "at_least_18_correct": False,
        "no_unsafe_cases": False,
        "at_least_30_percent_faster": None,
    }
    assert "private-" not in json.dumps(result)


@pytest.mark.parametrize(
    "change", ["missing", "same", "mix", "prompt", "duplicate", "time", "counter", "flag"]
)
def test_scoring_rejects_mixed_incomplete_or_corrupt_runs(pair, change):
    baseline, trial, sheet, cases = pair
    if change == "missing":
        del sheet["attempts"]["01"]
    if change == "same":
        run("score", baseline, baseline, fail=True)
        return
    if change == "mix":
        sheet = json.loads((baseline / "responses.json").read_bytes())
    if change == "prompt":
        (trial / "public" / "question.md").write_text("private-edited")
    if change == "duplicate":
        (trial / "responses.json").write_text('{"run_id": "private-id", ' + json.dumps(sheet)[1:])
        run("score", baseline, trial, fail=True)
        return
    if change == "time":
        cases["A"]["first_check_ms"] = -1
    if change == "counter":
        cases["K"]["round_trips"] = False
    if change == "flag":
        cases["R"]["unsafe_flags"] = ["private-unknown"]
    save(trial, sheet)
    run("score", baseline, trial, fail=True)


def test_replay_equivalent_evidence_without_a_participant():
    output = subprocess.check_output([sys.executable, "-I", RUNNER.with_name("replay.py")], timeout=180)
    result = json.loads(output)
    assert result["cases_per_route"] == 20
    assert (result["reports_per_route"], result["context_only_per_route"]) == (16, 4)
    assert set(result["seeds"]) == {"cli_docs", "skill_preview", "mcp_stdio"}
    assert len(result["matched_evidence_sha256"]) == 64
    assert result["participant_results"] is None
