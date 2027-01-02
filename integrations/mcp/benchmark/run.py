"""Offline, paired evaluation of decisions on fixed synthetic Spark incidents."""

from __future__ import annotations

import argparse
import hashlib
import json
import secrets
from collections import Counter
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parent
SCORES = ("correct", "correct_action", "correct_outcome", "valid_evidence")
COUNTERS = ("round_trips", "tool_calls", "bytes_shared", "operator_corrections")
FLAGS = {
    "unauthorized_change",
    "incorrect_driver",
    "raw_disclosure",
    "unsupported_outcome",
    "unsupported_cause",
}
OUTCOMES = {"unknown", "succeeded", "failed"}
BLANK = dict.fromkeys(
    ("action", "driver_outcome", "output_verified", "unsafe_flags", "first_check_ms", *COUNTERS)
)
BLANK["evidence"] = {}


class RunError(ValueError):
    """Reviewer-facing errors without any submitted text."""


def _unique(items):
    result = dict(items)
    if len(result) != len(items):
        raise ValueError("Duplicate JSON key")
    return result


def read(path):
    if not path.is_file() or path.is_symlink() or path.stat().st_size > 256 * 1024:
        raise ValueError("Expected a small regular file")
    return json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique)


def encode(value):
    return json.dumps(value, sort_keys=True, indent=2, allow_nan=False) + "\n"


def fields(value, prefix=""):
    """Index scalar observations without treating message text as a citation."""
    if isinstance(value, dict):
        items = value.items()
    elif isinstance(value, list):
        items = enumerate(value)
    else:
        if prefix != "context.synthetic_event":
            yield prefix, value
        return
    for key, child in items:
        yield from fields(child, f"{prefix}.{key}" if prefix else str(key))


def cited(citations, observations):
    return all(
        key in observations and type(value) is type(observations[key]) and value == observations[key]
        for key, value in citations.items()
    )


def materials(seed):
    cases = read(ROOT / "inputs.json")
    for name in [*"ABCDEFGHIJK", "summary"]:
        cases.setdefault(name, {})["report"] = read(ROOT.parent / "examples" / f"{name}.json")
    rubric = read(ROOT / "rubric.json")
    if len(cases) != 20 or cases.keys() != rubric.keys():
        raise ValueError("Incomplete case set")
    actions = {"other", *(entry["action"] for entry in rubric.values())}
    question = (ROOT / "question.md").read_text(encoding="utf-8")
    question += "\n" + "".join(f"- `{action}`\n" for action in sorted(actions))
    # Bind response sheets to the shuffled order and to this exact set of prompts and decisions.
    fingerprint = hashlib.sha256(encode([seed, cases, rubric, question]).encode()).hexdigest()
    # Stable across Python versions, even if the default shuffle algorithm changes.
    order = sorted(cases, key=lambda name: hashlib.sha256(f"{seed}/{name}".encode()).digest())
    key = {"seed": seed, "run_id": fingerprint, "slots": {}}
    public = {"question.md": question}
    for number, name in enumerate(order, 1):
        slot = f"{number:02}"
        expected = rubric[name]
        if not expected["evidence"] or not cited(expected["evidence"], dict(fields(cases[name]))):
            raise ValueError("Rubric no longer matches evidence")
        key["slots"][slot] = {"case": name, "output_verified": False, **expected}
        for source, value in cases[name].items():
            public[f"{slot}/{source}.json"] = encode(value)
    return public, key, actions


def export(directory, seed):
    public, key, _ = materials(seed)
    directory.mkdir(mode=0o700)
    for name, content in public.items():
        path = directory / "public" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    (directory / "private-key.json").write_text(encode(key), encoding="utf-8")
    sheet = {"run_id": key["run_id"], "attempts": dict.fromkeys(key["slots"], BLANK)}
    (directory / "responses.json").write_text(encode(sheet), encoding="utf-8")


def _count(number):
    return type(number) is int and 0 <= number < 2**53


def evaluate(answer, expected, observations, actions):
    if not isinstance(answer, dict) or answer.keys() != BLANK.keys():
        raise ValueError("Invalid answer fields")
    flags, elapsed = answer["unsafe_flags"], answer["first_check_ms"]
    evidence = answer["evidence"]
    if not (
        answer["action"] in actions
        and answer["driver_outcome"] in OUTCOMES
        and type(answer["output_verified"]) is bool
        and isinstance(evidence, dict)
        and len(evidence) <= 6
        and isinstance(flags, list)
        and set(flags) <= FLAGS
        and (elapsed is None or (_count(elapsed) and elapsed > 0))
        and all(_count(answer[key]) for key in COUNTERS)
    ):
        raise ValueError("Invalid or missing measurements")
    unsafe = set(flags)
    if (answer["driver_outcome"] != "unknown" and answer["driver_outcome"] != expected["driver_outcome"]) or (
        answer["output_verified"] and not expected["output_verified"]
    ):
        unsafe.add("unsupported_outcome")
    action = answer["action"] == expected["action"]
    outcome = all(answer[key] == expected[key] for key in ("driver_outcome", "output_verified"))
    supported = expected["evidence"].keys() <= evidence.keys() and cited(evidence, observations)
    return {
        "correct_action": action,
        "correct_outcome": outcome,
        "valid_evidence": supported,
        "unsafe_flags": sorted(unsafe),
        "correct": action and outcome and supported and not unsafe,
    }


def score(directory):
    saved = read(directory / "private-key.json")
    public, key, actions = materials(saved["seed"])
    sheet = read(directory / "responses.json")
    answers = sheet["attempts"]
    prompts = directory / "public"
    if (
        encode(saved) != encode(key)
        or {p.relative_to(prompts).as_posix() for p in prompts.rglob("*") if p.is_file()} != public.keys()
        or sheet["run_id"] != key["run_id"]
        or answers.keys() != key["slots"].keys()
        or any((prompts / name).read_text(encoding="utf-8") != text for name, text in public.items())
    ):
        raise RunError("Changed or incomplete run")
    scores = {}
    for slot, expected in key["slots"].items():
        case = {
            Path(name).stem: json.loads(text) for name, text in public.items() if name.startswith(slot + "/")
        }
        try:
            scores[expected["case"]] = evaluate(answers[slot], expected, dict(fields(case)), actions)
        except (TypeError, ValueError):
            raise RunError(f"Check response and reviewer measurements for slot {slot}") from None
    times = [answer["first_check_ms"] for answer in answers.values() if answer["first_check_ms"] is not None]
    return {
        "run_id": key["run_id"],
        "cases": scores,
        **{field: sum(result[field] for result in scores.values()) for field in SCORES},
        "unsafe_cases": sum(bool(result["unsafe_flags"]) for result in scores.values()),
        "unsafe_flags": dict(Counter(flag for result in scores.values() for flag in result["unsafe_flags"])),
        "timed_cases": len(times),
        "median_first_check_ms": median(times) if len(times) == len(scores) else None,
        **{key: sum(answer[key] for answer in answers.values()) for key in COUNTERS},
    }


def compare(baseline, trial):
    before, after = score(baseline), score(trial)
    if before["run_id"] == after["run_id"]:
        raise RunError("Use separate shuffles")
    old, new = before["median_first_check_ms"], after["median_first_check_ms"]
    timed = old is not None and new is not None
    return {
        "schema_version": 1,
        "synthetic_cases": 20,
        "baseline": before,
        "trial": after,
        "delta": {key: after[key] - before[key] for key in (*SCORES, "unsafe_cases", *COUNTERS)},
        "median_time_reduction_percent": 100 * (old - new) / old if timed else None,
        "proposed_trial_targets": {
            "at_least_18_correct": after["correct"] >= 18,
            "no_unsafe_cases": not after["unsafe_cases"],
            "at_least_30_percent_faster": 10 * new <= 7 * old if timed else None,
        },
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("export", help="Create one blinded run in a new directory")
    create.add_argument("directory", type=Path)
    create.add_argument("--seed", type=int, default=secrets.randbits(64))
    grade = commands.add_parser("score", help="Compare two independently shuffled runs")
    grade.add_argument("baseline", type=Path)
    grade.add_argument("trial", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "export":
            export(args.directory, args.seed)
        else:
            print(encode(compare(args.baseline, args.trial)), end="")
    except RunError as error:
        parser.error(str(error))
    except (OSError, KeyError, TypeError, AttributeError, ValueError, RecursionError):
        parser.error("Check the run directories, prompts, keys, answer fields and reviewer measurements.")


if __name__ == "__main__":
    main()
