"""Write only fixed labels, counts and resource quantities to GitHub's step files."""

from __future__ import annotations

import math
import os
import sys
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path


class InvalidJob(Exception):
    """Only raise with a fixed message suitable for an untrusted pull request."""


class InvalidPath(InvalidJob):
    """The workflow selected a file that the action must not or cannot open."""


def _file(workspace, value):
    path = Path(value)
    if path.is_absolute() or ".." in path.parts or path.suffix.lower() not in {".yaml", ".yml", ".json"}:
        raise InvalidPath("Select a workspace-relative YAML or JSON file without parent traversal.")
    current = workspace
    for part in path.parts:
        current /= part
        if current.is_symlink() or part == ".git":
            raise InvalidPath("Use a regular file outside Git metadata, without links in its path.")
    if not current.is_file():
        raise InvalidPath("Check that the requested job file was checked out.")
    return current


def _plans(workspace, value):
    from spark_on_k8s.jobs import JobSpec

    # Use the pinned CLI's strict YAML/JSON reader. from_file resolves local templates
    # before the caller can check them, so plan only from the inspected mapping.
    try:
        _, document = JobSpec._read_file(_file(workspace, value))
    except OSError:
        raise InvalidPath("Check that the job file is readable.") from None
    except (ValueError, RecursionError):
        raise InvalidJob("Check the 1 MiB limit, syntax and duplicate YAML/JSON keys.") from None
    profiles = document.get("profiles", {}) if isinstance(document, dict) else None
    if not isinstance(profiles, dict) or not all(isinstance(name, str) for name in profiles):
        raise InvalidJob("Use one SparkJob object with an optional profiles mapping.")
    if len(profiles) > 32:
        raise InvalidJob("Reduce the job to at most 32 named profiles.")
    plans = {}
    invalid, templates = [], []
    for number, name in enumerate([None, *sorted(profiles)]):
        label = f"Profile {number}" if number else "Base"
        try:
            job = JobSpec.from_mapping(document, profile=name)
            # Even an executor mapping becomes a string that the SDK probes as a local path.
            if isinstance(job.spec.get("driver_pod_template"), str) or "executor_pod_template" in job.spec:
                templates.append(label)
                continue
            plans[name] = job.plan().capacity
        except (ValueError, TypeError, OSError, ArithmeticError, RecursionError):
            invalid.append(label)
    if invalid or templates:
        messages = ["Named profiles are numbered in sorted order."]
        if invalid:
            messages.append(
                f"Validation failed for {', '.join(invalid)}. Check the SparkJob version, required fields, "
                "resources and executor bounds. Run `job validate --all-profiles` only on trusted files."
            )
        if templates:
            messages.append(
                f"Unsupported templates in {', '.join(templates)}. Review local templates separately "
                "or supply the driver Pod as an inline mapping."
            )
        raise InvalidJob("\n\n".join(messages))
    return plans


def _limit(value):
    if not value:
        return None
    result = float(value)
    if not math.isfinite(result) or result <= 0:
        raise ValueError
    return result


def _number(value):
    if value is None or (type(value) is int and value >= 2**53):
        return "unknown"
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError
    return str(int(value)) if value < 1e15 and value == int(value) else str(value)


def _requests(total):
    return "unknown" if total is None else f"{_number(total['cpu_cores'])} / {_number(total['memory_mib'])}"


def _delta(peak, baseline, name):
    if baseline is None:
        return "—"
    if name not in baseline:
        return "new"
    previous = baseline[name]["total_requests"]["maximum"]
    if peak is None or previous is None:
        return "unknown"
    return " / ".join(f"{peak[key] - previous[key]:+.9g}" for key in ("cpu_cores", "memory_mib"))


def _review(env):
    from spark_on_k8s.resource_plan import check_budget

    cpu, memory = _limit(env["REVIEW_CPU"]), _limit(env["REVIEW_MEMORY"])
    workspace = Path(env["GITHUB_WORKSPACE"]).resolve(strict=True)
    try:
        plans = _plans(workspace, env["REVIEW_FILE"])
    except InvalidJob as exc:
        return "invalid", f"**Candidate** — {exc}\n"
    baseline = baseline_error = None
    if env["REVIEW_BASELINE"]:
        try:
            baseline = _plans(workspace, env["REVIEW_BASELINE"])
        except InvalidPath as exc:
            return "invalid", f"**Baseline** — {exc}\n"
        except InvalidJob as exc:
            # The candidate may be the repair, so a broken baseline only removes the comparison.
            baseline_error = exc

    lines = [
        f"Validated {len(plans)} candidate profiles including the base. "
        "Named profiles are numbered in sorted order. Quantities are CPU cores / MiB.",
        "",
        f"Peak limits — CPU {_number(cpu) if cpu else 'unset'}, "
        f"memory {_number(memory) if memory else 'unset'}.",
        "",
        "| Candidate | Max executors | Initial | Peak | Peak change | Budget |",
        "| --- | ---: | ---: | ---: | ---: | --- |",
    ]
    failed = unknown = False
    for number, (name, plan) in enumerate(plans.items()):
        label = f"Profile {number}" if number else "Base"
        maximum = (plan["executor_counts"] or {}).get("maximum")
        initial = plan["total_requests"]["initial"]
        peak = plan["total_requests"]["maximum"]
        unknown |= peak is None
        check = check_budget(plan, max_cpu=cpu, max_memory_mib=memory)
        result = "pass" if check["limits"] else "unset"
        if not check["passed"]:
            failed = True
            if peak is None:
                result = "unknown peak"
            else:
                result = "over " + " and ".join(
                    field
                    for key, field in (("cpu_cores", "CPU"), ("memory_mib", "memory"))
                    if key in check["limits"] and peak[key] > check["limits"][key]
                )
        lines.append(
            f"| {label} | {_number(maximum)} | {_requests(initial)} | {_requests(peak)} "
            f"| {_delta(peak, baseline, name)} | {result} |"
        )
    notes = []
    if baseline_error:
        notes.append(f"**Baseline** — Peak changes are unavailable. {baseline_error}")
    if baseline is not None:
        removed = len(baseline.keys() - plans.keys())
        notes.append(f"Changes compare matching profiles to the baseline. Removed profiles: {removed}.")
    if unknown:
        notes.append("Unknown peak — check dynamic allocation maxima, pod templates and resource overrides.")
    if failed:
        notes.append("Review executor counts, per-pod requests and memory overhead before changing limits.")
    notes.append("Offline requests only. Cluster admission, quota and runtime behavior remain unverified.")
    return "budget_failed" if failed else "passed", "\n".join(lines) + "\n\n" + "\n\n".join(notes) + "\n"


def main():
    env = os.environ
    for name in list(env):
        if name.startswith("SPARK_ON_K8S_"):
            del env[name]
    enforce = env["REVIEW_ENFORCE"].lower()
    try:
        if enforce not in {"true", "false"}:
            raise ValueError
        # Even SDK warnings may include untrusted job text.
        with open(os.devnull, "w") as sink, redirect_stdout(sink), redirect_stderr(sink):
            status, details = _review(env)
    except Exception:
        status = "error"
        details = "Review unavailable. Check positive finite limits, the enforce flag and installation.\n"
    with Path(env["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as summary:
        summary.write(f"## SparkJob review — {status}\n\n{details}")
    if status == "error":
        return 2
    with Path(env["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
        output.write(f"status={status}\n")
    return int(enforce == "true" and status != "passed")


if __name__ == "__main__":
    sys.exit(main())
