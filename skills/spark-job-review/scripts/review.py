"""Project offline spark-on-k8s CLI results without printing plans, identifiers or raw errors."""

from __future__ import annotations

import argparse
import json
import math
import subprocess
import sys
from pathlib import Path


def _cli(path, command, *options):
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-m",
            "spark_on_k8s.cli",
            "job",
            command,
            "--output",
            "json",
            *options,
            "--",
            path,
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=30,
    )
    data = json.loads(result.stdout)
    if data["schema_version"] != 1 or result.returncode not in (0, 1):
        raise ValueError
    return data, result.returncode == 0


def _number(value):
    if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
        raise ValueError
    return value


def _requests(requests):
    if requests is None:
        return None
    return {key: _number(requests[key]) for key in ("cpu_cores", "memory_mib")}


def _job(args):
    validation, valid = _cli(args.file, "validate", "--all-profiles")
    if validation["operation"] != "job_validate" or validation["valid"] is not valid:
        raise ValueError
    profiles = validation["profiles"]
    summary = {
        "valid": valid,
        "checks": len(profiles),
        "failed_checks": sum(item["valid"] is not True for item in profiles),
    }
    if not valid:
        return summary

    options = []
    if args.profile is not None:
        options.append(f"--profile={args.profile}")
    for flag, limit in (("--max-cpu", args.max_cpu), ("--max-memory-mib", args.max_memory_mib)):
        if limit is not None:
            options.extend((flag, str(limit)))
    plan, success = _cli(args.file, "plan", *options)
    budgeted = args.max_cpu is not None or args.max_memory_mib is not None
    expected = plan["budget"]["passed"] if budgeted else True
    if plan["preview"] is not True or expected is not success:
        raise ValueError
    capacity = plan["capacity"]
    totals = capacity["total_requests"]
    executor = capacity["executor_requests"]
    maximum = (capacity["executor_counts"] or {}).get("maximum")
    summary.update(
        max_executors=None if maximum is None else _number(maximum),
        initial_requests=_requests(totals["initial"]),
        peak_requests=_requests(totals["maximum"]),
        executor_overhead_mib=None if executor is None else _number(executor["overhead_mib"]),
        budget_passed=success if budgeted else None,
    )
    return summary


def _migration(path):
    report, success = _cli(path, "assess-operator")
    if not success or report["operation"] != "assess_operator" or report["error"] is not None:
        raise ValueError
    apps = report["applications"]
    unsupported = {
        item["path"] + "." for app in apps for item in app["findings"] if item["status"] == "unsupported"
    }
    return {
        "migration_ready": report["migration_ready"] is True,
        "applications": len(apps),
        "skipped": len(report["skipped"]),
        "counts": {
            status: sum(_number(app["counts"][status]) for app in apps)
            for status in ("mapped", "approximated", "ignored", "unsupported")
        },
        "unsupported_lifecycle": [
            key
            for key in ("schedule", "concurrencyPolicy", "restartPolicy", "timeToLiveSeconds")
            if any(path.startswith((f"spec.{key}.", f"spec.template.{key}.")) for path in unsupported)
        ],
    }


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, "Invalid review arguments. See --help.\n")


def main():
    parser = _Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("file", type=Path)
    parser.add_argument("--operator", action="store_true", help="Assess Spark Operator manifests instead")
    parser.add_argument("--profile", help="Select a named profile for the preview (defaults to base)")
    parser.add_argument("--max-cpu", type=float)
    parser.add_argument("--max-memory-mib", type=float)
    args = parser.parse_args()
    if args.operator and any(x is not None for x in (args.profile, args.max_cpu, args.max_memory_mib)):
        parser.error("--operator takes no profile or budget")
    try:
        if not args.file.is_file():
            raise ValueError
        review = _migration(args.file) if args.operator else _job(args)
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        OverflowError,
        RecursionError,
        subprocess.TimeoutExpired,
    ):
        print('{"error":"review_unavailable"}')
        return 2
    print(json.dumps(review))
    return 0


if __name__ == "__main__":
    sys.exit(main())
