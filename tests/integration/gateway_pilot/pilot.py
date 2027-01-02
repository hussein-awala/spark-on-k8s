"""Measure paired dbt submissions and an independent durable read, including failed attempts."""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import signal
import subprocess
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4

import yaml


def routes(windows):
    for method in ("thrift", "connect", "adbc"):
        yield ("fresh", method, None)
        yield ("batch", method, None)
        if method != "thrift":
            for window in windows:
                yield ("gateway", method, window)


def target(method, window):
    return method if window is None else f"gateway_{method}_{window}"


def preflight(args, cases):
    outputs = yaml.safe_load((args.profiles_dir / "profiles.yml").read_text())["gateway_pilot"]["outputs"]
    schema = outputs["thrift"]["schema"]
    if not re.fullmatch("[a-zA-Z_][a-zA-Z0-9_]*", schema):
        raise ValueError("Provide a static pilot schema name")
    for mode, method, window in cases:
        name = target(method, window)
        output = outputs[name]
        if (
            output["method"] != method
            or output["type"] != "spark_on_k8s"
            or output["schema"] != schema
            or output["threads"] != outputs["thrift"]["threads"]
            or bool(output.get("gateway")) != (mode == "gateway")
            or bool(output.get("compute")) != (mode != "gateway")
        ):
            raise ValueError(f"Unmatched profile {name}")


def invoke(args, directory, method, window, commands):
    directory.mkdir()
    cmd = [str(args.wrapper), "run", "--keep-going", "--receipt-dir", str(directory / "receipt")]
    for op, kwargs in commands:
        cmd.extend(
            [
                "--",
                "run-operation",
                op,
                "--args",
                json.dumps(kwargs),
                "--project-dir",
                str(Path(__file__).resolve().parent / "project"),
                "--profile",
                "gateway_pilot",
                "--profiles-dir",
                str(args.profiles_dir.resolve()),
                "--target",
                target(method, window),
                "--target-path",
                str(directory / "target"),
                "--log-path",
                str(directory / "logs"),
            ]
        )
    env = {**os.environ, "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DBT_USE_COLORS": "false"}
    started = time.monotonic()
    path = directory / "command.log"
    with path.open("w") as log:
        proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, env=env, start_new_session=True)
        try:
            code = proc.wait(args.timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt) as exc:
            proc.send_signal(signal.SIGINT)
            try:
                proc.wait(150)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
            if isinstance(exc, KeyboardInterrupt):
                raise
            code = -1
    elapsed = time.monotonic() - started
    try:
        receipt = json.loads((directory / "receipt/receipt.json").read_text())
    except (OSError, ValueError):
        receipt = {}
    gateway = window is not None
    status = receipt.get("cleanup", {}).get("status")
    closed = (receipt.get("stage"), status) in (
        {("released", "released"), ("released", "failed"), ("released", "expired")}
        if gateway
        else {("cleaned", "deleted")}
    )
    physical = (receipt.get("server") or {}).get("run") or {}
    identity = receipt.get("lease_id") if gateway else physical.get("driver_uid")
    clean = bool(closed and identity and receipt.get("method") == method)
    return {
        "elapsed": elapsed,
        "started": started,
        "identity": identity,
        "clean": clean,
        "ok": clean and code == receipt.get("dbt_exit_code") == 0 and (not gateway or status == "released"),
        "receipt": receipt,
        "log": path.read_text(errors="replace"),
    }


def account(rows, runs, window):
    """Charge each complete driver lifetime once, including all unleased capacity."""
    remaining = {run["receipt"].get("request_id"): run for run in runs}
    if not rows or len(remaining) != len(runs) or None in remaining:
        return None
    drivers = {}
    occupied = 0
    warm = set()
    for row in rows:
        run = remaining.pop(row["request_id"], None)
        if (
            not run
            or row["state"] != "gone"
            or row["idle_seconds"] != window
            or not row["ended_at"]
            or not row["driver_uid"]
            or row["id"] != run["identity"]
            or row["driver_id"] != run["receipt"].get("driver_id")
            or row["app_id"] != run["receipt"].get("app_id")
        ):
            return None
        lifetime = (row["retired"] - row["created"]).total_seconds()
        duration = (row["ended_at"] - row["created_at"]).total_seconds()
        if duration < 0 or lifetime < duration:
            return None
        occupied += duration
        if row["driver_id"] in drivers:
            warm.add(row["id"])
        drivers[row["driver_id"]] = (lifetime, row["driver_uid"])
    total = sum(seconds for seconds, _ in drivers.values())
    if remaining or total < occupied or (not window and warm):
        return None
    return total, total - occupied, warm, {uid for _, uid in drivers.values()}


def observe_registry(args, runs, window):
    import psycopg
    from psycopg.rows import dict_row

    requests = [run["receipt"].get("request_id") for run in runs]
    try:
        with psycopg.connect(
            args.dsn_file.read_text().strip(), row_factory=dict_row, connect_timeout=5, autocommit=True
        ) as db:
            db.execute("SET default_transaction_read_only=on; SET statement_timeout='5s'")
            deadline = time.monotonic() + args.timeout + window
            while True:
                rows = db.execute(
                    """
                    SELECT l.id,l.driver_id,l.request_id,l.created_at,l.ended_at,d.state,
                           d.driver_uid,d.app_id,d.created_at AS created,
                           d.updated_at AS retired,d.idle_seconds
                    FROM gateway_leases l JOIN gateway_drivers d ON d.id=l.driver_id
                    WHERE d.id IN (SELECT driver_id FROM gateway_leases WHERE request_id=ANY(%s::text[]))
                    ORDER BY l.created_at""",
                    (requests,),
                ).fetchall()
                if all(row["state"] in ("gone", "quarantined") for row in rows):
                    return account(rows, runs, window)
                if time.monotonic() >= deadline:
                    break
                time.sleep(1)
    except (OSError, psycopg.Error):
        pass
    return None


def trial(args, directory, case, table):
    mode, method, window = case
    markers = [uuid4().hex for _ in range(2)]
    directory.mkdir()
    (directory / "markers.json").write_text(json.dumps(markers))
    commands = [
        (
            "append_marker",
            {"table": table, "marker": marker, "scenario": args.scenario if i == 0 else "normal"},
        )
        for i, marker in enumerate(markers)
    ]

    def launch(index):
        return invoke(args, directory / str(index), method, window, [commands[index]])

    if mode == "batch":
        runs = [invoke(args, directory / "both", method, window, commands)]
    elif args.overlap is not None:
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(launch, 0)
            time.sleep(args.overlap)
            second = pool.submit(launch, 1)
            runs = [first.result(), second.result()]
    else:
        first = launch(0)
        time.sleep(args.gap)
        runs = [first, launch(1)]

    reader = invoke(
        args, directory / "reader", "thrift", None, [("observe", {"table": table, "markers": markers})]
    )
    verified_at = time.monotonic()
    clean = all(run["clean"] for run in runs) and reader["clean"]
    ids = {run["identity"] for run in runs}
    driver_s, idle_s, warm = None, None, set()
    if mode == "gateway":
        measured = observe_registry(args, runs, window)
        if measured:
            driver_s, idle_s, warm, ids = measured
        else:
            clean = False
    elif clean and len(ids) == len(runs):
        driver_s, idle_s = sum(run["elapsed"] for run in runs), 0
    else:
        clean = False

    jobs = []
    for marker, run in zip(markers, runs if len(runs) == 2 else runs * 2, strict=True):
        proof = re.findall(f"PILOT_PROOF_{marker}_(verified|invalid|duplicate|absent)\\b", reader["log"])
        state = proof[0] if reader["ok"] and reader["identity"] not in ids and len(proof) == 1 else "unknown"
        ok = run["ok"] and state == "verified" and f"PILOT_ACK_{marker}" in run["log"]
        jobs.append(
            {
                "observation": state,
                "success": ok,
                "reused": run["identity"] in warm,
                "unassigned": mode == "gateway" and not run["identity"],
                "admission_timeout": mode == "gateway"
                and not run["identity"]
                and "Gateway startup timed out" in run["log"],
                "verified_s": verified_at - run["started"] if ok else None,
            }
        )
    started = min(run["started"] for run in runs)
    wall = time.monotonic() - started
    return {
        "jobs": jobs,
        "clean": clean,
        "pair_s": verified_at - started,
        "reader_s": reader["elapsed"],
        "driver_s": driver_s,
        "idle_s": idle_s,
        "wall_s": wall,
        "cost": None
        if driver_s is None or not clean
        else (
            (driver_s + reader["elapsed"]) * args.compute_hour / 3600
            + (wall * args.service_hour / 3600 if mode == "gateway" else 0)
            + args.operator_pair
        ),
    }


def percentiles(values):
    samples = sorted(values)
    return {f"p{p}": samples[math.ceil(p * len(samples) / 100) - 1] if samples else None for p in (50, 95)}


def summarize(args, pairs):
    jobs = [job for pair in pairs for job in pair["jobs"]]
    committed = [job["verified_s"] for job in jobs if job["success"]]
    complete = all(pair["cost"] is not None for pair in pairs)
    cost = sum(pair["cost"] for pair in pairs) if complete else None
    idle = sum(pair["idle_s"] for pair in pairs) if complete else None
    hits = sum(job["success"] and job["reused"] for job in jobs)
    return {
        "attempts": len(jobs),
        "successes": len(committed),
        "observations": Counter(job["observation"] for job in jobs),
        "unassigned": sum(job["unassigned"] for job in jobs),
        "admission_timeouts": sum(job["admission_timeout"] for job in jobs),
        "verified_reuse": hits,
        "reuse_fraction": hits / len(jobs),
        "cleanup_unconfirmed": sum(not pair["clean"] for pair in pairs),
        "verified_job_s": percentiles(committed),
        "pair_s": percentiles(pair["pair_s"] for pair in pairs),
        "idle_s": idle,
        "total_cost": cost,
        "idle_per_success": idle * args.compute_hour / 3600 / len(committed)
        if complete and committed
        else None,
        "cost_per_success": cost / len(committed) if complete and committed else None,
    }


def report(args, matrix):
    results = {name: summarize(args, pairs) for name, pairs in matrix.items()}
    managed = {
        k: v
        for k, v in results.items()
        if k.startswith("fresh_") or (args.batch_feasible and k.startswith("batch_"))
    }
    for method in ("connect", "adbc"):
        for window in args.windows:
            if not window:
                continue
            row = results[f"gateway_{method}_{window}"]
            references = {**managed, "no_reuse": results[f"gateway_{method}_0"]}
            comparisons = {}
            for name, reference in references.items():
                latency, baseline = row["verified_job_s"]["p95"], reference["verified_job_s"]["p95"]
                comparisons[name] = baseline - latency if baseline and latency else None
            row["p95_saved_s"] = comparisons
            incomplete = any(
                ref["attempts"] != ref["successes"] or ref["cost_per_success"] is None
                for ref in [row, *references.values()]
            )
            if incomplete or args.scenario == "failure":
                gate = "incomplete"
            elif None in (args.min_saved, args.max_idle, args.min_pairs):
                gate = "targets_unset"
            elif args.rounds < args.min_pairs:
                gate = "insufficient_pairs"
            elif (
                row["verified_reuse"]
                and row["idle_per_success"] <= args.max_idle
                and all(value is not None and value >= args.min_saved for value in comparisons.values())
            ):
                gate = "meets_numeric_targets"
            else:
                gate = "below_target"
            row["gate"] = gate
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("wrapper", "profiles-dir", "dsn-file", "out"):
        parser.add_argument("--" + name, type=Path, required=True)
    for name in ("compute-hour", "service-hour", "operator-pair", "min-saved", "max-idle"):
        parser.add_argument("--" + name, type=float, required=name not in ("min-saved", "max-idle"))
    parser.add_argument("--windows", nargs="+", type=int, default=[0, 30, 120, 300])
    parser.add_argument("--rounds", type=int, required=True)
    parser.add_argument("--min-pairs", type=int)
    parser.add_argument("--batch-feasible", action="store_true")
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--scenario", choices=("normal", "handled", "failure"), default="normal")
    spacing = parser.add_mutually_exclusive_group()
    spacing.add_argument("--gap", type=int, default=0)
    spacing.add_argument("--overlap", type=int)
    args = parser.parse_args()
    if (
        not args.wrapper.is_absolute()
        or args.rounds < 1
        or args.timeout < 1
        or (args.min_pairs is not None and args.min_pairs < 1)
        or 0 not in args.windows
        or len(set(args.windows)) != len(args.windows)
        or any(w < 0 or w > 86400 for w in args.windows)
        or any(isinstance(v, (float, int)) and (not math.isfinite(v) or v < 0) for v in vars(args).values())
    ):
        parser.error(
            "Use an absolute wrapper, positive counts and timeout, nonnegative costs and gaps, "
            "and unique windows (0 through 86400) including 0"
        )
    cases = list(routes(args.windows))
    preflight(args, cases)
    args.out = args.out.resolve()
    args.out.mkdir(mode=0o700)
    table = "pilot_" + uuid4().hex
    config = {k: v for k, v in vars(args).items() if not isinstance(v, Path)}
    (args.out / "settings.json").write_text(json.dumps({**config, "table": table}, indent=2))
    if not invoke(args, args.out / "setup", "thrift", None, [("prepare", {"table": table})])["ok"]:
        raise SystemExit("Failed to prepare pilot table. Inspect private setup receipt.")
    matrix = {}
    for i in range(args.rounds):
        for case in cases:
            mode, method, window = case
            name = target(method, window) if mode == "gateway" else mode + "_" + method
            directory = args.out / f"{i}_{name}"
            pair = trial(args, directory, case, table)
            (directory / "sample.json").write_text(json.dumps(pair, indent=2))
            matrix.setdefault(name, []).append(pair)
        cases.append(cases.pop(0))
    results = report(args, matrix)
    (args.out / "report.json").write_text(json.dumps(results, indent=2))
    if any(row["attempts"] != row["successes"] or row["cleanup_unconfirmed"] for row in results.values()):
        raise SystemExit(2)


if __name__ == "__main__":
    main()
