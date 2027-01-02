"""Private, receipt-bound Spark observations and offline projections (experimental)."""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import stat
from collections import Counter
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Context, localcontext
from pathlib import Path
from typing import TYPE_CHECKING

from kubernetes.utils.quantity import parse_quantity

from spark_on_k8s.diagnostics import _CHECKS, _GAPS, _REPORT_CODES, _container_classes
from spark_on_k8s.resource_plan import _memory
from spark_on_k8s.utils.receipts import private_json_writer
from spark_on_k8s.utils.run import RunHandle, valid_driver_uid
from spark_on_k8s.utils.spark_app_status import SparkAppStatus

if TYPE_CHECKING:
    from spark_on_k8s.client import SparkOnK8S

_MAX_BYTES = 128 * 1024
_MAX_AGE = timedelta(minutes=15)
_HASHES = {"app_name_sha256", "app_path_sha256", "driver_image_sha256", "driver_image_id_sha256"}
_RESOURCES = {
    "driver_cpu_request_cores",
    "driver_memory_request_mib",
    "driver_cpu_limit_cores",
    "driver_memory_limit_mib",
}
_MEMORY = {"spark.driver.memory", "spark.executor.memory", "spark.executor.memoryOverhead"}
_FLAGS = {"spark.dynamicAllocation.enabled", "spark.sql.adaptive.enabled"}
_COUNTS = {
    "spark.executor.cores",
    "spark.executor.instances",
    "spark.dynamicAllocation.minExecutors",
    "spark.dynamicAllocation.initialExecutors",
    "spark.dynamicAllocation.maxExecutors",
    "spark.sql.shuffle.partitions",
}
_FACTS = _HASHES | _RESOURCES | _MEMORY | _FLAGS | _COUNTS | {"max_runtime_seconds"}


def _digest(text):
    if isinstance(text, str) and text and "$(" not in text and "<redacted" not in text:
        return hashlib.sha256(text.encode()).hexdigest()
    return None


def _number(value):
    return type(value) in (float, int) and 0 <= value < 2**53 and math.isfinite(value)


def _quantity(values, key):
    value = (values or {}).get(key)
    if not isinstance(value, str) or len(value) > 64:
        return None
    try:
        # Keep the caller's Decimal precision from rounding quantities before conversion.
        with localcontext(Context(prec=110)):
            amount = parse_quantity(value)
            if amount.is_finite() and 0 <= amount <= 2**63 - 1:
                result = float(amount / (2**20 if key == "memory" else 1))
                if _number(result) and (result or not amount):
                    return result
    except (ValueError, ArithmeticError):
        pass
    return None


def _spark_facts(args, facts):
    # Parse only the generated launcher options. Never scan application arguments
    # for --conf: the application itself could accept options with those names.
    if not args or args[0] != "driver":
        return
    conf = {}
    i = 1
    while i < len(args) and args[i].startswith("-"):
        if i + 1 == len(args) or args[i] not in {"--master", "--class", "--packages", "--conf"}:
            return
        if args[i] == "--conf":
            key, sep, value = args[i + 1].partition("=")
            if not sep or "$(" in key or key in conf:
                return
            conf[key] = value
        i += 2
    if i == len(args):
        return
    facts["app_path_sha256"] = _digest(args[i])
    facts["app_name_sha256"] = _digest(conf.get("spark.app.name"))
    for key in _COUNTS & conf.keys():
        if re.fullmatch(r"[0-9]{1,10}", conf[key]):
            facts[key] = int(conf[key])
    for key in _FLAGS & conf.keys():
        if conf[key].lower() in {"true", "false"}:
            facts[key] = conf[key].lower() == "true"
    for key in _MEMORY & conf.keys():
        if re.fullmatch(r"[0-9]{1,12}[bkmgt]?", conf[key].lower()):
            amount = _memory(conf[key])
            if _number(amount):
                facts[key] = amount


def _main(pod):
    names = _container_classes(pod, "driver")
    return next((name for name, kind in names.items() if kind == "main"), None)


def _status(pod, name):
    status = pod.get("status") or {}
    statuses = status.get("container_statuses") or status.get("containerStatuses") or []
    return next((item for item in statuses if name and item["name"] == name), {})


def driver_facts(pod: dict) -> dict:
    """Extract comparable facts from a Kubernetes driver Pod or an offline plan's Pod."""
    spec = pod.get("spec") or {}
    facts = dict.fromkeys(sorted(_FACTS))
    deadline = spec.get("active_deadline_seconds", spec.get("activeDeadlineSeconds"))
    if type(deadline) is int and 0 < deadline < 2**53:
        facts["max_runtime_seconds"] = deadline
    name = _main(pod)
    if not name:
        return facts
    main = next(item for item in spec["containers"] if item.get("name") == name)
    status = _status(pod, name)
    facts["driver_image_sha256"] = _digest(main.get("image"))
    facts["driver_image_id_sha256"] = _digest(status.get("image_id") or status.get("imageID"))
    for category in ("request", "limit"):
        values = (main.get("resources") or {}).get(category + "s")
        facts[f"driver_cpu_{category}_cores"] = _quantity(values, "cpu")
        facts[f"driver_memory_{category}_mib"] = _quantity(values, "memory")
    _spark_facts(main.get("args"), facts)
    return facts


def _require(condition):
    if not condition:
        raise ValueError("Invalid or inconsistent Spark evidence")


@contextmanager
def _failure(code):
    """Attach a fixed code for the CLI. The exception type and message stay unchanged for callers."""
    try:
        yield
    except (OSError, ValueError, RecursionError) as error:
        error.capture_code = "destination_exists" if isinstance(error, FileExistsError) else code
        raise


def _fields(obj, keys):
    _require(type(obj) is dict and obj.keys() == set(keys))


def _time(text):
    _require(isinstance(text, str) and text.endswith("+00:00"))
    stamp = datetime.fromisoformat(text)
    _require(stamp.isoformat() == text)
    return stamp


def _unique(pairs):
    values = dict(pairs)
    _require(len(values) == len(pairs))
    return values


def _read(path):
    path = Path(path).expanduser()
    _require(not path.is_symlink() and path.is_file())
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    with os.fdopen(os.open(path, flags), "rb") as stream:
        _require(stat.S_ISREG(os.fstat(stream.fileno()).st_mode))
        data = stream.read(_MAX_BYTES + 1)
    _require(len(data) <= _MAX_BYTES)
    return json.loads(data.decode("utf-8"), object_pairs_hook=_unique)


def _validate_facts(facts):
    _fields(facts, _FACTS)
    for key, value in facts.items():
        if value is None:
            continue
        if key in _HASHES:
            _require(isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value))
        elif key in _FLAGS:
            _require(type(value) is bool)
        elif key in _COUNTS or key == "max_runtime_seconds":
            _require(type(value) is int and _number(value))
        else:
            _require(_number(value))


def _validate_incident(report, provenance):
    _fields(
        report,
        {
            "schema_version",
            "operation",
            "error",
            "captured_at",
            "driver_phase",
            "output_verification",
            "coverage",
            "findings",
            "next_checks",
        },
    )
    _require(type(report["schema_version"]) is int and report["schema_version"] == 1)
    _require(report["operation"] == "run_inspect" and report["error"] is None)
    _require(report["output_verification"] == "unknown")
    _require(report["driver_phase"] in tuple(SparkAppStatus))
    coverage = report["coverage"]
    _fields(coverage, {"pods", "events", "incomplete", "gaps"})
    pods, events, gaps = coverage["pods"], coverage["events"], coverage["gaps"]
    _require(type(pods) is int and 1 <= pods <= provenance["pod_limit"] + 1)
    _require(type(events) is int and 0 <= events <= pods * provenance["event_limit"])
    _require(type(gaps) is list and all(isinstance(g, str) and g in _GAPS for g in gaps))
    _require(coverage["incomplete"] is bool(gaps) and gaps == sorted(set(gaps)))
    checks = set()
    seen = set()
    main_counts = Counter()
    findings = report["findings"]
    _require(type(findings) is list and len(findings) <= 256)
    for finding in findings:
        _fields(finding, {"code", "severity", "pod_role", "container_class", "attempt", "count"})
        code = finding["code"]
        _require(isinstance(code, str) and code in _REPORT_CODES)
        _require(finding["severity"] in ("info", "warning", "error"))
        _require(finding["pod_role"] in ("driver", "executor", "unknown"))
        _require(finding["container_class"] in ("main", "init", "other", "unknown"))
        _require(finding["attempt"] in ("current", "previous", "unknown"))
        _require(type(finding["count"]) is int and 1 <= finding["count"] < 2**53)
        role = finding["pod_role"]
        if role == "executor":
            _require(pods > 1)
        if finding["container_class"] == "main":
            _require(role != "unknown")
            key = (role, code, finding["attempt"])
            main_counts[key] += finding["count"]
            _require(main_counts[key] <= (1 if role == "driver" else pods - 1))
        group = (
            code,
            finding["severity"],
            finding["pod_role"],
            finding["container_class"],
            finding["attempt"],
        )
        _require(group not in seen)
        seen.add(group)
        checks.add(_CHECKS[code])
    _require(("check_coverage" in checks) == bool(gaps) and sorted(checks) == report["next_checks"])


def _validate_check(check, run):
    _fields(check, {"schema_version", "run", "source", "result", "checked_at"})
    _require(type(check["schema_version"]) is int and check["schema_version"] == 1)
    _require(check["run"] == run and check["result"] in ("passed", "failed"))
    _require(check["source"] in ("commit_manifest", "catalog_transaction", "dataset_validation"))
    _time(check["checked_at"])


def _validate_check_time(check, provenance):
    finished, checked = provenance["driver_finished_at"], _time(check["checked_at"])
    _require(finished is not None and _time(finished) <= checked <= _time(provenance["started_at"]))
    _require(_time(provenance["completed_at"]) - checked <= _MAX_AGE)


def validate_bundle(document: dict) -> dict:
    """Check the closed v1 format and internal consistency. Files still require trusted custody."""
    _fields(document, {"schema_version", "kind", "run", "provenance", "facts", "incident", "output_check"})
    _require(type(document["schema_version"]) is int and document["schema_version"] == 1)
    _require(document["kind"] == "spark_run_evidence")
    run = document["run"]
    _require(RunHandle._receipt_fields(run) == run and valid_driver_uid(run["driver_uid"]))
    provenance = document["provenance"]
    _fields(
        provenance,
        {
            "source",
            "started_at",
            "completed_at",
            "driver_created_at",
            "driver_finished_at",
            "pod_limit",
            "event_limit",
        },
    )
    _require(provenance["source"] == "kubernetes")
    for key, maximum in (("pod_limit", 50), ("event_limit", 200)):
        _require(type(provenance[key]) is int and 1 <= provenance[key] <= maximum)
    _validate_facts(document["facts"])
    report = document["incident"]
    _validate_incident(report, provenance)
    start, end = _time(provenance["started_at"]), _time(provenance["completed_at"])
    captured = _time(report["captured_at"])
    _require(start <= captured <= end <= datetime.now(UTC))
    created = provenance["driver_created_at"]
    finished = provenance["driver_finished_at"]
    if created is not None:
        _require(_time(created) <= captured)
    if finished is not None:
        _require(report["driver_phase"] in ("Failed", "Succeeded"))
        _require(created is not None and _time(created) <= _time(finished) <= captured)
    check = document["output_check"]
    if check is not None:
        _validate_check(check, run)
        _validate_check_time(check, provenance)
    return document


def load_bundle(path: str | Path) -> dict:
    """Load one bounded regular JSON file without following a symlink or contacting a cluster."""
    return validate_bundle(_read(path))


def _pod_time(value, latest):
    if isinstance(value, datetime) and value.tzinfo is not None and value <= latest:
        return value.astimezone(UTC).isoformat()
    return None


def capture_run(
    run: RunHandle,
    destination: str | Path,
    *,
    client: SparkOnK8S | None = None,
    output_check: str | Path | dict | None = None,
    timeout: float = 10,
    pod_limit: int = 20,
    event_limit: int = 100,
) -> dict:
    """Record a private observation of one verified driver in a new file. Returns the private bundle."""
    from spark_on_k8s.client import SparkOnK8S

    with _failure("invalid_receipt"):
        _require(valid_driver_uid(run.driver_uid))
    if output_check is not None:
        with _failure("invalid_output_check"):
            # Copy a supplied dictionary so later changes by the caller cannot bypass these checks.
            output_check = deepcopy(output_check) if isinstance(output_check, dict) else _read(output_check)
            _validate_check(output_check, run.to_dict())
    with ExitStack() as stack:
        with _failure("destination_unavailable"):
            publish = stack.enter_context(private_json_writer(Path(destination), "Evidence", _MAX_BYTES))
        client = client or SparkOnK8S()
        start = datetime.now(UTC)
        driver, diagnosis = client._diagnose_run(
            run, pod_limit=pod_limit, event_limit=event_limit, timeout=timeout
        )
        incident = diagnosis.incident_report()
        pod = driver.to_dict()
        captured = _time(incident["captured_at"])
        created = _pod_time(driver.metadata.creation_timestamp, captured)
        finished = None
        if created and incident["driver_phase"] in ("Succeeded", "Failed"):
            state = _status(pod, _main(pod)).get("state") or {}
            finished = _pod_time((state.get("terminated") or {}).get("finished_at"), captured)
            if finished and _time(finished) < _time(created):
                finished = None
        document = validate_bundle(
            {
                "schema_version": 1,
                "kind": "spark_run_evidence",
                "run": run.to_dict(),
                "incident": incident,
                "facts": driver_facts(pod),
                "provenance": {
                    "source": "kubernetes",
                    "started_at": start.isoformat(),
                    "completed_at": datetime.now(UTC).isoformat(),
                    "driver_created_at": created,
                    "driver_finished_at": finished,
                    "pod_limit": pod_limit,
                    "event_limit": event_limit,
                },
                "output_check": None,
            }
        )
        if output_check is not None:
            with _failure("output_check_rejected"):
                _validate_check_time(output_check, document["provenance"])
            document["output_check"] = output_check
        with _failure("destination_unavailable"):
            publish(document)
        return document


def _view(bundle):
    validate_bundle(bundle)
    check = bundle["output_check"]
    return {
        "incident": deepcopy(bundle["incident"]),
        "provenance": bundle["provenance"].copy(),
        "facts": {key: value for key, value in bundle["facts"].items() if key not in _HASHES},
        "output_check": {key: check[key] for key in ("source", "result", "checked_at")} if check else None,
    }


def review_run(bundle: dict) -> dict:
    """Project one historical observation without the run identifiers or fingerprints."""
    return {"schema_version": 1, "operation": "run_review", "error": None, **_view(bundle)}


def compare_runs(before: dict, after: dict) -> dict:
    """Compare recorded facts, leaving absent or unsupported values unknown on either side."""
    left, right = _view(before), _view(after)
    changed, unknown = [], []
    for key in sorted(_FACTS):
        a, b = before["facts"][key], after["facts"][key]
        if a is None or b is None:
            unknown.append(key)
        elif a != b:
            changed.append(key)
    return {
        "schema_version": 1,
        "operation": "run_compare",
        "error": None,
        "same_recorded_identity": before["run"] == after["run"],
        "changed_facts": changed,
        "unknown_facts": unknown,
        "before": left,
        "after": right,
    }
