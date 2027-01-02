"""Experimental, read-only analysis of selected stage attempts on Spark History Server."""

from __future__ import annotations

import http.client
import json
import re
import socket
import threading
from typing import TYPE_CHECKING

from spark_on_k8s.remote import _api_url
from spark_on_k8s.utils.receipts import _receipt_object
from spark_on_k8s.utils.run import RunHandle, WaitDeadline, valid_driver_uid

if TYPE_CHECKING:
    from collections.abc import Sequence

_MAX_BYTES = 256 * 1024
_MAX_STAGES = 10
_ATTEMPT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
_STATUSES = {"ACTIVE", "COMPLETE", "FAILED", "PENDING", "SKIPPED"}
_COUNTERS = {
    "num_tasks": "numTasks",
    "completed_tasks": "numCompleteTasks",
    "failed_tasks": "numFailedTasks",
    "killed_tasks": "numKilledTasks",
    "executor_run_ms": "executorRunTime",
    "gc_ms": "jvmGcTime",
    "memory_spill_bytes": "memoryBytesSpilled",
    "disk_spill_bytes": "diskBytesSpilled",
    "shuffle_read_bytes": "shuffleReadBytes",
    "shuffle_write_bytes": "shuffleWriteBytes",
}


class StageAnalysisError(ValueError):
    """A fixed error code without server text, identifiers or endpoint details."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def parse_stage(value: str) -> tuple[int, int]:
    """Parse the CLI's decimal stage ID and stage attempt ID."""
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,10}:[0-9]{1,10}", value):
        raise StageAnalysisError("invalid_selection")
    stage, attempt = value.split(":")
    return int(stage), int(attempt)


def validate_stage_request(run, *, history_url, stages, application_attempt_id, timeout):
    """Validate the entire operator selection before any HTTP request."""
    try:
        if not isinstance(run, RunHandle) or not valid_driver_uid(run.driver_uid):
            raise ValueError
        RunHandle._receipt_fields(run.to_dict())
        if application_attempt_id is not None and (
            not isinstance(application_attempt_id, str) or not _ATTEMPT.fullmatch(application_attempt_id)
        ):
            raise ValueError
        if type(timeout) not in (int, float) or not 0 < timeout <= 30:
            raise ValueError
        if not isinstance(stages, (tuple, list)) or not 1 <= len(stages) <= _MAX_STAGES:
            raise ValueError
        for pair in stages:
            if (
                not isinstance(pair, tuple)
                or len(pair) != 2
                or any(type(n) is not int or not 0 <= n < 2**31 for n in pair)
            ):
                raise ValueError
        if len(set(stages)) != len(stages):
            raise ValueError
    except (ValueError, TypeError):
        raise StageAnalysisError("invalid_selection") from None

    try:
        # The base URL is trusted operator configuration, never read from a receipt or response.
        if not isinstance(history_url, str) or not re.fullmatch(r"[!-~]{1,2048}", history_url):
            raise ValueError
        url = _api_url(history_url)
        if (
            any(c in history_url for c in "\\%?#")
            or url.port == 0
            or not re.fullmatch(r"(?:[a-zA-Z0-9.-]+|\[[a-fA-F0-9:.]+\])(?::[0-9]{1,5})?", url.netloc)
            or len(url.hostname) > 253
            or ":" not in url.hostname
            and any(
                not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                for label in url.hostname.split(".")
            )
            or not re.fullmatch(r"(?:/[A-Za-z0-9_~-][A-Za-z0-9._~-]*)*/?", url.path)
        ):
            raise ValueError
    except ValueError:
        raise StageAnalysisError("invalid_history_url") from None
    return url


def _read(response):
    if 300 <= response.status < 400:
        raise StageAnalysisError("redirect_refused")
    if response.status in (401, 403):
        raise StageAnalysisError("access_denied")
    if response.status == 404:
        raise StageAnalysisError("not_found")
    if response.status != 200:
        raise StageAnalysisError("history_unavailable")
    if (
        response.headers.get_content_type() != "application/json"
        or response.getheader("Content-Encoding", "identity").lower() != "identity"
    ):
        raise StageAnalysisError("invalid_response")
    size = response.length
    if size is not None and size > _MAX_BYTES:
        raise StageAnalysisError("response_too_large")
    body = response.read(_MAX_BYTES + 1)
    if len(body) > _MAX_BYTES:
        raise StageAnalysisError("response_too_large")
    if size is not None and len(body) != size:
        raise StageAnalysisError("invalid_response")
    try:
        result = json.loads(body.decode("utf-8"), object_pairs_hook=_receipt_object)
        if not isinstance(result, dict):
            raise ValueError
    except (ValueError, RecursionError, OverflowError):
        raise StageAnalysisError("invalid_response") from None
    return result


def _get(url, path, deadline):
    # http.client uses no ambient proxy credentials and never follows a redirect.
    connection_type = http.client.HTTPSConnection if url.scheme == "https" else http.client.HTTPConnection
    connection = connection_type(
        url.hostname, url.port or connection_type.default_port, timeout=deadline.remaining()
    )
    timer = None
    try:
        connection.connect()
        transport = connection.sock

        def interrupt():
            try:
                transport.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

        # A socket timeout alone allows a server to send a byte at a time indefinitely.
        timer = threading.Timer(deadline.remaining(), interrupt)
        timer.daemon = True
        timer.start()
        connection.request(
            "GET",
            url.path.rstrip("/") + "/api/v1/applications/" + path,
            headers={"Accept": "application/json", "Accept-Encoding": "identity"},
        )
        with connection.getresponse() as response:
            return _read(response)
    except (TimeoutError, StageAnalysisError):
        raise
    except (OSError, http.client.HTTPException, ValueError):
        raise StageAnalysisError("history_unavailable") from None
    finally:
        if timer is not None:
            timer.cancel()
            timer.join()
        connection.close()
        deadline.remaining()


def _attempt(data, app_id, requested):
    if data.get("id") != app_id:
        raise StageAnalysisError("identity_mismatch")
    attempts = data.get("attempts")
    if not isinstance(attempts, list) or not 1 <= len(attempts) <= 64:
        raise StageAnalysisError("invalid_response")
    if any(not isinstance(item, dict) for item in attempts):
        raise StageAnalysisError("invalid_response")
    if requested is not None:
        attempts = [item for item in attempts if item.get("attemptId") == requested]
        if not attempts:
            raise StageAnalysisError("identity_mismatch")
    if len(attempts) != 1:
        raise StageAnalysisError("ambiguous_attempt")
    item = attempts[0]
    attempt, start, completed = item.get("attemptId"), item.get("startTimeEpoch"), item.get("completed")
    if (
        (attempt is not None and (not isinstance(attempt, str) or not _ATTEMPT.fullmatch(attempt)))
        or type(start) is not int
        or start <= 0
        or type(completed) is not bool
    ):
        raise StageAnalysisError("invalid_response")
    return attempt, start, completed


def _counter(value):
    return value if type(value) is int and 0 <= value < 2**53 else None


def _distribution(summary, *keys):
    if (
        not isinstance(summary, dict)
        or summary.get("quantiles") != [0.5, 0.95, 1.0]
        or any(type(q) not in (int, float) for q in summary["quantiles"])
    ):
        return None
    values = summary
    for key in keys:
        values = values.get(key) if isinstance(values, dict) else None
    if (
        not isinstance(values, list)
        or len(values) != 3
        or any(type(v) not in (int, float) or not 0 <= v < 2**53 for v in values)
        or not values[0] <= values[1] <= values[2]
    ):
        return None
    return dict(zip(("p50", "p95", "max"), values, strict=True))


def _tail(values, floor):
    """Find a broad slow tail at p95, or a few outliers that only the maximum can show."""
    return values["p95"] >= max(floor, 3 * values["p50"]) or values["max"] >= max(floor, 5 * values["p50"])


def _hints(row):
    hints = []
    if row["status"] == "FAILED":
        hints.append("stage_failed")
    if row["attempt_id"] > 0:
        hints.append("stage_retry")
    if row["failed_tasks"]:
        hints.append("task_failures")
    if row["memory_spill_bytes"] or row["disk_spill_bytes"]:
        hints.append("spill")
    gc, runtime = row["gc_ms"], row["executor_run_ms"]
    if gc and runtime and gc >= 1000 and gc * 5 >= runtime:
        hints.append("gc_pressure")
    # Filter out tiny stages, cold starts and failed attempts before comparing upper tails.
    duration = row["task_duration_ms"]
    if (
        row["status"] == "COMPLETE"
        and (row["completed_tasks"] or 0) >= 20
        and row["failed_tasks"] == row["killed_tasks"] == 0
        and duration
        and duration["p50"] > 0
        and _tail(duration, 1000)
    ):
        hints.append("duration_tail")
        for source in ("input", "shuffle_read"):
            size = row[f"task_{source}_bytes"]
            if size and _tail(size, 8 * 1024 * 1024):
                hints.append("possible_" + source + "_skew")
    return hints


def _stage(data, stage_id, attempt_id):
    missing = data is None
    if missing:
        data = {}
    elif (_counter(data.get("stageId")), _counter(data.get("attemptId"))) != (stage_id, attempt_id):
        raise StageAnalysisError("identity_mismatch")
    status = data.get("status")
    if not isinstance(status, str) or status not in _STATUSES:
        status = "UNKNOWN"
    summary = data.get("taskMetricsDistributions")
    counters = {field: _counter(data.get(key)) for field, key in _COUNTERS.items()}
    distributions = {
        "task_duration_ms": _distribution(summary, "duration"),
        "task_input_bytes": _distribution(summary, "inputMetrics", "bytesRead"),
        "task_shuffle_read_bytes": _distribution(summary, "shuffleReadMetrics", "readBytes"),
    }
    gaps = []
    if missing:
        gaps.append("stage_not_found")
    else:
        if status in {"PENDING", "ACTIVE", "UNKNOWN"}:
            gaps.append("stage_unfinished_or_unknown")
        if None in counters.values():
            gaps.append("counters_missing")
        if None in distributions.values():
            gaps.append("task_summary_missing")
    row = {
        "stage_id": stage_id,
        "attempt_id": attempt_id,
        "status": status,
        **counters,
        **distributions,
        "gaps": gaps,
    }
    row["hints"] = [] if missing else _hints(row)
    return row


def analyze_stages(
    run: RunHandle,
    *,
    history_url: str,
    stages: Sequence[tuple[int, int]],
    application_attempt_id: str | None = None,
    timeout: float = 10,
) -> dict:
    """Read up to ten exact stage attempts from a trusted Spark History Server.

    The receipt supplies an application ID. Spark's monitoring API cannot prove
    the Kubernetes driver UID, workload success or output correctness.
    """
    if isinstance(stages, list) and len(stages) <= _MAX_STAGES:
        stages = tuple(stages)
    url = validate_stage_request(
        run,
        history_url=history_url,
        stages=stages,
        application_attempt_id=application_attempt_id,
        timeout=timeout,
    )
    deadline = WaitDeadline(timeout)

    def application():
        return _attempt(_get(url, run.app_id, deadline), run.app_id, application_attempt_id)

    try:
        identity = application()
        attempt, _, completed = identity
        app_path = run.app_id + (f"/{attempt}" if attempt else "")
        rows = []
        for stage_id, attempt_id in stages:
            path = (
                f"{app_path}/stages/{stage_id}/{attempt_id}"
                "?details=false&withSummaries=true&quantiles=0.5,0.95,1.0"
            )
            try:
                data = _get(url, path, deadline)
            except StageAnalysisError as error:
                if error.code != "not_found":
                    raise
                data = None
            rows.append(_stage(data, stage_id, attempt_id))
        final = application()
        if final[:2] != identity[:2]:
            raise StageAnalysisError("identity_mismatch")
        # A transition in either direction means the selected rows span a changing event log.
        completed = completed and final[2]
        deadline.remaining()
    except TimeoutError:
        raise StageAnalysisError("timeout") from None
    return {
        "schema_version": 1,
        "operation": "run_stages",
        "error": None,
        "application_phase": "completed" if completed else "incomplete",
        "correlation": "application_attempt" if attempt else "application_id",
        "driver_uid_verified": False,
        "incomplete": not completed or any(row["gaps"] for row in rows),
        "stages": rows,
    }
