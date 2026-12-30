"""Opt-in observation of private Spark Connect servers via the driver UI."""

from __future__ import annotations

import json
import time
from typing import TYPE_CHECKING

from urllib3 import Timeout

from spark_on_k8s.connect_server import (
    ConnectServerError,
    ConnectServerHandle,
    _api,
    _deadline,
    _resources,
    delete_connect_server,
)

if TYPE_CHECKING:
    from spark_on_k8s.client import SparkOnK8S

_MAX_ROWS = 1000
_MAX_BYTES = 1024 * 1024


def _records(raw, run, kind, deadline):
    # The generated proxy method doesn't expose Spark's length parameter and
    # buffers error bodies. Use the same authenticated Kubernetes transport,
    # disabling redirects and bounding every response, including failures.
    url = (
        f"{raw.configuration.host}/api/v1/namespaces/{run.namespace}/pods/{run.driver_pod}:4040"
        f"/proxy/api/v1/applications/{run.app_id}/connect/{kind}"
    )
    headers = {**raw.default_headers, "Accept": "application/json", "Accept-Encoding": "identity"}
    params = [("length", _MAX_ROWS + 1)]
    raw.update_params_for_auth(headers, params, ["BearerToken"])
    response = raw.rest_client.pool_manager.request(
        "GET",
        url,
        headers=headers,
        fields=params,
        preload_content=False,
        redirect=False,
        retries=False,
        timeout=Timeout(total=deadline.remaining()),
    )
    try:
        if response.status != 200:
            raise ConnectServerError(
                f"Connect {kind} unavailable (HTTP {response.status}). "
                "Check Spark 4.3 UI availability and pods/proxy access."
            )
        body = bytearray()
        for chunk in response.stream(65536, decode_content=False):
            deadline.remaining()
            if len(body) + len(chunk) > _MAX_BYTES:
                raise ConnectServerError(f"Connect {kind} response exceeds 1 MiB")
            body.extend(chunk)
    finally:
        response.close()
        response.release_conn()
    try:
        rows = json.loads(body)
    except (ValueError, RecursionError):
        raise ConnectServerError(f"Invalid Connect {kind} JSON") from None
    if not isinstance(rows, list) or len(rows) > _MAX_ROWS:
        raise ConnectServerError(f"Expected at most {_MAX_ROWS} Connect {kind} records")
    return rows


def _verify_running(api, handle, deadline):
    pod, transport, service = _resources(api, handle, deadline)
    if (
        any(obj is None or obj.metadata.deletion_timestamp is not None for obj in (pod, transport, service))
        or not pod.status
        or pod.status.phase != "Running"
    ):
        raise ConnectServerError("Activity requires a running server with both Services", handle=handle)


def connect_server_activity(client: SparkOnK8S, handle: ConnectServerHandle, *, timeout: float = 10) -> dict:
    """Read aggregate activity from a receipt-verified Spark Connect driver without opening a session."""
    if not isinstance(handle, ConnectServerHandle):
        raise ValueError("handle must be ConnectServerHandle")
    deadline = _deadline(timeout)
    with client.k8s_client_manager.client() as raw:
        api = _api(raw)
        _verify_running(api, handle, deadline)
        observation = {"last_activity_ms": 0}
        for kind in ("operations", "sessions"):
            rows = _records(raw, handle.run, kind, deadline)
            observation[f"retained_{kind}"] = len(rows)
            observation[f"active_{kind}"] = 0
            for row in rows:
                active, timestamp = _activity(row, kind)
                observation[f"active_{kind}"] += active
                observation["last_activity_ms"] = max(observation["last_activity_ms"], timestamp)
        _verify_running(api, handle, deadline)
        deadline.remaining()
        return observation


def _activity(row, kind):
    if not isinstance(row, dict):
        raise ConnectServerError(f"Invalid Connect {kind} record")
    start = row.get("startTimestamp")
    finish = row.get("finishTimestamp")
    close = row.get("closeTimestamp") if kind == "operations" else finish
    if (
        any(type(value) is not int or value < 0 for value in (start, finish, close))
        or not start
        or (finish and finish < start)
        or (close and close < finish)
    ):
        raise ConnectServerError(f"Invalid Connect {kind} timestamps")
    # Keep finished results which the client has yet to release on the active side.
    active = not finish or not close or (kind == "operations" and row.get("state") != "CLOSED")
    return active, max(start, finish, close)


def stop_connect_server_when_idle(
    client: SparkOnK8S, handle: ConnectServerHandle, *, idle_seconds: int, timeout: float = 3600
) -> dict:
    """Poll locally and request UID-checked deletion after an observed quiet window.

    Only for private servers where the caller controls new connections. The
    final sample and Kubernetes deletion cannot be atomic with new Spark work.
    """
    if type(idle_seconds) is not int or idle_seconds < 1:
        raise ValueError("idle_seconds must be a positive integer")
    deadline = _deadline(timeout)
    interval = min(10, idle_seconds) / 2
    previous = None
    sampled_at = time.monotonic()
    quiet_since = None
    try:
        while True:
            sample = connect_server_activity(client, handle, timeout=min(10, deadline.remaining()))
            if not sample["retained_sessions"] or not sample["retained_operations"]:
                raise ConnectServerError(
                    "No retained Connect activity. Run a readiness query before monitoring."
                )
            now = time.monotonic()
            if sample["active_sessions"] or sample["active_operations"]:
                quiet_since = None
            elif quiet_since is None or sample != previous or now - sampled_at > interval + 10:
                # A session can open and close between polls. Restart the window
                # on any evidence of change or a gap longer than one poll budget.
                quiet_since = now
            elif now - quiet_since >= idle_seconds:
                break
            previous, sampled_at = sample, now
            deadline.sleep(interval)
        remaining = deadline.remaining()
    except TimeoutError:
        observation = "No complete activity sample."
        if previous is not None:
            observation = (
                f"Last sample had {previous['active_sessions']} active sessions and "
                f"{previous['active_operations']} active operations."
            )
        raise TimeoutError(f"Idle monitoring timed out before deletion. {observation}") from None
    return delete_connect_server(client, handle, timeout=min(10, remaining))
