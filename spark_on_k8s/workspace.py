"""Experimental, operator-approved checks on synthetic Spark Connect fixtures."""

from __future__ import annotations

import json
import signal
import subprocess
import sys
import threading
from contextlib import contextmanager
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

from spark_on_k8s.connect import ConnectProfile
from spark_on_k8s.utils.run import is_transport_timeout

# The operator owns the catalog, pre-audited fixture totals and execution target.
_COVERAGE = {
    "last_closed": {
        "source_records": 7,
        "eligible_links": 6,
        "eligible_keys": 4,
        "excluded_records": 1,
        "missing_keys": 3,
        "links_to_add": 5,
        "links_to_remove": 4,
    },
    "reconciled": {
        "source_records": 7,
        "eligible_links": 6,
        "eligible_keys": 4,
        "excluded_records": 1,
        "missing_keys": 0,
        "links_to_add": 0,
        "links_to_remove": 0,
    },
}
_CATALOG = {
    "embedding_coverage": _COVERAGE,
    "duplicate_ids": {
        "last_closed": {"source_records": 9, "duplicate_ids": 1},
        "reconciled": {"source_records": 7, "duplicate_ids": 0},
    },
    "null_fields": {
        "last_closed": {"source_records": 9, "rows_with_nulls": 1},
        "reconciled": {"source_records": 7, "rows_with_nulls": 0},
    },
}
CREATE_SECONDS = 90
READY_SECONDS = 120
QUERY_SECONDS = 60


def _config():
    # Keep CLI discovery independent of Kubernetes and use a fresh config per approval.
    from spark_on_k8s.client import ExecutorInstances
    from spark_on_k8s.connect_server import ConnectServerConfig

    return ConnectServerConfig(
        app_name="coverage-check",
        namespace="spark",
        service_account="spark",
        image="apache/spark:4.3.0-scala2.13-java21-python3-ubuntu@sha256:"
        "3dedc5c8665a6f472e2f0a3a828207a79a30785090ef325d3af219cb90a73d63",
        server_jar="local:///opt/spark/jars/spark-connect_2.13-4.3.0.jar",
        executor_instances=ExecutorInstances(initial=1),
        spark_conf={"spark.sql.shuffle.partitions": "2"},
        max_runtime=300,
    )


def _read_json(stream, limit):
    def unique(pairs):
        values = dict(pairs)
        if len(values) != len(pairs):
            raise ValueError("Duplicate key")
        return values

    data = stream.read(limit + 1)
    if isinstance(data, str):
        data = data.encode("utf-8")
    if len(data) > limit:
        raise ValueError("Oversized input")
    return json.loads(data.decode("utf-8"), object_pairs_hook=unique)


def _request(value: object) -> dict[str, str]:
    """Accept an exact catalog entry. Copy it before handing control back to the caller."""
    if (
        type(value) is dict
        and len(value) == 3
        and all(type(k) is str and type(v) is str for k, v in value.items())
    ):
        for check, snapshots in _CATALOG.items():
            for name in snapshots:
                approved = {"check": check, "dataset_ref": "support_docs", "snapshot_ref": name}
                if value == approved:
                    return approved
    raise ValueError("Unknown workspace request")


def _expected(request):
    return _CATALOG[request["check"]][request["snapshot_ref"]]


def plan_check(request: dict[str, str]) -> dict:
    """Preview a named check offline. This grants no authority to execute it."""
    from spark_on_k8s.client import SparkOnK8S

    return _preview(SparkOnK8S(), _request(request), _config())


def _preview(client, request, config):
    capacity = client.plan_connect_server(config).capacity
    maximum = capacity["total_requests"]["maximum"]
    if capacity["unknown"] != [] or maximum != {"cpu_cores": 2, "memory_mib": 3072}:
        raise ValueError("Unapproved resource requests")
    counts = _expected(request)
    return {
        "state": "planned",
        **request,
        "max_requests": maximum,
        "max_runtime": config.max_runtime,
        "create_seconds": CREATE_SECONDS,
        "ready_seconds": READY_SECONDS,
        "query_seconds": QUERY_SECONDS,
        "input_rows": counts["source_records"] + counts.get("links_to_remove", 0),
        "output": "one synthetic aggregate",
        "effects_if_executed": [
            "temporary private Connect server",
            "private receipts and aggregate manifest",
        ],
    }


class _CreationTimeout(RuntimeError):
    """Escape transport retries that catch OSError, including socket.timeout."""


@contextmanager
def _creation_deadline():
    # The SDK readiness deadline starts after submission. Bound creation in this
    # dedicated Linux process too, allowing an additional interval for SDK rollback.
    def expired(*_):
        raise _CreationTimeout("Server creation timed out")

    if threading.current_thread() is not threading.main_thread() or not hasattr(signal, "setitimer"):
        raise RuntimeError("Run checks in the main thread of a dedicated Linux process")
    if signal.getitimer(signal.ITIMER_REAL) != (0, 0):
        raise RuntimeError("The operator process already owns a timer")
    previous = signal.signal(signal.SIGALRM, expired)
    try:
        signal.setitimer(signal.ITIMER_REAL, CREATE_SECONDS, 30)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


@contextmanager
def _server(client, directory, config):
    from spark_on_k8s.connect_server import ConnectServerCreateError

    server = None
    try:
        try:
            with _creation_deadline():
                server = client.create_connect_server(config)
        except (ConnectServerCreateError, KeyboardInterrupt, _CreationTimeout) as error:
            # Creation can fail after a write. Preserve partial evidence without adopting by name.
            server = getattr(error, "handle", None) or server
            run = getattr(error, "run", None) or client.last_submitted_run
            if server:
                server.save_receipt(directory / "server.json")
            elif run and run.driver_uid:
                run.save_receipt(directory / "driver.json")
            elif run:
                (directory / "unconfirmed.json").write_text(json.dumps(run.to_dict()))
            raise
        server.save_receipt(directory / "server.json")
        profile = ConnectProfile(endpoint=server.endpoint, tls=False, allow_insecure=True)
        ready = client.wait_connect_server_ready(server, profile=profile, timeout=READY_SECONDS)
        if (
            ready["status"] != "ready"
            or ready["query_ready"] is not True
            or ready["max_runtime"] != config.max_runtime
            or ready["spark_version"] != "4.3.0"
        ):
            raise RuntimeError("Unexpected server")
        yield server
        observed = client.connect_server_status(server, timeout=10)
        if observed["status"] != "running" or observed["max_runtime"] != config.max_runtime:
            raise RuntimeError("Server changed during check")
    finally:
        if server:
            try:
                client.delete_connect_server(server, timeout=10)
            finally:
                deleted = client.wait_connect_server_deleted(server, timeout=60)
                if deleted["status"] != "absent" or deleted["remaining_resources"] != []:
                    raise RuntimeError("Deletion unconfirmed")


def _verify(directory, server, request, reference):
    from spark_on_k8s.connect_server import ConnectServerHandle

    if ConnectServerHandle.from_receipt(directory / "server.json") != server:
        raise ValueError("Server receipt mismatch")
    with (directory / "manifest.json").open("rb") as stream:
        manifest = _read_json(stream, 2048)
    expected = {
        "schema_version": 1,
        "request": request,
        "manifest_ref": reference,
        "run": server.run.to_dict(),
        "counts": _expected(request),
        "committed": True,
    }
    # JSON comparison also distinguishes true from 1, and 1 from 1.0.
    if json.dumps(manifest, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError("Unverified aggregate")
    counts = manifest["counts"]
    result = {"state": "verified", "manifest_ref": reference, **counts}
    if request["check"] == "embedding_coverage":
        result["publish_allowed"] = counts["eligible_keys"] > 0 and not any(
            counts[field] for field in ("missing_keys", "links_to_add", "links_to_remove")
        )
    else:
        metric = "duplicate_ids" if request["check"] == "duplicate_ids" else "rows_with_nulls"
        result["passed"] = counts[metric] == 0
    return result


def _operator():
    from spark_on_k8s.client import SparkOnK8S
    from spark_on_k8s.k8s.sync_client import KubernetesClientManager

    return SparkOnK8S(
        k8s_client_manager=KubernetesClientManager(
            in_cluster=True, config_file=None, context=None, client_configuration=None
        )
    )


def _execute(client, request, directory, client_version, worker):
    config = _config()
    _preview(client, request, config)
    if client_version("pyspark-client") != "4.3.0":
        raise RuntimeError("Workspace checks require pyspark-client 4.3.0")
    directory.mkdir(mode=0o700)  # Fail on a reused attempt, including an ambiguous previous run.
    reference = uuid4().hex
    attempt = {"request": request, "manifest_ref": reference}
    (directory / "request.json").write_text(json.dumps(attempt))
    # Confirm the volume supports the SDK's atomic receipt publication before submission.
    probe = directory / "receipt-probe"
    probe.hardlink_to(directory / "request.json")
    probe.unlink()
    with _server(client, directory, config) as server:
        # A separate process bounds retries, RPCs and session release together.
        subprocess.run(
            [sys.executable, "-I", *worker],
            cwd=directory,
            input=json.dumps({**attempt, "server": server.to_dict()}),
            text=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=QUERY_SECONDS,
            check=True,
        )
    return _verify(directory, server, request, reference)


class _Workspace:
    """A one-use approval. Keep the driver lifetime inside the bounded operation."""

    def __init__(self, approved, directory):
        self._approved = approved
        self._directory = directory
        self._state = "new"
        self._result = None

    def __enter__(self):
        if self._state != "new":
            raise RuntimeError("Workspace approval already used")
        self._state = "open"
        return self

    def run_check(self, request: dict[str, str]) -> None:
        """Consume one approval. Reject a mismatch before creating files or contacting Kubernetes."""
        if self._state != "open":
            raise RuntimeError("A fresh workspace approval is required")
        self._state = "used"
        approved = self._approved
        if _request(request) != approved:
            raise ValueError("Workspace request differs from the operator approval")
        try:
            self._result = _execute(
                _operator(), approved, self._directory, version, ["-m", "spark_on_k8s._workspace_query"]
            )
        except Exception as error:
            # Raw SDK errors can include transport details or Kubernetes response bodies.
            message = "Workspace unverified. Inspect the private attempt before retrying."
            if any(
                isinstance(cause, (TimeoutError, _CreationTimeout, subprocess.TimeoutExpired))
                or is_transport_timeout(cause)
                for cause in (error, error.__cause__)
                if cause is not None
            ):
                raise TimeoutError(message) from None
            raise RuntimeError(message) from None

    def __exit__(self, exc_type, exc, traceback):
        self._state = "closed"
        if exc_type is not None:
            self._result = None

    @property
    def result(self) -> dict:
        """Release only a verified aggregate after a successful context exit."""
        if self._state != "closed" or self._result is None:
            raise RuntimeError("No verified workspace result")
        return self._result.copy()


def workspace(*, approved: dict[str, str], directory: str | Path) -> _Workspace:
    """Bind one operator-selected request to a fresh private attempt directory.

    Use only inside a dedicated, trusted Linux runner. The caller must authorize
    the operation independently and supply the approval separately from agent data.
    Entering the context alone does not provision infrastructure.
    """
    return _Workspace(_request(approved), Path(directory))
