"""Plan one named check from stdin. Only a trusted operator may enable execution."""

from __future__ import annotations

import argparse
import json
import signal
import subprocess
import sys
from contextlib import contextmanager, redirect_stdout
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

from spark_on_k8s.client import ExecutorInstances, SparkOnK8S
from spark_on_k8s.connect import ConnectProfile
from spark_on_k8s.connect_server import ConnectServerConfig, ConnectServerCreateError, ConnectServerHandle
from spark_on_k8s.k8s.sync_client import KubernetesClientManager

# The operator owns the catalog, pre-audited fixture totals and execution target.
EXPECTED = {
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
SERVER = ConnectServerConfig(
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
CREATE_SECONDS = 90
READY_SECONDS = 120
QUERY_SECONDS = 60


def read_json(stream, limit):
    def unique(pairs):
        values = dict(pairs)
        if len(values) != len(pairs):
            raise ValueError("Duplicate key")
        return values

    data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError("Oversized input")
    return json.loads(data.decode("utf-8"), object_pairs_hook=unique)


def preview(client, request):
    approved = [
        {"check": "embedding_coverage", "dataset_ref": "support_docs", "snapshot_ref": name}
        for name in EXPECTED
    ]
    if request not in approved:
        raise ValueError("Unknown request")
    capacity = client.plan_connect_server(SERVER).capacity
    maximum = capacity["total_requests"]["maximum"]
    if capacity["unknown"] != [] or maximum != {"cpu_cores": 2, "memory_mib": 3072}:
        raise ValueError("Unapproved resource requests")
    counts = EXPECTED[request["snapshot_ref"]]
    return {
        "state": "planned",
        **request,
        "max_requests": maximum,
        "max_runtime": SERVER.max_runtime,
        "create_seconds": CREATE_SECONDS,
        "ready_seconds": READY_SECONDS,
        "query_seconds": QUERY_SECONDS,
        "input_rows": counts["source_records"] + counts["links_to_remove"],
        "output": "one synthetic aggregate",
        "effects_if_executed": [
            "temporary private Connect server",
            "private receipts and aggregate manifest",
        ],
    }


class _CreationTimeout(RuntimeError):
    """Escape transport retries that catch OSError, including socket.timeout."""


@contextmanager
def creation_deadline():
    # The SDK readiness deadline starts after submission. Bound creation in this
    # dedicated Linux process too, allowing an additional interval for SDK rollback.
    def expired(*_):
        raise _CreationTimeout("Server creation timed out")

    previous = signal.signal(signal.SIGALRM, expired)
    try:
        signal.setitimer(signal.ITIMER_REAL, CREATE_SECONDS, 30)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


@contextmanager
def workspace(client, directory):
    server = None
    try:
        try:
            with creation_deadline():
                server = client.create_connect_server(SERVER)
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
            or ready["max_runtime"] != SERVER.max_runtime
            or ready["spark_version"] != "4.3.0"
        ):
            raise RuntimeError("Unexpected server")
        yield server
        observed = client.connect_server_status(server, timeout=10)
        if observed["status"] != "running" or observed["max_runtime"] != SERVER.max_runtime:
            raise RuntimeError("Server changed during check")
    finally:
        if server:
            try:
                client.delete_connect_server(server, timeout=10)
            finally:
                deleted = client.wait_connect_server_deleted(server, timeout=60)
                if deleted["status"] != "absent" or deleted["remaining_resources"] != []:
                    raise RuntimeError("Deletion unconfirmed")


def verify(directory, server, request, reference):
    if ConnectServerHandle.from_receipt(directory / "server.json") != server:
        raise ValueError("Server receipt mismatch")
    with (directory / "manifest.json").open("rb") as stream:
        manifest = read_json(stream, 2048)
    expected = {
        "schema_version": 1,
        "request": request,
        "manifest_ref": reference,
        "run": server.run.to_dict(),
        "counts": EXPECTED[request["snapshot_ref"]],
        "committed": True,
    }
    # JSON comparison also distinguishes true from 1, and 1 from 1.0.
    if json.dumps(manifest, sort_keys=True) != json.dumps(expected, sort_keys=True):
        raise ValueError("Unverified aggregate")
    counts = manifest["counts"]
    allowed = counts["eligible_keys"] > 0 and not any(
        counts[field] for field in ("missing_keys", "links_to_add", "links_to_remove")
    )
    return {"state": "verified", "manifest_ref": reference, **counts, "publish_allowed": allowed}


def run(client, request, directory=None):
    plan = preview(client, request)
    if directory is None:
        return plan
    if version("pyspark-client") != "4.3.0":
        raise RuntimeError("This example requires pyspark-client 4.3.0")
    directory.mkdir(mode=0o700)  # Fail on a reused attempt, including an ambiguous previous run.
    reference = uuid4().hex
    attempt = {"request": request, "manifest_ref": reference}
    (directory / "request.json").write_text(json.dumps(attempt))
    with workspace(client, directory) as server:
        # A separate process bounds retries, RPCs and session release together.
        subprocess.run(
            [sys.executable, "-I", str(Path(__file__).with_name("_query.py").resolve())],
            cwd=directory,
            input=json.dumps({**attempt, "server": server.to_dict()}),
            text=True,
            stdout=subprocess.DEVNULL,
            timeout=QUERY_SECONDS,
            check=True,
        )
    return verify(directory, server, request, reference)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--execute", type=Path, metavar="NEW_PRIVATE_DIRECTORY")
    args = parser.parse_args()
    client = SparkOnK8S(
        k8s_client_manager=KubernetesClientManager(
            in_cluster=True, config_file=None, context=None, client_configuration=None
        )
    )
    try:
        with redirect_stdout(sys.stderr):
            result = run(client, read_json(sys.stdin.buffer, 512), args.execute)
    except (Exception, KeyboardInterrupt) as error:
        print(
            f"Check failed ({type(error).__name__}). Reconcile any resources before retrying.",
            file=sys.stderr,
        )
        print(json.dumps({"state": "unverified", "publish_allowed": False}))
        return 1
    print(json.dumps(result))
    return 0


if __name__ == "__main__":
    sys.exit(main())
