"""Verify dbt appends through the gateway with independent Hive and HDFS reads on kind."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from contextlib import ExitStack
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import grpc
from kubernetes import config
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s_gateway.controller import KubernetesBackend
from spark_on_k8s_gateway.write_outcomes import SinkCheck, WriteAttempt, verify_write

HERE = Path(__file__).resolve().parent
INTEGRATION = HERE.parents[2] / "tests" / "integration"
MODEL = "model.smoke.orders_incremental"
TARGET = "default.gateway_markers"
INSERT = f"insert into {TARGET}"


class Completion(grpc.ServerInterceptor):
    """Count only completed marker INSERTs and optionally lose the reply after execution."""

    drop = False
    completed = 0

    def intercept_service(self, continuation, call):
        handler = continuation(call)
        if not call.method.endswith("/ExecutePlan"):
            return handler

        def execute(request, context):
            stream = handler.unary_stream(request, context)
            if INSERT.encode() not in request.SerializeToString().lower():
                yield from stream
                return
            # This fixture's INSERT emits control messages only. Consume the real
            # response before dropping it so the write is unambiguously dispatched.
            replies = list(stream)
            self.completed += 1
            if self.drop:
                context.abort(grpc.StatusCode.UNAVAILABLE, "Simulated loss of the completed write reply")
            yield from replies

        return grpc.unary_stream_rpc_method_handler(
            execute,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )


def invoke(wrapper, method, services, marker, rows, lost):
    api, token, _, port = services
    with TemporaryDirectory() as directory:
        root = Path(directory)
        secret = root / "credential"
        secret.write_text(token)
        secret.chmod(0o600)
        conf = {
            "api_url": str(api.base_url).rstrip("/"),
            "endpoint": f"sc://127.0.0.1:{port}",
            "credential_file": str(secret),
            "slots": 4,
        }
        cert = os.environ["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"]
        if method == "connect":
            conf["ca_file"] = cert
        profile = {
            "type": "spark_on_k8s",
            "method": method,
            "threads": 1,
            "schema": "default",
            "gateway": conf,
        }
        (root / "profiles.yml").write_text(
            json.dumps({"smoke": {"target": "ci", "outputs": {"ci": profile}}})
        )
        (root / "seeds").mkdir()
        (root / "models").mkdir()
        source = "id,customer,amount\n" + "".join(f"{i},buyer{i},{i * 10}\n" for i in range(1, rows + 1))
        snapshot = hashlib.sha256(source.encode()).hexdigest()
        (root / "seeds/orders.csv").write_text(source)
        shutil.copy(INTEGRATION / "dbt/project/models/orders_incremental.sql", root / "models")
        # A non-idempotent post-hook exposes duplicate execution even though the
        # model itself ignores previously processed order IDs.
        hooks = {
            "+pre-hook": [
                "create temp view session_guard as select 1 as one",
                f"create table if not exists {TARGET} (marker string, invocation string, "
                "snapshot string, n bigint, total bigint) using parquet",
            ],
            "+post-hook": [
                f"{INSERT} select '{marker}', '{{{{ invocation_id }}}}', '{snapshot}', "
                "count(*), sum(amount) from {{ this }}",
            ],
        }
        project = {
            "name": "smoke",
            "version": "1.0",
            "profile": "smoke",
            "models": {"smoke": {"orders_incremental": hooks}},
        }
        (root / "dbt_project.yml").write_text(json.dumps(project))
        env = {k: os.environ[k] for k in ("PATH", "LANG", "TMPDIR") if k in os.environ}
        env.update(HOME=directory, DBT_SEND_ANONYMOUS_USAGE_STATS="false", DBT_USE_COLORS="false")
        if method == "adbc":
            env.update(
                SSL_CERT_FILE=cert,
                GRPC_DEFAULT_SSL_ROOTS_FILE_PATH=cert,
                VIRTUAL_ENV=str(wrapper.parent.parent),
            )
        receipt = root / "receipt"
        run = subprocess.run(
            [
                str(wrapper),
                "run",
                "--write-report",
                "--receipt-dir",
                str(receipt),
                "--",
                "seed",
                "--profiles-dir",
                directory,
                "--",
                "run",
                "--profiles-dir",
                directory,
            ],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=300,
        )
        assert token not in run.stdout + run.stderr
        if run.returncode != int(lost):
            raise RuntimeError(f"dbt {method} exited {run.returncode}, expected {int(lost)}")
        results = json.loads((root / "target/run_results.json").read_text())
        (model,) = results["results"]
        assert model["unique_id"] == MODEL and model["status"] == ("error" if lost else "success")
        data = json.loads((receipt / "receipt.json").read_text())
        assert data["dbt_exit_code"] == run.returncode
        report = json.loads((receipt / "report.json").read_text())
        seed, model_run = report["commands"]
        invocation = model_run["dbt_invocation_id"]
        assert invocation and invocation == results["metadata"]["invocation_id"]
        assert seed["dbt_invocation_id"] and seed["dbt_invocation_id"] != invocation
        return data, invocation, snapshot


def read_warehouse(fixture):
    fixture.assert_catalog_alive()
    script = """set -eu
d=$(mktemp -d)
trap 'rm -rf -- "$d"' EXIT
printf '%s' "$1" > "$d/ReadWarehouse.java"
java -Xmx192m -cp '/opt/spark/jars/*' "$d/ReadWarehouse.java" "$2" "$3"
"""
    result = fixture.command(
        "exec",
        "metastore",
        "--",
        "/bin/bash",
        "-c",
        script,
        "--",
        (HERE / "ReadWarehouse.java").read_text(),
        fixture.metastore,
        fixture.warehouse,
        timeout=60,
    )
    fixture.assert_catalog_alive()
    return [line for line in result.stdout.splitlines() if line.startswith(("order ", "marker "))]


def wait_driver(services, driver_id, state):
    api, _, operator, _ = services
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        status = (
            api.get("/v1/overview", headers={"Authorization": f"Bearer {operator}"}).raise_for_status().json()
        )
        (driver,) = [d for d in status["drivers"] if d["id"] == driver_id]
        if driver["state"] == state:
            return driver
        if driver["state"] in {"gone", "quarantined"}:
            break
        time.sleep(0.5)
    raise RuntimeError(f"Driver did not reach {state}, observed {driver['state']}")


def exercise(args, fixture, services, fault, routes):
    api, _, operator, _ = services
    previous = []
    used_sessions = set()
    leases = set()
    drivers = set()
    methods = ["connect", "adbc"] if args.with_adbc else ["connect"]
    for method in methods:
        first_uid = None
        for phase in ("cold", "warm", "lost"):
            lost = phase == "lost"
            fault.drop = lost
            marker = str(uuid4())
            rows = len(previous) + 1
            print(f"Running {method} {phase} write", flush=True)
            data, invocation, snapshot = invoke(args.dbt_wrapper, method, services, marker, rows, lost)
            assert fault.completed == rows
            assert data["lease_id"] not in leases
            leases.add(data["lease_id"])
            run = (
                api.get("/v1/runs/" + data["lease_id"], headers={"Authorization": f"Bearer {operator}"})
                .raise_for_status()
                .json()
            )
            lease = run["lease"]
            assert lease["state"] == ("failed" if lost else "released")
            assert run["next_after"] is None
            sessions = {s["id"] for s in run["sessions"]}
            assert sessions and not sessions.intersection(used_sessions)
            used_sessions.update(sessions)
            driver = wait_driver(services, data["driver_id"], "gone" if lost else "idle")
            uid = driver["driver_uid"]
            assert uid in routes and routes[uid][0].run.app_id == data["app_id"]
            if first_uid is None:
                assert uid not in drivers
                first_uid = uid
                drivers.add(uid)
            assert uid == first_uid
            attempt = WriteAttempt(
                lease_id=data["lease_id"],
                request_id=data["request_id"],
                driver_id=data["driver_id"],
                driver_uid=uid,
                principal="runner",
                profile="smoke",
                app_id=data["app_id"],
                dbt_invocation_id=invocation,
                model=MODEL,
                input_snapshot=snapshot,
                destination=TARGET,
                marker=marker,
            )
            destination = args.artifacts / f"{method}-{phase}.json"
            # Preserve the unknown result first in case the independent reader fails.
            pending = verify_write(attempt, run, None)
            destination.write_text(pending.model_dump_json(indent=2))
            assert not pending.retry_allowed and not pending.publication_allowed
            contents = read_warehouse(fixture)
            orders = [f"order {i} buyer{i} {i * 10}" for i in range(1, rows + 1)]
            expected = f"marker {marker} {invocation} {snapshot} {rows} {5 * rows * (rows + 1)}"
            assert sorted(contents) == sorted([*orders, *previous, expected])
            check = SinkCheck(
                attempt=attempt,
                checked_at=datetime.now(UTC),
                settled=True,
                marker_rows=sum(s.startswith(f"marker {marker} ") for s in contents),
                matching_rows=contents.count(expected),
            )
            outcome = verify_write(attempt, run, check)
            assert outcome.status == "committed" and not outcome.retry_allowed
            assert outcome.publication_allowed == (not lost)
            temporary = destination.with_suffix(".tmp")
            temporary.write_text(outcome.model_dump_json(indent=2))
            temporary.replace(destination)
            previous.append(expected)
            print(f"Verified {method} {phase} write once, including {rows} orders", flush=True)
    assert len(routes) == len(methods)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--hadoop-image", required=True)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--dbt-wrapper", type=Path, required=True)
    parser.add_argument("--with-adbc", action="store_true")
    args = parser.parse_args()
    args.dbt_wrapper = args.dbt_wrapper.resolve(strict=True)
    args.artifacts.mkdir(mode=0o700, parents=True, exist_ok=False)
    contexts, _ = config.list_kube_config_contexts(config_file=args.kubeconfig)
    selected = next(item for item in contexts if item["name"] == args.context)
    if not selected["context"]["cluster"].startswith("kind-"):
        raise ValueError("A disposable kind cluster is required")
    sys.path[:0] = [str(HERE), str(INTEGRATION / "connect"), str(INTEGRATION / "dbt")]
    from fixture import Fixture
    from kind_smoke import gateway, manager, policy, registry
    from run_kubernetes import forwarded, identities, wait_for_cleanup

    with registry() as store, manager(args).client() as raw, ExitStack() as stack:
        fixture = Fixture(raw, args)
        fixture.create()
        stack.callback(fixture.cleanup)
        routes = {}

        def resolve(handle):
            uid = handle.run.driver_uid
            if uid not in routes:
                profile = stack.enter_context(forwarded(fixture.api, args, handle, uid))
                routes[uid] = (handle, profile.endpoint.removeprefix("sc://"))
            identities(fixture.api, handle)
            return routes[uid][1]

        profile = policy(args, fixture.namespace)
        profile.compute["spark_conf"].update(
            {
                "spark.sql.catalogImplementation": "hive",
                "spark.hadoop.hive.metastore.uris": fixture.metastore,
                "spark.sql.warehouse.dir": fixture.warehouse,
                "spark.hadoop.fs.defaultFS": fixture.warehouse.rsplit("/", 1)[0],
                "spark.hadoop.dfs.client.use.datanode.hostname": "true",
                "spark.hadoop.fs.hdfs.impl.disable.cache": "true",
                "spark.sql.ansi.enabled": "false",
            }
        )
        backend = KubernetesBackend(
            client_factory=lambda: SparkOnK8S(k8s_client_manager=manager(args)), resolve=resolve
        )
        fault = Completion()
        with gateway(store, {"smoke": profile}, backend, interceptors=[fault]) as services:
            try:
                exercise(args, fixture, services, fault, routes)
            finally:
                # The test owns this isolated registry. If a reader assertion
                # failed on a warm driver, let the controller retire it first.
                for driver in store.snapshot()["drivers"]:
                    if driver["state"] in {"idle", "verifying", "deleting"}:
                        store.drain(driver["id"])
                        wait_driver(services, driver["id"], "gone")
        for handle, _ in routes.values():
            wait_for_cleanup(fixture.api, handle)
        fixture.assert_compute_absent()


if __name__ == "__main__":
    main()
