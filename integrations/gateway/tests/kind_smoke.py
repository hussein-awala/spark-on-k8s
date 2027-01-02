"""Run stock PySpark through a local TLS gateway to a real, disposable kind driver.

Use Python from the gateway test environment and set GATEWAY_TEST_DSN to an
isolated test database. Requires kubectl, openssl and a preloaded Spark 4.3.0
image. Only the test's own namespace and PostgreSQL schema are removed.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import socket
import ssl
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from uuid import uuid4

import grpc
import httpx
import psycopg
import uvicorn
from kubernetes import client as k8s, config
from psycopg import sql
from psycopg.conninfo import make_conninfo
from pyspark.sql.connect.session import SparkSession
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.k8s.sync_client import KubernetesClientManager
from spark_on_k8s_gateway.config import Identities
from spark_on_k8s_gateway.contracts import Policy
from spark_on_k8s_gateway.controller import Controller, KubernetesBackend
from spark_on_k8s_gateway.proxy import add_proxy
from spark_on_k8s_gateway.server import _app
from spark_on_k8s_gateway.store import Store

REQUEST = (5, 15)


def manager(args):
    return KubernetesClientManager(
        config_file=args.kubeconfig,
        context=args.context,
        in_cluster=False,
        client_configuration=k8s.Configuration(),
    )


@contextmanager
def cluster(args):
    contexts, _ = config.list_kube_config_contexts(config_file=args.kubeconfig)
    selected = next(item for item in contexts if item["name"] == args.context)
    if not selected["context"]["cluster"].startswith("kind-"):
        raise ValueError("A disposable kind cluster is required")
    namespace = "gateway-test-" + uuid4().hex[:12]
    with manager(args).client() as raw:
        api = k8s.CoreV1Api(raw)
        rbac = k8s.RbacAuthorizationV1Api(raw)
        created = api.create_namespace({"metadata": {"name": namespace}}, _request_timeout=REQUEST)
        print(f"Created test namespace {namespace}", flush=True)
        try:
            meta = {"name": "spark"}
            api.create_namespaced_service_account(namespace, {"metadata": meta}, _request_timeout=REQUEST)
            rule = {
                "apiGroups": [""],
                "resources": ["pods", "services", "configmaps"],
                "verbs": ["get", "list", "watch", "create", "delete", "patch", "update"],
            }
            rbac.create_namespaced_role(
                namespace, {"metadata": meta, "rules": [rule]}, _request_timeout=REQUEST
            )
            rbac.create_namespaced_role_binding(
                namespace,
                {
                    "metadata": meta,
                    "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": "spark"},
                    "subjects": [{"kind": "ServiceAccount", "name": "spark", "namespace": namespace}],
                },
                _request_timeout=REQUEST,
            )
            yield api, namespace
        finally:
            api.delete_namespace(
                namespace,
                body=k8s.V1DeleteOptions(preconditions=k8s.V1Preconditions(uid=created.metadata.uid)),
                _request_timeout=REQUEST,
            )
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                try:
                    api.read_namespace(namespace, _request_timeout=REQUEST)
                except k8s.ApiException as exc:
                    if exc.status != 404:
                        raise
                    break
                time.sleep(1)
            else:
                raise TimeoutError(f"Namespace still present: {namespace}")


@contextmanager
def registry():
    base = os.environ["GATEWAY_TEST_DSN"]
    schema = "gateway_smoke_" + uuid4().hex
    with psycopg.connect(base, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            store = Store(make_conninfo(base, options=f"-c search_path={schema}"))
            try:
                store.migrate()
                yield store
            finally:
                store.close()
        finally:
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def policy(args, namespace):
    return Policy(
        name="smoke",
        revision="1",
        strict_handoff=True,
        max_drivers=1,
        max_sessions=4,
        idle_seconds=120,
        lease_seconds=180,
        startup_seconds=150,
        compute={
            "image": args.image,
            "server_jar": "local:///opt/spark/jars/spark-connect_2.13-4.3.0.jar",
            "image_pull_policy": "Never",
            "namespace": namespace,
            "service_account": "spark",
            "max_runtime": 1800,
            "driver_resources": {"cpu": 1, "memory": 768, "memory_overhead": 512},
            "executor_resources": {"cpu": 1, "memory": 512, "memory_overhead": 384},
            "executor_instances": {"initial": 1},
            "spark_conf": {
                "spark.sql.shuffle.partitions": "2",
                "spark.default.parallelism": "2",
                "spark.kubernetes.executor.request.cores": "0.25",
            },
        },
    )


@contextmanager
def gateway(store, policies, backend, *, interceptors=()):
    client_token, operator_token = secrets.token_hex(24), secrets.token_hex(24)

    controller = Controller(store, policies, backend)
    stopping = Event()

    def reconcile():
        while not stopping.is_set():
            if not controller.step():
                stopping.wait(0.1)

    with TemporaryDirectory() as directory, ThreadPoolExecutor(max_workers=32) as pool:
        cert, key = Path(directory) / "cert.pem", Path(directory) / "key.pem"
        subprocess.run(
            [
                "openssl",
                "req",
                "-x509",
                "-nodes",
                "-newkey",
                "rsa:2048",
                "-days",
                "1",
                "-subj",
                "/CN=localhost",
                "-addext",
                "subjectAltName=DNS:localhost,IP:127.0.0.1",
                "-keyout",
                str(key),
                "-out",
                str(cert),
            ],
            capture_output=True,
            check=True,
            timeout=30,
        )
        os.environ["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"] = str(cert)
        expiry = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
        directory_file = Path(directory) / "identities.json"
        identities = [
            {"name": "runner", "token": client_token, "profile": "smoke", "expires_at": expiry},
            {"name": "operator", "token": operator_token, "operator": True, "expires_at": expiry},
        ]
        directory_file.write_text(json.dumps({"identities": identities}))
        authenticate = Identities(str(directory_file), policies)
        server = grpc.server(pool, interceptors=interceptors)
        add_proxy(server, store, policies, authenticate)
        credentials = grpc.ssl_server_credentials([(key.read_bytes(), cert.read_bytes())])
        port = server.add_secure_port("127.0.0.1:0", credentials)
        server.start()
        task = pool.submit(reconcile)
        try:
            app = _app(store, policies, authenticate)
            settings = uvicorn.Config(
                app, ssl_keyfile=str(key), ssl_certfile=str(cert), log_level="warning", access_log=False
            )
            web = uvicorn.Server(settings)
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                address = f"https://127.0.0.1:{sock.getsockname()[1]}"
                serving = pool.submit(web.run, sockets=[sock])
                try:
                    deadline = time.monotonic() + 10
                    while not web.started:
                        if serving.done():
                            serving.result()
                            raise RuntimeError("API stopped during startup")
                        if time.monotonic() >= deadline:
                            raise TimeoutError("API startup timed out")
                        time.sleep(0.05)
                    context = ssl.create_default_context(cafile=str(cert))
                    with httpx.Client(base_url=address, verify=context, trust_env=False) as api:
                        yield api, client_token, operator_token, port
                finally:
                    web.should_exit = True
                    serving.result(timeout=15)
        finally:
            server.stop(grace=2).wait(timeout=10)
            stopping.set()
            task.result(timeout=180)


def run_dbt(wrapper, api_url, endpoint, token, method, *, command="run-operation"):
    """Run the separately installed wrapper without exposing cluster or registry configuration."""
    with TemporaryDirectory() as directory:
        root = Path(directory)
        secret = root / "credential"
        secret.write_text(token)
        secret.chmod(0o600)
        profile = {
            "type": "spark_on_k8s",
            "method": method,
            "threads": 1 if command == "build" else 2,
            "schema": f"missing_{uuid4().hex}" if command == "compile" else "default",
            "gateway": {
                "api_url": api_url,
                "endpoint": endpoint,
                "credential_file": str(secret),
                "slots": 2,
                "startup_timeout": 180,
            },
        }
        cert = os.environ["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"]
        if method == "connect":
            profile["gateway"]["ca_file"] = cert
        (root / "dbt_project.yml").write_text("name: smoke\nversion: '1.0'\nprofile: smoke\n")
        (root / "profiles.yml").write_text(
            json.dumps({"smoke": {"target": "ci", "outputs": {"ci": profile}}})
        )
        (root / "macros").mkdir()
        (root / "macros" / "check.sql").write_text(
            """{% macro check_gateway() %}
                {% set result = run_query('SELECT 42 AS answer') %}
                {% if result.rows[0][0] != 42 %}
                    {{ exceptions.raise_compiler_error('Unexpected gateway answer') }}
                {% endif %}
                {{ log('GATEWAY_QUERY_VERIFIED', info=True) }}
            {% endmacro %}"""
        )
        env = {k: os.environ[k] for k in ("PATH", "LANG", "TMPDIR") if k in os.environ}
        env.update(HOME=directory, DBT_SEND_ANONYMOUS_USAGE_STATS="false", DBT_USE_COLORS="false")
        if method == "adbc":
            # Foundry and the wrapper's control channel use separate TLS libraries.
            # Scope both roots and the native driver search path to this process.
            env.update(
                SSL_CERT_FILE=cert,
                GRPC_DEFAULT_SSL_ROOTS_FILE_PATH=cert,
                VIRTUAL_ENV=str(wrapper.parent.parent),
            )
        if command == "run-operation":
            step = ["--", command, "check_gateway", "--profiles-dir", directory]
            steps = [*step, *step]
        else:
            models = root / "models"
            models.mkdir()
            (models / "z_good.sql").write_text("select 42 as answer")
            if command == "build":
                # One thread and deterministic order ensure this failure precedes
                # the independent model rather than racing an already-open cursor.
                (models / "a_bad.sql").write_text("select anser from (select 42 as answer) as src")
            steps = ["--", command, "--profiles-dir", directory]
        receipt = root / "receipt"
        run = subprocess.run(
            [str(wrapper), "run", "--receipt-dir", str(receipt), *steps],
            cwd=root,
            env=env,
            capture_output=True,
            text=True,
            timeout=240,
        )
        output = run.stdout + run.stderr
        assert token not in output
        expected = 1 if command == "build" else 0
        if run.returncode != expected:
            raise RuntimeError(f"dbt {method} {command} exited {run.returncode}, expected {expected}")
        if command == "run-operation":
            assert output.count("GATEWAY_QUERY_VERIFIED") == 2
        else:
            results = json.loads((root / "target" / "run_results.json").read_text())["results"]
            outcomes = [(item["unique_id"], item["status"]) for item in results]
            if command == "compile":
                assert outcomes == [("model.smoke.z_good", "success")]
            else:
                assert outcomes == [("model.smoke.a_bad", "error"), ("model.smoke.z_good", "success")]
                message = results[0]["message"]
                assert "UNRESOLVED_COLUMN.WITH_SUGGESTION" in message
                assert "`anser`" in message and "`answer`" in message
        text = (receipt / "receipt.json").read_text()
        assert token not in text
        data = json.loads(text)
        assert data["stage"] == "released" and data["dbt_exit_code"] == expected
        assert data["cleanup"]["status"] == ("failed" if expected else "released")
        return data


class ErrorDetails(grpc.ServerInterceptor):
    """Observe successful FetchErrorDetails replies without retaining SQL or metadata."""

    def __init__(self):
        self.conditions = set()

    def intercept_service(self, continuation, call):
        handler = continuation(call)
        if not call.method.endswith("/FetchErrorDetails"):
            return handler

        def capture(request, context):
            reply = handler.unary_unary(request, context)
            self.conditions.update(error.spark_throwable.error_class for error in reply.errors)
            return reply

        return grpc.unary_unary_rpc_method_handler(
            capture,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )


def exercise_errors(api, client_token, operator_token, port, args, details):
    operator = {"Authorization": f"Bearer {operator_token}"}
    methods = ["connect", "adbc"] if args.adbc_python else ["connect"]
    cases = [(method, command) for method in methods for command in ("compile", "build")]
    evidence = {}
    for method, command in cases:
        details.conditions.clear()
        receipt = run_dbt(
            args.dbt_wrapper,
            str(api.base_url).rstrip("/"),
            f"sc://127.0.0.1:{port}",
            client_token,
            method,
            command=command,
        )
        if method == "connect":
            condition = "SCHEMA_NOT_FOUND" if command == "compile" else "UNRESOLVED_COLUMN.WITH_SUGGESTION"
            assert condition in details.conditions, f"No successful FetchErrorDetails for {condition}"
        run = api.get(f"/v1/runs/{receipt['lease_id']}", headers=operator).raise_for_status().json()
        assert run["lease"]["state"] == receipt["cleanup"]["status"]
        assert run["sessions"] and all(s["state"] == "closed" for s in run["sessions"])
        deadline = time.monotonic() + 90
        while api.get("/v1/overview", headers=operator).raise_for_status().json()["counts"]["drivers"]:
            if time.monotonic() >= deadline:
                raise TimeoutError("Driver was not retired after SQL failure")
            time.sleep(0.25)
        evidence[f"{method}_{command}"] = {
            "driver_uid": run["lease"]["driver_uid"],
            "dbt_exit_code": receipt["dbt_exit_code"],
            "sessions_closed": len(run["sessions"]),
        }
        print(f"dbt {method} {command} error handling and retirement passed", flush=True)
    return {"dbt_errors": evidence}


def run_adbc(python, port, token, reservation):
    """Keep the native driver in its own virtual environment and secrets off argv."""
    session = str(uuid4())
    options = {
        "spark.host": "127.0.0.1",
        "spark.port": str(port),
        "spark.api": "connect",
        "spark.auth_type": "token",
        "spark.tls": "true",
        "username": "runner",
        "password": token,
        "spark.connect.session_id": session,
    }
    if reservation:
        options["spark.connect.call_header.x-spark-reservation"] = reservation
    script = """
import json, sys
from adbc_driver_manager import dbapi
with dbapi.connect(driver="spark", db_kwargs=json.load(sys.stdin), autocommit=True) as db, db.cursor() as cur:
    cur.execute("SELECT sum(id) FROM range(1000)")
    assert cur.fetchall() == [(499500,)]
    cur.execute("SELECT 42")
    assert cur.fetchall() == [(42,)]
"""
    cert = os.environ["GRPC_DEFAULT_SSL_ROOTS_FILE_PATH"]
    result = subprocess.run(
        [str(python), "-I", "-c", script],
        env={
            "PATH": os.environ["PATH"],
            "VIRTUAL_ENV": str(python.parent.parent),
            "SSL_CERT_FILE": cert,
            "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH": cert,
        },
        input=json.dumps(options),
        capture_output=True,
        text=True,
        timeout=180,
    )
    if result.returncode:
        raise RuntimeError(f"Native Spark ADBC smoke failed with exit {result.returncode}")
    return session


def exercise(api, client_token, operator_token, port, dbt_wrapper, adbc_python):
    operator = {"Authorization": f"Bearer {operator_token}"}
    client = {"Authorization": f"Bearer {client_token}"}

    def overview():
        return api.get("/v1/overview", headers=operator).raise_for_status().json()

    def wait_driver(state, timeout=30):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            drivers = overview()["drivers"]
            if len(drivers) == 1 and drivers[0]["state"] == state:
                return drivers[0]
            if drivers and drivers[0]["state"] in {"gone", "quarantined"}:
                raise AssertionError(f"Expected {state}, observed {overview()}")
            time.sleep(0.25)
        raise TimeoutError(f"Expected {state}, observed {drivers}")

    def connect(lease_id=None):
        uri = f"sc://127.0.0.1:{port}/;use_ssl=true;token={client_token}"
        if lease_id:
            uri += f";x-spark-reservation={lease_id}"
        return SparkSession.builder.remote(uri).create()

    assert api.get("/readyz").status_code == 200
    assert "/static/" in api.get("/").raise_for_status().text
    assert api.get("/v1/overview", headers=client).status_code == 403
    assert overview()["drivers"] == []
    adbc_sessions = set()
    if adbc_python:
        # Native ADBC can send ExecutePlan as the first RPC. Test that cold
        # path first, then reuse the driver with an explicit reservation.
        adbc_sessions.add(run_adbc(adbc_python, port, client_token, None))
        initial = wait_driver("idle")
        intent = {"request_id": str(uuid4()), "slots": 1}
        grant = api.post("/v1/leases", headers=client, json=intent).raise_for_status().json()
        assert grant["driver_id"] == initial["id"] and grant["state"] == "ready"
        adbc_sessions.add(run_adbc(adbc_python, port, client_token, grant["id"]))
        assert adbc_sessions == {s["id"] for s in overview()["sessions"] if s["state"] == "closed"}
        release = api.post(f"/v1/leases/{grant['id']}/release", headers=client, json={"success": True})
        assert release.raise_for_status().json()["state"] == "released"
        assert wait_driver("idle")["id"] == initial["id"]
        print("Native ADBC cold start, reservation and session releases passed", flush=True)

    started = time.monotonic()
    with connect() as spark:
        app_id = spark.conf.get("spark.app.id")
        assert spark.sql("SELECT sum(id) FROM range(1000)").first()[0] == 499500
        spark.sql("CREATE TEMP VIEW first_only AS SELECT 42 AS n").collect()
        assert spark.sql("SELECT n FROM first_only").first()[0] == 42
        first = spark.session_id
    first_duration = time.monotonic() - started
    driver = wait_driver("idle")
    assert driver["app_id"] == app_id
    print(f"First PySpark query and release passed on {app_id}", flush=True)

    started = time.monotonic()
    with connect() as spark:
        assert spark.conf.get("spark.app.id") == app_id
        assert spark.session_id != first
        assert spark.sql("SHOW VIEWS LIKE 'first_only'").collect() == []
        assert spark.sql("SELECT count(*) FROM range(50)").first()[0] == 50
    second_duration = time.monotonic() - started
    assert wait_driver("idle")["id"] == driver["id"]
    print("Second session reused the verified driver without the first session's view", flush=True)

    dbt_leases = set()
    methods = []
    if dbt_wrapper:
        methods = ["connect", "adbc"] if adbc_python else ["connect"]
    for method in methods:
        for index in range(2):
            receipt = run_dbt(
                dbt_wrapper, str(api.base_url).rstrip("/"), f"sc://127.0.0.1:{port}", client_token, method
            )
            assert receipt["driver_id"] == driver["id"] and receipt["app_id"] == app_id
            dbt_leases.add(receipt["lease_id"])
            assert wait_driver("idle")["id"] == driver["id"]
            print(f"dbt {method} invocation {index + 1} completed both SQL commands on {app_id}", flush=True)
    assert len(dbt_leases) == 2 * len(methods)

    # Model dbt's explicit reservation and independent worker sessions.
    body = {"request_id": str(uuid4()), "slots": 2}
    lease = api.post("/v1/leases", headers=client, json=body).raise_for_status().json()
    assert lease["driver_id"] == driver["id"] and lease["state"] == "ready"
    path = "/v1/leases/" + lease["id"]
    assert api.post(path + "/renew", headers=client).raise_for_status().json()["state"] == "ready"
    with connect(lease["id"]) as left, connect(lease["id"]) as right:
        assert left.conf.get("spark.app.id") == right.conf.get("spark.app.id") == app_id
        assert left.session_id != right.session_id
        assert api.post(f"/v1/drivers/{driver['id']}/drain", headers=operator).status_code == 204
        assert overview()["drivers"][0]["draining"]
        assert left.sql("SELECT 1").first()[0] == 1
        assert right.sql("SELECT 2").first()[0] == 2
    release = api.post(path + "/release", headers=client, json={"success": True})
    assert release.raise_for_status().json()["state"] == "released"
    wait_driver("gone", timeout=90)
    final = overview()
    assert final["counts"] == {"drivers": 0, "leases": 0, "sessions": 0}
    non_dbt = [s for s in final["sessions"] if s["lease_id"] not in dbt_leases]
    assert len(non_dbt) == 4 + len(adbc_sessions)
    assert all(s["state"] == "closed" for s in final["sessions"])
    assert dbt_leases.issubset({s["lease_id"] for s in final["sessions"]})
    assert len(final["leases"]) == 3 + len(dbt_leases) + len(adbc_sessions)
    # Private cleanup receipts are erased after deletion. Correlation must survive.
    for entry in final["leases"]:
        run = api.get("/v1/runs/" + entry["id"], headers=operator).raise_for_status().json()
        assert run["lease"] == entry and entry["driver_uid"] == driver["driver_uid"]
        assert entry["ended_at"] and run["next_after"] is None
        expected = {s["id"] for s in final["sessions"] if s["lease_id"] == entry["id"]}
        assert expected and {s["id"] for s in run["sessions"]} == expected
    assert all(item["state"] == "released" for item in final["leases"])
    return {
        "app_id": app_id,
        "recorded_driver_uid": driver["driver_uid"],
        "cold_start_client": "adbc" if adbc_sessions else "pyspark",
        "first_pyspark_seconds": round(first_duration, 3),
        "second_pyspark_seconds": round(second_duration, 3),
        "adbc_sessions": len(adbc_sessions),
        "sessions_closed": len(final["sessions"]),
        "dbt_invocations": len(dbt_leases),
        "dbt_methods": methods,
        "leases_released": len(final["leases"]),
    }


class LostDeleteReply(KubernetesBackend):
    """Complete an actual deletion, then simulate losing the acknowledgement."""

    first_receipt = None
    failed_at = None
    retried = False

    def delete(self, receipt):
        if self.first_receipt is None:
            super().delete(receipt)
            self.first_receipt = receipt
            self.failed_at = time.monotonic()
            raise TimeoutError("Simulated lost deletion response")
        assert self.first_receipt == receipt
        assert time.monotonic() - self.failed_at >= 1.9
        super().delete(receipt)
        self.retried = True


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--dbt-wrapper", type=Path, help="Also test an installed spark-on-k8s-dbt executable")
    parser.add_argument(
        "--drop-delete-reply",
        action="store_true",
        help="Simulate an unconfirmed deletion after the ordinary reuse and drain scenario",
    )
    parser.add_argument(
        "--dbt-errors",
        action="store_true",
        help="Exercise dbt compile and independent model failure instead of the warm reuse scenario",
    )
    parser.add_argument(
        "--adbc-python",
        type=Path,
        help="Test a venv with adbc-driver-manager and Spark driver 0.5.0. With --dbt-wrapper, its venv "
        "must also contain the native driver to test both dbt methods.",
    )
    args = parser.parse_args()
    if args.dbt_errors and args.drop_delete_reply:
        parser.error("--drop-delete-reply is for the single-driver reuse scenario")
    if args.dbt_errors and not args.dbt_wrapper:
        parser.error("--dbt-errors requires --dbt-wrapper")
    if args.dbt_wrapper:
        args.dbt_wrapper = args.dbt_wrapper.resolve(strict=True)
    if args.adbc_python:
        # Resolving the interpreter symlink would discard the virtual environment.
        args.adbc_python = args.adbc_python.absolute()
    args.artifacts.mkdir(parents=True, exist_ok=True)
    # Reuse the stock Connect harness's loopback-only kubectl transport and UID checks.
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "tests" / "integration" / "connect"))
    from run_kubernetes import forwarded, identities, owned_executors, wait_for_cleanup

    with registry() as store, cluster(args) as (kube, namespace), ExitStack() as stack:
        routes = {}
        executors = set()

        def resolve(handle):
            uid = handle.run.driver_uid
            if uid not in routes:
                profile = stack.enter_context(forwarded(kube, args, handle, uid))
                routes[uid] = (handle, profile.endpoint.removeprefix("sc://"))
            identities(kube, handle)
            executors.update(p.metadata.uid for p in owned_executors(kube, handle))
            return routes[uid][1]

        backend_type = LostDeleteReply if args.drop_delete_reply else KubernetesBackend
        backend = backend_type(
            client_factory=lambda: SparkOnK8S(k8s_client_manager=manager(args)), resolve=resolve
        )
        details = ErrorDetails()
        interceptors = [details] if args.dbt_errors else []
        with gateway(
            store, {"smoke": policy(args, namespace)}, backend, interceptors=interceptors
        ) as services:
            if args.dbt_errors:
                result = exercise_errors(*services, args, details)
            else:
                result = exercise(*services, args.dbt_wrapper, args.adbc_python)
        if args.dbt_errors:
            assert len(routes) == len(result["dbt_errors"])
            assert set(routes) == {case["driver_uid"] for case in result["dbt_errors"].values()}
        else:
            assert len(routes) == 1 and executors
            ((handle, _),) = routes.values()
            assert result["recorded_driver_uid"] == handle.run.driver_uid
            result.update(driver_uid=handle.run.driver_uid, executors=len(executors), warm_reuse=True)
        if args.drop_delete_reply:
            assert backend.retried
            result["lost_delete_reply_recovered"] = True
        for handle, _ in routes.values():
            wait_for_cleanup(kube, handle, executors)
    result.update(namespace=namespace, namespace_deleted=True, driver_deleted=True)
    filename = "dbt-errors.json" if args.dbt_errors else "result.json"
    (args.artifacts / filename).write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
