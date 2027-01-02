"""Opt-in live Spark Connect 4.3 regression for response-stream rotation.

Set SPARK_HOME to Spark 4.3.0 with Connect, JAVA_HOME to JDK 21, and
GATEWAY_TEST_DSN to an isolated local PostgreSQL test database. Run
python -m pytest -qs integrations/gateway/tests/spark_reattach.py
in the gateway test environment. All listeners use loopback. Provisioning
and Pod proxy access are substituted. Spark RPCs, UI records, and the
gateway registry are real.
"""

from __future__ import annotations

import os
import socket
import subprocess
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from threading import Timer
from unittest.mock import MagicMock
from urllib.parse import quote

import grpc
import httpx
import pytest
from fastapi.testclient import TestClient
from pyspark.sql.connect.session import SparkSession
from spark_on_k8s.connect_server import ConnectServerHandle
from spark_on_k8s.utils.run import RunHandle, WaitDeadline
from spark_on_k8s_gateway import controller, handoff
from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.proxy import add_proxy
from test_proxy import AUTH, authenticate
from test_store import POLICY, USER, dsn as dsn, store as store, uid


@pytest.fixture
def spark_server(tmp_path):
    home = Path(os.environ["SPARK_HOME"]).resolve()
    jar = home / "jars" / "spark-connect_2.13-4.3.0.jar"
    assert jar.is_file(), "SPARK_HOME must contain Spark Connect 4.3.0."
    with socket.socket() as connect, socket.socket() as ui:
        connect.bind(("127.0.0.1", 0))
        ui.bind(("127.0.0.1", 0))
        port, ui_port = connect.getsockname()[1], ui.getsockname()[1]
    command = [str(home / "bin/spark-submit"), "--master", "local[2]"]
    for setting in (
        "spark.driver.bindAddress=127.0.0.1",
        "spark.driver.host=127.0.0.1",
        "spark.connect.grpc.binding.address=127.0.0.1",
        f"spark.connect.grpc.binding.port={port}",
        f"spark.ui.port={ui_port}",
        "spark.port.maxRetries=0",
        "spark.connect.execute.reattachable.senderMaxStreamDuration=2s",
        "spark.sql.catalogImplementation=in-memory",
        f"spark.sql.warehouse.dir={tmp_path}/warehouse",
    ):
        command.extend(["--conf", setting])
    command.extend(["--class", "org.apache.spark.sql.connect.service.SparkConnectServer", str(jar)])
    env = dict(
        os.environ,
        SPARK_LOCAL_IP="127.0.0.1",
        SPARK_CONF_DIR=str(tmp_path),
        SPARK_LOCAL_DIRS=str(tmp_path / "scratch"),
        SPARK_LOG_DIR=str(tmp_path),
    )
    with (tmp_path / "spark.log").open("w") as log:
        process = subprocess.Popen(command, env=env, cwd=tmp_path, stdout=log, stderr=subprocess.STDOUT)
        watchdog = Timer(75, process.kill)
        watchdog.start()
        try:
            endpoint = f"127.0.0.1:{port}"
            with grpc.insecure_channel(endpoint) as channel:
                grpc.channel_ready_future(channel).result(timeout=30)
            yield endpoint, f"http://127.0.0.1:{ui_port}"
        finally:
            watchdog.cancel()
            process.terminate()
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


class _Streams(grpc.ServerInterceptor):
    """Observe actual gRPC segments, independently of registry bookkeeping."""

    def __init__(self):
        self.calls = []
        self.markers = []

    def intercept_service(self, continuation, details):
        handler = continuation(details)
        method = details.method.rsplit("/", 1)[-1]
        if method not in ("ExecutePlan", "ReattachExecute"):
            return handler

        def observe(request, context):
            index = len(self.calls)
            self.calls.append((method, request.session_id, request.operation_id))
            for reply in handler.unary_stream(request, context):
                if reply.HasField("result_complete"):
                    self.markers.append((index, reply.session_id, reply.operation_id))
                yield reply

        return handler._replace(unary_stream=observe)

    def verify(self):
        method, session, operation = self.calls[0]
        assert method == "ExecutePlan" and operation
        assert len(self.calls) >= 3, "Expected at least two stream rotations"
        assert self.calls[1:] == [("ReattachExecute", session, operation)] * (len(self.calls) - 1)
        assert self.markers == [(len(self.calls) - 1, session, operation)]
        print(f"One ExecutePlan, {len(self.calls) - 1} ReattachExecute calls, one final marker.")
        return session, operation


@contextmanager
def _edge(registry, policy, trace):
    profiles = {policy.name: policy}
    with (
        ThreadPoolExecutor(max_workers=8) as pool,
        TestClient(make_app(registry, profiles, authenticate), headers=dict(AUTH)) as api,
    ):
        edge = grpc.server(pool, interceptors=[trace])
        add_proxy(edge, registry, profiles, authenticate)
        port = edge.add_insecure_port("127.0.0.1:0")
        edge.start()
        try:
            yield api, f"sc://127.0.0.1:{port}/;authorization=Bearer%20client"
        finally:
            edge.stop(0).wait(timeout=5)


def _start(store, policy, endpoint, ui, monkeypatch):
    create = store.next_task()
    assert create.action == "create"
    user = handoff.probe_user(create.driver_id)
    with SparkSession.builder.remote(f"sc://{endpoint}/;user_id={quote(user, safe='')}").create() as probe:
        probe.client.set_retry_policies([])
        app = probe.conf.get("spark.app.id")
        assert probe.range(1).count() == 1

    handle = ConnectServerHandle(
        run=RunHandle(namespace="compute", app_id=app, driver_pod=f"{app}-driver", driver_uid=uid()),
        service_name=f"{app}-connect",
        service_uid=uid(),
        driver_service_uid=uid(),
        port=int(endpoint.split(":")[1]),
    )
    store.created(create, {"namespace_uid": uid(), "server": handle.to_dict()})

    def records(raw, run, kind, deadline):
        assert run.app_id == app
        response = httpx.get(
            f"{ui}/api/v1/applications/{app}/connect/{kind}", timeout=deadline.remaining(), trust_env=False
        )
        return response.raise_for_status().json()

    # Supply the driver UI directly, retaining the production identity,
    # uniqueness, activity, and complete-session-count checks.
    monkeypatch.setattr(handoff.activity, "_api", MagicMock())
    monkeypatch.setattr(handoff.activity, "_verify_running", MagicMock())
    monkeypatch.setattr(handoff.activity, "_records", records)
    monkeypatch.setattr(controller, "_namespace", MagicMock())
    if policy.strict_handoff:
        ids = handoff.capture_probe(MagicMock(), handle, WaitDeadline(12), user)
        store.record_probe(create, *ids)
    store.ready(create, endpoint, app)


@pytest.mark.parametrize("named", [True, False], ids=["named-nonstrict", "explicit-strict"])
def test_stream_rotation_keeps_the_same_operation_eligible_for_handoff(
    store, spark_server, monkeypatch, named
):
    endpoint, ui = spark_server
    policy = replace(
        POLICY,
        compute={"namespace": "compute"},
        named_detach_seconds=90 if named else 0,
        strict_handoff=not named,
    )
    trace = _Streams()
    with _edge(store, policy, trace) as (api, url):
        if named:
            lease = (
                api.post("/v1/named", json={"name": "report", "request_id": uid()}).raise_for_status().json()
            )
        else:
            lease = store.acquire(USER, policy, uid(), 1)
        _start(store, policy, endpoint, ui, monkeypatch)
        url += f";x-spark-reservation={lease['id']}"
        if named:
            path = "/v1/named/" + lease["id"]
            attached = api.post(path + "/attach").raise_for_status().json()
            url += f";session_id={attached['session_id']};x-spark-holder={attached['holder_id']}"
        with SparkSession.builder.remote(url).create() as session:
            session.release_session_on_close = not named
            session.client.set_retry_policies([])
            # One row and one SQL execution, longer than two response-stream
            # windows without relying on data volume or available CPU speed.
            rows = (
                session.range(1)
                .selectExpr("reflect('java.lang.Thread', 'sleep', id + 5500) AS waited", "id + 42 AS answer")
                .collect()
            )
            assert len(rows) == 1 and rows[0].answer == 42
        session_id, operation_id = trace.verify()
        if named:
            detached = api.post(path + "/detach", json={"holder_id": attached["holder_id"]})
            assert detached.status_code == 200, detached.text
            assert detached.json()["state"] == "detached"
            again = api.post(path + "/attach").raise_for_status().json()
            assert again["session_id"] == session_id
            assert again["holder_id"] != attached["holder_id"]
            ended = api.post(path + "/end", json={"holder_id": again["holder_id"]})
            assert ended.raise_for_status().json()["state"] == "ended"
        else:
            assert store.release(USER, lease["id"], success=True)["state"] == "released"
        check = store.next_task()
        assert check.action == "verify"
        evidence = store.expected_handoff(check) if policy.strict_handoff else None
        if policy.strict_handoff:
            assert (USER.name, session_id, operation_id) in evidence.operations
            assert len(evidence.operations) == 2  # readiness plus one workload execution
        backend = controller.KubernetesBackend(client_factory=MagicMock, resolve=lambda handle: endpoint)
        monkeypatch.setattr(backend, "_check", MagicMock())
        store.ready(check, *backend.verify(policy, check.receipt, expected=evidence))
        warm = store.acquire(USER, policy, uid(), 1)
        assert warm["state"] == "ready" and warm["driver_id"] == check.driver_id
