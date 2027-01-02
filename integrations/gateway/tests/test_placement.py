"""Only operators may inspect live driver membership."""

from __future__ import annotations

from dataclasses import replace

from fastapi.testclient import TestClient
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.contracts import Principal
from test_proxy import Spark
from test_replica import listener
from test_store import (
    BACKEND,
    POLICY,
    RECEIPT,
    USER,
    dsn as dsn,
    reserve,
    store as store,
    uid,
)


def test_placement_enforces_operator_grant_and_excludes_closed_members(store):
    operator = Principal("ops", "", operator=True)
    app = make_app(store, {POLICY.name: POLICY}, lambda h: operator if h == "Bearer op" else USER)
    first = reserve(store)
    driver_id = store.get(USER, first)["driver_id"]
    path = "/v1/drivers/" + driver_id + "/placement"
    with TestClient(app, headers={"Authorization": "Bearer op"}) as client:
        assert client.get(path, headers={"Authorization": "Bearer client"}).status_code == 403
        assert client.get("/v1/drivers/" + uid() + "/placement").status_code == 410
        result = client.get(path)
        view = result.json()
        assert view["slot_limit"] == 2 and view["current_policy"]
        assert view["isolation"] == "exclusive" and view["named_detach_seconds"] == 0
        assert view["members"][0]["lease_id"] == first
        assert BACKEND not in result.text and "receipt" not in result.text
        store.release(USER, first, success=True)
        assert not client.get(path).json()["members"]


def test_team_placement_redacts_attachment_secrets_and_includes_pending_expiry(store):
    operator = Principal("ops", "", operator=True)
    alice = replace(USER, team="north")
    bob = replace(alice, name="bob")
    policy = replace(
        POLICY,
        isolation="team",
        named_detach_seconds=90,
        min_remaining_seconds=180,
        compute={"max_runtime": 3600},
    )
    policies = {policy.name: policy}
    app = make_app(store, policies, lambda h: operator if h == "Bearer op" else alice)
    spark = Spark()
    first = store.acquire(alice, policy, uid(), 1, named_name="sensitive-alias")
    path = "/v1/drivers/" + first["driver_id"] + "/placement"
    name = "/v1/named/" + first["id"]
    owner = {"Authorization": "Bearer client"}
    with (
        listener(lambda server: rpc.add_SparkConnectServiceServicer_to_server(spark, server)) as endpoint,
        TestClient(app, headers={"Authorization": "Bearer op"}) as client,
    ):
        task = store.next_task()
        store.created(task, RECEIPT)
        store.ready(task, endpoint, spark.app_id)
        second = store.acquire(bob, policy, uid(), 1)
        assert second["driver_id"] == first["driver_id"]
        initial = client.get(path).json()
        assert initial["isolation"] == "team" and initial["team"] == "north"
        assert initial["named_detach_seconds"] == 90
        assert initial["grant_floor"] == 180 and initial["runtime_until"]
        assert initial["members"][0]["attachment"] == "available"
        assert initial["members"][1]["kind"] == "reserved"
        assert initial["members"][1]["principal"] == "bob"
        signals = client.get("/v1/overview").json()["telemetry"]
        assert signals["warm_grants_1h"] == 1 and signals["grants_1h"] == 2

        attached = client.post(name + "/attach", headers=owner).json()
        response = client.get(path)
        assert response.json()["members"][0]["attachment"] == "attached"
        with store._db() as db:
            digest = db.execute(
                "SELECT holder_hash FROM gateway_leases WHERE id=%s", (first["id"],)
            ).fetchone()
            db.execute("UPDATE gateway_leases SET expires_at=now() WHERE id=%s", (second["id"],))
        for secret in (
            digest["holder_hash"],
            attached["holder_id"],
            attached["session_id"],
            spark.server_id,
            endpoint,
            "sensitive-alias",
        ):
            assert secret not in response.text

        detached = client.post(name + "/detach", headers=owner, json={"holder_id": attached["holder_id"]})
        assert detached.json()["state"] == "detached"
        members = client.get(path).json()["members"]
        assert members[0]["attachment"] == "detached" and members[1]["state"] == "expired"
        policies[policy.name] = replace(policy, revision="v2")
        stale = client.get(path).json()
        assert not stale["current_policy"] and stale["named_detach_seconds"] is None
