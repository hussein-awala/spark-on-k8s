"""Observations are fleet-wide, time bounded and separate from replay records."""

from __future__ import annotations

from dataclasses import replace

import psycopg
import pytest
from fastapi.testclient import TestClient
from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.contracts import GatewayError, Principal
from spark_on_k8s_gateway.store import Store
from test_store import (
    APP,
    BACKEND,
    POLICY,
    USER,
    dsn as dsn,
    open_session,
    reserve,
    start,
    store as store,
    uid,
)


def sample(store):
    return store.snapshot(limit=1, policies={POLICY.name: POLICY})["telemetry"]


def test_repeated_busy_and_replayed_grant_count_as_one_submission_across_replicas(store, dsn):
    assert sample(store)["warm_ratio_1h"] is None
    first = reserve(store)
    other = Store(dsn)
    key = uid()
    try:
        for edge in (store, other):
            with pytest.raises(GatewayError) as error:
                edge.acquire(USER, POLICY, key, 1)
            assert error.value.code == "busy"
        current = sample(other)
        assert current["busy_submissions_1h"] == 1
        assert current["submissions_1h"] == 2 and current["grants_1h"] == 1
        assert current["saturated_profiles"] == 1 and current["driver_limit"] == 1
        store.release(USER, first, success=True)
        store.ready(store.next_task(), BACKEND, APP)
        with psycopg.connect(dsn) as db:
            db.execute("UPDATE gateway_demand SET submitted_at=now()-interval '10 seconds' WHERE busy")
        lease = other.acquire(USER, POLICY, key, 1)
        assert store.acquire(USER, POLICY, key, 1)["id"] == lease["id"]
        store.migrate()
        stats = sample(store)
        assert stats["submissions_1h"] == stats["grants_1h"] == 2
        assert stats["busy_submissions_1h"] == stats["warm_grants_1h"] == 1
        assert stats["warm_ratio_1h"] == 0.5
        assert stats["ready_p95_seconds_1h"] >= 9.5
        assert stats["ready_p50_seconds_1h"] >= 5
    finally:
        other.close()


def test_idle_window_clipped_once_even_after_resource_change_and_cleanup(store, dsn):
    policy = replace(POLICY, compute={"driver_resources": {"cpu": 3, "memory": 1536, "memory_overhead": 512}})
    first = store.acquire(USER, policy, uid(), 1)
    start(store)
    store.release(USER, first["id"], success=True)
    store.ready(store.next_task(), BACKEND, APP)
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_drivers SET updated_at=now()-interval '2 hours'")
    now = sample(store)
    assert now["idle_drivers"] == 1 and now["idle_driver_seconds_1h"] == 3600
    assert now["idle_cpu_core_seconds_1h"] == 10800
    assert now["idle_memory_gib_seconds_1h"] == 7200
    store.drain(first["driver_id"])
    store.failed(store.next_task())
    assert sample(store)["deleting_drivers"] == 1
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_drivers SET claim_until=now()-interval '1 second'")
    store.deleted(store.next_task())
    done = sample(store)
    assert done["idle_drivers"] == 0
    assert 3590 <= done["idle_driver_seconds_1h"] <= 3600
    assert done["cleanup_retries_1h"] == done["cleaned_drivers_1h"] == done["retire_drain_1h"] == 1
    assert done["idle_unpriced_seconds_1h"] == 0


def test_unconfirmed_dispatch_and_startup_timeout_survive_cleanup(store, dsn):
    first = reserve(store)
    route = open_session(store, first)
    store.begin(route, uid())
    store.release(USER, first, success=False)
    store.deleted(store.next_task())
    lease = store.acquire(USER, POLICY, uid(), 1)
    assert sample(store)["starting_leases"] == 1
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_leases SET expires_at=now()-interval '1 second'")
    assert store.next_task() is None
    stats = sample(store)
    assert stats["startup_timeouts_1h"] == stats["unconfirmed_operations_1h"] == 1
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_demand SET submitted_at=now()-interval '3 hours'")
        db.execute("UPDATE gateway_observations SET observed_at=now()-interval '3 hours'")
    assert sample(store)["submissions_1h"] == sample(store)["unconfirmed_operations_1h"] == 0
    store._next_prune = 0
    store.next_task()
    with psycopg.connect(dsn) as db:
        for table in ("gateway_demand", "gateway_observations"):
            assert db.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0
    assert store.acquire(USER, POLICY, lease["request_id"], 1)["state"] == "expired"


def test_api_keeps_identifiers_and_nonfinite_values_out_of_metrics(store):
    operator = Principal("private-operator", "", operator=True)
    app = make_app(store, {POLICY.name: POLICY}, lambda _: operator)
    with TestClient(app, headers={"Authorization": "Bearer operator"}) as client:
        before = client.get("/metrics").text
        assert "spark_gateway_warm_ratio_1h" not in before
        lease = store.acquire(USER, POLICY, uid(), 1)
        store.failed(store.next_task())
        payload = client.get("/v1/overview").json()["telemetry"]
        assert payload["quarantined_drivers"] == 1 and payload["ready_p95_seconds_1h"] is None
        text = client.get("/metrics").text
        assert "spark_gateway_warm_ratio_1h 0.0" in text
        assert "spark_gateway_quarantined_drivers 1" in text
        for secret in (
            USER.name,
            operator.name,
            POLICY.name,
            lease["id"],
            lease["driver_id"],
            lease["request_id"],
        ):
            assert secret not in text
