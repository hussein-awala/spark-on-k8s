"""Registry recovery requires explicit evidence and the current controller claim."""

from __future__ import annotations

import time

import psycopg
import pytest
from spark_on_k8s_gateway.contracts import GatewayError, Principal
from test_store import (
    POLICY,
    RECEIPT,
    USER,
    dsn as dsn,
    open_session,
    race,
    reserve,
    store as store,
    uid,
)

OPERATOR = Principal("platform", "", operator=True)


def due(dsn):
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_drivers SET claim_until=clock_timestamp()-interval '1 second'")


def test_confirmed_lease_uses_database_deadline_and_only_implicit_heartbeat_extends(store, dsn):
    lease = reserve(store)
    route = open_session(store, lease)
    with psycopg.connect(dsn) as db:
        db.execute("UPDATE gateway_leases SET expires_at=clock_timestamp()+interval '8 seconds'")
    start = time.monotonic()
    dispatch = store.begin(route, uid())
    heartbeat = store.touch(route)
    assert 0 < dispatch - start <= 8
    assert heartbeat == pytest.approx(dispatch, abs=0.25)
    store.renew(USER, lease)
    assert store.touch(route) > start + 50


def test_upgrade_preserves_legacy_operations_and_fences_completed_attempts(store, dsn):
    route = open_session(store, reserve(store))
    legacy, operation, attempt = uid(), uid(), uid()
    with psycopg.connect(dsn) as db:
        db.execute("ALTER TABLE gateway_operations DROP COLUMN attempt_id")
        db.execute(
            "INSERT INTO gateway_operations(lease_id,session_id,id) VALUES (%s,%s,%s)",
            (route.lease_id, route.session_id, legacy),
        )
    with pytest.raises(GatewayError):
        store.ping()
    store.migrate()
    store.ping()
    with pytest.raises(GatewayError, match="already registered"):
        store.begin(route, legacy, attempt_id=attempt)
    store.finish(route, legacy, success=True)
    store.begin(route, operation, attempt_id=attempt)
    store.finish(route, operation, success=True)
    with pytest.raises(GatewayError, match="already registered"):
        store.begin(route, operation, attempt_id=attempt)


def test_dispatch_budget_limits_waiting_on_the_driver_lock(store, dsn):
    lease = reserve(store)
    route = open_session(store, lease)
    assert 0 < route.confirmed_until - time.monotonic() <= POLICY.lease_seconds
    operation = uid()
    with psycopg.connect(dsn) as db:
        db.execute("SELECT id FROM gateway_drivers WHERE id=%s FOR UPDATE", (route.driver_id,))
        start = time.monotonic()
        with pytest.raises(GatewayError) as error:
            store.begin(route, operation, deadline=start + 0.2)
        assert error.value.code == "unavailable"
        assert time.monotonic() - start < 1.5
    store.begin(route, operation)


def test_rejected_create_releases_capacity_and_fences_old_claim(store):
    previous = store.acquire(USER, POLICY, uid(), 1)
    task = store.next_task()
    store.submitting(task, uid())
    with pytest.raises(GatewayError):
        store.submitting(task, uid())
    store.failed(task, uncertain=False)
    assert store.get(USER, previous["id"])["state"] == "failed"
    with pytest.raises(GatewayError):
        store.created(task, RECEIPT)
    assert store.acquire(USER, POLICY, uid(), 1)["driver_id"] != task.driver_id


def test_transient_delete_gets_one_retry_claim_and_fences_previous_attempt(store, dsn):
    lease = reserve(store)
    store.release(USER, lease, success=False)
    first = store.next_task()
    store.failed(first)
    assert store.next_task() is None
    with pytest.raises(GatewayError):
        store.deleted(first)
    due(dsn)
    [retry] = [task for task in race(store.next_task, store.next_task) if task]
    assert retry.action == "delete" and retry.receipt == first.receipt and retry.claim != first.claim
    with pytest.raises(GatewayError):
        store.deleted(first)
    store.deleted(retry)
    assert store.acquire(USER, POLICY, uid(), 1)["driver_id"] != first.driver_id


def test_retry_budget_and_operator_request_do_not_release_capacity_without_delete(store, dsn):
    lease = reserve(store)
    store.release(USER, lease, success=False)
    for count in range(5):
        task = store.next_task()
        assert task.action == "delete" and task.receipt == RECEIPT
        store.failed(task)
        assert store.next_task() is None
        if count < 4:
            with psycopg.connect(dsn) as db:
                delay = db.execute(
                    "SELECT extract(epoch FROM claim_until-updated_at) FROM gateway_drivers"
                ).fetchone()[0]
            assert float(delay) == pytest.approx(2 ** (count + 1), abs=0.1)
            due(dsn)
    assert store.snapshot()["drivers"][0]["recovery"] == "retry_delete"
    with pytest.raises(GatewayError):
        store.drain(task.driver_id)
    with pytest.raises(GatewayError):
        store.reconcile(USER, task.driver_id, "retry_delete")
    with pytest.raises(GatewayError):
        store.reconcile(OPERATOR, task.driver_id, "verify_absence", fenced=True, namespace_uid=uid())
    store.reconcile(OPERATOR, task.driver_id, "retry_delete")
    with pytest.raises(GatewayError):
        store.reconcile(OPERATOR, task.driver_id, "retry_delete")
    with pytest.raises(GatewayError):
        store.acquire(USER, POLICY, uid(), 1)
    cleanup = store.next_task()
    assert cleanup.action == "delete" and cleanup.receipt == RECEIPT
    store.deleted(cleanup)
    assert store.snapshot()["counts"]["drivers"] == 0


def test_missing_receipt_requires_fencing_and_successful_original_namespace_inventory(store, dsn):
    driver = store.acquire(USER, POLICY, uid(), 1)["driver_id"]
    task = store.next_task()
    namespace = uid()
    store.submitting(task, namespace)
    store.failed(task)
    assert store.snapshot()["drivers"][0]["recovery"] == "verify_absence"
    for action, identity, fenced in [
        ("retry_delete", None, False),
        ("verify_absence", uid(), True),
        ("verify_absence", namespace, False),
    ]:
        with pytest.raises(GatewayError):
            store.reconcile(OPERATOR, driver, action, namespace_uid=identity, fenced=fenced)
    for passed in (False, True):
        store.reconcile(OPERATOR, driver, "verify_absence", namespace_uid=namespace, fenced=True)
        with pytest.raises(GatewayError):
            store.created(task, RECEIPT)
        verify = store.next_task()
        assert (
            verify.action == "verify_absent" and verify.receipt is None and verify.namespace_uid == namespace
        )
        with pytest.raises(GatewayError):
            store.acquire(USER, POLICY, uid(), 1)
        if passed:
            store.deleted(verify)
        else:
            store.failed(verify)
            assert store.next_task() is None
    with psycopg.connect(dsn) as db:
        assert db.execute("SELECT state,reconciled_by FROM gateway_drivers").fetchone() == (
            "gone",
            OPERATOR.name,
        )
    assert store.acquire(USER, POLICY, uid(), 1)["driver_id"] != driver
