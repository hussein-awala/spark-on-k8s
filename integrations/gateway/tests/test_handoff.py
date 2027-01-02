"""Spark Connect 4.3 retained evidence and strict handoff fences."""

from __future__ import annotations

from dataclasses import replace
from unittest.mock import MagicMock, Mock

import psycopg
import pytest
from spark_on_k8s_gateway import handoff
from spark_on_k8s_gateway.contracts import GatewayError
from test_store import (
    APP,
    BACKEND,
    POLICY,
    RECEIPT,
    USER,
    dsn as dsn,
    open_session,
    store as store,
    uid,
)


@pytest.fixture
def history(monkeypatch):
    session, operation = uid(), uid()
    identity = {"userId": "alice", "sessionId": session, "startTimestamp": 100}
    records = {
        "sessions": [{**identity, "finishTimestamp": 300, "totalExecution": 1}],
        "operations": [
            {
                **identity,
                "operationId": operation,
                "state": "CLOSED",
                "finishTimestamp": 200,
                "closeTimestamp": 250,
                "statement": "private SQL",
            }
        ],
    }
    api = Mock()
    monkeypatch.setattr(handoff.activity, "_api", Mock())
    monkeypatch.setattr(handoff.activity, "_verify_running", api)
    monkeypatch.setattr(handoff.activity, "_records", lambda raw, run, kind, deadline: records[kind])
    required = handoff.Evidence(frozenset({("alice", session)}), frozenset({("alice", session, operation)}))
    return records, required, api


def test_probe_user_and_prior_driver_evidence(history):
    _, expected, api = history
    client, handle, deadline = MagicMock(), Mock(), Mock()
    with pytest.raises(RuntimeError, match="readiness identity"):
        handoff.capture_probe(client, handle, deadline, "other")
    assert handoff.capture_probe(client, handle, deadline, "alice") == next(iter(expected.operations))[1:]
    api.reset_mock()
    handoff.verify(client, handle, deadline, expected)
    assert api.call_count == 4  # Check all UIDs before and after each of two samples.
    deadline.sleep.assert_called_once_with(0.5)


@pytest.mark.parametrize(
    "problem",
    [
        "wrong-operation",
        "wrong-principal",
        "wrong-session",
        "duplicate",
        "unread",
        "unfinished",
        "eviction",
        "truncated",
        "no-probe",
        "extra",
        "missing-count",
        "invalid-identity",
    ],
)
def test_incomplete_or_substituted_evidence_blocks_reuse(history, problem):
    records, expected, _ = history
    operation = records["operations"][0]
    session = records["sessions"][0]
    if problem == "wrong-operation":
        operation["operationId"] = uid()
    elif problem == "wrong-principal":
        session["userId"] = operation["userId"] = "bob"
    elif problem == "wrong-session":
        operation["sessionId"] = session["sessionId"] = uid()
    elif problem == "duplicate":
        records["sessions"].append(session)
    elif problem == "unread":
        operation.update(state="FINISHED", closeTimestamp=0)
    elif problem == "unfinished":
        session.update(finishTimestamp=0)
    elif problem == "eviction":
        session["totalExecution"] += 1
    elif problem == "truncated":
        records["operations"].clear()
    elif problem == "no-probe":
        records["sessions"].clear()
        records["operations"].clear()
    elif problem == "extra":
        records["sessions"].append({**session, "sessionId": uid(), "totalExecution": 0})
    elif problem == "missing-count":
        session.pop("totalExecution")
    elif problem == "invalid-identity":
        operation["operationId"] = None
    deadline = Mock()
    deadline.sleep.side_effect = TimeoutError()
    with pytest.raises((RuntimeError, TimeoutError)) as exc:
        handoff.verify(MagicMock(), Mock(), deadline, expected)
    assert "private SQL" not in str(exc.value)


def test_late_release_requires_two_complete_samples(history):
    records, expected, api = history
    records["sessions"][0]["finishTimestamp"] = 0
    deadline = Mock()
    deadline.sleep.side_effect = lambda _: records["sessions"][0].update(finishTimestamp=310)
    handoff.verify(MagicMock(), Mock(), deadline, expected)
    assert api.call_count == 6


def test_only_execute_ids_survive_session_closure_until_driver_deletion(store, dsn):
    policy = replace(POLICY, strict_handoff=True)
    lease = store.acquire(USER, policy, uid(), 1)
    create = store.next_task()
    store.created(create, RECEIPT)
    session, query = uid(), uid()
    store.record_probe(create, session, query)
    store.ready(create, BACKEND, APP)
    operations = {(handoff.probe_user(create.driver_id), session, query)}
    for index in range(2):
        if index:
            lease = store.acquire(USER, policy, uid(), 1)
        route = open_session(store, lease["id"])
        control, operation, attempt = uid(), uid(), uid()
        store.begin(route, control)
        store.finish(route, control, success=True)
        for _ in range(2):
            store.begin(route, operation, attempt_id=attempt, retain=True)
        store.finish(route, operation, success=True)
        store.end_session(route, success=True)
        store.release(USER, lease["id"], success=True)
        verify = store.next_task()
        operations.add((USER.name, route.session_id, operation))
        evidence = store.expected_handoff(verify)
        assert evidence.operations == operations
        assert evidence.sessions == {(user, sid) for user, sid, _ in operations}
        store.ready(verify, BACKEND, APP)
        with pytest.raises(GatewayError):
            store.expected_handoff(verify)
    store.drain(create.driver_id)
    store.deleted(store.next_task())
    with psycopg.connect(dsn) as db:
        assert db.execute("SELECT COUNT(*) FROM gateway_handoff_operations").fetchone() == (0,)


def test_legacy_driver_with_missing_probe_cannot_pass_strict_verification(store):
    lease = store.acquire(USER, POLICY, uid(), 1)
    create = store.next_task()
    store.created(create, RECEIPT)
    store.ready(create, BACKEND, APP)
    store.release(USER, lease["id"], success=True)
    with pytest.raises(RuntimeError, match="Missing readiness history"):
        store.expected_handoff(store.next_task())
