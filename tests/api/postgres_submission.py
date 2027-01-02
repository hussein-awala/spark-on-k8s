"""Explicit PostgreSQL profile. Run with pytest tests/api/postgres_submission.py."""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event
from uuid import uuid4

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from kubernetes.client.exceptions import ApiException
from spark_on_k8s.api import submission
from spark_on_k8s.api.remote_auth import RemoteAccessMiddleware
from spark_on_k8s.api.submission_ledger import LedgerError, SubmissionLedger, submission_ledger

from .test_remote_submission import TOKEN, job_document, server as server

SUBMIT = "/jobs/v1/submit-keyed"
LOOKUP = "/jobs/v1/lookup"


def headers():
    return {"Idempotency-Key": str(uuid4())}


@pytest.fixture
def ledger(monkeypatch, tmp_path):
    base = os.environ["REMOTE_TEST_DSN"]
    if not base.strip():
        pytest.fail("REMOTE_TEST_DSN must point to a disposable PostgreSQL database")
    import psycopg
    from psycopg import sql

    schema = "remote_" + uuid4().hex
    with psycopg.connect(base, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            dsn = psycopg.conninfo.make_conninfo(base, options=f"-c search_path={schema}")
            path = tmp_path / "database"
            path.write_text(dsn)
            monkeypatch.setenv("SPARK_ON_K8S_SUBMISSION_DATABASE_FILE", str(path))
            monkeypatch.setenv("SPARK_ON_K8S_SUBMISSION_OPERATOR", "analytics")
            submission_ledger.cache_clear()
            store = submission_ledger()
            assert dsn not in repr(store)
            store.migrate()
            store.check()
            yield store
        finally:
            submission_ledger.cache_clear()
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_lost_http_response_restart_and_ten_concurrent_replays(server, ledger, monkeypatch):
    _, api, _, _ = server
    key, job = headers(), job_document()
    job["spec"]["app_arguments"] = ["2026-11-07"]

    def worker():
        app = FastAPI()
        app.add_middleware(RemoteAccessMiddleware)
        app.include_router(submission.router)
        return app

    async def lose_response(scope, receive, send):
        async def drop(message):
            if message["type"] == "http.response.start":
                assert message["status"] == 201
                raise ConnectionResetError
            await send(message)

        await first(scope, receive, drop)

    first = worker()
    auth = {"Authorization": "Bearer " + TOKEN}
    with TestClient(lose_response, headers=auth) as client, pytest.raises(ConnectionResetError):
        client.post(SUBMIT, headers=key, json=job)
    # New worker lifecycle with no shared process-local state. The original Pod
    # may already have been deleted. Access to the cluster is no longer needed.
    submission_ledger.cache_clear()
    submission_ledger().migrate()
    assert submission_ledger() is not ledger
    api.create_namespaced_pod.side_effect = AssertionError("Replayed")
    with (
        TestClient(worker(), headers=auth) as left,
        TestClient(worker(), headers=auth) as right,
        ThreadPoolExecutor(max_workers=10) as pool,
    ):

        def replay(index):
            return (left if index % 2 else right).post(SUBMIT, headers=key, json=job)

        replies = list(pool.map(replay, range(10)))
        lookup = right.post(LOOKUP, headers=key, json=dict(reversed(job.items())))
        assert lookup.status_code == 200 and lookup.headers["cache-control"] == "no-store"
        receipt = lookup.json()["run"]
        assert receipt["driver_uid"] == "driver-uid"
        assert all(r.status_code == 201 and r.json()["run"] == receipt for r in replies)
        assert "2026-11-07" not in lookup.text
        assert receipt["driver_pod"] == api.create_namespaced_pod.call_args.kwargs["body"].metadata.name
        api.create_namespaced_pod.assert_called_once()
        api.create_namespaced_service.assert_called_once()
        changed = job_document()
        denied = job_document()
        denied["spec"]["namespace"] = "denied"
        for route in (LOOKUP, SUBMIT):
            conflict = right.post(route, headers=key, json=changed)
            assert conflict.status_code == 409 and "driver-uid" not in conflict.text
            assert left.post(route, headers=key, json=denied).status_code == 403
        monkeypatch.setattr(submission, "submission_ledger", lambda: replace(ledger, principal="other"))
        for route in (LOOKUP, SUBMIT):
            conflict = right.post(route, headers=key, json=job)
            assert conflict.status_code == 409 and "driver-uid" not in conflict.text


def test_only_first_worker_can_create_while_response_is_uncertain(server, ledger):
    client, api, _, factory = server
    key, job = headers(), job_document()
    assert client.post(LOOKUP, headers=key, json=job).status_code == 404
    factory.assert_not_called()
    creating, resume = Event(), Event()
    create = api.create_namespaced_pod.side_effect

    def wait(**kwargs):
        creating.set()
        assert resume.wait(10)
        return create(**kwargs)

    api.create_namespaced_pod.side_effect = wait
    with ThreadPoolExecutor() as pool:
        first = pool.submit(client.post, SUBMIT, headers=key, json=job)
        try:
            assert creating.wait(5)
            for route in (SUBMIT, LOOKUP):
                response = client.post(route, headers=key, json=job)
                assert response.status_code == 503
                assert response.json()["error"]["code"] == "submission_unconfirmed"
                assert "driver_uid" not in response.json()["attempt"]
        finally:
            resume.set()
        assert first.result().status_code == 201
    api.create_namespaced_pod.assert_called_once()


@pytest.mark.parametrize("failure", ["pod", "service", "save", "reply"])
def test_failed_dispatch_never_reopens_key(server, ledger, monkeypatch, failure):
    client, api, _, _ = server
    key, job = headers(), job_document()
    if failure in ("pod", "service"):
        getattr(api, f"create_namespaced_{failure}").side_effect = ApiException(status=500, reason="private")
    else:
        record = SubmissionLedger.record

        def fail(*args, **kwargs):
            if failure == "reply":
                record(*args, **kwargs)
            raise LedgerError(503, "ledger_unavailable", "Unavailable")

        monkeypatch.setattr(SubmissionLedger, "record", fail)
        monkeypatch.setattr("spark_on_k8s.api.submission_ledger._RECEIPT_SECONDS", 0.25)
    response = client.post(SUBMIT, headers=key, json=job)
    assert response.status_code >= 500 and "private" not in response.text
    for route in (LOOKUP, SUBMIT):
        response = client.post(route, headers=key, json=job)
        if failure == "reply":
            assert response.json()["run"]["driver_uid"] == "driver-uid"
        else:
            assert response.status_code == 503 and "run" not in response.json()
            assert ("driver_uid" in response.json()["attempt"]) == (failure == "service")
    api.create_namespaced_pod.assert_called_once()


def test_database_loss_cannot_fall_back_to_unkeyed_submission(server, ledger):
    import psycopg

    client, api, _, _ = server
    with psycopg.connect(ledger.dsn) as db:
        db.execute("DROP TABLE remote_submission_v1")
    for route in (SUBMIT, LOOKUP):
        response = client.post(route, json=job_document(), headers=headers())
        assert response.status_code == 503
        assert response.json()["error"]["code"] == "ledger_unavailable"
        assert ledger.dsn not in response.text
    api.create_namespaced_pod.assert_not_called()


@pytest.mark.parametrize("accepted", [False, True])
def test_completion_requires_exact_immutable_identity(ledger, accepted):
    from spark_on_k8s.utils.run import RunHandle

    key = str(uuid4())
    plan = RunHandle(namespace="analytics", app_id="first", driver_pod="first-driver")
    assert ledger.resolve(key, "content", plan=plan) is None
    run = replace(plan, driver_uid="uid")
    for invalid in [plan, replace(run, namespace="other"), replace(run, driver_pod="other")]:
        with pytest.raises(LedgerError):
            ledger.record(key, "content", invalid, accepted=True)
    ledger.record(key, "content", run, accepted=accepted)
    # A second confirmation may read an identical receipt but cannot rewrite it.
    with ledger._transaction() as db:
        initial = db.execute("SELECT xmin::text AS version FROM remote_submission_v1").fetchone()
    ledger.persist(key, "content", run, accepted=accepted)
    for store, identity, document, attempt, outcome in (
        (ledger, key, "content", run, not accepted),
        (ledger, key, "content", replace(run, driver_uid="new"), accepted),
        (ledger, key, "content", replace(run, namespace="other"), accepted),
        (ledger, key, "content", replace(run, app_id="other"), accepted),
        (ledger, key, "content", replace(run, driver_pod="other"), accepted),
        (ledger, key, "other", run, accepted),
        (ledger, str(uuid4()), "content", run, accepted),
        (replace(ledger, principal="other"), key, "content", run, accepted),
    ):
        with pytest.raises(LedgerError) as error:
            store.persist(identity, document, attempt, accepted=outcome)
        assert not error.value.retryable
    with ledger._transaction() as db:
        assert db.execute("SELECT xmin::text AS version FROM remote_submission_v1").fetchone() == initial
    if accepted:
        assert ledger.resolve(key, "content") == run
    else:
        with pytest.raises(LedgerError) as error:
            ledger.resolve(key, "content")
        assert error.value.attempt == run.to_dict()


@pytest.mark.parametrize("committed", [False, True], ids=["before_commit", "lost_ack"])
@pytest.mark.parametrize("partial", [False, True], ids=["accepted", "service_failed"])
def test_failed_first_receipt_write_recovers_original_uid(server, ledger, monkeypatch, committed, partial):
    client, api, _, _ = server
    key, job = headers(), job_document()
    if partial:
        api.create_namespaced_service.side_effect = ApiException(status=500, reason="private")
    record = SubmissionLedger.record
    writes = []

    def fail_once(store, **kwargs):
        writes.append(kwargs)
        if len(writes) > 1 or committed:
            record(store, **kwargs)
        if len(writes) == 1:
            raise LedgerError(503, "ledger_unavailable", "Lost database response")

    monkeypatch.setattr(SubmissionLedger, "record", fail_once)
    result = client.post(SUBMIT, headers=key, json=job)
    # A new worker must see the exact driver even if the original HTTP reply was lost.
    submission_ledger.cache_clear()
    assert submission_ledger() is not ledger
    lookup = client.post(LOOKUP, headers=key, json=job)
    replay = client.post(SUBMIT, headers=key, json=job)
    if partial:
        assert result.status_code == 502
        for response in (lookup, replay):
            assert response.status_code == 503 and "run" not in response.json()
            assert response.json()["attempt"]["driver_uid"] == "driver-uid"
    else:
        assert result.status_code == replay.status_code == 201
        assert lookup.status_code == 200 and lookup.json()["run"]["driver_uid"] == "driver-uid"
        assert result.json()["run"] == lookup.json()["run"] == replay.json()["run"]
    assert len(writes) == 2 and writes[0] == writes[1]
    api.create_namespaced_pod.assert_called_once()
    api.create_namespaced_service.assert_called_once()


def test_database_rolls_back_first_write_then_recovers(server, ledger):
    # Sequence values survive rollback. Inject a real serialization failure
    # inside the UPDATE, then let PostgreSQL commit the second transaction.
    with ledger._transaction() as db:
        db.execute("""
            CREATE SEQUENCE writes;
            CREATE FUNCTION interrupt_first() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF nextval('writes') = 1 THEN
                    RAISE serialization_failure;
                END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER interrupt BEFORE UPDATE ON remote_submission_v1
            FOR EACH ROW EXECUTE FUNCTION interrupt_first()
        """)
    client, api, _, _ = server
    key, job = headers(), job_document()
    result = client.post(SUBMIT, headers=key, json=job)
    assert result.status_code == 201 and result.json()["run"]["driver_uid"] == "driver-uid"
    with ledger._transaction() as db:
        assert db.execute("SELECT last_value FROM writes").fetchone()["last_value"] == 2
    api.create_namespaced_pod.assert_called_once()


def test_migration_then_expired_receipt_does_not_change_reservation(ledger):
    import runpy

    from spark_on_k8s.api import submission_ledger as module
    from spark_on_k8s.utils.run import RunHandle

    with ledger._transaction() as db:
        db.execute("DROP TABLE remote_submission_v1")
    runpy.run_path(module.__file__, run_name="__main__")
    key = str(uuid4())
    plan = RunHandle(namespace="analytics", app_id="first", driver_pod="first-driver")
    assert ledger.resolve(key, "content", plan=plan) is None
    with pytest.raises(LedgerError) as expired:
        ledger.record(key, "content", replace(plan, driver_uid="uid"), accepted=True, deadline=0)
    assert not expired.value.retryable
    with pytest.raises(LedgerError) as pending:
        ledger.resolve(key, "content")
    assert pending.value.attempt == plan.to_dict()


def test_invalid_accepted_uid_cannot_be_returned_or_replaced(server, ledger):
    client, api, _, _ = server
    key, job = headers(), job_document()
    assert client.post(SUBMIT, headers=key, json=job).status_code == 201
    with ledger._transaction() as db:
        db.execute("UPDATE remote_submission_v1 SET driver_uid='bad,uid'")
    for route in (LOOKUP, SUBMIT):
        result = client.post(route, headers=key, json=job)
        assert result.status_code == 503
        assert result.json()["error"]["code"] == "ledger_unavailable"
        assert "bad,uid" not in result.text
    api.create_namespaced_pod.assert_called_once()
