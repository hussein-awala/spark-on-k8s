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


def test_completion_requires_exact_immutable_identity(ledger):
    from spark_on_k8s.utils.run import RunHandle

    key = str(uuid4())
    plan = RunHandle(namespace="analytics", app_id="first", driver_pod="first-driver")
    assert ledger.resolve(key, "content", plan=plan) is None
    run = replace(plan, driver_uid="uid")
    for invalid in [plan, replace(run, namespace="other"), replace(run, driver_pod="other")]:
        with pytest.raises(LedgerError):
            ledger.record(key, "content", invalid, accepted=True)
    ledger.record(key, "content", run, accepted=True)
    with pytest.raises(LedgerError):
        ledger.record(key, "content", replace(run, driver_uid="new"), accepted=True)
    assert ledger.resolve(key, "content") == run
