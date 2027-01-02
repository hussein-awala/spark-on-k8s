"""Distributed batch worker admission on real PostgreSQL and the installed SDK."""

from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from kubernetes import client as k8s
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.utils.run import RunHandle
from spark_on_k8s_gateway import dispatch
from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.contracts import GatewayError, Principal
from spark_on_k8s_gateway.dispatch import Intent, Scheduler, SchedulerConfig, Series, Worker
from spark_on_k8s_gateway.store import Store
from test_store import POLICY, USER, dsn as dsn, race, store as store, uid

BOB = Principal("bob", "batch")
OPERATOR = Principal("operator", "", True)


def config(**overrides):
    doc = {
        "apiVersion": "spark-on-k8s/v1",
        "kind": "SparkJob",
        "metadata": {"name": "daily"},
        "spec": {"image": "my-spark:1", "app_path": "local:///opt/job.py", "max_runtime": 180},
    }
    return SchedulerConfig.model_validate(
        {
            "max_running": 2,
            "max_per_principal": 1,
            "max_queued": 8,
            "max_queued_per_principal": 5,
            "cpu_millis": 6000,
            "memory_mib": 9500,
            "templates": {
                "daily": {"profile": "batch", "principals": ["alice", "bob"], "job": doc, "revision": "v1"}
            },
            **overrides,
        }
    )


def request(**kwargs):
    return Intent(template="daily", revision="v1", request_id=uuid4(), **kwargs)


@pytest.fixture
def queue(store):
    scheduler = Scheduler(store, config())
    scheduler.configure()
    return scheduler


def due(queue):
    with queue.store._db() as db:
        db.execute("UPDATE scheduler_jobs SET due=clock_timestamp()-interval '1 second'")


def test_sdk_dispatch_http_and_verified_cancel(queue, monkeypatch):
    # Exercise the actual JobSpec + SparkOnK8S submit/status/cancel paths.
    sdk = SparkOnK8S(k8s_client_manager=MagicMock())
    kube = Mock()
    monkeypatch.setattr(k8s, "CoreV1Api", lambda *_: kube)
    driver_id = uid()

    def create(*, namespace, body):
        body.metadata.uid = driver_id
        body.status = k8s.V1PodStatus(phase="Running")
        kube.read_namespaced_pod.return_value = body
        return body

    kube.create_namespaced_pod.side_effect = create
    worker = Worker(queue, lambda: sdk)
    auth = {"authorization": "Bearer user"}
    with TestClient(
        make_app(queue.store, {"batch": POLICY}, lambda _: USER, scheduler=queue), headers=auth
    ) as api:
        intent = request().model_dump(mode="json")
        assert api.get("/v1/templates/daily").json()["cpu_millis"] == 3000
        assert api.post("/v1/jobs", json={**intent, "job": {}}).status_code == 400
        assert api.post("/v1/jobs", json={**intent, "revision": "old"}).status_code == 409
        job = api.post("/v1/jobs", json=intent).json()
        path = f"/v1/jobs/{job['id']}"
        assert api.post("/v1/jobs", json=intent).json() == job
        assert api.post("/v1/jobs", json={**intent, "priority": 2}).status_code == 409
        assert api.get("/v1/jobs").json() == {"jobs": [job]}
        assert worker.step()
        observed = api.get(path).json()
        assert observed["state"] == "running" and observed["driver_uid"] == driver_id
        assert "receipt" not in observed and "image" not in observed
        pod = kube.create_namespaced_pod.call_args.kwargs["body"]
        assert pod.spec.active_deadline_seconds == 180
        assert pod.metadata.labels["spark-on-k8s.io/scheduler-job"] == job["id"]
        assert api.post(path + "/cancel").json()["state"] == "cancelling"
        due(queue)
        assert worker.step()
        assert kube.delete_namespaced_pod.call_args.kwargs["body"].preconditions.uid == driver_id
        assert api.get(path).json()["state"] == "cancelling"
        kube.read_namespaced_pod.side_effect = k8s.ApiException(status=404)
        due(queue)
        assert worker.step()
        assert api.get(path).json()["state"] == "cancelled"
        kube.create_namespaced_pod.assert_called_once()


def test_two_pools_claim_once_unknown_never_replays(queue, dsn):
    intent = request()
    peer = Scheduler(Store(dsn), config())
    try:
        submitted = race(lambda: queue.submit(USER, intent), lambda: peer.submit(USER, intent))
        assert submitted[0] == submitted[1]
        [claim] = [c for c in race(queue.claim, peer.claim) if c]
        second = queue.submit(USER, request())
        due(queue)
        assert peer.claim() is None
        queue.record(claim, "running")
        assert queue.submit(USER, intent)["state"] == "unknown"
        assert peer.unresolved()["jobs"][0]["id"] == claim["id"]
        with pytest.raises(GatewayError):
            peer.reconcile(USER, claim["id"])
        peer.reconcile(OPERATOR, claim["id"])
        assert peer.claim()["id"] == second["id"]
        assert queue.submit(USER, intent)["state"] == "unknown"
    finally:
        peer.store.close()


def test_observation_claim_expiry_and_failed_dependency(queue):
    job = queue.submit(USER, request())
    dep = queue.submit(USER, request(depends_on=[job["id"]]))
    row = queue.claim()
    queue.record(row, "running")
    due(queue)
    stale = queue.observer()
    assert queue.observer() is None
    due(queue)
    current = queue.observer()
    queue.record(stale, "succeeded")
    assert queue.get(USER, row["id"])["state"] == "running"
    queue.record(current, "failed")
    assert queue.claim() is None
    assert queue.get(USER, dep["id"])["state"] == "blocked"


def test_priority_fair_turns_and_limits(store):
    queue = Scheduler(store, config(cpu_millis=3100, max_queued_per_principal=2))
    queue.configure()
    low = queue.submit(USER, request())
    high = queue.submit(USER, request(priority=9))
    with pytest.raises(GatewayError, match="full"):
        queue.submit(USER, request())
    row = queue.claim()
    assert row["id"] == high["id"]
    other = queue.submit(BOB, request())
    assert queue.claim() is None
    queue.record(row, "succeeded")
    row = queue.claim()
    assert row["id"] == other["id"]
    queue.record(row, "succeeded")
    assert queue.claim()["id"] == low["id"]


def test_scheduled_dependencies_and_grant_scope(queue):
    later = datetime.now(UTC) + timedelta(days=1)
    parent = queue.submit(USER, request(run_at=later))
    child = queue.submit(USER, request(depends_on=[parent["id"]]))
    assert queue.claim() is None
    for user in [BOB, Principal("alice", "other")]:
        with pytest.raises(GatewayError):
            queue.get(user, parent["id"], cancel=True)
        with pytest.raises(GatewayError):
            queue.submit(user, request(depends_on=[parent["id"]]))
    with pytest.raises(GatewayError, match="expired"):
        queue.submit(USER, request(expires_at=datetime.now(UTC) - timedelta(days=1)))
    with queue.store._db() as db:
        db.execute("UPDATE scheduler_jobs SET run_at=clock_timestamp()")
    first = queue.claim()
    assert first["id"] == parent["id"]
    queue.record(first, "succeeded")
    assert queue.claim()["id"] == child["id"]


def test_cancel_before_external_send_and_uncertain_submission(queue):
    first = queue.submit(USER, request())
    sdk = Mock(last_submitted_run=None)
    sdk.submit_run.side_effect = TimeoutError
    worker = Worker(queue, lambda: sdk)
    claimed = queue.claim()
    queue.get(USER, first["id"], cancel=True)
    worker._submit(claimed)
    sdk.submit_run.assert_not_called()
    second = queue.submit(USER, request())
    assert worker.step()
    assert queue.get(USER, second["id"])["state"] == "unknown"
    assert not worker.step()
    sdk.submit_run.assert_called_once()


def test_changed_template_removes_admission_and_fences_old_workers(queue):
    current = queue.submit(USER, request())
    update = config()
    update.templates["daily"].job["spec"]["image"] = "another:2"
    with pytest.raises(GatewayError, match="immutable"):
        Scheduler(queue.store, update).configure()
    update.templates["daily"].revision = "v2"
    changed = Scheduler(queue.store, update)
    changed.configure()
    with pytest.raises(GatewayError, match="changed"):
        queue.claim()
    assert changed.claim() is None
    assert changed.get(USER, current["id"])["state"] == "blocked"


@pytest.mark.parametrize(
    "spec",
    [
        {"max_runtime": None},
        {"app_waiter": "wait"},
        {"executor_instances": {"initial": 200}},
        {"executor_pod_template": {"kind": "Pod", "spec": {}}},
    ],
)
def test_unbounded_or_oversized_templates_rejected(spec):
    cfg = config()
    cfg.templates["daily"].job["spec"].update(spec)
    with pytest.raises(ValueError):
        Scheduler(None, cfg)


def test_removed_grant_stops_dispatch(queue):
    job = queue.submit(USER, request())
    client = Mock()
    worker = Worker(queue, client, grant_active=lambda *_: False)
    assert worker.step()
    client.assert_not_called()
    assert queue.get(USER, job["id"])["state"] == "blocked"


def test_rejection_releases_quota_only_without_partial_receipt(queue):
    job = queue.submit(USER, request())
    sdk = Mock(last_submitted_run=None)
    sdk.submit_run.side_effect = k8s.ApiException(status=403)
    worker = Worker(queue, lambda: sdk)
    assert worker.step()
    assert queue.get(USER, job["id"])["state"] == "failed"
    later = queue.submit(USER, request())
    sdk.last_submitted_run = Mock()
    sdk.last_submitted_run.to_dict.return_value = {"driver_uid": "partial"}
    assert worker.step()
    observed = queue.get(USER, later["id"])
    assert observed["state"] == "unknown" and observed["driver_uid"] == "partial"


def test_bounded_serial_schedule_all_or_none(queue):
    request_id = uid()
    window = datetime.now(UTC) + timedelta(days=1)
    payload = {
        "template": "daily",
        "revision": "v1",
        "request_id": request_id,
        "run_at": window.isoformat(),
        "every_seconds": 60,
        "occurrences": 3,
    }
    app = make_app(queue.store, {"batch": POLICY}, lambda _: USER, scheduler=queue)
    with TestClient(app, headers={"authorization": "Bearer user"}) as api:
        path = "/v1/jobs/series"
        assert api.post(path, json={**payload, "occurrences": 17}).status_code == 400
        assert api.post(path, json={**payload, "occurrences": 6}).status_code == 429
        assert queue.recent(USER) == {"jobs": []}
        result = api.post(path, json=payload).raise_for_status().json()
        assert api.post(path, json=payload).json() == result
        assert api.post(path, json={**payload, "occurrences": 4}).status_code == 409
        assert (
            api.post(
                "/v1/jobs", json={"template": "daily", "revision": "v1", "request_id": request_id}
            ).status_code
            == 409
        )
        assert queue.claim() is None
        first, second, third = result["jobs"]
        assert first["expires_at"] == second["run_at"]
        assert second["expires_at"] == third["run_at"]
        assert second["depends_on"] == [first["id"]]
        assert third["depends_on"] == [second["id"]]
        assert len({j["request_id"] for j in result["jobs"]}) == 3
        assert queue.get(USER, first["id"], cancel=True)["state"] == "cancelled"
        assert queue.claim() is None
        assert queue.claim() is None
        replay = api.post(path, json=payload).json()
        assert [j["state"] for j in replay["jobs"]] == ["cancelled", "blocked", "blocked"]


def test_operator_attestation_and_rolling_config(queue):
    current = queue.submit(USER, request())
    queue.record(queue.claim(), "unknown")
    app = make_app(
        queue.store,
        {"batch": POLICY},
        lambda token: OPERATOR if token == "Bearer operator" else USER,
        scheduler=queue,
    )
    operator = {"authorization": "Bearer operator"}
    path = "/v1/operator/jobs"
    proof = {"resources_absent": True, "worker_fenced": True}
    reconcile = f"{path}/{current['id']}/reconcile"
    with TestClient(app, headers={"authorization": "Bearer user"}) as api:
        assert api.get(path + "/unknown").status_code == 403
        assert api.post(reconcile, json=proof).status_code == 403
        assert api.get(path + "/unknown", headers=operator).json()["jobs"][0]["id"] == current["id"]
        assert api.post(reconcile, json={"worker_fenced": True}, headers=operator).status_code == 400
        assert api.post(reconcile, json=proof, headers=operator).status_code == 204
        assert api.get(path + "/unknown", headers=operator).json()["jobs"] == []
        assert api.post(reconcile, json=proof, headers=operator).status_code == 409
        assert api.get("/v1/jobs/" + current["id"]).json()["state"] == "unknown"
        Scheduler(queue.store, config(max_running=3)).configure()
        assert api.get("/v1/templates/daily").status_code == 503
        assert api.post("/v1/jobs", json=request().model_dump(mode="json")).status_code == 503
        assert api.get("/readyz").status_code == 200


def run_handle():
    return RunHandle(namespace="batch", app_id="daily", driver_pod="driver", driver_uid=uid())


@pytest.mark.parametrize("partial", [False, True])
@pytest.mark.parametrize("committed", [False, True])
def test_retry_receipt_only_after_database_outage(queue, monkeypatch, partial, committed):
    job = queue.submit(USER, request())
    run = run_handle()
    sdk = Mock(last_submitted_run=run)
    sdk.submit_run.return_value = run
    if partial:
        sdk.submit_run.side_effect = TimeoutError
    attempts = []
    record = queue.record

    def flaky_record(row, state, **kwargs):
        attempts.append((row["claim"], state, kwargs["receipt"]))
        if len(attempts) == 1:
            if committed:
                record(row, state, **kwargs)
            raise GatewayError("unavailable", "Lost database response")
        record(row, state, **kwargs)

    monkeypatch.setattr(queue, "record", flaky_record)
    assert Worker(queue, lambda: sdk).step()
    sdk.submit_run.assert_called_once()
    assert len(attempts) == 2 and attempts[0] == attempts[1]
    observed = queue.get(USER, job["id"])
    assert observed["state"] == ("unknown" if partial else "running")
    assert observed["driver_uid"] == run.driver_uid
    assert queue.claim() is None


def test_expired_dispatch_cannot_record_before_sweep(queue):
    job = queue.submit(USER, request())
    claim = queue.claim()
    due(queue)
    queue.record(claim, "running", receipt=run_handle().to_dict())
    assert queue.claim() is None
    observed = queue.get(USER, job["id"])
    assert observed["state"] == "unknown" and observed["driver_uid"] is None


def test_temporary_grant_failure_defers_only_this_occurrence(queue):
    intent = Series(
        template="daily",
        revision="v1",
        request_id=uuid4(),
        run_at=datetime.now(UTC) - timedelta(seconds=5),
        every_seconds=3600,
        occurrences=3,
    )
    first, *_ = queue.series(USER, intent)["jobs"]
    sdk = Mock()
    sdk.submit_run.return_value = run_handle()
    grant = Mock(side_effect=[OSError("directory unreadable"), True])
    worker = Worker(queue, lambda: sdk, grant_active=grant)
    assert worker.step()
    sdk.submit_run.assert_not_called()
    delayed = queue.series(USER, intent)["jobs"]
    assert [job["state"] for job in delayed] == ["queued"] * 3
    assert delayed[0]["started_at"] is None and delayed[0]["run_at"] == first["run_at"]
    assert not worker.step()
    other = queue.submit(BOB, request())
    other_claim = queue.claim()
    assert other_claim["id"] == other["id"]
    queue.record(other_claim, "succeeded")
    # Expire the temporary backoff without waiting for wall time.
    due(queue)
    assert worker.step()
    assert grant.call_count == 2
    sdk.submit_run.assert_called_once()
    assert [job["state"] for job in queue.series(USER, intent)["jobs"]] == ["running", "queued", "queued"]


@pytest.mark.parametrize("phase", ["Succeeded", "Failed"])
def test_confirmed_cancellation_overrides_late_terminal_phase(queue, phase):
    job = queue.submit(USER, request())
    child = queue.submit(USER, request(depends_on=[job["id"]]))
    sdk = Mock()
    sdk.submit_run.return_value = run_handle()
    sdk.run_status.side_effect = ["Running", "Running", phase]
    assert Worker(queue, lambda: sdk).step()
    queue.get(USER, job["id"], cancel=True)
    for expected in ("cancelling", "cancelling", "cancelled"):
        due(queue)
        assert Worker(queue, lambda: sdk).step()
        assert queue.get(USER, job["id"])["state"] == expected
    sdk.cancel_run.assert_called_once()
    assert queue.claim() is None
    assert queue.get(USER, child["id"])["state"] == "blocked"


def test_receipt_outage_never_extends_claim_or_relaunches(queue, monkeypatch):
    job = queue.submit(USER, request())
    clock = Mock(now=time.monotonic())
    clock.monotonic.side_effect = lambda: clock.now

    def advance(seconds):
        clock.now += seconds

    clock.sleep.side_effect = advance
    monkeypatch.setattr(dispatch, "time", clock)
    sdk = Mock()

    def submit(**kwargs):
        advance(89.5)
        return run_handle()

    sdk.submit_run.side_effect = submit
    outage = Mock(side_effect=GatewayError("unavailable", "Failed write"))
    monkeypatch.setattr(queue, "record", outage)
    start = clock.now
    worker = Worker(queue, lambda: sdk)
    with pytest.raises(GatewayError, match="claim expired"):
        worker.step()
    assert clock.now - start == pytest.approx(90)
    assert 1 < outage.call_count < 10
    due(queue)
    assert not worker.step()
    sdk.submit_run.assert_called_once()
    assert queue.get(USER, job["id"])["state"] == "unknown"


def test_failed_grant_check_preserves_queue_limit_and_cancellation(store):
    queue = Scheduler(store, config(max_queued=1))
    queue.configure()
    job = queue.submit(USER, request())
    row = queue.claim()
    with pytest.raises(GatewayError, match="Queue is full"):
        queue.submit(BOB, request())
    queue.get(USER, job["id"], cancel=True)
    client = Mock()
    worker = Worker(queue, client, grant_active=Mock(side_effect=OSError))
    worker._submit(row)
    client.assert_not_called()
    assert queue.get(USER, job["id"])["state"] == "cancelled"
    assert queue.submit(BOB, request())["state"] == "queued"


def test_cancel_after_completion_before_delete_preserves_success(queue):
    job = queue.submit(USER, request())
    sdk = Mock()
    sdk.submit_run.return_value = run_handle()
    sdk.run_status.return_value = "Succeeded"
    worker = Worker(queue, lambda: sdk)
    assert worker.step()
    queue.get(USER, job["id"], cancel=True)
    due(queue)
    assert worker.step()
    sdk.cancel_run.assert_not_called()
    assert queue.get(USER, job["id"])["state"] == "succeeded"


def test_operator_queue_is_opt_in_redacted_and_tracks_held_capacity(queue):
    def identity(header):
        return OPERATOR if header == "Bearer op" else USER

    auth = {"authorization": "Bearer op"}
    path = "/v1/operator/queue"
    with TestClient(make_app(queue.store, {"batch": POLICY}, identity), headers=auth) as disabled:
        assert disabled.get(path).status_code == 404
        assert not disabled.get("/v1/overview").json()["scheduler_enabled"]
    with TestClient(make_app(queue.store, {"batch": POLICY}, identity, scheduler=queue), headers=auth) as api:
        assert api.get("/v1/overview").json()["scheduler_enabled"]
        assert api.get(path, headers={"authorization": "Bearer user"}).status_code == 403
        assert api.get(path + "?view=queued").status_code == 400
        first = queue.submit(USER, request())
        claim = queue.claim()
        # A grant check in progress reserves both an admission and a run slot.
        pending = api.get(path).json()
        assert pending["queued"] == pending["active"] == 1
        assert pending["scheduled"] == 0
        queue.record(claim, "unknown", receipt={"app_id": "sensitive", "driver_uid": uid()})
        second = queue.submit(BOB, request())
        queue.record(queue.claim(), "running")
        queue.submit(USER, request(run_at=datetime.now(UTC) + timedelta(days=1)))
        queue.submit(USER, request())
        response = api.get(path)
        assert response.headers["cache-control"] == "no-store"
        info = response.json()
        assert info["max_running"] == 2 and info["max_queued"] == 8
        assert info["active"] == info["unresolved"] == 1
        assert info["held_cpu_millis"] == 6000
        assert info["queued"] == 2 and info["scheduled"] == 1
        assert [j["id"] for j in info["jobs"]] == [first["id"]]
        for hidden in ["alice", "bob", "sensitive", "daily", "batch", first["request_id"], claim["claim"]]:
            assert hidden not in response.text
        active = api.get(path + "?view=active").json()
        assert [j["id"] for j in active["jobs"]] == [second["id"]]
        assert not api.get(path + "?view=active&after=" + second["id"]).json()["jobs"]
        queue.reconcile(OPERATOR, first["id"])
        released = api.get(path).json()
        assert released["held_cpu_millis"] == 3000 and not released["jobs"]
        Scheduler(queue.store, config(max_running=3)).configure()
        assert api.get(path).status_code == 503


def test_unresolved_queue_pages_preserve_global_totals(store):
    scheduler = Scheduler(
        store, config(max_running=60, max_per_principal=60, cpu_millis=200000, memory_mib=300000)
    )
    scheduler.configure()
    ids = []
    for _ in range(51):
        ids.append(scheduler.submit(USER, request())["id"])
        scheduler.record(scheduler.claim(), "unknown")
    first = scheduler.snapshot(unknown=True, after="")
    second = scheduler.snapshot(unknown=True, after=first["next_after"])
    assert first["unresolved"] == second["unresolved"] == 51
    assert len(first["jobs"]) == 50 and second["next_after"] is None
    assert [job["id"] for job in first["jobs"] + second["jobs"]] == sorted(ids)
