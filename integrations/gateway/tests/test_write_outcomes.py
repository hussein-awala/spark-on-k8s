"""Write identity, observation freshness and conservative publication for leased Spark drivers."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from spark_on_k8s_gateway.write_outcomes import SinkCheck, WriteAttempt, read_outcome, verify_write


def key():
    return str(uuid4())


@pytest.fixture
def attempt():
    return WriteAttempt(
        lease_id=key(),
        request_id=key(),
        driver_id=key(),
        driver_uid=key(),
        app_id="spark-123",
        principal="billing",
        profile="batch",
        dbt_invocation_id=key(),
        model="model.billing.orders",
        input_snapshot="a" * 64,
        destination="finance.orders",
        marker=key(),
    )


@pytest.fixture
def run(attempt):
    now = datetime.now(UTC)
    return {
        "lease": {
            "id": attempt.lease_id,
            "request_id": attempt.request_id,
            "driver_id": attempt.driver_id,
            "driver_uid": attempt.driver_uid,
            "app_id": attempt.app_id,
            "principal": attempt.principal,
            "profile": attempt.profile,
            "state": "released",
            "created_at": (now - timedelta(seconds=30)).isoformat(),
            "ended_at": (now - timedelta(seconds=1)).isoformat(),
        }
    }


def observe(attempt, **updates):
    values = {
        "attempt": attempt,
        "checked_at": datetime.now(UTC),
        "marker_rows": 1,
        "matching_rows": 1,
        "settled": True,
    }
    return SinkCheck(**{**values, **updates})


def test_valid_output_while_driver_is_alive(attempt, run):
    report = verify_write(attempt, run, observe(attempt))
    assert report.publication_allowed and not report.retry_allowed
    assert read_outcome(attempt, run, report.model_dump_json()) == report


def test_lost_reply_is_never_permission_to_replay(attempt, run):
    run["lease"]["state"] = "failed"
    for check, status in [(None, "unknown"), (observe(attempt), "committed")]:
        result = verify_write(attempt, run, check)
        assert result.status == status
        assert not result.retry_allowed and not result.publication_allowed


@pytest.mark.parametrize(
    ("total", "matches", "settled", "status"),
    [
        (0, 0, False, "unknown"),
        (1, 1, False, "unknown"),
        (2, 1, True, "unknown"),
        (1, 0, True, "unknown"),
        (0, 0, True, "absent"),
    ],
)
def test_incomplete_duplicate_or_missing_marker(attempt, run, total, matches, settled, status):
    observed = observe(attempt, marker_rows=total, matching_rows=matches, settled=settled)
    result = verify_write(attempt, run, observed)
    assert result.status == status
    assert not result.retry_allowed and not result.publication_allowed


@pytest.mark.parametrize(
    "field", ["id", "request_id", "driver_id", "driver_uid", "app_id", "principal", "profile"]
)
def test_wrong_run_identity_rejected(attempt, run, field):
    run["lease"][field] = key()
    with pytest.raises(ValueError):
        verify_write(attempt, run, observe(attempt))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("dbt_invocation_id", key()),
        ("lease_id", key()),
        ("marker", key()),
        ("destination", "finance.other"),
        ("model", "model.billing.closed"),
        ("input_snapshot", "b" * 64),
    ],
)
def test_previous_success_cannot_prove_another_write_on_same_driver(attempt, run, field, value):
    previous = attempt.model_copy(update={field: value})
    with pytest.raises(ValueError, match="different attempt"):
        verify_write(attempt, run, observe(previous))


@pytest.mark.parametrize("seconds", [-360, -5, 1])
def test_stale_future_or_pre_release_check(attempt, run, seconds):
    when = datetime.now(UTC) + timedelta(seconds=seconds)
    if seconds == -360:
        run["lease"].update(
            created_at=(when - timedelta(minutes=2)).isoformat(),
            ended_at=(when - timedelta(minutes=1)).isoformat(),
        )
    with pytest.raises(ValueError):
        verify_write(attempt, run, observe(attempt, checked_at=when))


def test_untrusted_fields_inconsistent_counts_or_changed_conclusion(attempt, run):
    with pytest.raises(ValueError):
        observe(attempt, sql="sensitive")
    with pytest.raises(ValueError):
        observe(attempt, matching_rows=True)
    with pytest.raises(ValueError):
        verify_write(attempt, run, observe(attempt, matching_rows=2))
    report = verify_write(attempt, run, None).model_dump(mode="json")
    report["status"] = "committed"
    with pytest.raises(ValueError):
        read_outcome(attempt, run, json.dumps(report))
    run["lease"]["state"] = "ready"
    with pytest.raises(ValueError):
        verify_write(attempt, run, observe(attempt))


def test_unvalidated_python_object_cannot_authorize_publication(attempt, run):
    bogus = observe(attempt).model_copy(update={"settled": "false"})
    with pytest.raises(ValueError):
        verify_write(attempt, run, bogus)


def test_wrong_lease_state_rejected_when_reloading(attempt, run):
    saved = verify_write(attempt, run, observe(attempt)).model_dump_json()
    run["lease"]["state"] = "expired"
    with pytest.raises(ValueError):
        read_outcome(attempt, run, saved)
