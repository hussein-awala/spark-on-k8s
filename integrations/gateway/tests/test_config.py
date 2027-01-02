"""Deployment settings, role separation and credential reloads."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from spark_on_k8s_gateway.config import Identities, load_settings
from spark_on_k8s_gateway.contracts import GatewayError, Principal


def _entry(name="analytics", token="A", *, seconds=60, **grant):
    expires = datetime.now(UTC) + timedelta(seconds=seconds)
    return {"name": name, "token": token * 32, "expires_at": expires.isoformat(), **grant}


def _write(path, *entries):
    path.write_text(json.dumps({"identities": entries}))


def test_refresh_changes_credential_without_changing_grant(tmp_path):
    path = tmp_path / "principals"
    user = _entry(profile="daily")
    other = _entry(token="B", profile="daily")
    _write(path, user, _entry("ops", "C", operator=True))
    authorize = Identities(str(path), {"daily": object()})
    principal = Principal("analytics", "daily")
    assert authorize("Bearer " + user["token"]) == principal
    assert authorize("Bearer " + "C" * 32).operator
    _write(path, other, _entry("expired", "D", seconds=-5, profile="daily"))
    assert authorize("Bearer " + other["token"]) == principal
    for invalid in ("A", "C", "D"):
        with pytest.raises(GatewayError) as exc:
            authorize("Bearer " + invalid * 32)
        assert exc.value.code == "unauthenticated"
    path.write_text("invalid")
    with pytest.raises(GatewayError) as exc:
        authorize("Bearer " + other["token"])
    assert exc.value.code == "unavailable"
    assert other["token"] not in str(exc.value)


@pytest.mark.parametrize(
    "extra",
    [
        _entry(profile="daily"),
        _entry("ops", "B", operator=True, profile="daily"),
        _entry(token="B", operator=True),
        _entry("guest", "B"),
        _entry("guest", "B", profile="absent"),
        {**_entry("guest", "B", profile="daily"), "token": "short"},
        {**_entry("guest", "B", profile="daily"), "expires_at": "2027-01-02T00:00:00"},
    ],
)
def test_inconsistent_or_invalid_grant_cannot_start(tmp_path, extra):
    path = tmp_path / "identities"
    _write(path, _entry(profile="daily"), extra)
    with pytest.raises(ValueError):
        Identities(str(path), {"daily": object()})


def test_validate_policy_prior_to_creating_compute(tmp_path):
    compute = {
        "namespace": "spark",
        "image": "example/spark:4.3.0",
        "server_jar": "local:///opt/spark/jars/spark-connect.jar",
        "service_account": "driver",
        "max_runtime": 3600,
    }
    profile = {
        "revision": "v1",
        "max_drivers": 2,
        "max_sessions": 4,
        "lease_seconds": 60,
        "idle_seconds": 30,
        "startup_seconds": 120,
        "compute": compute,
    }
    config = dict.fromkeys(("database_file", "cert_file", "key_file", "identity_file"), "/dev/null")
    config["profiles"] = {"daily": profile}
    path = tmp_path / "config"
    path.write_text(json.dumps(config))
    policy = load_settings(path).policies()["daily"]
    assert policy.name == "daily" and policy.compute == compute
    compute["max_runtime"] = 210
    path.write_text(json.dumps(config))
    with pytest.raises(ValueError, match="lifetime"):
        load_settings(path).policies()
    path.write_text('{"profiles":{},"profiles":{}}')
    with pytest.raises(ValueError, match="Duplicate"):
        load_settings(path)
