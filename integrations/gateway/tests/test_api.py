"""Management data, identity boundaries and HTTP failure semantics."""

from __future__ import annotations

from unittest.mock import Mock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.contracts import GatewayError, Policy, Principal

USER = Principal("analytics", "small")
OPERATOR = Principal("on-call", "", operator=True)
POLICY = Policy("small", "v1", 2, 4, 60, 120, 90, {})
CLIENT_AUTH = {"Authorization": "Bearer client"}
OPERATOR_AUTH = {"Authorization": "Bearer operator"}
NOW = "2027-01-02T03:04:05Z"
LEASE = {
    "id": str(uuid4()),
    "request_id": str(uuid4()),
    "driver_id": str(uuid4()),
    "state": "starting",
    "app_id": None,
    "expires_at": NOW,
    "slots": 2,
}
REQUEST = {"request_id": LEASE["request_id"], "slots": 2}
PATH = f"/v1/leases/{LEASE['id']}"
DRAIN = f"/v1/drivers/{LEASE['driver_id']}/drain"


@pytest.fixture
def store():
    registry = Mock()
    private = dict(LEASE, endpoint="private-backend", principal=USER.name, profile=USER.profile)
    registry.acquire.return_value = private
    registry.get.return_value = registry.renew.return_value = dict(private, state="ready", app_id="spark-id")
    registry.release.return_value = dict(private, state="released")
    registry.snapshot.return_value = {
        "drivers": [
            {
                "id": LEASE["driver_id"],
                "profile": USER.profile,
                "principal": USER.name,
                "state": "creating",
                "app_id": None,
                "created_at": NOW,
                "updated_at": NOW,
                "draining": False,
                "driver_uid": None,
                "receipt": {"driver": "private-receipt"},
            }
        ],
        "leases": [dict(private, driver_uid=None, created_at=NOW, ended_at=None)],
        "sessions": [{"id": str(uuid4()), "lease_id": LEASE["id"], "state": "closed", "created_at": NOW}],
        "counts": {"drivers": 8, "leases": 6, "sessions": 3},
    }
    return registry


@pytest.fixture
def client(store):
    def authenticate(header):
        if header == "Bearer client":
            return USER
        if header == "Bearer operator":
            return OPERATOR
        if header == "Bearer retired":
            return Principal("analytics", "removed-profile")
        raise GatewayError("unauthenticated", "Invalid token.")

    with TestClient(make_app(store, {"small": POLICY}, authenticate)) as client:
        yield client


def test_readiness_uses_database_but_liveness_does_not(client, store):
    store.ping.side_effect = RuntimeError("private DSN")
    assert client.get("/healthz").status_code == 200
    store.ping.assert_not_called()
    response = client.get("/readyz")
    assert response.status_code == 503
    assert "private" not in response.text
    store.ping.side_effect = None
    assert client.get("/readyz").status_code == 200


@pytest.mark.parametrize("success", [True, False])
def test_lease_lifecycle_preserves_owner_and_run_outcome(client, store, success):
    response = client.post("/v1/leases", headers=CLIENT_AUTH, json=REQUEST)
    assert response.status_code == 200
    assert response.json() == LEASE
    assert response.headers["cache-control"] == "no-store"
    store.acquire.assert_called_once_with(USER, POLICY, REQUEST["request_id"], 2)

    status = client.get(PATH, headers=CLIENT_AUTH)
    assert status.json()["state"] == "ready" and status.json()["app_id"] == "spark-id"
    assert set(status.json()) == set(LEASE)
    store.get.assert_called_once_with(USER, LEASE["id"])

    renewal = client.post(PATH + "/renew", headers=CLIENT_AUTH)
    assert renewal.json() == status.json()
    store.renew.assert_called_once_with(USER, LEASE["id"])

    release = client.post(PATH + "/release", headers=CLIENT_AUTH, json={"success": success})
    assert release.json()["state"] == "released"
    store.release.assert_called_once_with(USER, LEASE["id"], success=success)


@pytest.mark.parametrize(
    "headers",
    [{}, {"Authorization": "Bearer revoked"}, [("Authorization", "Bearer client")] * 2],
)
def test_requires_exactly_one_valid_token_on_every_call(client, store, headers):
    assert client.get(PATH, headers=CLIENT_AUTH).status_code == 200
    response = client.post(PATH + "/renew?token=client", headers=headers)
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"
    assert "revoked" not in response.text
    store.renew.assert_not_called()


def test_workload_and_operator_rights_are_disjoint(client, store):
    for headers in [OPERATOR_AUTH, {"Authorization": "Bearer retired"}]:
        assert client.post("/v1/leases", headers=headers, json=REQUEST).status_code == 403
        assert client.get(PATH, headers=headers).status_code == 403
        assert client.post(PATH + "/renew", headers=headers).status_code == 403
        assert client.post(PATH + "/release", headers=headers, json={"success": True}).status_code == 403
    assert client.get("/v1/runs/" + LEASE["id"], headers=CLIENT_AUTH).status_code == 403
    assert client.get("/v1/overview", headers=CLIENT_AUTH).status_code == 403
    assert client.get("/metrics", headers=CLIENT_AUTH).status_code == 403
    assert client.post(DRAIN, headers=CLIENT_AUTH).status_code == 403
    assert not store.mock_calls


@pytest.mark.parametrize(
    "data",
    [
        {},
        dict(REQUEST, slots=0),
        dict(REQUEST, slots=5),
        dict(REQUEST, slots=True),
        dict(REQUEST, slots="1"),
        dict(REQUEST, profile="secret-profile"),
        dict(REQUEST, request_id="secret"),
        dict(REQUEST, request_id="secret" * 2048),
    ],
)
def test_invalid_reservations_cannot_reach_the_store_or_echo_inputs(client, store, data):
    response = client.post("/v1/leases", headers=CLIENT_AUTH, json=data)
    assert response.status_code == 400
    assert "secret" not in response.text
    store.acquire.assert_not_called()


def test_release_requires_explicit_boolean_and_valid_lease(client, store):
    for body in [{}, {"success": "false"}, {"success": 1}, {"success": True, "extra": 1}]:
        assert client.post(PATH + "/release", headers=CLIENT_AUTH, json=body).status_code == 400
    assert client.post(PATH + "/release", headers=CLIENT_AUTH, content="{}").status_code == 400
    ambiguous = client.post(
        PATH + "/release",
        headers={**CLIENT_AUTH, "Content-Type": "application/json"},
        content='{"success": false, "success": true}',
    )
    assert ambiguous.status_code == 400
    response = client.post("/v1/leases/private/release", headers=CLIENT_AUTH, json={"success": True})
    assert response.status_code == 400 and "private" not in response.text
    store.release.assert_not_called()


@pytest.mark.parametrize(
    "code,status", [("forbidden", 403), ("conflict", 409), ("lost", 410), ("busy", 429), ("deadline", 504)]
)
def test_registry_errors_are_not_retried(client, store, code, status):
    store.acquire.side_effect = GatewayError(code, "Declined.")
    response = client.post("/v1/leases", headers=CLIENT_AUTH, json=REQUEST)
    assert response.status_code == status and response.json() == {"detail": "Declined."}
    assert ("retry-after" in response.headers) == (status == 429)
    store.acquire.assert_called_once()


def test_overview_redacts_private_fields_and_drain_targets_one_driver(client, store):
    response = client.get("/v1/overview", headers=OPERATOR_AUTH)
    assert response.status_code == 200 and "private" not in response.text
    store.snapshot.assert_called_once_with(limit=100, policies={"small": POLICY})
    overview = response.json()
    assert overview["leases"][0]["id"] == overview["sessions"][0]["lease_id"]
    assert overview["drivers"][0]["id"] == overview["leases"][0]["driver_id"]
    assert overview["leases"][0]["principal"] == USER.name
    assert overview["counts"]["drivers"] == 8
    drain = client.post(DRAIN, headers=OPERATOR_AUTH)
    assert drain.status_code == 204 and not drain.content
    store.drain.assert_called_once_with(LEASE["driver_id"])


def test_metrics_only_include_aggregate_counts(client, store):
    response = client.get("/metrics", headers=OPERATOR_AUTH)
    assert response.status_code == 200
    store.snapshot.assert_called_once_with(limit=1, policies={"small": POLICY})
    assert "spark_gateway_drivers 8" in response.text
    assert "spark_gateway_leases 6" in response.text
    assert "spark_gateway_sessions 3" in response.text
    assert "private" not in response.text and USER.name not in response.text


def test_operator_run_lookup_redacts_details_and_validates_cursor(client, store):
    snapshot = store.snapshot.return_value
    cursor = str(uuid4())
    path = "/v1/runs/" + LEASE["id"]
    store.run.return_value = {
        "lease": snapshot["leases"][0],
        "sessions": snapshot["sessions"],
        "next_after": None,
    }
    response = client.get(path, params={"after": cursor}, headers=OPERATOR_AUTH)
    assert response.status_code == 200 and "private" not in response.text
    assert response.json()["lease"]["id"] == LEASE["id"]
    assert client.get(path, params={"after": "invalid"}, headers=OPERATOR_AUTH).status_code == 400
    store.run.assert_called_once_with(LEASE["id"], cursor)


def test_reconcile_requires_operator_and_never_promises_deletion(client, store):
    path = f"/v1/drivers/{LEASE['driver_id']}/reconcile"
    retry = {"action": "retry_delete"}
    assert client.post(path, headers=CLIENT_AUTH, json=retry).status_code == 403
    assert client.post(path, headers=OPERATOR_AUTH, json={"action": "force"}).status_code == 400
    assert client.post(path, headers=OPERATOR_AUTH, json={**retry, "fenced": "true"}).status_code == 400
    store.reconcile.assert_not_called()
    assert client.post(path, headers=OPERATOR_AUTH, json=retry).status_code == 202
    store.reconcile.assert_called_once_with(
        OPERATOR, LEASE["driver_id"], "retry_delete", namespace_uid=None, fenced=False
    )
    namespace = str(uuid4())
    verify = {"action": "verify_absence", "namespace_uid": namespace, "fenced": True}
    assert client.post(path, headers=OPERATOR_AUTH, json=verify).status_code == 202
    store.reconcile.assert_called_with(
        OPERATOR, LEASE["driver_id"], "verify_absence", namespace_uid=namespace, fenced=True
    )
    store.reconcile.side_effect = GatewayError("conflict", "Requires verification.")
    assert client.post(path, headers=OPERATOR_AUTH, json=retry).status_code == 409
