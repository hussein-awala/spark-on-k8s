from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from kubernetes.client.exceptions import ApiException
from kubernetes_asyncio import client as k8s
from spark_on_k8s.api import audit, connect_ui, remote_auth
from spark_on_k8s.api.configuration import APIConfiguration
from spark_on_k8s.api.main import app
from spark_on_k8s.api.submission_policy import SubmissionPolicy, SubmissionSettings
from spark_on_k8s.connect_server import ConnectServerHandle, ConnectServerOwnershipError

BASE = "/webserver/api/connect"
LIST = BASE + "?namespace=analytics"
SERVER = BASE + "/analytics/shared"
STATUS = SERVER + "/status"
TOKEN = "test-operator"
RECEIPT = {
    "schema_version": 1,
    "server": {
        "run": {
            "namespace": "analytics",
            "app_id": "shared",
            "driver_pod": "shared-driver",
            "driver_uid": "original",
        },
        "port": 15002,
        "service_name": "shared-connect",
        "service_uid": "connect-service",
        "driver_service_uid": "driver-service",
    },
}
HANDLE = ConnectServerHandle.from_dict(RECEIPT["server"])


@pytest.fixture
def console(monkeypatch):
    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_CONNECT_ENABLED", True)
    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_WEBSERVER_APPS_DELETE_BUTTON", True)
    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_NAMESPACES", "analytics,read-only")
    settings = SubmissionSettings(
        enabled=True, token=TOKEN.encode(), policy=SubmissionPolicy({"analytics": ["spark"]}, [], {}, {})
    )
    for module in (connect_ui, remote_auth):
        monkeypatch.setattr(module, "get_submission_settings", lambda: settings)
    acquire = AsyncMock()
    api = AsyncMock()
    api.list_namespaced_pod.return_value = k8s.V1PodList(items=[], metadata=k8s.V1ListMeta())
    monkeypatch.setattr(connect_ui.KubernetesClientSingleton, "client", acquire)
    monkeypatch.setattr(connect_ui.k8s, "CoreV1Api", Mock(return_value=api))
    sdk = Mock()
    monkeypatch.setattr(connect_ui, "SparkOnK8S", Mock(return_value=sdk))
    sdk.connect_server_status.return_value = {"status": "running", "missing": []}
    sdk.delete_connect_server.return_value = {"status": "deletion_requested"}
    activity = Mock(return_value={"active_sessions": 2, "active_operations": 0, "private": "omitted"})
    monkeypatch.setattr(connect_ui, "connect_server_activity", activity)
    client = TestClient(
        app,
        headers={
            "Authorization": "Bearer " + TOKEN,
            "X-Spark-Driver-Uid": "original",
            "X-Spark-Confirm-Delete": "shared",
        },
    )
    return client, api, sdk, activity


def test_discovery_uses_one_bounded_page_without_per_server_lookups(console):
    client, api, sdk, activity = console
    now = datetime.now(UTC)
    pod = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name="shared-driver",
            uid="original",
            labels={"spark-app-id": "shared"},
            annotations={"sensitive": "private"},
            creation_timestamp=now - timedelta(hours=2),
        ),
        spec=k8s.V1PodSpec(containers=[], active_deadline_seconds=3600),
        status=k8s.V1PodStatus(phase="Running", start_time=now - timedelta(seconds=30)),
    )
    api.list_namespaced_pod.return_value = k8s.V1PodList(
        items=[pod], metadata=k8s.V1ListMeta(_continue="next")
    )
    response = client.get(LIST + "&continue_from=cursor")
    assert response.status_code == 200 and response.headers["cache-control"] == "no-store"
    assert "private" not in response.text
    data = response.json()
    assert data["allow_delete"] and data["next_cursor"] == "next"
    row = data["items"][0]
    assert row["driver_uid"] == "original" and row["age_seconds"] >= 7200
    assert row["max_runtime"] == 3600 and 3500 < row["remaining_seconds"] <= 3570
    api.list_namespaced_pod.assert_awaited_once_with(
        namespace="analytics",
        label_selector="spark-role=driver,spark-on-k8s.io/connect-server=true",
        limit=50,
        _continue="cursor",
        _request_timeout=10,
    )
    assert sdk.mock_calls == []
    activity.assert_not_called()


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (k8s.ApiException(status=400), 400),
        (k8s.ApiException(status=403), 403),
        (RuntimeError("private"), 502),
    ],
)
def test_listing_does_not_treat_errors_as_empty(console, error, expected):
    client, api, *_ = console
    api.list_namespaced_pod.side_effect = error
    response = client.get(LIST + "&continue_from=cursor")
    assert response.status_code == expected
    assert "private" not in response.text


@pytest.mark.parametrize("disabled", [True, False])
def test_disabled_and_out_of_scope_refused_before_any_access(console, monkeypatch, disabled):
    client, api, sdk, activity = console
    if disabled:
        monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_CONNECT_ENABLED", False)
    else:
        monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_NAMESPACES", "other")
    for method, path in (("GET", LIST), ("POST", STATUS), ("DELETE", SERVER)):
        assert client.request(method, path, json=RECEIPT).status_code == (404 if disabled else 403)
    assert not api.mock_calls and not sdk.mock_calls and not activity.mock_calls


@pytest.mark.parametrize("gate", ["disabled", "anonymous", "policy", "confirmation", "button", "middleware"])
def test_writes_require_all_permission_gates(console, monkeypatch, gate):
    client, _, sdk, _ = console
    if gate in {"disabled", "middleware"}:
        monkeypatch.setattr(remote_auth, "get_submission_settings", SubmissionSettings)
        if gate == "disabled":
            monkeypatch.setattr(connect_ui, "get_submission_settings", SubmissionSettings)
    elif gate == "anonymous":
        del client.headers["authorization"]
    elif gate == "confirmation":
        client.headers["X-Spark-Confirm-Delete"] = "other"
    elif gate == "button":
        monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_WEBSERVER_APPS_DELETE_BUTTON", False)
    namespace = "read-only" if gate == "policy" else "analytics"
    if gate not in {"confirmation", "anonymous"}:
        assert client.get(BASE + "?namespace=" + namespace).json()["allow_delete"] is False
    response = client.request("DELETE", f"{BASE}/{namespace}/shared", json=RECEIPT)
    assert response.status_code == (401 if gate == "anonymous" else 403)
    sdk.delete_connect_server.assert_not_called()


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        ({"content": "invalid"}, 415),
        ({"json": {"schema_version": True, "server": {}}}, 400),
        ({"json": {**RECEIPT, "endpoint": "untrusted"}}, 400),
        ({"json": {"schema_version": 1, "server": {}}}, 400),
        ({"json": RECEIPT, "headers": {"X-Spark-Driver-Uid": "other"}}, 409),
        ({"content": b"x" * 65537, "headers": {"content-type": "application/json"}}, 413),
        ({"content": b'{"server":0,"server":1}', "headers": {"content-type": "application/json"}}, 400),
    ],
)
def test_rejects_bad_receipts_before_mutation(console, body, expected):
    client, _, sdk, _ = console
    response = client.request("DELETE", SERVER, **body)
    assert response.status_code == expected
    sdk.delete_connect_server.assert_not_called()


def test_upload_timeout(console, monkeypatch):
    client, _, sdk, _ = console
    monkeypatch.setattr(connect_ui.Request, "stream", Mock(side_effect=TimeoutError))
    assert client.post(STATUS, json=RECEIPT).status_code == 408
    assert not sdk.mock_calls


def test_details_verify_receipt_before_collecting_only_aggregate_counts(console):
    client, _, sdk, activity = console
    response = client.post(STATUS, json=RECEIPT)
    assert response.json()["activity"] == {"active_sessions": 2, "active_operations": 0}
    assert response.headers["cache-control"] == "no-store"
    sdk.connect_server_status.assert_called_once_with(HANDLE)
    activity.assert_called_once_with(sdk, HANDLE, timeout=5)
    activity.side_effect = ApiException(status=403)
    assert client.post(STATUS, json=RECEIPT).json()["activity"] is None
    sdk.connect_server_status.return_value = {"status": "missing", "missing": ["driver"]}
    assert client.post(STATUS, json=RECEIPT).json()["activity"] is None
    assert activity.call_count == 2


def test_deletion_uses_sdk_preconditions_and_records_ambiguous_failures(console):
    client, _, sdk, _ = console
    response = client.request("DELETE", SERVER, json=RECEIPT)
    assert response.json() == {"status": "deletion_requested"}
    sdk.delete_connect_server.assert_called_once_with(HANDLE)
    sdk.delete_connect_server.side_effect = ApiException(status=409, reason="private")
    failure = client.request("DELETE", SERVER, json=RECEIPT)
    assert failure.status_code == 502 and "partial" in failure.text and "private" not in failure.text
    assert audit._events["connect.delete", "succeeded", "ok"] == 1
    assert audit._events["connect.delete", "unknown", "upstream_unavailable"] == 1


def test_stale_identity_and_read_failures_never_imply_absence(console):
    client, _, sdk, activity = console
    sdk.delete_connect_server.side_effect = ConnectServerOwnershipError("private")
    assert client.request("DELETE", SERVER, json=RECEIPT).status_code == 409
    sdk.connect_server_status.side_effect = RuntimeError("private")
    failure = client.post(STATUS, json=RECEIPT)
    assert failure.status_code == 502 and "private" not in failure.text
    activity.assert_not_called()
    sdk.connect_server_status.side_effect = None
    activity.side_effect = ConnectServerOwnershipError("private")
    assert client.post(STATUS, json=RECEIPT).status_code == 409
