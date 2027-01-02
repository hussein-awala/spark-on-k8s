"""Driver ownership, readiness and failure cases with a real SDK receipt."""

from __future__ import annotations

from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, create_autospec

import grpc
import pytest
from kubernetes import client as k8s
from spark_on_k8s.connect_server import ConnectServerCreateError, ConnectServerHandle
from spark_on_k8s.utils.run import RunHandle, WaitDeadline
from spark_on_k8s_gateway import controller
from spark_on_k8s_gateway.contracts import GatewayError, Policy, Task
from spark_on_k8s_gateway.controller import Controller, KubernetesBackend, server_config

DRIVER = "baffcafe-befe-40b0-abcd-000000000001"
POLICY = Policy(
    "ci",
    "v1",
    2,
    4,
    60,
    120,
    180,
    {
        "namespace": "compute",
        "image": "spark:4.3.0",
        "server_jar": "local:///opt/spark/jars/spark-connect_2.13-4.3.0.jar",
        "service_account": "spark",
        "driver_resources": {"cpu": 2},
        "executor_instances": {"initial": 1},
        "max_runtime": 3600,
    },
)
HANDLE = ConnectServerHandle(
    run=RunHandle(namespace="compute", app_id="spark-abc", driver_pod="spark-abc-driver", driver_uid="pod"),
    service_name="spark-abc-connect",
    service_uid="grpc-service",
    driver_service_uid="driver-service",
    port=15002,
)
RECEIPT = {"namespace_uid": "namespace", "server": HANDLE.to_dict()}
IDLE = {
    "active_sessions": 0,
    "active_operations": 0,
    "retained_sessions": 2,
    "retained_operations": 3,
    "last_activity_ms": 10,
}


def task(action, **changes):
    receipt = None if action == "create" else RECEIPT
    return replace(Task(DRIVER, action, "ci", "v1", receipt, "claim"), **changes)


def page(items=(), cursor=None):
    return SimpleNamespace(items=items, metadata=k8s.V1ListMeta(_continue=cursor))


@pytest.fixture
def cluster(monkeypatch):
    core = Mock()
    core.read_namespace.return_value.metadata = k8s.V1ObjectMeta(uid="namespace")
    core.read_namespaced_pod.return_value = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(uid="pod"),
        status=k8s.V1PodStatus(pod_ips=[k8s.V1PodIP(ip="10.0.0.5")]),
    )
    for kind in ("pod", "config_map", "service"):
        getattr(core, f"list_namespaced_{kind}").return_value = page()
    discovery = Mock()
    endpoint = k8s.V1Endpoint(
        addresses=["10.0.0.5"],
        conditions=k8s.V1EndpointConditions(ready=True),
        target_ref=k8s.V1ObjectReference(kind="Pod", uid="pod", name="spark-abc-driver", namespace="compute"),
    )
    owner = k8s.V1OwnerReference(
        kind="Service", name=HANDLE.service_name, uid="grpc-service", api_version="v1"
    )
    route = k8s.V1EndpointSlice(
        metadata=k8s.V1ObjectMeta(owner_references=[owner]),
        address_type="IPv4",
        endpoints=[endpoint],
        ports=[k8s.DiscoveryV1EndpointPort(port=15002)],
    )
    discovery.list_namespaced_endpoint_slice.return_value = page([route])
    monkeypatch.setattr(k8s, "DiscoveryV1Api", lambda raw: discovery)
    monkeypatch.setattr(k8s, "CoreV1Api", lambda raw: core)
    monkeypatch.setattr(WaitDeadline, "sleep", Mock())
    activity = Mock(return_value=IDLE)
    monkeypatch.setattr(controller, "connect_server_activity", activity)
    handshake = Mock()
    monkeypatch.setattr(grpc, "insecure_channel", MagicMock())
    monkeypatch.setattr(grpc, "channel_ready_future", Mock(return_value=handshake))
    probe = create_autospec(controller.ConnectProfile.probe)
    monkeypatch.setattr(controller.ConnectProfile, "probe", probe)
    client = MagicMock()
    client.create_connect_server.return_value = HANDLE
    client.connect_server_status.return_value = {"status": "running", "remaining_seconds": 3000}
    backend = KubernetesBackend(client_factory=lambda: client)
    store = Mock()
    runner = Controller(store, {"ci": POLICY}, backend)
    return SimpleNamespace(
        core=core,
        discovery=discovery,
        route=route,
        endpoint=endpoint,
        activity=activity,
        handshake=handshake,
        probe=probe,
        client=client,
        backend=backend,
        store=store,
        runner=runner,
    )


def test_driver_requires_a_runtime_ceiling_and_validated_resources():
    with pytest.raises(ValueError, match="max_runtime"):
        server_config({**POLICY.compute, "max_runtime": None})
    with pytest.raises(ValueError):
        server_config({**POLICY.compute, "driver_resources": {"cpu": -1}})


@pytest.mark.parametrize("strict", [False, True])
def test_only_strict_drivers_pin_connect_history(cluster, monkeypatch, strict):
    conf = {"spark.sql.shuffle.partitions": "8", "spark.sql.connect.ui.retainedSessions": "100"}
    policy = replace(POLICY, strict_handoff=strict, compute={**POLICY.compute, "spark_conf": conf.copy()})
    monkeypatch.setattr(controller.handoff, "capture_probe", Mock(return_value=("session", "operation")))
    cluster.store.next_task.return_value = task("create")
    assert Controller(cluster.store, {"ci": policy}, cluster.backend).step()
    cluster.store.ready.assert_called_once()
    actual = cluster.client.create_connect_server.call_args.args[0].spark_conf
    expected = conf.copy()
    if strict:
        expected["spark.sql.connect.ui.retainedSessions"] = "1000"
        expected["spark.sql.connect.ui.retainedStatements"] = "1000"
    assert actual == expected
    assert policy.compute["spark_conf"] == conf


def test_persist_before_readiness_and_fence_publication(cluster, monkeypatch):
    monkeypatch.setattr(WaitDeadline, "remaining", lambda self: 47)
    store = cluster.store
    create = task("create")
    store.next_task.side_effect = [None, create]

    def ready(profile, *, timeout, expected_app_id):
        store.created.assert_called_once_with(create, RECEIPT)
        store.ready.assert_not_called()
        cluster.handshake.result.assert_called_once()
        assert expected_app_id == HANDLE.run.app_id and profile.endpoint == HANDLE.endpoint
        assert timeout == 47

    cluster.probe.side_effect = ready
    assert not cluster.runner.step()
    assert cluster.runner.step()
    cluster.probe.assert_called_once()
    config = cluster.client.create_connect_server.call_args.args[0]
    assert config.driver_resources.cpu == 2 and config.executor_instances.initial == 1
    assert config.app_name == "spark-baffcafebefe40b0"
    store.ready.assert_called_once_with(create, "spark-abc-connect.compute.svc:15002", "spark-abc")
    store.failed.assert_not_called()


@pytest.mark.parametrize("with_handle", [False, True])
def test_never_retry_uncertain_creation_or_publish_partial_receipts(cluster, caplog, with_handle):
    create = task("create")
    cluster.store.next_task.return_value = create
    cluster.client.create_connect_server.side_effect = ConnectServerCreateError(
        "private kube details", handle=HANDLE if with_handle else None
    )
    cluster.runner.step()
    assert "private kube details" not in caplog.text
    cluster.client.create_connect_server.assert_called_once()
    if with_handle:
        cluster.store.created.assert_called_once_with(create, RECEIPT)
    else:
        cluster.store.created.assert_not_called()
    cluster.store.ready.assert_not_called()
    cluster.store.failed.assert_called_once_with(create, uncertain=True)


def test_lost_receipt_write_prevents_readiness(cluster):
    create = task("create")
    cluster.store.next_task.return_value = create
    cluster.store.created.side_effect = TimeoutError()
    cluster.runner.step()
    cluster.handshake.result.assert_not_called()
    cluster.probe.assert_not_called()
    cluster.store.failed.assert_called_once_with(create, uncertain=True)
    cluster.store.ready.assert_not_called()


def test_only_transport_handshake_retries_when_tunnel_exits(cluster):
    cluster.handshake.result.side_effect = [grpc.FutureTimeoutError(), None]
    cluster.backend.resolve = Mock(side_effect=["127.0.0.1:1111", "127.0.0.1:2222"])
    cluster.store.next_task.return_value = task("create")
    cluster.runner.step()
    cluster.client.create_connect_server.assert_called_once()
    cluster.handshake.cancel.assert_called_once()
    cluster.probe.assert_called_once()
    assert cluster.probe.call_args.args[0].endpoint == "sc://127.0.0.1:2222"
    cluster.store.ready.assert_called_once_with(task("create"), "127.0.0.1:2222", "spark-abc")


def test_timed_out_query_probe_may_leave_a_session_and_must_not_retry(cluster):
    cluster.probe.side_effect = [TimeoutError(), {}]
    cluster.store.next_task.return_value = task("create")
    cluster.runner.step()
    cluster.probe.assert_called_once()
    cluster.store.ready.assert_not_called()
    cluster.store.failed.assert_called_once_with(task("create"), uncertain=True)


@pytest.mark.parametrize("problem", ["wrong-pod", "wrong-address", "wrong-service", "truncated", "late"])
def test_must_confirm_the_only_route_to_the_driver(cluster, problem):
    if problem == "wrong-pod":
        cluster.endpoint.target_ref.uid = "replacement"
    elif problem == "wrong-address":
        cluster.endpoint.addresses = ["10.0.0.6"]
    elif problem == "wrong-service":
        cluster.route.metadata.owner_references[0].uid = "foreign-service"
    elif problem == "truncated":
        cluster.discovery.list_namespaced_endpoint_slice.return_value.metadata._continue = "another"
    else:
        cluster.probe.side_effect = lambda *a, **k: setattr(cluster.endpoint.conditions, "terminating", True)
    cluster.store.next_task.return_value = task("create")
    cluster.runner.step()
    cluster.store.ready.assert_not_called()
    cluster.store.failed.assert_called_once_with(task("create"), uncertain=True)


@pytest.mark.parametrize("action", ["create", "verify"])
def test_unavailable_policy_never_creates_or_reuses(cluster, action):
    stale = task(action, revision="v0")
    cluster.store.next_task.return_value = stale
    cluster.runner.step()
    cluster.client.create_connect_server.assert_not_called()
    cluster.store.failed.assert_called_once_with(stale, uncertain=action == "verify")


def test_verify_requires_quiescence_and_never_opens_a_new_session(cluster):
    cluster.store.next_task.return_value = task("verify")
    cluster.activity.side_effect = [
        {**IDLE, "active_sessions": 1},
        {**IDLE, "active_operations": 1},
        {**IDLE, "last_activity_ms": 9},
        IDLE,
        IDLE,
    ]
    cluster.runner.step()
    assert cluster.activity.call_count == 5
    cluster.probe.assert_not_called()
    cluster.store.ready.assert_called_once_with(
        task("verify"), "spark-abc-connect.compute.svc:15002", "spark-abc"
    )


@pytest.mark.parametrize("problem", ["missing", "unknown", "expiring", "unclosed"])
def test_uncertain_or_expiring_driver_cannot_return_to_pool(cluster, problem):
    if problem == "missing":
        cluster.activity.return_value = {**IDLE, "retained_operations": 0}
    elif problem == "unknown":
        cluster.activity.side_effect = RuntimeError()
    elif problem == "unclosed":
        cluster.activity.return_value = {**IDLE, "active_operations": 1}
        WaitDeadline.sleep.side_effect = TimeoutError()
    else:
        cluster.client.connect_server_status.return_value["remaining_seconds"] = 130
    cluster.store.next_task.return_value = task("verify")
    cluster.runner.step()
    cluster.store.failed.assert_called_once_with(task("verify"), uncertain=True)
    cluster.store.ready.assert_not_called()


@pytest.mark.parametrize("uid", [None, "another"])
def test_replaced_namespace_is_never_deleted(cluster, uid):
    stale = task("delete", receipt={**RECEIPT, "namespace_uid": uid})
    cluster.store.next_task.return_value = stale
    cluster.runner.step()
    cluster.client.delete_connect_server.assert_not_called()
    cluster.store.deleted.assert_not_called()
    cluster.store.failed.assert_called_once_with(stale, uncertain=True)


def test_cleanup_after_policy_removal_checks_executor_owned_configmaps(cluster):
    delete = task("delete", profile="removed")
    cluster.store.next_task.return_value = delete

    def resource(uid, parent):
        return SimpleNamespace(
            metadata=SimpleNamespace(uid=uid, labels={}, owner_references=[SimpleNamespace(uid=parent)])
        )

    executor = resource("executor", "pod")
    stale = resource("executor-map", "executor")
    cluster.core.list_namespaced_pod.side_effect = [page(cursor="next"), page([executor]), page(), page()]
    cluster.core.list_namespaced_config_map.side_effect = [page([stale]), page([stale]), page()]
    cluster.runner.step()
    cluster.client.delete_connect_server.assert_called_once()
    assert cluster.client.delete_connect_server.call_args.args == (HANDLE,)
    cluster.client.wait_connect_server_deleted.assert_called_once()
    assert cluster.core.list_namespaced_config_map.call_count == 3
    assert cluster.core.list_namespaced_pod.call_args_list[1].kwargs["_continue"] == "next"
    cluster.store.deleted.assert_called_once_with(delete)


@pytest.mark.parametrize("phase", ["delete", "wait", "inventory"])
def test_never_infer_absence_from_request_or_timeout(cluster, phase):
    cluster.store.next_task.return_value = task("delete")
    if phase == "inventory":
        cluster.core.list_namespaced_service.side_effect = [page(), TimeoutError()]
    elif phase == "delete":
        cluster.client.delete_connect_server.side_effect = TimeoutError()
    else:
        cluster.client.wait_connect_server_deleted.side_effect = TimeoutError()
    cluster.runner.step()
    cluster.store.deleted.assert_not_called()
    cluster.store.failed.assert_called_once_with(task("delete"), uncertain=True)


def test_in_cluster_uses_single_attempts_and_remaining_budget(monkeypatch):
    raw = MagicMock()
    call = raw.call_api
    monkeypatch.setattr(controller.KubernetesClientManager, "create_client", lambda manager: raw)
    deadline = Mock()
    deadline.remaining.side_effect = [99, 12, 4, TimeoutError()]
    client = controller._Manager(deadline).create_client()
    client.call_api("/pods", "POST")
    client.call_api("/pods", "GET", _request_timeout=(5, 10))
    client.call_api("/pods", "GET", _request_timeout=10)
    with pytest.raises(TimeoutError):
        client.call_api("/pods", "POST")
    assert [c.kwargs["_request_timeout"] for c in call.call_args_list] == [15, 5, 4]
    raw.rest_client.pool_manager.connection_pool_kw.__setitem__.assert_called_once_with("retries", 0)


def test_lost_registry_ack_only_retries_the_receipt(cluster):
    create = task("create")
    cluster.store.next_task.return_value = create
    cluster.store.created.side_effect = [GatewayError("unavailable", "unknown"), None]
    cluster.runner.step()
    cluster.client.create_connect_server.assert_called_once()
    assert [c.args for c in cluster.store.created.call_args_list] == [(create, RECEIPT), (create, RECEIPT)]
    cluster.store.ready.assert_called_once()


def test_expired_claim_cannot_overwrite_a_drain_request(cluster):
    cluster.store.next_task.return_value = task("verify")
    cluster.store.ready.side_effect = GatewayError("lost", "stale")
    assert cluster.runner.step()
    cluster.store.failed.assert_not_called()
    cluster.client.delete_connect_server.assert_not_called()


def test_ambiguous_publication_must_not_send_competing_transitions(cluster):
    cluster.store.next_task.return_value = task("create")
    cluster.store.ready.side_effect = GatewayError("unavailable", "unknown")
    with pytest.raises(GatewayError):
        cluster.runner.step()
    cluster.store.failed.assert_not_called()
    cluster.client.delete_connect_server.assert_not_called()


def test_namespace_read_timeout_releases_capacity_before_any_create(cluster):
    create = task("create")
    cluster.store.next_task.return_value = create
    cluster.core.read_namespace.side_effect = TimeoutError()
    cluster.runner.step()
    cluster.client.create_connect_server.assert_not_called()
    cluster.store.failed.assert_called_once_with(create, uncertain=False)


@pytest.mark.parametrize(
    ("status", "uncertain"),
    [(403, False), (422, False), (429, False), (408, True), (409, True), (500, True), (504, True)],
)
def test_sdk_pod_rejection_preserves_ambiguous_failures(cluster, status, uncertain, caplog):
    # Exercise the actual SDK wrapping a Kubernetes API rejection, not just
    # a fabricated phase or receipt.
    sdk = controller.SparkOnK8S(k8s_client_manager=MagicMock())
    cluster.backend.client_factory = lambda: sdk
    rejection = k8s.ApiException(status=status, reason="private quota details")
    cluster.core.create_namespaced_pod.side_effect = rejection
    create = task("create")
    cluster.store.next_task.return_value = create
    cluster.runner.step()
    cluster.core.create_namespaced_pod.assert_called_once()
    cluster.store.created.assert_not_called()
    cluster.store.ready.assert_not_called()
    cluster.store.failed.assert_called_once_with(create, uncertain=uncertain)
    assert "private quota details" not in caplog.text


def test_sdk_service_rejection_after_pod_creation_is_uncertain(cluster):
    sdk = controller.SparkOnK8S(k8s_client_manager=MagicMock())
    sdk.cancel_run = Mock()
    cluster.backend.client_factory = lambda: sdk
    cluster.core.create_namespaced_pod.return_value = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(name="pod", uid="driver-uid")
    )
    cluster.core.create_namespaced_service.side_effect = k8s.ApiException(status=403)
    create = task("create")
    cluster.store.next_task.return_value = create
    cluster.runner.step()
    cluster.core.create_namespaced_service.assert_called_once()
    cluster.store.ready.assert_not_called()
    cluster.store.failed.assert_called_once_with(create, uncertain=True)


def test_namespace_identity_is_recorded_before_pod_creation(cluster):
    create = task("create")
    cluster.store.next_task.return_value = create

    def submit(config):
        cluster.store.submitting.assert_called_once_with(create, "namespace")
        return HANDLE

    cluster.client.create_connect_server.side_effect = submit
    cluster.runner.step()
    cluster.store.ready.assert_called_once()


def test_unconfirmed_submission_permission_prevents_creation(cluster):
    cluster.store.next_task.return_value = task("create")
    cluster.store.submitting.side_effect = GatewayError("unavailable", "unknown")
    with pytest.raises(GatewayError):
        cluster.runner.step()
    cluster.client.create_connect_server.assert_not_called()
    cluster.store.created.assert_not_called()
    cluster.store.ready.assert_not_called()


def test_operator_check_only_confirms_absence_after_full_inventory(cluster):
    check = task("verify_absent", receipt=None, namespace_uid="namespace")
    cluster.store.next_task.return_value = check
    unrelated = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="other-driver", uid="other"))
    cluster.core.list_namespaced_pod.side_effect = [page([unrelated], cursor="more"), page()]
    cluster.runner.step()
    assert cluster.core.list_namespaced_pod.call_args_list[1].kwargs["_continue"] == "more"
    cluster.core.list_namespaced_service.assert_called_once()
    cluster.core.list_namespaced_config_map.assert_called_once()
    assert cluster.core.read_namespace.call_count == 2
    cluster.client.delete_connect_server.assert_not_called()
    cluster.store.failed.assert_not_called()
    cluster.store.deleted.assert_called_once_with(check)


@pytest.mark.parametrize("kind", ["pod", "service", "config_map"])
@pytest.mark.parametrize("match", ["name", "label", "owner"])
def test_operator_check_vetoes_possible_match_without_deleting_it(cluster, kind, match):
    check = task("verify_absent", receipt=None, namespace_uid="namespace")
    cluster.store.next_task.return_value = check
    meta = k8s.V1ObjectMeta(name="other", uid="unknown")
    marker = "spark-baffcafebefe40b0-abcd"
    if match == "name":
        meta.name = marker + "-driver"
    elif match == "label":
        meta.labels = {"spark-app-id": marker.upper()}
    else:
        meta.owner_references = [k8s.V1OwnerReference(api_version="v1", kind="Pod", name=marker, uid="pod")]
    listing = getattr(cluster.core, f"list_namespaced_{kind}")
    listing.side_effect = [page(cursor="more"), page([SimpleNamespace(metadata=meta)])]
    cluster.runner.step()
    cluster.client.delete_connect_server.assert_not_called()
    cluster.store.deleted.assert_not_called()
    cluster.store.failed.assert_called_once_with(check, uncertain=True)


@pytest.mark.parametrize(
    "failure", ["no-uid", "wrong-uid", "namespace-replaced", "incomplete", "timeout", "revision", "receipt"]
)
def test_operator_check_rejects_uncertain_absence(cluster, failure):
    check = task("verify_absent", receipt=None, namespace_uid="namespace")
    if failure == "no-uid":
        check = replace(check, namespace_uid=None)
    elif failure == "wrong-uid":
        check = replace(check, namespace_uid="other")
    elif failure == "namespace-replaced":
        cluster.core.read_namespace.side_effect = [
            k8s.V1Namespace(metadata=k8s.V1ObjectMeta(uid="namespace")),
            k8s.V1Namespace(metadata=k8s.V1ObjectMeta(uid="other")),
        ]
    elif failure == "incomplete":
        cluster.core.list_namespaced_pod.return_value = page([k8s.V1Pod(metadata=k8s.V1ObjectMeta())])
    elif failure == "timeout":
        cluster.core.list_namespaced_config_map.side_effect = TimeoutError()
    elif failure == "revision":
        check = replace(check, revision="v0")
    else:
        check = replace(check, receipt=RECEIPT)
    cluster.store.next_task.return_value = check
    cluster.runner.step()
    cluster.client.delete_connect_server.assert_not_called()
    cluster.store.deleted.assert_not_called()
    cluster.store.failed.assert_called_once_with(check, uncertain=True)


def test_rejected_driver_with_failed_configmap_rollback_stays_uncertain(cluster):
    sdk = controller.SparkOnK8S(k8s_client_manager=MagicMock())
    cluster.backend.client_factory = lambda: sdk
    cluster.runner.policies["ci"] = replace(
        POLICY, compute={**POLICY.compute, "executor_tolerations": [{"operator": "Exists"}]}
    )
    cluster.core.create_namespaced_config_map.return_value = k8s.V1ConfigMap(
        metadata=k8s.V1ObjectMeta(name="template", uid="template-uid")
    )
    cluster.core.create_namespaced_pod.side_effect = k8s.ApiException(status=403)
    cluster.core.delete_namespaced_config_map.side_effect = TimeoutError()
    create = task("create")
    cluster.store.next_task.return_value = create
    cluster.runner.step()
    cluster.core.delete_namespaced_config_map.assert_called_once()
    cluster.store.failed.assert_called_once_with(create, uncertain=True)
