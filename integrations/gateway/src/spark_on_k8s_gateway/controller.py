"""Reconcile claimed Spark driver work outside the registry transaction."""

from __future__ import annotations

import logging
from dataclasses import replace
from typing import TYPE_CHECKING
from uuid import UUID

import grpc
from kubernetes import client as k8s
from spark_on_k8s.client import ExecutorInstances, PodResources, SparkOnK8S
from spark_on_k8s.connect import ConnectProfile
from spark_on_k8s.connect_activity import connect_server_activity
from spark_on_k8s.connect_server import (
    ConnectServerConfig,
    ConnectServerCreateError,
    ConnectServerHandle,
)
from spark_on_k8s.k8s.sync_client import KubernetesClientManager
from spark_on_k8s.utils.run import WaitDeadline

from spark_on_k8s_gateway import handoff
from spark_on_k8s_gateway.contracts import GatewayError

if TYPE_CHECKING:
    from collections.abc import Callable

    from spark_on_k8s_gateway.contracts import Policy, Task
    from spark_on_k8s_gateway.store import Store

_LOG = logging.getLogger(__name__)


def server_config(compute: dict) -> ConnectServerConfig:
    """Only operator configuration reaches the SDK. No defaults from the requesting client."""
    args = dict(compute)
    for name, cls in (
        ("driver_resources", PodResources),
        ("executor_resources", PodResources),
        ("executor_instances", ExecutorInstances),
    ):
        if name in args:
            args[name] = cls(**args[name])
    config = ConnectServerConfig(**args)
    if not config.max_runtime:
        raise ValueError("Gateway drivers require an explicit max_runtime")
    return config


class _Manager(KubernetesClientManager):
    """Bound even SDK submission calls that omit their own request timeout."""

    def __init__(self, deadline):
        super().__init__(in_cluster=True, client_configuration=k8s.Configuration())
        self.deadline = deadline

    def create_client(self):
        raw = super().create_client()
        raw.rest_client.pool_manager.connection_pool_kw["retries"] = 0
        call = raw.call_api

        def bounded(*args, **kwargs):
            limit = min(15, self.deadline.remaining())
            requested = kwargs.get("_request_timeout")
            if requested is not None:
                limit = min(limit, min(requested) if isinstance(requested, tuple) else requested)
            kwargs["_request_timeout"] = limit
            return call(*args, **kwargs)

        raw.call_api = bounded
        return raw


def _namespace(client, name, deadline, expected=...):
    with client.k8s_client_manager.client() as raw:
        metadata = k8s.CoreV1Api(raw).read_namespace(name, **deadline.request_options()).metadata
    if not metadata.uid or metadata.deletion_timestamp or (expected is not ... and metadata.uid != expected):
        raise RuntimeError("Compute namespace identity changed")
    return metadata.uid


def _routable(client, handle, deadline):
    """A private Service must route exclusively to the recorded driver Pod."""
    run = handle.run
    with client.k8s_client_manager.client() as raw:
        slices = k8s.DiscoveryV1Api(raw).list_namespaced_endpoint_slice(
            run.namespace,
            label_selector=f"kubernetes.io/service-name={handle.service_name}",
            limit=10,
            **deadline.request_options(),
        )
        pod = k8s.CoreV1Api(raw).read_namespaced_pod(
            run.driver_pod, run.namespace, **deadline.request_options()
        )
    if slices.metadata._continue or pod.metadata.uid != run.driver_uid:
        raise RuntimeError("Cannot verify all driver routes")
    addresses = {ip.ip for ip in pod.status.pod_ips or []}
    ready = False
    for item in slices.items:
        owners = item.metadata.owner_references or []
        if len(owners) != 1 or owners[0].uid != handle.service_uid:
            raise RuntimeError("Service routing ownership changed")
        if not item.endpoints:
            continue
        if len(item.ports or []) != 1 or item.ports[0].port != handle.port:
            raise RuntimeError("Service target port changed")
        for endpoint in item.endpoints:
            target = endpoint.target_ref
            if (
                not target
                or target.kind != "Pod"
                or target.uid != run.driver_uid
                or target.name != run.driver_pod
                or target.namespace != run.namespace
                or not endpoint.addresses
                or not addresses.issuperset(endpoint.addresses)
            ):
                raise RuntimeError("Service target changed")
            if not endpoint.conditions or not endpoint.conditions.ready or endpoint.conditions.terminating:
                return False
            ready = True
    return ready


def _inventory(client, namespace, deadline):
    """Read each page of every resource kind the SDK can create for this server."""
    with client.k8s_client_manager.client() as raw:
        api = k8s.CoreV1Api(raw)
        for kind in ("pod", "service", "config_map"):
            cursor = None
            while True:
                page = getattr(api, f"list_namespaced_{kind}")(
                    namespace, limit=200, _continue=cursor, **deadline.request_options()
                )
                for item in page.items:
                    if not item.metadata.uid:
                        raise RuntimeError("Incomplete Kubernetes inventory")
                    yield item.metadata
                cursor = page.metadata._continue
                if not cursor:
                    break


def _dependents(client, handle, known, deadline):
    """Follow owner UIDs across paged inventories, including executor-owned ConfigMaps."""
    resources = {}
    for meta in _inventory(client, handle.run.namespace, deadline):
        resources[meta.uid] = {ref.uid for ref in meta.owner_references or []}
        if (meta.labels or {}).get("spark-app-id") == handle.run.app_id:
            known.add(meta.uid)
    while True:
        found = {uid for uid, owners in resources.items() if not owners.isdisjoint(known)} - known
        if not found:
            return not known.isdisjoint(resources)
        known.update(found)


def _marker(driver_id: str) -> str:
    # Preserve the marker even after SDK truncation of the app name to 22 characters.
    return UUID(driver_id).hex[:16]


class DriverNotCreated(RuntimeError):
    """The backend proved that this attempt did not create a driver."""


def _rejected_submission(error: ConnectServerCreateError, client: SparkOnK8S) -> bool:
    # SDK 0.14 wraps failures from *all* phases, including Service creation
    # after a Pod exists. Even a successful rollback request is not absence.
    if (
        error.phase != "driver_submission"
        or error.handle is not None
        or error.run is None
        or error.run.driver_uid is not None
        or client.last_submitted_run is not None
        or error.cleanup.get("status") != "not_attempted"
    ):
        return False
    if client.last_submission_phase == "preparing":
        return True
    # Preserve uncertainty on transport failures, request timeouts, conflicts
    # with an existing object, and failed rollback of pre-driver dependencies.
    cause = error.__cause__
    return (
        client.last_submission_phase == "creating_resources"
        and isinstance(cause, k8s.ApiException)
        and cause.status in {400, 401, 403, 404, 405, 413, 415, 422, 429}
        and not getattr(cause, "__notes__", ())
    )


class KubernetesBackend:
    """One bounded, independent SDK client per controller task."""

    def __init__(
        self,
        *,
        client_factory: Callable[[], SparkOnK8S] | None = None,
        resolve: Callable[[ConnectServerHandle], str] | None = None,
        cleanup_seconds: int = 60,
    ):
        self.client_factory = client_factory
        self.resolve = resolve or (lambda handle: handle.endpoint.removeprefix("sc://"))
        self.cleanup_seconds = cleanup_seconds

    def _client(self, deadline):
        if self.client_factory:
            return self.client_factory()
        return SparkOnK8S(k8s_client_manager=_Manager(deadline))

    def create(
        self,
        policy: Policy,
        driver_id: str,
        persist: Callable[[dict], None],
        *,
        submitting: Callable[[str], None],
        record_probe: Callable[[str, str], None],
    ) -> tuple[str, str]:
        try:
            deadline = WaitDeadline(policy.startup_seconds)
            client = self._client(deadline)
            config = server_config(policy.compute)
            if policy.strict_handoff:
                config = replace(config, spark_conf={**config.spark_conf, **handoff.RETENTION})
            # A correlation hint for investigating an uncertain create. A name is never a receipt.
            prefix = config.app_name[:5].rstrip("-")
            config = replace(config, app_name=f"{prefix}-{_marker(driver_id)}")
            uid = _namespace(client, config.namespace, deadline)
        except Exception as error:
            # Even a timeout here precedes the first mutating Kubernetes call.
            raise DriverNotCreated("Driver submission did not start") from error
        # A failed or unacknowledged registry write must prevent submission.
        submitting(uid)
        try:
            handle = client.create_connect_server(config)
        except ConnectServerCreateError as error:
            if error.handle is not None:
                persist({"namespace_uid": uid, "server": error.handle.to_dict()})
            elif _rejected_submission(error, client):
                raise DriverNotCreated("Driver submission was rejected") from error
            raise
        persist({"namespace_uid": uid, "server": handle.to_dict()})
        # A running Pod can precede the gRPC listener by many seconds. Retry only
        # the transport handshake, which cannot open a Spark session.
        while True:
            status = client.connect_server_status(handle, **_budget(deadline))
            if status["status"] in {"terminated", "missing", "deleting"}:
                raise RuntimeError("Driver unavailable during startup")
            if status["status"] != "running" or not _routable(client, handle, deadline):
                deadline.sleep(0.5)
                continue
            endpoint = self.resolve(handle)
            profile = ConnectProfile(endpoint=f"sc://{endpoint}", tls=False, allow_insecure=True)
            with grpc.insecure_channel(endpoint, options=(("grpc.enable_http_proxy", 0),)) as channel:
                ready = grpc.channel_ready_future(channel)
                try:
                    ready.result(**_budget(deadline))
                except grpc.FutureTimeoutError:
                    ready.cancel()
                    continue
            break
        # A killed query probe can leave a session open. Give one child the full
        # remaining budget to run its query, check the app ID and release its session.
        if policy.strict_handoff:
            profile = replace(profile, user_id=handoff.probe_user(driver_id))
        profile.probe(timeout=deadline.remaining(), expected_app_id=handle.run.app_id)
        if policy.strict_handoff:
            record_probe(*handoff.capture_probe(client, handle, deadline, profile.user_id))
        self._check(client, handle, uid, deadline, policy.lease_seconds)
        return endpoint, handle.run.app_id

    @staticmethod
    def _check(client, handle, uid, deadline, reserve):
        _namespace(client, handle.run.namespace, deadline, uid)
        status = client.connect_server_status(handle, **_budget(deadline))
        if (
            status["status"] != "running"
            or (status["remaining_seconds"] or 0) <= reserve
            or not _routable(client, handle, deadline)
        ):
            raise RuntimeError("Driver is no longer eligible")
        deadline.remaining()

    def verify(self, policy: Policy, receipt: dict, *, expected=None) -> tuple[str, str]:
        """Only after the registry has fenced admission and confirmed session release."""
        deadline = WaitDeadline(15)
        client = self._client(deadline)
        handle = ConnectServerHandle.from_dict(receipt["server"])
        if handle.run.namespace != policy.compute["namespace"]:
            raise RuntimeError("Profile namespace changed")
        uid = receipt["namespace_uid"]
        _namespace(client, handle.run.namespace, deadline, uid)
        # Activity is an additional veto. Empty or incomplete observations cannot prove idle.
        if policy.strict_handoff:
            if expected is None:
                raise RuntimeError("Missing gateway history")
            handoff.verify(client, handle, deadline, expected)
        else:
            previous = None
            while True:
                sample = connect_server_activity(client, handle, **_budget(deadline))
                if not sample["retained_sessions"] or not sample["retained_operations"]:
                    raise RuntimeError("No retained driver activity")
                if sample == previous and not sample["active_sessions"] and not sample["active_operations"]:
                    break
                previous = sample
                deadline.sleep(0.5)
        self._check(client, handle, uid, deadline, policy.lease_seconds + policy.idle_seconds)
        return self.resolve(handle), handle.run.app_id

    def verify_absent(self, policy: Policy, driver_id: str, namespace_uid: str | None) -> None:
        """Veto an operator's absence confirmation if any matching resource survives.

        The operator must first quiesce the original submitter and settle any
        in-flight create. A marker match never grants authority to delete.
        """
        if not namespace_uid:
            raise RuntimeError("Missing original namespace identity")
        namespace = policy.compute["namespace"]
        marker = _marker(driver_id)
        deadline = WaitDeadline(self.cleanup_seconds)
        client = self._client(deadline)
        _namespace(client, namespace, deadline, namespace_uid)
        for meta in _inventory(client, namespace, deadline):
            if not meta.name:
                raise RuntimeError("Incomplete Kubernetes inventory")
            names = [meta.name, *(meta.labels or {}).values()]
            names.extend(ref.name for ref in meta.owner_references or [])
            if any(marker in name.lower() for name in names):
                raise RuntimeError("Possible driver resources remain")
        _namespace(client, namespace, deadline, namespace_uid)
        deadline.remaining()

    def delete(self, receipt: dict) -> None:
        deadline = WaitDeadline(self.cleanup_seconds)
        client = self._client(deadline)
        handle = ConnectServerHandle.from_dict(receipt["server"])
        uid = receipt["namespace_uid"]
        _namespace(client, handle.run.namespace, deadline, uid)
        known = {handle.run.driver_uid, handle.driver_service_uid, handle.service_uid}
        _dependents(client, handle, known, deadline)
        client.delete_connect_server(handle, **_budget(deadline))
        client.wait_connect_server_deleted(handle, timeout=deadline.remaining())
        while _dependents(client, handle, known, deadline):
            deadline.sleep(1)
        _namespace(client, handle.run.namespace, deadline, uid)
        deadline.remaining()


def _budget(deadline):
    return {"timeout": min(10, deadline.remaining())}


class Controller:
    """Process one fenced task at a time. Multiple replicas can claim independent work."""

    def __init__(self, store: Store, policies: dict[str, Policy], backend: KubernetesBackend):
        self.store = store
        self.policies = policies
        self.backend = backend

    def step(self) -> bool:
        task = self.store.next_task()
        if task is None:
            return False
        try:
            self._reconcile(task)
        except GatewayError as error:
            # Drain or expiry may have invalidated this claim while Spark was
            # starting. A stale completion has no authority to undo that decision.
            if error.code != "lost":
                raise
        return True

    def _persist(self, task: Task, receipt: dict) -> None:
        # A dropped reply can obscure a committed receipt. Persisting the same
        # receipt under the same claim is idempotent. Never retry provisioning.
        try:
            self.store.created(task, receipt)
        except GatewayError as error:
            if error.code != "unavailable":
                raise
            self.store.created(task, receipt)

    def _reconcile(self, task: Task) -> None:
        policy = self.policies.get(task.profile)
        if task.action != "delete" and (policy is None or policy.revision != task.revision):
            self.store.failed(task, uncertain=task.action != "create" or task.receipt is not None)
            return
        try:
            if task.action == "delete":
                self.backend.delete(task.receipt)
            elif task.action == "verify_absent" and task.receipt is None:
                self.backend.verify_absent(policy, task.driver_id, task.namespace_uid)
            elif task.action == "create" and task.receipt is None:
                result = self.backend.create(
                    policy,
                    task.driver_id,
                    lambda receipt: self._persist(task, receipt),
                    submitting=lambda uid: self.store.submitting(task, uid),
                    record_probe=lambda session, op: self.store.record_probe(task, session, op),
                )
            elif task.action == "verify":
                try:
                    expected = self.store.expected_handoff(task) if policy.strict_handoff else None
                except handoff.HistoryFull:
                    # The last reservation has ended. Use the fenced deletion
                    # path without publishing the driver or failing a run.
                    _LOG.info("Retiring driver %s at the Connect history threshold", task.driver_id)
                    self.store.failed(task)
                    return
                result = self.backend.verify(policy, task.receipt, expected=expected)
            else:
                raise RuntimeError("Invalid gateway task")
        except GatewayError:
            raise
        except Exception as error:
            # Raw Kubernetes and Spark exceptions may include private URLs and request bodies.
            _LOG.warning(
                "Gateway %s failed for driver %s (%s)", task.action, task.driver_id, type(error).__name__
            )
            absent = task.action == "create" and isinstance(error, DriverNotCreated)
            self.store.failed(task, uncertain=not absent)
            return
        if task.action in {"delete", "verify_absent"}:
            self.store.deleted(task)
        else:
            self.store.ready(task, *result)
