from __future__ import annotations

import re
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal

from spark_on_k8s.utils.run import WaitDeadline, is_transport_timeout
from spark_on_k8s.utils.spark_app_status import SparkAppStatus, get_app_status

_NAME = re.compile(r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?$")
_POD_NAME = re.compile(r"^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*$")
_LABEL = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9_.-]*[A-Za-z0-9])?$")


# Match frontend/src/diagnosticReport.ts. Future finding values must be
# reviewed before appearing in a report that can leave the cluster.
_REPORT_CODES = frozenset(
    {
        "cause_unknown",
        "collection_incomplete",
        "container_failed",
        "crash_loop",
        "deadline_exceeded",
        "image_pull_failed",
        "insufficient_resources",
        "oom_killed",
        "permission_denied",
        "pvc_missing",
        "taint_mismatch",
        "unschedulable",
    }
)


_GAPS = frozenset(
    {
        "events_denied",
        "events_unavailable",
        "events_limit",
        "executors_denied",
        "executors_unavailable",
        "executors_limit",
        "executor_ownership",
        "unknown",
    }
)

_CHECKS = {
    "cause_unknown": "collect_evidence",
    "collection_incomplete": "check_coverage",
    "container_failed": "inspect_termination",
    "crash_loop": "inspect_termination",
    "deadline_exceeded": "check_runtime",
    "image_pull_failed": "verify_image_access",
    "insufficient_resources": "check_scheduler",
    "oom_killed": "check_memory",
    "permission_denied": "check_permissions",
    "pvc_missing": "check_volume",
    "taint_mismatch": "check_scheduler",
    "unschedulable": "check_scheduler",
}


def _report_count(value: int) -> int | None:
    return value if type(value) is int and 0 <= value < 2**53 else None


@dataclass(frozen=True)
class DiagnosticFinding:
    code: str
    severity: Literal["info", "warning", "error"]
    resource: str
    summary: str
    evidence: str
    remediation: str
    container: str | None = None


@dataclass
class Diagnosis:
    namespace: str
    app_id: str
    driver_pod: str
    findings: list[DiagnosticFinding] = field(default_factory=list)
    inspected_pods: int = 0
    inspected_events: int = 0
    incomplete: bool = False
    schema_version: int = 1
    collected_at: str = field(default_factory=lambda: datetime.now(UTC).isoformat())

    def __post_init__(self):
        # Collector-only metadata stays outside the v1 dataclass / API fields.
        # A deserialized legacy diagnosis cannot establish phase or attribution.
        self._phase = SparkAppStatus.Unknown
        self._locations: dict[DiagnosticFinding, tuple[str, str, str]] = {}
        self._gaps: set[str] = set()

    def incident_report(self, *, include_time: bool = True) -> dict[str, Any]:
        """Project bounded run evidence without identifiers or free text (experimental).

        Use inspect_run for receipt verification. This method does no additional
        reads and cannot certify the scheduler state or any data written by Spark.
        """
        captured_at = None
        if include_time:
            try:
                stamp = datetime.fromisoformat(self.collected_at)
                if stamp.tzinfo is not None:
                    captured_at = stamp.astimezone(UTC).isoformat()
            except (TypeError, ValueError, OverflowError):
                pass
        groups = Counter()
        checks: set[str] = set()
        for item in self.findings:
            code = item.code if item.code in _REPORT_CODES else "unknown"
            severity = item.severity if item.severity in {"info", "warning", "error"} else "unknown"
            role, kind, attempt = self._locations.get(item, ("unknown", "unknown", "unknown"))
            groups[(code, severity, role, kind, attempt)] += 1
            checks.add(_CHECKS.get(code, "collect_evidence"))
        gaps = sorted(self._gaps)
        if self.incomplete is not False:
            checks.add("check_coverage")
            gaps = gaps or ["unknown"]
        return {
            "schema_version": 1,
            "operation": "run_inspect",
            "error": None,
            "captured_at": captured_at,
            "driver_phase": self._phase.value,
            "output_verification": "unknown",
            "coverage": {
                "pods": _report_count(self.inspected_pods),
                "events": _report_count(self.inspected_events),
                "incomplete": bool(gaps),
                "gaps": gaps,
            },
            "findings": [
                {
                    "code": code,
                    "severity": severity,
                    "pod_role": role,
                    "container_class": kind,
                    "attempt": attempt,
                    "count": count,
                }
                for (code, severity, role, kind, attempt), count in sorted(groups.items())
            ],
            "next_checks": sorted(checks),
        }

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def redacted_report(self) -> dict[str, Any]:
        """Summarize this snapshot without run identifiers, timestamps or free text.

        Only recognized codes and severities are exported. Review counts and
        categories before sharing. The original findings remain unchanged.
        """
        groups = Counter(
            (
                item.code if item.code in _REPORT_CODES else "unknown",
                item.severity if item.severity in {"info", "warning", "error"} else "unknown",
            )
            for item in self.findings
        )
        return {
            "incomplete": self.incomplete is not False,
            "inspected_pods": _report_count(self.inspected_pods),
            "inspected_events": _report_count(self.inspected_events),
            "findings": [
                {"code": code, "severity": severity, "count": count}
                for (code, severity), count in groups.items()
            ],
        }


def validate_target(namespace: str, value: str, *, label: bool = False) -> None:
    if not isinstance(namespace, str) or len(namespace) > 63 or not _NAME.fullmatch(namespace):
        raise ValueError("Namespace must be a Kubernetes DNS label of at most 63 characters")
    pattern = _LABEL if label else _POD_NAME
    if not isinstance(value, str) or len(value) > (63 if label else 253) or not pattern.fullmatch(value):
        raise ValueError("Invalid Kubernetes application or pod identifier")


# A key containing a secret-like word anywhere (spark.hadoop.fs.s3a.secret.key, secretKey,
# "aws_secret_access_key"), optionally quoted, then its value up to a delimiter.
_SECRET_PAIR = re.compile(
    r"""(?i)(["']?[\w.-]*(?:password|passwd|token|secret|credential|access[._-]?key|private[._-]?key|api[._-]?key)"""
    r"""[\w.-]*["']?\s*[=:]\s*["']?)[^\s&;,"']+"""
)


def _redact_credentials(text: str) -> str:
    """Replace URL user information and secret-like key/value pairs."""
    text = re.sub(r"(://)[^/\s@]+@", r"\1<redacted>@", text)
    return _SECRET_PAIR.sub(r"\1<redacted>", text)


def _evidence(value: Any) -> str:
    # Kubernetes events can echo image URLs or error text. Never display embedded credentials.
    return _redact_credentials(str(value or "")[:1000])


def classify_pod(pod: dict, events: list[dict]) -> list[DiagnosticFinding]:
    """Classify observed pod/container states and events; never inspect logs or secrets."""
    return [item for item, _ in _classify(pod, events)]


def _classify(pod: dict, events: list[dict]) -> list[tuple[DiagnosticFinding, str]]:
    name = pod["metadata"]["name"]
    status = pod.get("status") or {}
    findings: dict[tuple[str, str | None], tuple[DiagnosticFinding, str]] = {}

    def add(code, summary, evidence, remediation, container=None, severity="error", *, previous=False):
        findings.setdefault(
            (code, container),
            (
                DiagnosticFinding(code, severity, name, summary, _evidence(evidence), remediation, container),
                "previous" if previous else "current" if container else "unknown",
            ),
        )

    # The kubelet reports an elapsed activeDeadlineSeconds (max_runtime) on the pod, not on a container.
    if status.get("reason") == "DeadlineExceeded":
        add(
            "deadline_exceeded",
            "Pod exceeded its maximum runtime and was stopped by Kubernetes",
            status.get("message") or "DeadlineExceeded",
            "The pod's activeDeadlineSeconds (max_runtime) elapsed. Check driver logs for stalled or "
            "slow work before raising max_runtime; outputs written before the stop may be partial.",
        )
    waiting_containers = []
    for container in (status.get("init_container_statuses") or []) + (status.get("container_statuses") or []):
        container_name = container.get("name")
        current = container.get("state") or {}
        waiting = current.get("waiting") or {}
        reason = waiting.get("reason")
        if reason and reason != "ContainerCreating":
            waiting_containers.append(
                f"container {container_name} waiting: {reason}"
                + (f" ({waiting['message']})" if waiting.get("message") else "")
            )
        if reason in {"ImagePullBackOff", "ErrImagePull", "InvalidImageName"}:
            add(
                "image_pull_failed",
                "Container image is unavailable",
                waiting.get("message") or reason,
                "Check the image reference, registry reachability and imagePullSecrets in this namespace.",
                container_name,
            )
        if reason == "CrashLoopBackOff":
            add(
                "crash_loop",
                "Container repeatedly exits",
                waiting.get("message") or reason,
                "Inspect current and previous container logs and its exit code before changing "
                "restart or resource settings.",
                container_name,
            )
        for previous, state in ((False, current), (True, container.get("last_state") or {})):
            terminated = state.get("terminated") or {}
            if terminated.get("reason") == "OOMKilled":
                add(
                    "oom_killed",
                    "A container attempt was killed for exceeding memory",
                    f"{'Previous' if previous else 'Current'} attempt: OOMKilled; "
                    f"exit code {terminated.get('exit_code')}",
                    "Compare memory usage with the container limit and Spark memory/overhead "
                    "settings; investigate before increasing limits.",
                    container_name,
                    "warning" if previous else "error",
                    previous=previous,
                )
            elif not previous and terminated.get("exit_code") not in (None, 0):
                add(
                    "container_failed",
                    "Container exited unsuccessfully",
                    f"{terminated.get('reason') or 'Terminated'}; exit code {terminated['exit_code']}",
                    "Inspect this container's logs for the application error. The exit code alone "
                    "does not identify the cause.",
                    container_name,
                )
    messages = [(event.get("reason", ""), event.get("message", "")) for event in events]
    messages.extend(
        (condition.get("reason", ""), condition.get("message", ""))
        for condition in status.get("conditions") or []
        if condition.get("type") == "PodScheduled" and condition.get("status") == "False"
    )
    for reason, message in messages:
        message = message or ""
        lower = message.lower()
        if reason in {"FailedScheduling", "Unschedulable"}:
            add(
                "unschedulable",
                "Kubernetes could not schedule the pod",
                message or reason,
                "Review the scheduler's stated constraints, resource requests, node selectors and affinity.",
            )
            if "insufficient " in lower:
                add(
                    "insufficient_resources",
                    "Scheduler reports insufficient resources",
                    message,
                    "Compare requested resources with eligible node capacity; adjust requests or "
                    "add capacity.",
                )
            if "taint" in lower:
                add(
                    "taint_mismatch",
                    "Scheduler reports a taint constraint",
                    message,
                    "Check whether the workload belongs on these nodes before adding a matching toleration.",
                )
        if "persistentvolumeclaim" in lower and ("not found" in lower or "unbound" in lower):
            add(
                "pvc_missing",
                "A required persistent volume claim is unavailable",
                message,
                "Check the named PVC in this namespace, its binding state and storage class. Do "
                "not create an empty replacement for required data.",
            )
        if "forbidden" in lower or reason == "Forbidden":
            add(
                "permission_denied",
                "Kubernetes reported a denied operation",
                message or reason,
                "Identify the denied verb/resource and acting service account in the evidence; "
                "ask an administrator for a namespace-scoped permission.",
            )
        if reason in {"FailedToRetrieveImagePullSecret"} or "failed to pull image" in lower:
            add(
                "image_pull_failed",
                "Kubernetes could not access the container image",
                message or reason,
                "Check the image reference, registry reachability and imagePullSecrets in this namespace.",
            )
    if not findings and status.get("phase") in {"Pending", "Failed"}:
        add(
            "cause_unknown",
            f"Pod is {status['phase']} without a specific observed cause",
            # A waiting reason without a dedicated rule (CreateContainerConfigError for a missing
            # Secret, ErrImageNeverPull) is still the most useful evidence available.
            "; ".join(waiting_containers)
            or status.get("message")
            or status.get("reason")
            or f"Pod phase: {status['phase']}",
            "Inspect container logs and newer Kubernetes events. Absence of diagnostic evidence "
            "does not establish a cause.",
            severity="warning",
        )
    return list(findings.values())


def _limits(pod_limit: int, event_limit: int, timeout: float) -> WaitDeadline:
    if type(pod_limit) is not int or not 1 <= pod_limit <= 50:
        raise ValueError("pod_limit must be between 1 and 50")
    if type(event_limit) is not int or not 1 <= event_limit <= 200:
        raise ValueError("event_limit must be between 1 and 200")
    if timeout is None or timeout <= 0 or timeout > 30:
        raise ValueError("timeout must be between 0 (exclusive) and 30 seconds")
    return WaitDeadline(timeout)


def _report(driver, namespace: str) -> Diagnosis:
    labels = driver.metadata.labels or {}
    if labels.get("spark-role") != "driver":
        raise ValueError("The selected pod is not a Spark driver")
    app_id = labels.get("spark-app-id") or labels.get("spark-app-selector")
    if not app_id:
        raise ValueError("The driver has no Spark application identity label")
    validate_target(namespace, app_id, label=True)
    report = Diagnosis(namespace, app_id, driver.metadata.name)
    if getattr(driver, "status", None) is not None:
        report._phase = get_app_status(driver)
    return report


def _incomplete(
    report: Diagnosis, resource: str, message: str, *, remediation: str | None = None, gap: str = "unknown"
) -> None:
    report.incomplete = True
    report._gaps.add(gap if gap in _GAPS else "unknown")
    report.findings.append(
        DiagnosticFinding(
            "collection_incomplete",
            "warning",
            resource,
            "Some diagnostic evidence is unavailable",
            message,
            remediation
            or "Retry transient read failures; inspect access for denied reads. "
            "This bounded snapshot cannot recover deleted evidence.",
        )
    )


def _executor_options(driver, report: Diagnosis, limit: int) -> dict:
    selector = (driver.metadata.labels or {}).get("spark-app-selector", report.app_id)
    validate_target(report.namespace, selector, label=True)
    return {
        "namespace": report.namespace,
        "label_selector": f"spark-role=executor,spark-app-selector={selector}",
        "limit": limit,
    }


def _owned_executors(driver, response, report: Diagnosis) -> list:
    if response.metadata and response.metadata._continue:
        _incomplete(
            report,
            report.driver_pod,
            "Executor limit reached; additional pods were not inspected.",
            gap="executors_limit",
            remediation=(
                "Increase pod_limit within the supported bound or inspect remaining executors "
                "separately; retrying the same limit does not expand coverage."
            ),
        )
    owned = []
    for pod in response.items:
        if driver.metadata.uid and any(
            owner.uid == driver.metadata.uid for owner in pod.metadata.owner_references or []
        ):
            owned.append(pod)
        else:
            _incomplete(
                report,
                report.driver_pod,
                "An executor label matched, but driver ownership could not be verified; it was excluded.",
                gap="executor_ownership",
                remediation=(
                    "Inspect driver and executor UIDs and owner references; "
                    "do not merge evidence based only on labels."
                ),
            )
    return owned


def _event_options(pod, namespace: str, limit: int) -> dict:
    return {
        "namespace": namespace,
        "field_selector": f"involvedObject.uid={pod.metadata.uid}",
        "limit": limit,
    }


def _record(report: Diagnosis, pod, response=None) -> None:
    events = response.items if response is not None else []
    if response is not None and response.metadata and response.metadata._continue:
        _incomplete(
            report,
            pod.metadata.name,
            "Event limit reached; additional events were not inspected.",
            gap="events_limit",
            remediation=(
                "Increase event_limit within the supported bound or inspect events for this pod UID "
                "separately. Deleted events cannot be recovered by retrying."
            ),
        )
    # Filter again by UID: never mix events from a replaced pod with the same name.
    events = [
        event for event in events if event.involved_object and event.involved_object.uid == pod.metadata.uid
    ]
    report.inspected_pods += 1
    report.inspected_events += len(events)
    role = "driver" if pod.metadata.name == report.driver_pod else "executor"
    snapshot = pod.to_dict()
    classes = _container_classes(snapshot, role)
    for finding, attempt in _classify(snapshot, [event.to_dict() for event in events]):
        report.findings.append(finding)
        report._locations[finding] = (role, classes.get(finding.container, "unknown"), attempt)


def _container_classes(pod: dict, role: str) -> dict[str, str]:
    """Use declared containers, never position or text from an event, to identify sidecars."""
    spec = pod.get("spec") or {}
    classes = {item["name"]: "init" for item in spec.get("init_containers") or [] if item.get("name")}
    containers = spec.get("containers") or []
    names = {item["name"] for item in containers if item.get("name")}
    # A template can rename Spark and give a sidecar the conventional name.
    # kubectl's default log target alone also cannot establish identity.
    invoked = {
        item["name"] for item in containers if item.get("name") and (item.get("args") or [])[:1] == [role]
    }
    candidates = {"driver", "spark-kubernetes-driver"} if role == "driver" else {"spark-kubernetes-executor"}
    known = names if len(names) == 1 else invoked or names & candidates
    main = next(iter(known)) if len(known) == 1 else None
    if main:
        classes.update({name: "main" if name == main else "other" for name in names})
    return classes


def _gap(resource: str, error: Exception) -> str:
    return resource + ("_denied" if getattr(error, "status", None) in {401, 403} else "_unavailable")


def _read_remediation(error):
    if getattr(error, "status", None) in {401, 403}:
        return (
            "Inspect the active identity's namespace-scoped read permissions for this resource. "
            "Retrying unchanged credentials will not restore access."
        )
    if getattr(error, "status", None) == 404 or isinstance(error, ValueError):
        return (
            "Verify the pod UID and resource existence; evidence may have disappeared "
            "and cannot be reconstructed from this snapshot."
        )
    return (
        "Retry after resolving transient API or timeout failures; preserve the incomplete report "
        "and do not infer healthy status from missing evidence."
    )


def diagnostic_request(request, **kwargs):
    """Treat a timed-out final retry like a direct timeout during evidence collection."""
    from urllib3.exceptions import MaxRetryError

    try:
        return request(**kwargs)
    except MaxRetryError as error:
        if is_transport_timeout(error):
            raise TimeoutError from error
        raise


def collect_diagnosis(api, driver, *, namespace: str, pod_limit=20, event_limit=100, timeout=10) -> Diagnosis:
    """Collect at most one executor page and one event page per inspected pod."""
    return _collect_diagnosis(
        api,
        driver,
        namespace=namespace,
        pod_limit=pod_limit,
        event_limit=event_limit,
        deadline=_limits(pod_limit, event_limit, timeout),
    )


def _collect_diagnosis(
    api, driver, *, namespace: str, pod_limit: int, event_limit: int, deadline: WaitDeadline
) -> Diagnosis:
    """Keep the driver's evidence even if lookup used the last of the shared budget."""
    from kubernetes.client import ApiException
    from urllib3.exceptions import TimeoutError as HTTPTimeoutError

    report = _report(driver, namespace)
    pods = [driver]
    try:
        response = diagnostic_request(
            api.list_namespaced_pod,
            **_executor_options(driver, report, pod_limit),
            **deadline.request_options(),
        )
        pods.extend(_owned_executors(driver, response, report))
    except (ApiException, TimeoutError, HTTPTimeoutError) as error:
        _incomplete(
            report,
            driver.metadata.name,
            f"Executor listing failed ({getattr(error, 'status', 'timeout')}).",
            remediation=_read_remediation(error),
            gap=_gap("executors", error),
        )
    for pod in pods:
        response = None
        try:
            if not pod.metadata.uid:
                raise ValueError("Pod UID is unavailable")
            response = diagnostic_request(
                api.list_namespaced_event,
                **_event_options(pod, namespace, event_limit),
                **deadline.request_options(),
            )
        except (ApiException, TimeoutError, HTTPTimeoutError, ValueError) as error:
            _incomplete(
                report,
                pod.metadata.name,
                f"Event listing failed ({getattr(error, 'status', 'unavailable')}).",
                remediation=_read_remediation(error),
                gap=_gap("events", error),
            )
        _record(report, pod, response)
    return report


async def collect_diagnosis_async(
    api, driver, *, namespace: str, pod_limit=20, event_limit=100, timeout=10
) -> Diagnosis:
    """Async transport for the same classifier and bounded collection policy."""
    from kubernetes_asyncio.client import ApiException

    deadline = _limits(pod_limit, event_limit, timeout)
    report = _report(driver, namespace)
    pods = [driver]
    try:
        response = await api.list_namespaced_pod(
            **_executor_options(driver, report, pod_limit), **deadline.request_options()
        )
        pods.extend(_owned_executors(driver, response, report))
    except (ApiException, TimeoutError) as error:
        _incomplete(
            report,
            driver.metadata.name,
            f"Executor listing failed ({getattr(error, 'status', 'timeout')}).",
            remediation=_read_remediation(error),
            gap=_gap("executors", error),
        )
    for pod in pods:
        response = None
        try:
            if not pod.metadata.uid:
                raise ValueError("Pod UID is unavailable")
            response = await api.list_namespaced_event(
                **_event_options(pod, namespace, event_limit), **deadline.request_options()
            )
        except (ApiException, TimeoutError, ValueError) as error:
            _incomplete(
                report,
                pod.metadata.name,
                f"Event listing failed ({getattr(error, 'status', 'unavailable')}).",
                remediation=_read_remediation(error),
                gap=_gap("events", error),
            )
        _record(report, pod, response)
    return report
