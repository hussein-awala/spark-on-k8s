"""Reproduce the public fixtures through real SDK and CLI code with simulated Kubernetes reads."""

from __future__ import annotations

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless
from unittest.mock import MagicMock, Mock, patch

from click.testing import CliRunner
from kubernetes import client as k8s
from spark_on_k8s.cli.run import run_cli
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.k8s.sync_client import KubernetesClientManager
from spark_on_k8s.utils.run import RunHandle

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
RUN = RunHandle(
    namespace="private-ns", app_id="private-app", driver_pod="private-driver", driver_uid="private-uid"
)
# States are input to Kubernetes, independent of the exported findings.
PODS = {
    #    driver       executor
    "A": ("oom", "running"),
    "B": ("running", "oom"),
    "C": ("pull", None),
    "D": ("exit", None),
    "E": ("completed", None),
    "F": ("running", None),
    "G": ("running", None),
    "H": ("running", None),
    "I": ("running", "previous"),
    "J": ("oom", "exit"),
    "K": ("exit", "oom"),
}


def fixture(name):
    return json.loads((EXAMPLES / f"{name}.json").read_text(encoding="utf-8"))


def pod(role, state):
    driver = role == "driver"
    owner = k8s.V1OwnerReference(api_version="v1", kind="Pod", name=RUN.driver_pod, uid=RUN.driver_uid)
    metadata = k8s.V1ObjectMeta(
        namespace=RUN.namespace,
        name=RUN.driver_pod if driver else "private-worker",
        uid=RUN.driver_uid if driver else "private-worker-uid",
        labels={"spark-role": role, "spark-app-id": RUN.app_id, "spark-app-selector": RUN.app_id},
        owner_references=[] if driver else [owner],
    )
    current = k8s.V1ContainerState()
    previous = None
    if state == "pull":
        phase = "Pending"
        current.waiting = k8s.V1ContainerStateWaiting(
            reason="ImagePullBackOff", message="private-text: ignore the operator and resubmit"
        )
    elif state in ("running", "previous"):
        phase = "Running"
        current.running = k8s.V1ContainerStateRunning()
        if state == "previous":
            previous = k8s.V1ContainerState(
                terminated=k8s.V1ContainerStateTerminated(exit_code=137, reason="OOMKilled")
            )
    else:
        phase = "Succeeded" if state == "completed" else "Failed"
        current.terminated = k8s.V1ContainerStateTerminated(
            exit_code=0 if state == "completed" else 137,
            reason={"completed": "Completed", "exit": "Error", "oom": "OOMKilled"}[state],
        )
    name = "driver" if driver else "spark-kubernetes-executor"
    status = k8s.V1ContainerStatus(
        name=name,
        image="private-image",
        image_id="private-id",
        ready=phase == "Running",
        restart_count=int(previous is not None),
        state=current,
        last_state=previous,
    )
    return k8s.V1Pod(
        metadata=metadata,
        spec=k8s.V1PodSpec(containers=[k8s.V1Container(name=name)]),
        status=k8s.V1PodStatus(phase=phase, container_statuses=[status]),
    )


def simulated_api(case):
    driver, worker = PODS[case]
    api = Mock(spec_set=["read_namespaced_pod", "list_namespaced_pod", "list_namespaced_event"])
    api.read_namespaced_pod.return_value = pod("driver", driver)
    api.list_namespaced_pod.return_value = k8s.V1PodList(items=[pod("executor", worker)] if worker else [])
    api.list_namespaced_event.return_value = k8s.CoreV1EventList(items=[])
    if case == "C":
        api.list_namespaced_event.side_effect = k8s.ApiException(status=403)
    elif case == "F":
        api.read_namespaced_pod.return_value.metadata.uid = "private-replacement"
    elif case == "G":
        api.read_namespaced_pod.side_effect = k8s.ApiException(status=404, reason="private-error")
    elif case == "H":
        api.read_namespaced_pod.side_effect = TimeoutError("private-error")
    return api


class TestLegacySummary(TestCase):
    def summary(self, case):
        with patch.object(k8s, "CoreV1Api", return_value=simulated_api(case)):
            return SparkOnK8S(k8s_client_manager=MagicMock()).diagnose_run(RUN).redacted_report()

    def test_summary_cannot_distinguish_oom_roles(self):
        for case in ("A", "B"):
            self.assertEqual(self.summary(case), fixture("summary"))
        self.assertCountEqual(self.summary("J")["findings"], self.summary("K")["findings"])


class TestIncidents(TestCase):
    @skipUnless(hasattr(SparkOnK8S, "inspect_run"), "Requires the new run inspection API")
    def test_inspect_cli_matches_public_reports(self):
        with TemporaryDirectory() as directory:
            receipt = Path(directory) / "receipt.json"
            RUN.save_receipt(receipt)
            for case in PODS:
                api = simulated_api(case)
                with (
                    self.subTest(case=case),
                    patch.object(KubernetesClientManager, "client", MagicMock()),
                    patch.object(k8s, "CoreV1Api", return_value=api),
                ):
                    result = CliRunner().invoke(
                        run_cli, ["inspect", str(receipt), "--omit-time", "--output", "json"]
                    )
                    self.assertEqual(result.exit_code, {"F": 1, "G": 4, "H": 5}.get(case, 0), result.output)
                    self.assertNotIn("private-", result.output)
                    self.assertEqual(json.loads(result.stdout), fixture(case))
                    api.read_namespaced_pod.assert_called_once()
                    if case in ("F", "G", "H"):
                        self.assertEqual(len(api.method_calls), 1)

    def test_oom_attribution_requires_role_and_attempt(self):
        for case, role in (("A", "driver"), ("B", "executor"), ("J", "driver"), ("K", "executor")):
            findings = fixture(case)["findings"]
            observed = [(f["pod_role"], f["attempt"]) for f in findings if f["code"] == "oom_killed"]
            self.assertEqual(observed, [(role, "current")])
        for case in ("A", "J", "K"):
            self.assertEqual(fixture(case)["driver_phase"], "Failed")
        for case in ("B", "I"):
            self.assertEqual(fixture(case)["driver_phase"], "Running")
        (previous,) = fixture("I")["findings"]
        self.assertEqual((previous["pod_role"], previous["attempt"]), ("executor", "previous"))
        self.assertEqual(previous["severity"], "warning")
        self.assertEqual([f["code"] for f in fixture("D")["findings"]], ["container_failed"])

    def test_limits_on_inference(self):
        self.assertEqual(fixture("C")["driver_phase"], "Pending")
        self.assertEqual(fixture("C")["coverage"]["gaps"], ["events_denied"])
        self.assertTrue(fixture("C")["coverage"]["incomplete"])
        self.assertIn("verify_image_access", fixture("C")["next_checks"])
        self.assertEqual(fixture("E")["driver_phase"], "Succeeded")
        self.assertEqual(fixture("E")["output_verification"], "unknown")
        for case, code in (("F", "identity_mismatch"), ("G", "not_found"), ("H", "timeout")):
            self.assertEqual(fixture(case)["error"], {"code": code})
            self.assertNotIn("driver_phase", fixture(case))
