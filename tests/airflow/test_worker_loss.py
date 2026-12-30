"""Exercise the crash fixture and its evidence checks without a Kubernetes cluster."""

from __future__ import annotations

import io
import runpy
import signal
import subprocess
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from spark_on_k8s.utils.console_models import AirflowTaskContext

from conftest import AIRFLOW_INSTALLED

pytestmark = pytest.mark.skipif(not AIRFLOW_INSTALLED, reason="Airflow extra is not installed")

DAGS = Path(__file__).parents[1] / "integration" / "airflow" / "dags"


@pytest.fixture
def worker(monkeypatch, tmp_path):
    receipt = tmp_path / "driver"
    for key, value in {
        "CASE": "worker-reattach",
        "NAMESPACE": "test",
        "SPARK_VERSION": "4.0.5",
        "SPARK_IMAGE": "test",
        "WORKER_RECEIPT": str(receipt),
    }.items():
        monkeypatch.setenv("AIRFLOW_K8S_" + key, value)
    module = runpy.run_path(str(DAGS / "lifecycle.py"))
    task = module["dag"].get_task("spark")
    identity = AirflowTaskContext(dag_id=task.dag_id, task_id=task.task_id, run_id="run", try_number=1)
    return task, identity, receipt, module


def test_signal_before_xcom_requires_matching_driver_on_retry(worker, monkeypatch):
    task, identity, receipt, module = worker
    evidence = module["recovery_evidence"]
    # Substitute only the cluster submission in this unit test. The OS must report a real SIGKILL.
    script = receipt.parent / "worker.py"
    script.write_text(
        "import json, os, signal, sys\n"
        "from pathlib import Path\n"
        "assert sys.argv[1:] == ['--submit-worker']\n"
        "assert json.load(sys.stdin)['try_number'] == 1\n"
        "Path(os.environ['AIRFLOW_K8S_WORKER_RECEIPT']).write_text('uid')\n"
        "os.kill(os.getpid(), signal.SIGKILL)\n"
    )
    monkeypatch.setitem(task._submit_new_job.__globals__, "__file__", str(script))
    with pytest.raises(module["AirflowException"], match="died by SIGKILL"):
        task._submit_new_job({"ti": identity})
    retry = SimpleNamespace(try_number=2)
    assert evidence(retry, identity, {"uid"}, "uid") == {
        "submission_worker_signal": "SIGKILL",
        "submitted_driver_uid": "uid",
        "task_try_number": 2,
    }
    for observed, final in [({"uid", "duplicate"}, "uid"), ({"uid"}, "replacement")]:
        with pytest.raises(AssertionError, match="Driver replaced"):
            evidence(retry, identity, observed, final)
    with pytest.raises(AssertionError):
        evidence(identity, identity, {"uid"}, "uid")


@pytest.mark.parametrize(("exit_code", "submitted"), [(0, True), (1, True), (-signal.SIGKILL, False)])
def test_wrong_exit_or_missing_receipt_fails_without_retry(worker, exit_code, submitted):
    task, identity, receipt, module = worker
    if submitted:
        receipt.write_text("uid")
    with (
        patch.object(subprocess, "run", return_value=SimpleNamespace(returncode=exit_code)) as run,
        pytest.raises(module["AirflowFailException"], match="Expected SIGKILL"),
    ):
        task._submit_new_job({"ti": identity})
    assert run.call_args.kwargs["timeout"] == 90
    assert not receipt.with_suffix(".verified").exists()


def test_retry_cannot_submit_another_driver(worker):
    task, identity, _, module = worker
    with (
        patch.object(subprocess, "run") as run,
        pytest.raises(module["AirflowFailException"], match="second driver"),
    ):
        task._submit_new_job({"ti": identity.model_copy(update={"try_number": 2})})
    run.assert_not_called()


def test_worker_timeout_is_not_a_confirmed_loss(worker):
    task, identity, receipt, module = worker
    with (
        patch.object(subprocess, "run", side_effect=subprocess.TimeoutExpired("worker", 90)),
        pytest.raises(module["AirflowFailException"], match="timed out"),
    ):
        task._submit_new_job({"ti": identity})
    assert not receipt.with_suffix(".verified").exists()


@pytest.mark.parametrize("matched", [False, True])
def test_worker_records_live_uid_only_for_its_task_before_kill(worker, matched):
    task, identity, receipt, module = worker
    task._driver_pod_name = "driver"
    labels = {"spark-on-k8s.io/airflow-task-key": identity.task_key() if matched else "other"}
    with (
        patch("sys.stdin", io.StringIO(identity.model_dump_json())),
        patch.object(module["SparkOnK8SOperator"], "_submit_new_job") as submit,
        patch.object(module["config"], "load_incluster_config"),
        patch.object(module["k8s"], "CoreV1Api") as api,
        patch("os.kill") as kill,
    ):
        read = api.return_value.read_namespaced_pod
        read.return_value.metadata = SimpleNamespace(labels=labels, uid="original")
        if matched:
            module["submit_worker"]()
            assert receipt.read_text() == "original"
            kill.assert_called_once_with(module["os"].getpid(), signal.SIGKILL)
        else:
            with pytest.raises(AssertionError):
                module["submit_worker"]()
            assert not receipt.exists()
            kill.assert_not_called()
        submit.assert_called_once_with(task, {"ti": identity})
        read.assert_called_once_with("driver", "test", _request_timeout=module["REQUEST_TIMEOUT"])
