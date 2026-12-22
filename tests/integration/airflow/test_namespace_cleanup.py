"""An unavailable artifact directory must not strand the disposable kind namespace."""

from __future__ import annotations

import json
import runpy
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest


@pytest.mark.parametrize("integration", ["spark", "airflow"])
@pytest.mark.parametrize("created", [True, False], ids=["diagnostics-failed", "creation-failed"])
def test_cleanup_only_deletes_a_created_namespace(monkeypatch, tmp_path, integration, created):
    path = Path(__file__).parents[1] / integration / "run_kubernetes.py"
    main = runpy.run_path(str(path))["main"]
    runner = main.__globals__
    context = f"kind-{integration}-compat"
    config = MagicMock()
    config.list_kube_config_contexts.return_value = (
        [{"name": context, "context": {"cluster": context}}],
        None,
    )
    monkeypatch.setitem(runner, "config", config)
    clients = MagicMock()
    monkeypatch.setitem(runner, "k8s", clients)
    api = clients.CoreV1Api.return_value
    capture = MagicMock(side_effect=OSError("cannot write artifacts"))
    args = [str(path), "--kubeconfig", "unused", "--artifacts", str(tmp_path), "--spark-version", "4.0.5"]
    if integration == "spark":
        args += ["--image", "fixture"]
        for name in ("KubernetesClientManager", "SparkOnK8S"):
            monkeypatch.setitem(runner, name, MagicMock())
        for name in ("run_case", "run_pending_case", "run_rejected_case", "run_deadline_case"):
            monkeypatch.setitem(runner, name, MagicMock(return_value={}))
        monkeypatch.setitem(runner, "dump_diagnostics", capture)
    else:
        args += ["--spark-image", "fixture", "--airflow-image", "runner", "--airflow-version", "3.4.0"]
        api.read_namespaced_pod.return_value.status.phase = "Succeeded"
        logs = "\n".join(
            runner["PREFIX"] + json.dumps({"scenario": case, "passed": True, "airflow": "3.4.0"})
            for case in runner["CASES"]
        )
        monkeypatch.setitem(runner, "read_logs", lambda *args: logs)
        monkeypatch.setitem(runner, "diagnostics", capture)
    monkeypatch.setattr(sys, "argv", args)
    if not created:
        api.create_namespace.side_effect = RuntimeError("namespace already exists")
        with pytest.raises(RuntimeError, match="namespace already exists"):
            main()
        capture.assert_not_called()
        api.delete_namespace.assert_not_called()
        return
    with pytest.raises(OSError, match="cannot write artifacts"):
        main()
    namespace = api.create_namespaced_service_account.call_args.args[0]
    assert namespace.startswith(f"{integration}-compat-")
    api.delete_namespace.assert_called_once_with(namespace, _request_timeout=runner["REQUEST_TIMEOUT"])
