from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import Mock

import pytest
from click.testing import CliRunner
from spark_on_k8s.cli.job import job_cli
from spark_on_k8s.cli.sql import sql_cli


@pytest.mark.parametrize("command", [job_cli, sql_cli], ids=["job", "sql"])
@pytest.mark.parametrize("output", ["json", "text"])
def test_interrupt_while_reading_submission_input(command, output, monkeypatch, tmp_path):
    source = tmp_path / "input"
    source.touch()
    receipt = tmp_path / "run.json"
    open_file = Path.open

    def interrupt_input(path, *args, **kwargs):
        if path == source:
            raise KeyboardInterrupt
        return open_file(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", interrupt_input)
    submit = Mock()
    monkeypatch.setattr("spark_on_k8s.client.SparkOnK8S.submit_app", submit)
    flags = [] if command is job_cli else ["--namespace", "analytics", "--image", "spark:test", "--file"]
    result = CliRunner().invoke(
        command, ["submit", *flags, str(source), "--receipt-file", str(receipt), "--output", output]
    )

    namespace = "" if command is job_cli else "analytics"
    _assert_interrupted(result, output, namespace, submit, receipt)


@pytest.mark.parametrize(
    ("command", "target"),
    [
        (job_cli, "spark_on_k8s.jobs.yaml.safe_dump"),
        (job_cli, "spark_on_k8s.jobs.JobSpec.client"),
        (sql_cli, "spark_on_k8s.cli.sql.submission_waiter"),
        (sql_cli, "spark_on_k8s.client.PodResources"),
        (sql_cli, "spark_on_k8s.client.SparkOnK8S.__init__"),
    ],
    ids=["job-template", "job-client", "sql-waiter", "sql-resources", "sql-client"],
)
@pytest.mark.parametrize("output", ["json", "text"])
def test_interrupt_during_submission_setup(command, target, output, monkeypatch, tmp_path):
    if command is job_cli:
        source = tmp_path / "job.yaml"
        source.write_text(
            """apiVersion: spark-on-k8s/v1
kind: SparkJob
metadata: {name: daily}
spec:
  namespace: analytics
  image: spark:test
  app_path: local:///app.py
  executor_pod_template:
    apiVersion: v1
    kind: Pod
    spec:
      containers: [{name: executor}]
"""
        )
        flags = [str(source)]
    else:
        flags = ["--namespace", "analytics", "--image", "spark:test", "--sql", "SELECT 1"]

    receipt = tmp_path / "run.json"
    submit = Mock()
    interrupt = Mock(side_effect=KeyboardInterrupt)
    monkeypatch.setattr("spark_on_k8s.client.SparkOnK8S.submit_app", submit)
    monkeypatch.setattr(target, interrupt)
    result = CliRunner().invoke(
        command, ["submit", *flags, "--receipt-file", str(receipt), "--output", output]
    )

    interrupt.assert_called_once()
    _assert_interrupted(result, output, "analytics", submit, receipt)


def _assert_interrupted(result, output, namespace, submit, receipt):
    assert result.exit_code == 130
    submit.assert_not_called()
    assert not receipt.exists()
    if output == "json":
        payload = json.loads(result.stdout)
        assert payload["schema_version"] == 1
        assert payload["operation"] == "submit"
        assert payload["namespace"] == namespace
        assert payload["run"] is None and payload["status"] is None
        assert payload["error"]["code"] == "interrupted"
        assert result.stderr == ""
    else:
        assert result.stdout == ""
        assert "Interrupted" in result.stderr
