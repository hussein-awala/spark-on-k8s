from __future__ import annotations

import json
from unittest.mock import patch

import pytest
from click.testing import CliRunner
from spark_on_k8s.cli.job import job_cli
from spark_on_k8s.diagnostics import Diagnosis


@pytest.fixture
def plans(tmp_path):
    """Use actual CLI snapshots, including fields that must stay out of an agent report."""
    source = tmp_path / "private-job.yaml"
    paths = [tmp_path / "private-baseline.json", tmp_path / "private-candidate.json"]
    with patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client") as connect:
        for path, overhead in zip(paths, ("512m", "1g"), strict=True):
            source.write_text(
                f"""apiVersion: spark-on-k8s/v1
kind: SparkJob
metadata:
  name: private-job
spec:
  image: private:spark
  app_path: local:///private-job.py
  spark_conf:
    spark.executor.memoryOverhead: {overhead}
"""
            )
            result = CliRunner().invoke(job_cli, ["plan", str(source), "--output", "json"])
            assert result.exit_code == 0, result.output
            assert json.loads(result.stdout)["preview"] is True
            assert "private-job" in result.stdout
            path.write_text(result.stdout)
        yield paths
        connect.assert_not_called()


@pytest.mark.parametrize("with_evidence", [False, True])
def test_compare_projects_real_plans_with_and_without_optional_evidence(plans, tmp_path, with_evidence):
    from spark_on_k8s.tuning import analyze_spark_resources

    before = [path.read_bytes() for path in plans]
    args = ["compare", *map(str, plans)]
    incident = costs = None
    if with_evidence:
        incident = Diagnosis("private", "private-app", "private-driver", inspected_pods=1).incident_report()
        costs = {
            "baseline_seconds": 3600,
            "candidate_seconds": 1800,
            "cpu_core_hour_usd": 0.1,
            "memory_gib_hour_usd": 0.01,
        }
        for option, data in [("--incident", incident), ("--costs", costs)]:
            path = tmp_path / f"private{option}.json"
            path.write_text(json.dumps(data))
            args.extend([option, str(path)])
        args.extend(["--output", "json"])

    result = CliRunner().invoke(job_cli, args)
    assert result.exit_code == 0, result.output
    assert "private" not in result.output
    report = json.loads(result.stdout)
    assert report["operation"] == "analyze_spark_resources"
    assert report["schema_version"] == 1
    assert report["error"] is None
    assert report == analyze_spark_resources(*map(json.loads, before), incident=incident, costs=costs)
    assert [path.read_bytes() for path in plans] == before


def assert_invalid(result):
    assert result.exit_code == 1, result.output
    assert json.loads(result.stdout) == {
        "schema_version": 1,
        "operation": "analyze_spark_resources",
        "error": {"code": "invalid_input"},
    }
    assert "private" not in result.output


@pytest.mark.parametrize(
    "issue", ["missing", "directory", "symlink", "utf8", "duplicate", "nan", "overflow", "too_large"]
)
def test_compare_rejects_unreadable_or_ambiguous_snapshot(plans, tmp_path, issue):
    baseline, candidate = plans
    if issue == "missing":
        baseline = tmp_path / "private-missing.json"
    elif issue == "directory":
        baseline = tmp_path / "private-directory"
        baseline.mkdir()
    elif issue == "symlink":
        link = tmp_path / "private-link.json"
        link.symlink_to(baseline)
        baseline = link
    elif issue == "too_large":
        baseline.write_bytes(baseline.read_bytes().ljust(2 * 1024 * 1024 + 1))
    else:
        # Keep the capacity valid so an overly permissive JSON decoder would silently succeed.
        extra = {
            "utf8": b'"private":"\xff",',
            "duplicate": b'"private":{"key":0,"key":0},',
            "nan": b'"private":NaN,',
            "overflow": b'"private":1e9999,',
        }[issue]
        baseline.write_bytes(baseline.read_bytes().replace(b"{", b"{" + extra, 1))
    assert_invalid(CliRunner().invoke(job_cli, ["compare", str(baseline), str(candidate)]))


@pytest.mark.parametrize("option", ["--costs", "--incident"])
@pytest.mark.parametrize("document", ['{"private": "do not disclose"}', "null"])
def test_compare_refuses_invalid_optional_input_instead_of_ignoring_it(plans, tmp_path, option, document):
    # JSON null in a supplied file must not become the SDK's default for an omitted option.
    path = tmp_path / "private-input.json"
    path.write_text(document)
    assert_invalid(CliRunner().invoke(job_cli, ["compare", *map(str, plans), option, str(path)]))
