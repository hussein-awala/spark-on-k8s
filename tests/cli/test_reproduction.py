"""Both offline projections must stay safe to share even when the source files are private."""

from __future__ import annotations

import json
import socket
from pathlib import Path

import pytest
import yaml
from click.testing import CliRunner
from spark_on_k8s.cli.run import run_cli
from spark_on_k8s.evidence import load_bundle
from spark_on_k8s.k8s.sync_client import KubernetesClientManager
from spark_on_k8s.notifications import render_notification

EVIDENCE = Path(__file__).parents[1] / "fixtures" / "evidence.json"
JOB = Path(__file__).parents[2] / "integrations" / "mcp" / "examples" / "job.yaml"


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("Offline projection attempted Kubernetes or network access")

    monkeypatch.setattr(KubernetesClientManager, "client", forbidden)
    monkeypatch.setattr(socket.socket, "connect", forbidden)


def invoke(command, *args, status=0):
    result = CliRunner().invoke(run_cli, [command, *map(str, args)])
    assert result.exit_code == status, (result.exception, result.output)
    assert result.stderr == ""
    data = json.loads(result.stdout)
    assert data["operation"] == "run_" + command and data["schema_version"] == 1
    assert (data["error"] is None) == (status == 0)
    for private in ("manifest-audit", "recorded-driver", "sha256", "demo", "private-value", "namespace="):
        assert private not in result.stdout
    return data


def test_reproduction_requires_explicit_plan_and_compares_effective_profile():
    args = [str(EVIDENCE), "--job", str(JOB)]
    assert CliRunner().invoke(run_cli, ["reproduce", *args]).exit_code == 2
    data = invoke("reproduce", *args, "--plan-only")
    assert data["plan_only"] and not data["runtime_image_verified"]
    assert data["driver_image_reference"] == "same"
    assert data["changed_settings"] == [
        {"field": "spark.executor.memoryOverhead", "recorded": 1024, "proposed": 512}
    ]
    assert "resolve_original_image_digest" in data["required_checks"]
    profile = invoke("reproduce", *args, "--profile", "more-overhead", "--plan-only")
    assert profile["changed_settings"] == []
    assert profile["proposed_peak_requests"]["memory_mib"] > data["proposed_peak_requests"]["memory_mib"]


def test_changed_image_and_uncomparable_settings(tmp_path):
    job = yaml.safe_load(JOB.read_text())
    job["kubernetes"] = {"config_file": "private-value"}
    job["spec"].update(
        image="private-value@sha256:" + "a" * 64,
        app_arguments=["private-value"],
        spark_conf={"spark.kubernetes.driverEnv.TEST": "private-value", "spark.sql.shuffle.partitions": 300},
    )
    job_path = tmp_path / "job.yaml"
    job_path.write_text(yaml.safe_dump(job))
    data = invoke("reproduce", EVIDENCE, "--job", job_path, "--plan-only")
    assert data["driver_image_reference"] == "changed" and data["proposed_digest_pinned"]
    assert "spark.sql.shuffle.partitions" in data["uncomparable_settings"]
    assert "resolve_original_image_digest" in data["required_checks"]


def test_missing_image_fingerprint_requires_independent_verification(tmp_path):
    bundle = load_bundle(EVIDENCE)
    bundle["facts"]["driver_image_sha256"] = None
    path = tmp_path / "evidence.json"
    path.write_text(json.dumps(bundle))
    plan = invoke("reproduce", path, "--job", JOB, "--plan-only")
    assert plan["driver_image_reference"] == "unknown"
    assert not plan["runtime_image_verified"]
    assert "resolve_original_image_digest" in plan["required_checks"]


@pytest.mark.parametrize("reason", ["name", "override", "path", "namespace", "dynamic", "missing", "invalid"])
def test_failed_match_or_bad_input_produces_only_an_error_code(tmp_path, reason):
    bundle = load_bundle(EVIDENCE)
    job = yaml.safe_load(JOB.read_text())
    if reason == "name":
        job["metadata"]["name"] = "private--value"
    elif reason == "override":
        job["spec"]["spark_conf"] = {"spark.app.name": job["metadata"]["name"]}
        job["metadata"]["name"] = "private-value"
    elif reason == "path":
        job["spec"]["app_path"] = "private-value"
    elif reason == "namespace":
        job["spec"]["namespace"] = "private-value"
    elif reason == "dynamic":
        job["spec"]["spark_conf"] = {"spark.kubernetes.namespace": "$(ENV)"}
    elif reason == "missing":
        bundle["facts"]["app_name_sha256"] = None
    else:
        job["spec"]["private-value"] = 42
    path = tmp_path / "job.yaml"
    path.write_text(yaml.safe_dump(job))
    evidence = tmp_path / "evidence.json"
    evidence.write_text(json.dumps(bundle))
    data = invoke("reproduce", evidence, "--job", path, "--plan-only", status=1)
    assert set(data) == {"schema_version", "operation", "error"}
    assert data["error"] == {"code": "operation_error" if reason == "invalid" else "identity_mismatch"}


@pytest.mark.parametrize("format", ["webhook", "slack", "teams"])
def test_notification_is_a_local_payload_even_with_a_passing_private_output_check(format):
    data = invoke("notification", EVIDENCE, "--format", format)
    assert data["format"] == format
    payload = data["payload"]
    if format == "webhook":
        assert payload["driver_phase"] == "Succeeded" and payload["output_verification"] == "unknown"
        assert payload["airflow_outcome"] is None
    else:
        text = (
            payload["text"] if format == "slack" else payload["attachments"][0]["content"]["body"][0]["text"]
        )
        assert "Succeeded" in text and "Output unverified" in text
    assert "2026-" not in json.dumps(payload)


def test_airflow_outcome_remains_separate_from_inspection():
    event = {"schema_version": 1, "operation": "airflow_incident", "outcome": "detached", "inspection": None}
    assert render_notification(event)["driver_phase"] is None
    event["outcome"] = "cleanup_failed_after_success"
    assert "cleanup failed after Spark succeeded" in render_notification(event, format="slack")["text"]
    event["outcome"] = "observation_error"
    report = load_bundle(EVIDENCE)["incident"]
    report["coverage"].update(pods=2, incomplete=True, gaps=["events_denied"])
    report["next_checks"] = ["check_coverage", "check_memory"]
    report["findings"] = [
        {
            "code": "oom_killed",
            "severity": "error",
            "pod_role": role,
            "container_class": "main",
            "attempt": attempt,
            "count": 1,
        }
        for role in ("driver", "executor")
        for attempt in ("previous", "current")
    ]
    report["findings"].append(
        {
            "code": "collection_incomplete",
            "severity": "warning",
            "pod_role": "driver",
            "container_class": "unknown",
            "attempt": "unknown",
            "count": 1,
        }
    )
    event["inspection"] = report
    payload = render_notification(event)
    assert payload["airflow_outcome"] == "observation_error" and payload["driver_phase"] == "Succeeded"
    assert payload["omitted_groups"] == 2 and payload["findings"][0]["attempt"] == "current"
    text = render_notification(event, format="slack")["text"]
    assert "Observation incomplete" in text and "driver pod, main container" in text


def test_rejected_notification_never_quotes_free_text(tmp_path):
    bundle = load_bundle(EVIDENCE)
    bundle["incident"]["next_checks"] = ["private-value"]
    path = tmp_path / "evidence"
    path.write_text(json.dumps(bundle))
    assert invoke("notification", path, status=1)["error"] == {"code": "operation_error"}
    with pytest.raises(ValueError, match="^Invalid incident report$"):
        render_notification(bundle["incident"], format="slack")


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"schema_version": True}, "Invalid incident"),
        ({"schema_version": 2}, "Invalid Airflow incident"),
        ({"driver_uid": "private-value"}, "Invalid Airflow incident"),
        ({"outcome": "private-value"}, "Invalid Airflow outcome"),
        ({"outcome": "driver_failed"}, "Invalid incident report"),
    ],
)
def test_notification_rejects_malformed_or_private_airflow_events(changes, message):
    event = {"schema_version": 1, "operation": "airflow_incident", "outcome": "detached", "inspection": None}
    with pytest.raises(ValueError, match=f"^{message}$"):
        render_notification(event | changes)


@pytest.mark.parametrize("outcome", ["detached", "cleanup_failed_after_success"])
def test_airflow_handoff_cannot_attach_an_unrelated_successful_snapshot(outcome):
    event = {
        "schema_version": 1,
        "operation": "airflow_incident",
        "outcome": outcome,
        "inspection": load_bundle(EVIDENCE)["incident"],
    }
    with pytest.raises(ValueError, match="^Unexpected inspection$"):
        render_notification(event, format="teams")


def test_notification_format_cannot_be_a_delivery_destination():
    with pytest.raises(ValueError, match="^Unknown notification format$"):
        render_notification(load_bundle(EVIDENCE)["incident"], format="https://example.invalid/private-value")


def test_many_executor_findings_do_not_hide_a_current_driver_failure():
    report = load_bundle(EVIDENCE)["incident"]
    report["coverage"]["pods"] = 4
    report["driver_phase"] = "Failed"
    report["next_checks"] = ["check_memory", "inspect_termination", "verify_image_access"]
    report["findings"] = [
        {
            "code": code,
            "severity": "error",
            "pod_role": "driver" if code == "oom_killed" else "executor",
            "container_class": "main",
            "attempt": "current",
            "count": 1,
        }
        for code in ("container_failed", "crash_loop", "image_pull_failed", "oom_killed")
    ]
    payload = render_notification(report)
    assert payload["findings"][0]["code"] == "oom_killed"
    assert payload["next_checks"][0] == "check_memory"
    assert "1 more finding group omitted" in render_notification(report, format="slack")["text"]
