"""Private observation and replay of one receipt, without a real cluster."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock, Mock

import pytest
from click.testing import CliRunner
from kubernetes import client as k8s
from spark_on_k8s.cli.run import run_cli
from spark_on_k8s.evidence import (
    capture_run,
    compare_runs,
    driver_facts,
    load_bundle,
    review_run,
    validate_bundle,
)
from spark_on_k8s.k8s.sync_client import KubernetesClientManager
from spark_on_k8s.utils.run import RunHandle

RUN = RunHandle(namespace="private", app_id="private-app", driver_pod="private-pod", driver_uid="private-uid")
FIXTURE = Path(__file__).parent / "fixtures" / "evidence.json"


@pytest.fixture
def api(monkeypatch):
    core = Mock()
    now = datetime.now(UTC)
    driver = k8s.V1Container(
        name="renamed",
        image="hidden-image",
        args=[
            "driver",
            "--master",
            "hidden-url",
            "--class",
            "hidden-class",
            "--conf",
            "spark.app.name=hidden-name",
            "--conf",
            "spark.hadoop.password=hidden-password",
            "--conf",
            "spark.driver.memory=1g",
            "--conf",
            "spark.dynamicAllocation.enabled=false",
            "--conf",
            "spark.executor.instances=3",
            "local:///hidden-job.py",
            "--conf",
            "spark.executor.instances=100",
            "hidden-argument",
        ],
        env=[k8s.V1EnvVar(name="HIDDEN", value="hidden-value")],
        resources=k8s.V1ResourceRequirements(
            requests={"cpu": "500m", "memory": "1536Mi"},
            limits={"cpu": "1", "memory": "2Gi"},
        ),
    )
    state = k8s.V1ContainerStateTerminated(
        exit_code=0, reason="Completed", finished_at=now - timedelta(minutes=2)
    )
    status = k8s.V1ContainerStatus(
        name="renamed",
        image="hidden-image",
        image_id="hidden-runtime-image",
        restart_count=0,
        ready=False,
        state=k8s.V1ContainerState(terminated=state),
    )
    core.read_namespaced_pod.return_value = k8s.V1Pod(
        metadata=k8s.V1ObjectMeta(
            name=RUN.driver_pod,
            uid=RUN.driver_uid,
            namespace=RUN.namespace,
            creation_timestamp=now - timedelta(hours=1),
            labels={"spark-role": "driver", "spark-app-id": RUN.app_id},
            annotations={"hidden": "hidden-annotation"},
        ),
        spec=k8s.V1PodSpec(
            containers=[k8s.V1Container(name="driver", image="hidden-sidecar"), driver],
            active_deadline_seconds=7200,
        ),
        status=k8s.V1PodStatus(phase="Succeeded", container_statuses=[status], message="hidden-text"),
    )
    core.list_namespaced_pod.return_value = k8s.V1PodList(items=[])
    core.list_namespaced_event.return_value = k8s.CoreV1EventList(items=[])
    monkeypatch.setattr(k8s, "CoreV1Api", Mock(return_value=core))
    monkeypatch.setattr(KubernetesClientManager, "client", MagicMock())
    return core


def owner_check():
    return {
        "schema_version": 1,
        "run": RUN.to_dict(),
        "source": "commit_manifest",
        "result": "passed",
        "checked_at": (datetime.now(UTC) - timedelta(minutes=1)).isoformat(),
    }


def invoke(command, *args, exit_code=0):
    result = CliRunner().invoke(run_cli, [command, *map(str, args), "--output", "json"])
    assert result.exit_code == exit_code, (result.exception, result.output)
    assert "private" not in result.output and "hidden" not in result.output
    document = json.loads(result.stdout)
    assert document["operation"] == f"run_{command}"
    return document


def test_private_capture_and_offline_review_after_cleanup(api, tmp_path):
    receipt = tmp_path / "receipt.json"
    RUN.save_receipt(receipt)
    path, owner = tmp_path / "bundle.json", tmp_path / "assertion.json"
    check = owner_check()
    owner.write_text(json.dumps(check))
    result = invoke("capture", receipt, path, "--output-check", owner, "--pod-limit", 2, "--event-limit", 3)
    assert [call[0] for call in api.method_calls] == [
        "read_namespaced_pod",
        "list_namespaced_pod",
        "list_namespaced_event",
    ]
    assert api.list_namespaced_pod.call_args.kwargs["limit"] == 2
    assert api.list_namespaced_event.call_args.kwargs["limit"] == 3
    assert path.stat().st_mode & 0o777 == 0o600
    assert "hidden" not in path.read_text()
    bundle = load_bundle(path)
    assert result == {
        "operation": "run_capture",
        "schema_version": 1,
        "error": None,
        "captured_at": bundle["incident"]["captured_at"],
    }
    assert bundle["run"] == RUN.to_dict() and bundle["output_check"] == check
    assert bundle["facts"]["driver_image_sha256"] != bundle["facts"]["driver_image_id_sha256"]
    api.reset_mock()
    api.read_namespaced_pod.side_effect = k8s.ApiException(status=404)
    review = invoke("review", path)
    assert review == review_run(bundle)
    assert review["output_check"] == {key: check[key] for key in ("source", "result", "checked_at")}
    assert review["incident"]["output_verification"] == "unknown"
    assert review["incident"]["driver_phase"] == "Succeeded"
    assert review["facts"]["driver_cpu_request_cores"] == 0.5
    assert review["facts"]["driver_memory_limit_mib"] == 2048
    assert review["facts"]["spark.driver.memory"] == 1024
    assert review["facts"]["spark.dynamicAllocation.enabled"] is False
    assert review["facts"]["spark.executor.instances"] == 3
    assert review["facts"]["max_runtime_seconds"] == 7200
    assert "_sha256" not in json.dumps(review)
    assert not api.method_calls


def test_comparison_distinguishes_changed_from_unknown_with_incomplete_reads(api, tmp_path):
    before_path, after_path = tmp_path / "before", tmp_path / "after"
    before = capture_run(RUN, before_path)
    driver = api.read_namespaced_pod.return_value
    driver.spec.containers[1].image = "hidden-new-image"
    driver.spec.containers[1].resources.requests = {"memory": "2Gi"}
    driver.status.phase = "Failed"
    driver.status.container_statuses[0].state.terminated.reason = "OOMKilled"
    api.list_namespaced_event.side_effect = k8s.ApiException(status=403, reason="hidden-error")
    after = capture_run(RUN, after_path)
    assert "hidden" not in after_path.read_text()
    api.reset_mock()
    comparison = invoke("compare", before_path, after_path)
    assert comparison == compare_runs(before, after)
    assert not api.method_calls
    assert comparison["same_recorded_identity"] is True
    assert comparison["changed_facts"] == ["driver_image_sha256", "driver_memory_request_mib"]
    assert before["facts"]["driver_image_sha256"] not in json.dumps(comparison)
    assert "driver_cpu_request_cores" in comparison["unknown_facts"]
    assert comparison["before"]["output_check"] is None
    assert comparison["after"]["incident"]["coverage"]["gaps"] == ["events_denied"]
    assert "check_memory" in comparison["after"]["incident"]["next_checks"]
    assert compare_runs(before, load_bundle(FIXTURE))["same_recorded_identity"] is False


def test_name_reuse_no_file_and_no_followup_reads(api, tmp_path):
    receipt, path = tmp_path / "receipt", tmp_path / "private-file"
    RUN.save_receipt(receipt)
    api.read_namespaced_pod.return_value.metadata.uid = "private-replacement"
    assert invoke("capture", receipt, path, exit_code=1) == {
        "schema_version": 1,
        "operation": "run_capture",
        "error": {"code": "identity_mismatch"},
    }
    assert len(api.method_calls) == 1
    assert list(tmp_path.iterdir()) == [receipt]


def test_atomic_publication_never_replaces_existing_or_racing_file(api, tmp_path):
    path = tmp_path / "bundle"
    api.list_namespaced_event.side_effect = lambda **kwargs: (
        path.write_text("original") and k8s.CoreV1EventList(items=[])
    )
    with pytest.raises(FileExistsError):
        capture_run(RUN, path)
    api.reset_mock()
    with pytest.raises(FileExistsError):
        capture_run(RUN, path)
    assert not api.method_calls
    assert path.read_text() == "original" and list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize("case", ["stale", "future", "earlier", "running", "mismatched", "missing", "extra"])
def test_assertions_fail_closed_before_publication(api, tmp_path, case):
    check = owner_check()
    pod = api.read_namespaced_pod.return_value
    terminated = pod.status.container_statuses[0].state.terminated
    if case == "stale":
        terminated.finished_at = datetime.now(UTC) - timedelta(minutes=30)
        check["checked_at"] = (datetime.now(UTC) - timedelta(minutes=16)).isoformat()
    elif case == "future":
        check["checked_at"] = (datetime.now(UTC) + timedelta(minutes=1)).isoformat()
    elif case == "earlier":
        check["checked_at"] = (terminated.finished_at - timedelta(seconds=1)).isoformat()
    elif case == "running":
        pod.status.phase = "Running"
    elif case == "mismatched":
        check["run"]["driver_uid"] = "previous"
    elif case == "missing":
        terminated.finished_at = None
    else:
        check["logs"] = "hidden"
    with pytest.raises(ValueError):
        capture_run(RUN, tmp_path / "bundle", output_check=check)
    assert not list(tmp_path.iterdir())


def test_changes_to_the_supplied_check_during_capture_are_ignored(api, tmp_path):
    check, path = owner_check(), tmp_path / "bundle"
    original = json.loads(json.dumps(check))

    def events(**_):
        check["run"]["driver_uid"] = "changed"
        check["result"] = "changed"
        return k8s.CoreV1EventList(items=[])

    api.list_namespaced_event.side_effect = events
    bundle = capture_run(RUN, path, output_check=check)
    assert check != original
    assert bundle["output_check"] == original
    assert load_bundle(path) == bundle


@pytest.mark.parametrize(
    "case, code",
    [
        ("exists", "destination_exists"),
        ("race", "destination_exists"),
        ("directory", "destination_unavailable"),
        ("receipt", "invalid_receipt"),
        ("no_uid", "invalid_receipt"),
        ("fields", "invalid_output_check"),
        ("other_run", "invalid_output_check"),
        ("unreadable", "invalid_output_check"),
        ("nested_receipt", "invalid_receipt"),
        ("nested_check", "invalid_output_check"),
        ("early", "output_check_rejected"),
    ],
)
def test_capture_names_the_local_problem_without_details(api, tmp_path, case, code):
    receipt, owner, path = tmp_path / "receipt", tmp_path / "private-owner", tmp_path / "private-bundle"
    RUN.save_receipt(receipt)
    check, contacted = owner_check(), case in {"race", "early"}
    if case == "exists":
        path.write_text("original")
    elif case == "race":
        api.list_namespaced_event.side_effect = lambda **_: (
            path.write_text("original") and k8s.CoreV1EventList(items=[])
        )
    elif case == "directory":
        path = tmp_path / "private-missing" / "bundle"
    elif case == "receipt":
        receipt.write_text("hidden")
    elif case == "no_uid":
        receipt.write_text(json.dumps({"schema_version": 1, "run": {**RUN.to_dict(), "driver_uid": None}}))
    elif case == "fields":
        check["logs"] = "hidden"
    elif case == "other_run":
        check["run"]["driver_uid"] = "hidden"
    elif case == "early":
        check["checked_at"] = (datetime.now(UTC) - timedelta(minutes=5)).isoformat()
    owner.write_text("hidden" if case == "unreadable" else json.dumps(check))
    if case.startswith("nested"):
        # Valid sizes can still exceed the JSON parser's recursion limit.
        (receipt if case == "nested_receipt" else owner).write_text("[" * 60_000)
    assert invoke("capture", receipt, path, "--output-check", owner, exit_code=1) == {
        "schema_version": 1,
        "operation": "run_capture",
        "error": {"code": code},
    }
    assert bool(api.method_calls) is contacted
    assert path.read_text() == "original" if case in {"exists", "race"} else not path.exists()


def test_finish_before_pod_creation_cannot_support_an_output_check(api, tmp_path):
    pod = api.read_namespaced_pod.return_value
    created = pod.metadata.creation_timestamp
    pod.status.container_statuses[0].state.terminated.finished_at = created - timedelta(seconds=1)

    observation = capture_run(RUN, tmp_path / "observation")
    assert observation["incident"]["driver_phase"] == "Succeeded"
    assert observation["provenance"]["driver_created_at"] == created.isoformat()
    assert observation["provenance"]["driver_finished_at"] is None

    with pytest.raises(ValueError):
        capture_run(RUN, tmp_path / "with-check", output_check=owner_check())
    assert not (tmp_path / "with-check").exists()


@pytest.mark.parametrize(
    "section,key,value",
    [
        ("output_check", "result", "hidden"),
        ("output_check", "checked_at", "2020-01-01T10:00:00+00:00"),
        ("run", "driver_uid", "different"),
        ("incident", "driver_phase", "private"),
        ("incident", "output_verification", "verified"),
        ("incident", "next_checks", ["hidden"]),
        ("incident", "findings", [{"code": "hidden"}]),
        ("facts", "driver_cpu_limit_cores", True),
        ("facts", "driver_memory_limit_mib", float("inf")),
        ("facts", "app_name_sha256", "hidden"),
        ("facts", "spark.secret", "hidden"),
        ("provenance", "completed_at", "9999-01-01T00:00:00+00:00"),
        ("provenance", "started_at", "2025-01-01T00:00:00+00:00hidden"),
    ],
)
def test_offline_review_does_not_trust_bundle_fields(section, key, value):
    bundle = load_bundle(FIXTURE)
    bundle[section][key] = value
    with pytest.raises(ValueError):
        validate_bundle(bundle)
    with pytest.raises(ValueError):
        compare_runs(load_bundle(FIXTURE), bundle)


def test_refuse_symlink_oversized_and_duplicate_json_keys(tmp_path):
    path = tmp_path / "private-bundle"
    path.symlink_to(FIXTURE.resolve())
    assert invoke("review", path, exit_code=1)["error"] == {"code": "operation_error"}
    path.unlink()
    for data in [FIXTURE.read_text() + " " * 131072, '{"kind":"hidden",' + FIXTURE.read_text()[1:]]:
        path.write_text(data)
        assert invoke("compare", FIXTURE, path, exit_code=1)["error"] == {"code": "operation_error"}


def test_ambiguous_spec_and_unsupported_quantities_are_unknown():
    first = {
        "name": "left",
        "image": "hidden",
        "resources": {"requests": {"cpu": "NaN", "memory": "unknown"}},
    }
    spec = {"containers": [first, {"name": "right"}], "activeDeadlineSeconds": 300}
    assert driver_facts({"spec": spec})["driver_image_sha256"] is None
    first["args"] = [
        "driver",
        "--conf",
        "spark.executor.instances=1",
        "--conf",
        "spark.executor.instances=2",
        "job",
    ]
    facts = driver_facts({"spec": spec})
    assert facts["driver_image_sha256"] and facts["max_runtime_seconds"] == 300
    assert facts["driver_cpu_request_cores"] is facts["driver_memory_request_mib"] is None
    assert facts["spark.executor.instances"] is None


@pytest.mark.parametrize(
    "tail",
    [
        pytest.param(["--unknown", "value", "job.py"], id="unsupported-option"),
        pytest.param(["--class"], id="missing-option-value"),
        pytest.param([], id="missing-application"),
    ],
)
def test_incomplete_launcher_keeps_pod_facts_but_discards_partial_spark_settings(tail):
    driver = {
        "name": "driver",
        "args": ["driver", "--conf", "spark.executor.instances=3", *tail],
        "resources": {"requests": {"cpu": "500m"}},
    }
    facts = driver_facts({"spec": {"containers": [driver]}})
    assert facts["driver_cpu_request_cores"] == 0.5
    assert facts["spark.executor.instances"] is None
    assert facts["app_path_sha256"] is None


def test_review_does_not_alias_mutable_private_fields():
    bundle = load_bundle(FIXTURE)
    review = review_run(bundle)
    comparison = compare_runs(bundle, bundle)
    bundle["incident"]["coverage"]["private"] = "hidden"
    bundle["provenance"]["private"] = "hidden"
    assert "hidden" not in json.dumps([review, comparison])


@pytest.mark.parametrize("role,count", [("driver", 2), ("executor", 1)])
def test_counts_respect_number_of_main_containers_in_inspected_pods(role, count):
    bundle = load_bundle(FIXTURE)
    bundle["incident"].update(
        findings=[
            {
                "code": "oom_killed",
                "pod_role": role,
                "container_class": "main",
                "attempt": "previous",
                "severity": "warning",
                "count": count,
            }
        ],
        next_checks=["check_memory"],
    )
    with pytest.raises(ValueError):
        review_run(bundle)


def test_driver_facts_do_not_inherit_the_callers_decimal_context():
    from decimal import localcontext

    container = {"name": "d", "resources": {"requests": {"cpu": "1250m", "memory": "1436Mi"}}}
    with localcontext(prec=2):
        facts = driver_facts({"spec": {"containers": [container]}})
    assert facts["driver_cpu_request_cores"] == 1.25
    assert facts["driver_memory_request_mib"] == 1436
