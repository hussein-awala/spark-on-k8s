"""Check the workflow's actual Core/API selector and the corresponding runtime filters."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from fnmatch import fnmatchcase
from pathlib import Path

import pytest
import yaml

WORKFLOWS = Path(__file__).resolve().parents[1] / ".github/workflows"
BUNDLES = {
    "spark_on_k8s/airflow/ui/static/airflow.js",
    "spark_on_k8s/airflow/ui/static/console.css",
    "spark_on_k8s/airflow/ui/static/licenses.md",
    "spark_on_k8s/api/webserver/static/ui/console.css",
    "spark_on_k8s/api/webserver/static/ui/console.js",
    "spark_on_k8s/api/webserver/static/ui/licenses.md",
}


@pytest.mark.parametrize("workflow", ["spark-compatibility", "airflow-kubernetes", "dbt-kubernetes"])
def test_runtime_pr_filters_exclude_only_known_bundles(workflow):
    triggers = yaml.load((WORKFLOWS / f"{workflow}.yml").read_text(), Loader=yaml.BaseLoader)["on"]
    assert "workflow_dispatch" in triggers
    push = triggers["push"]["paths"]
    assert "spark_on_k8s/**" in push
    assert "uv.lock" in push
    assert not any(path.startswith("!") for path in push)
    pr = triggers["pull_request"]["paths"]
    # Ordered exclusions must follow the package glob and leave all other triggers intact.
    assert [path for path in pr if not path.startswith("!")] == push
    assert {path[1:] for path in pr if path.startswith("!")} == BUNDLES
    for bundle in BUNDLES:
        assert pr.index("spark_on_k8s/**") < pr.index(f"!{bundle}")


@pytest.mark.parametrize(
    ("event", "extra", "pr_size", "macos"),
    [
        ("pull_request", None, None, False),
        ("pull_request", "docs/development.md", None, False),
        ("pull_request", "spark_on_k8s/client.py", None, True),
        ("pull_request", "spark_on_k8s/airflow/ui/static/new.py", None, True),
        ("pull_request", "tests/api/test_ui.py", None, True),
        ("pull_request", "uv.lock", None, True),
        ("pull_request", ".github/workflows/ci.yml", None, True),
        ("pull_request", None, "", True),
        ("pull_request", None, "3001", True),
        ("push", None, "", True),
        ("workflow_dispatch", None, "", True),
    ],
)
def test_core_matrix_for_console_changes(tmp_path, event, extra, pr_size, macos):
    jobs = yaml.safe_load((WORKFLOWS / "ci.yml").read_text())["jobs"]
    steps = {step["id"]: step for step in jobs["changed-files"]["steps"] if "id" in step}
    filters = yaml.safe_load(steps["filter"]["with"]["filters"])
    assert set(filters["ui"]) == BUNDLES | {"frontend/**"}
    files = BUNDLES | {"frontend/src/Logs.tsx", "frontend/tests/console.spec.ts"}
    if extra:
        files.add(extra)

    def matches(name):
        return {file for file in files if any(fnmatchcase(file, pattern) for pattern in filters[name])}

    ui, tests = matches("ui"), matches("tests")
    assert ui and ui <= tests
    output = tmp_path / "output"
    env = {
        **os.environ,
        "GITHUB_EVENT_NAME": event,
        "PR_FILES": str(len(files)) if pr_size is None else pr_size,
        "UI_FILES": str(len(ui)),
        "TEST_FILES": str(len(tests)),
        "GITHUB_OUTPUT": str(output),
    }
    subprocess.run([sys.executable, "-c", steps["core"]["run"]], env=env, check=True)
    matrix = json.loads(output.read_text().removeprefix("matrix="))
    assert matrix["os"] == ["ubuntu-26.04"]
    assert matrix["python-version"] == ["3.11", "3.12", "3.13", "3.14", "3.15"]
    versions = ("3.11", "3.14", "3.15") if macos else ()
    assert matrix.get("include", []) == [{"os": "macos-26", "python-version": v} for v in versions]


def test_remote_postgres_is_an_explicit_installed_wheel_profile():
    jobs = yaml.safe_load((WORKFLOWS / "ci.yml").read_text())["jobs"]
    job = jobs["remote-postgres"]
    assert job["needs"] == "changed-files"
    assert job["if"] == jobs["core-api"]["if"]
    assert job["runs-on"].startswith("ubuntu-")
    assert "@sha256:" in job["services"]["postgres"]["image"]
    [step] = [step for step in job["steps"] if "REMOTE_TEST_DSN" in step.get("env", {})]
    assert "job.services.postgres.ports" in step["env"]["REMOTE_TEST_DSN"]
    assert "-I tests/run_installed_tests.py tests/api/postgres_submission.py" in step["run"]
    assert 'case.find("skipped") is None' in step["run"]
    assert '--cov="$installed_package"' in step["run"]
    assert "remote-postgres" in jobs["coverage"]["needs"]
    artifact = job["steps"][-1]["with"]
    assert artifact["name"] == "coverage-remote-postgres"
    assert artifact["path"] == job["env"]["COVERAGE_FILE"] == ".coverage.remote-postgres"
    assert artifact["include-hidden-files"] and artifact["if-no-files-found"] == "error"
