"""Run the workflow's combine step with the installed coverage tool and synthetic profiles."""

from __future__ import annotations

import shutil
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
import yaml
from coverage import CoverageData

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    "problem",
    [
        None,
        "missing",
        "missing-postgres",
        "corrupt",
        "empty",
        "unexecuted",
        "unrelated",
        "lookalike",
        "stale",
        "excluded",
    ],
)
def test_combined_coverage_requires_execution_in_every_profile(tmp_path, problem):
    steps = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())["jobs"]["coverage"]["steps"]
    command = next(step["run"] for step in steps if "coverage-data/" in step.get("run", ""))
    shutil.copyfile(ROOT / "pyproject.toml", tmp_path / "pyproject.toml")
    profiles = tmp_path / "coverage-data"
    profiles.mkdir()
    modules = {
        "core-api": "client.py",
        "remote-postgres": "api/submission_ledger.py",
        "airflow-3.4.1": "airflow/operators.py",
        "airflow-2.11.2": "airflow/triggers.py",
    }
    if problem == "missing-postgres":
        del modules["remote-postgres"]
    for profile, module in modules.items():
        path = profiles / f".coverage.{profile}"
        source = tmp_path / "spark_on_k8s" / module
        code = "answer = 42\n"
        lines = [1]
        if profile == "airflow-2.11.2":
            if problem == "missing":
                continue
            if problem in {"corrupt", "empty"}:
                path.write_bytes(b"partial artifact" if problem == "corrupt" else b"")
                continue
            if problem == "unexecuted":
                lines = []
            if problem == "unrelated":
                source = tmp_path / "unrelated.py"
            if problem == "lookalike":
                source = tmp_path / "fixtures" / "spark_on_k8s" / module
            if problem == "stale":
                lines = [42]
            if problem == "excluded":
                code = "answer = 42  # pragma: no cover\nother = 1\n"
        source.parent.mkdir(parents=True, exist_ok=True)
        source.write_text(code)
        # Exercise the installed-wheel alias in the repository's coverage settings.
        if profile in {"airflow-3.4.1", "remote-postgres"}:
            source = tmp_path / ".venv/lib/python3.14/site-packages/spark_on_k8s" / module
        data = CoverageData(basename=str(path))
        data.add_lines({str(source): lines})
        data.write()

    # Supply the test profile's coverage installation. No tool download is necessary.
    tools = """
uv() {
    while (( $# )); do
        case "$1" in
            coverage) "$PYTHON" -m "$@"; return ;;
            python) shift; "$PYTHON" "$@"; return ;;
        esac
        shift
    done
    return 2
}
"""
    result = subprocess.run(
        ["/bin/bash", "-e", "-c", tools + command],
        cwd=tmp_path,
        env={"PYTHON": sys.executable},
        capture_output=True,
        text=True,
        timeout=30,
    )
    if problem is None:
        assert result.returncode == 0, result.stderr
        report = ET.parse(tmp_path / "coverage.xml")
        observed = {item.attrib["filename"]: float(item.attrib["line-rate"]) for item in report.iter("class")}
        assert observed == {f"spark_on_k8s/{module}": 1.0 for module in modules.values()}
    else:
        assert result.returncode != 0, result.stdout
        assert ("remote-postgres" if problem == "missing-postgres" else "airflow-2.11.2") in result.stderr
        assert not (tmp_path / "coverage.xml").exists()
