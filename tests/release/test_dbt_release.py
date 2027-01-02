from __future__ import annotations

import re
import runpy
import shutil
import zipfile
from pathlib import Path
from unittest.mock import Mock

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
check_project = runpy.run_path(str(ROOT / "scripts" / "dbt_release.py"))["check_project"]


@pytest.fixture
def project(tmp_path):
    """A copy of the adapter's version-bearing files that tests can edit."""
    source = ROOT / "integrations" / "dbt"
    for path in (
        "pyproject.toml",
        "src/dbt/adapters/spark_on_k8s/__version__.py",
        "src/spark_on_k8s_dbt/__init__.py",
        "src/dbt/include/spark_on_k8s/dbt_project.yml",
    ):
        (tmp_path / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(source / path, tmp_path / path)
    return tmp_path


def set_sdk_requirement(project, requirement):
    pyproject = project / "pyproject.toml"
    text = pyproject.read_text()
    current = next(line for line in text.splitlines() if line.strip().startswith('"spark-on-k8s'))
    pyproject.write_text(text.replace(current, f'    "{requirement}",'))


def version_of(project):
    return next(
        line.split('"')[1]
        for line in (project / "pyproject.toml").read_text().splitlines()
        if line.startswith("version")
    )


def test_released_sdk_requirement_with_consistent_versions_is_publishable(project):
    set_sdk_requirement(project, "spark-on-k8s[connect]>=0.13.0,<0.14")
    assert check_project(version_of(project), project) == []


def test_repository_adapter_versions_agree(project):
    assert check_project(version_of(project), project) == []


def test_dbt_project_requires_matching_semver_for_a_python_prerelease(project):
    version = version_of(project)
    for path in project.rglob("*"):
        if path.is_file() and path.suffix != ".yml":
            path.write_text(path.read_text().replace(version, "0.3.0rc2"))
    manifest = project / "src/dbt/include/spark_on_k8s/dbt_project.yml"
    manifest.write_text("version: 0.3.0rc2\n")
    assert "not 0.3.0-rc2" in check_project("0.3.0rc2", project)[0]
    manifest.write_text("version: 0.3.0-rc2\n")
    assert check_project("0.3.0rc2", project) == []


def test_adapter_eligibility_covers_the_actual_runtime_jobs(release_modules):
    def jobs(filename):
        return yaml.safe_load((ROOT / ".github/workflows" / filename).read_text())["jobs"]

    release = jobs("dbt-release.yml")
    assert release["pypi-publish"]["needs"] == "verify"
    steps = release["verify"]["steps"]
    (check,) = [step["run"] for step in steps if "release_eligibility.py" in step.get("run", "")]
    assert set(re.findall(r"--workflow (\S+)", check)) == {"dbt-kubernetes.yml", "gateway.yml"}
    assert '--commit "$(git rev-parse HEAD)"' in check
    expected = release_modules["eligibility"].REQUIRED_JOBS
    managed = jobs("dbt-kubernetes.yml")["kubernetes"]
    methods = managed["strategy"]["matrix"]["method"]
    assert set(methods) == {"thrift", "connect", "adbc"}
    assert expected["dbt-kubernetes.yml"] == {
        managed["name"].replace("${{ matrix.method }}", m) for m in methods
    }
    gateway = jobs("gateway.yml")["gateway"]
    assert expected["gateway.yml"] == {gateway["name"]}
    image = managed["env"]["SPARK_IMAGE"]
    assert re.fullmatch(r"apache/spark:4\.3\.0-[^@]+@sha256:[a-f0-9]{64}", image)
    assert image in [step.get("env", {}).get("SPARK_IMAGE") for step in gateway["steps"]]


def test_staged_wheel_cannot_masquerade_as_a_published_or_different_build(tmp_path, monkeypatch):
    verify = runpy.run_path(str(ROOT / "scripts/check_integration_wheel.py"))["verify_install"]
    wheel = tmp_path / "candidate.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr("payload.py", b"original")
    installed = Mock(version="1.0")
    installed.read_text.return_value = '{"url": "' + wheel.as_uri() + '"}'
    installed.locate_file.side_effect = lambda name: tmp_path / name
    monkeypatch.setitem(verify.__globals__, "distribution", lambda _: installed)
    with pytest.raises(ValueError, match="index installation"):
        verify("example", None)
    payload = tmp_path / "payload.py"
    payload.write_bytes(b"modified")
    with pytest.raises(ValueError, match="differs"):
        verify("example", wheel)
    payload.write_bytes(b"original")
    assert len(verify("example", wheel)["sha256"]) == 64


@pytest.mark.parametrize(
    "requirement",
    ["spark-on-k8s[connect]==0.11.0.dev0", "spark-on-k8s[connect]==0.13.0+local", "spark-on-k8s[connect]"],
)
def test_unreleased_or_unpinned_sdk_requirement_is_rejected(project, requirement):
    set_sdk_requirement(project, requirement)
    errors = check_project(version_of(project), project)
    assert any("must name a released SDK version" in error for error in errors), errors


def test_mismatched_or_invalid_version_is_rejected(project):
    set_sdk_requirement(project, "spark-on-k8s[connect]==0.13.0")
    errors = check_project("99.0.0", project)
    assert len([error for error in errors if "not 99.0.0" in error]) == 4
    assert any(error.startswith("version:") for error in check_project("v0.1.0", project))
