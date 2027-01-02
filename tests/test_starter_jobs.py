from __future__ import annotations

import hashlib
import os
import re
import subprocess
from pathlib import Path
from unittest import mock

import pytest
import yaml
from spark_on_k8s.jobs import JobSpec


@pytest.mark.parametrize(
    "cached, primary, mirror, expected_downloads, runs",
    [
        ("valid", "", "", 0, True),
        ("corrupt", "valid", "", 0, False),
        (None, "valid", "", 1, True),
        (None, "bad", "valid", 1, False),
        (None, "", "valid", 2, True),
        (None, "", "bad", 2, False),
        (None, "", "", 2, False),
    ],
)
def test_iceberg_cache_and_download_fallback(tmp_path, cached, primary, mirror, expected_downloads, runs):
    workflow = Path(__file__).resolve().parents[1] / ".github/workflows/spark-compatibility.yml"
    job = yaml.safe_load(workflow.read_text())["jobs"]["spark-on-kind"]
    steps = job["steps"]
    cache = next(step for step in steps if step.get("uses", "").startswith("actions/cache@"))
    runtime = next(step for step in steps if "--case iceberg" in step.get("run", ""))
    assert re.fullmatch(r"actions/cache@[0-9a-f]{40}", cache["uses"])
    assert re.fullmatch("[0-9a-f]{128}", job["env"]["ICEBERG_SHA512"])
    assert cache["if"] == runtime["if"] == "matrix.spark == '4.0.5'"
    assert steps.index(cache) < steps.index(runtime)
    assert cache["with"] == {
        "path": "${{ runner.temp }}/${{ env.ICEBERG_JAR }}",
        "key": "iceberg-runtime-${{ env.ICEBERG_SHA512 }}",
    }
    jar = tmp_path / job["env"]["ICEBERG_JAR"]
    if cached:
        jar.write_text(cached)
    # Simulate downloads (empty means HTTP failure) and capture whether Spark would run.
    commands = """
if [[ "$OSTYPE" == darwin* ]]; then
    sha512sum() { shasum -a 512 "$@"; }
fi
curl() {
    echo "$*" >> downloads
    case "$*" in
        *"https://repo.maven.apache.org/"*) data="$PRIMARY" ;;
        *"https://maven-central.storage-download.googleapis.com/"*) data="$MIRROR" ;;
        *) return 1 ;;
    esac
    [[ -n "$data" ]] || return 22
    printf '%s' "$data" > "${!#}"
}
docker() { touch started; }
"""
    result = subprocess.run(
        ["bash", "-c", commands + runtime["run"]],
        cwd=tmp_path,
        env={
            "PATH": os.environ["PATH"],
            "SPARK_VERSION": "4.0.5",
            "RUNNER_TEMP": str(tmp_path),
            "ICEBERG_JAR": jar.name,
            "ICEBERG_SHA512": hashlib.sha512(b"valid").hexdigest(),
            "PRIMARY": primary,
            "MIRROR": mirror,
        },
        capture_output=True,
        text=True,
        timeout=10,
    )
    downloads = tmp_path / "downloads"
    assert (len(downloads.read_text().splitlines()) if downloads.exists() else 0) == expected_downloads
    assert (result.returncode == 0) is runs, result.stderr
    assert (tmp_path / "started").exists() is runs


@pytest.mark.parametrize("starter", ["etl", "lakehouse", "retrieval", "ai"])
def test_starter_job_plans_share_the_same_storage(root_path, starter, monkeypatch, tmp_path):
    root = Path(root_path) / "examples/starters"
    # Paths to templates belong to the job file, independent of the caller's cwd.
    monkeypatch.chdir(tmp_path)
    job = JobSpec.from_file(root / starter / "job.yaml")
    with mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client") as connect:
        plan = job.plan()
    connect.assert_not_called()
    assert plan.namespace == "spark"
    assert job.spec["executor_instances"] == {"initial": 1}
    assert job.spec["app_waiter"] == "log"
    driver = next(resource for resource in plan.resources if resource["kind"] == "Pod")
    assert driver["spec"]["securityContext"]["fsGroup"] == 185
    assert driver["spec"]["volumes"][0]["persistentVolumeClaim"]["claimName"] == "spark-starter-data"
    assert {mount["mountPath"] for mount in driver["spec"]["containers"][0]["volumeMounts"]} >= {"/data"}
    template = next(resource for resource in plan.resources if resource["kind"] == "ConfigMap")
    executor = yaml.safe_load(template["data"]["executor-template.yaml"])
    assert executor["spec"]["volumes"][0]["persistentVolumeClaim"]["claimName"] == "spark-starter-data"
    assert executor["spec"]["containers"][0]["volumeMounts"][0]["mountPath"] == "/data"
    if starter == "ai":
        base = "/opt/spark/work-dir/starters/ai"
        assert job.spec["app_path"] == f"local://{base}/job.py"
        assert job.spec["image"] == "starter-ai:4.3.0"
        assert job.spec["max_runtime"] == 600
        assert job.spec["app_arguments"] == [
            "--source",
            base,
            "--output",
            "/data/ai",
            "--task",
            "all",
            "--batch-size",
            "2",
        ]
    if starter == "retrieval":
        base = "/opt/spark/work-dir/starters/retrieval"
        assert job.spec["app_path"] == f"local://{base}/job.py"
        assert job.spec["image"] == "starter-retrieval:4.3.0"
        assert job.spec["max_runtime"] == 600
        assert job.spec["app_arguments"] == [
            "--previous",
            f"{base}/previous",
            "--current",
            f"{base}/current",
            "--inventory",
            f"{base}/inventory.json",
            "--output",
            "/data/retrieval",
        ]
    if starter == "lakehouse":
        assert job.spec["image"] == "starter-lakehouse:4.0.5"
        assert job.spec["spark_conf"]["spark.sql.catalog.lakehouse.warehouse"] == "file:///data/lakehouse"


def test_starter_storage_claim_requires_shared_filesystem(root_path):
    storage = yaml.safe_load((Path(root_path) / "examples/starters/storage.yaml").read_text())
    assert storage["metadata"] == {"name": "spark-starter-data", "namespace": "spark"}
    assert storage["spec"]["accessModes"] == ["ReadWriteMany"]
