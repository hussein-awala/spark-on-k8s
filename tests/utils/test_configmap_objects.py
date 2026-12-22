from __future__ import annotations

import os
import re
import subprocess
import sys
from unittest.mock import MagicMock

import pytest
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.utils.app_manager import SparkAppManager

DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?")


def test_generated_configmap_names_are_distinct_volume_names_for_maximum_length_app_ids():
    # Application IDs may use all 63 label characters; the driver reuses ConfigMap names as
    # Pod volume names, which Kubernetes limits to 63-character DNS labels.
    names = []
    for app_id in ("a" * 62 + "b", "a" * 62 + "c"):
        configmaps = SparkAppManager.create_configmap_objects(
            app_name="a" * 48,
            app_id=app_id,
            configmaps=[{"mount_path": "/first", "sources": []}, {"mount_path": "/second", "sources": []}],
        )
        for configmap in configmaps:
            assert len(configmap.metadata.name) <= 63
            assert DNS_LABEL.fullmatch(configmap.metadata.name)
            assert configmap.metadata.labels["spark-app-id"] == app_id
            names.append(configmap.metadata.name)

    assert len(set(names)) == 4


def test_configmaps_preserve_inline_and_distinct_file_contents(tmp_path):
    first = tmp_path / "settings.conf"
    first.write_text("spark.sql.shuffle.partitions=8\n", encoding="utf-8")
    second = tmp_path / "query.sql"
    second.write_text("SELECT 'café';\nSELECT 2;\n", encoding="utf-8")

    configmaps = SparkAppManager.create_configmap_objects(
        app_name="report",
        app_id="report-123",
        namespace="analytics",
        configmaps=[
            {
                "name": "settings",
                "mount_path": "/etc/settings",
                "sources": [
                    {"name": "empty.txt", "text": ""},
                    {"name": "settings.conf", "text_path": str(first)},
                ],
            },
            {
                "mount_path": "/queries",
                "sources": [
                    {"name": "query.sql", "text_path": str(second)},
                    {"name": "inline.sql", "text": "SELECT 3;\n"},
                ],
            },
        ],
    )

    assert [item.metadata.name for item in configmaps] == ["settings", "report-123-1"]
    assert [item.data for item in configmaps] == [
        {"empty.txt": "", "settings.conf": "spark.sql.shuffle.partitions=8\n"},
        {"query.sql": "SELECT 'café';\nSELECT 2;\n", "inline.sql": "SELECT 3;\n"},
    ]
    for configmap in configmaps:
        assert configmap.metadata.namespace == "analytics"
        assert configmap.metadata.labels == {
            "spark-app-name": "report",
            "spark-app-id": "report-123",
            "spark-role": "driver",
        }


@pytest.mark.parametrize(
    "first,second,message",
    [
        (
            {"name": "settings", "mount_path": "/first"},
            {"name": "settings", "mount_path": "/second"},
            "Configmap name settings is duplicated",
        ),
        (
            {"name": "first", "mount_path": "/settings"},
            {"name": "second", "mount_path": "/settings"},
            "Configmap mount path /settings is duplicated",
        ),
        (
            {"mount_path": "/first"},
            {"name": "report-123-0", "mount_path": "/second"},
            "Configmap name report-123-0 is duplicated",
        ),
    ],
    ids=["duplicate-name", "duplicate-mount-path", "generated-name-collision"],
)
def test_configmaps_reject_conflicting_names_or_mounts(first, second, message):
    with pytest.raises(ValueError, match=message):
        SparkAppManager.create_configmap_objects(
            app_name="report",
            app_id="report-123",
            configmaps=[dict(first, sources=[]), dict(second, sources=[])],
        )


def test_configmap_files_are_utf8_regardless_of_locale(tmp_path):
    # Before Python 3.15 (PEP 686), open() without an encoding follows the locale.
    source = tmp_path / "query.sql"
    source.write_text("SELECT 'café';\n", encoding="utf-8")
    script = (
        "import sys\n"
        "from spark_on_k8s.utils.app_manager import SparkAppManager\n"
        "[configmap] = SparkAppManager.create_configmap_objects(\n"
        "    app_name='report', app_id='report-123',\n"
        "    configmaps=[{'mount_path': '/q', 'sources': [{'name': 'q.sql', 'text_path': sys.argv[1]}]}],\n"
        ")\n"
        "assert configmap.data == {'q.sql': \"SELECT 'caf\\u00e9';\\n\"}, configmap.data\n"
    )
    environment = {**os.environ, "LC_ALL": "C", "PYTHONUTF8": "0", "PYTHONCOERCECLOCALE": "0"}
    result = subprocess.run(
        [sys.executable, "-B", "-P", "-c", script, str(source)],
        env=environment,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("dry_run", [True, False])
def test_oversized_executor_template_fails_before_driver_creation(monkeypatch, dry_run):
    manager = MagicMock()
    monkeypatch.setattr("spark_on_k8s.client.k8s.CoreV1Api", MagicMock())
    template = "kind: Pod\nspec: {containers: [{name: worker}]}\n#" + "x" * (1024 * 1024)
    with pytest.raises(ValueError, match="1 MiB"):
        SparkOnK8S(k8s_client_manager=manager).submit_app(
            image="spark:test",
            app_path="local:///app.py",
            app_waiter="no_wait",
            executor_pod_template=template,
            dry_run=dry_run,
        )
    manager.client.assert_not_called()


def test_configmap_payload_requires_text():
    with pytest.raises(ValueError, match="UTF-8 text"):
        SparkAppManager.create_configmap_objects(
            app_name="report",
            app_id="report-123",
            configmaps=[{"mount_path": "/queries", "sources": [{"name": "q.sql", "text": 42}]}],
        )


def test_configmap_size_limit_counts_combined_utf8_payload_per_mount(tmp_path):
    path = tmp_path / "query.sql"
    # Text files already use universal newline handling. Count the resulting
    # value even when it takes fewer bytes than the original file.
    content = "é" * (512 * 1024 - 3)
    path.write_bytes((content + "\r\n").encode("utf-8"))
    sources = [
        {"name": "q.sql", "text_path": str(path)},
        {"name": "end.sql", "text": "🚀;"},
        {"name": "empty", "text": ""},
    ]
    maps = [
        {"mount_path": "/a", "sources": sources},
        {"mount_path": "/b", "sources": [{"name": "q.sql", "text": "ok"}]},
    ]
    first, second = SparkAppManager.create_configmap_objects(
        app_name="report", app_id="report-123", configmaps=maps
    )
    assert first.data == {"q.sql": content + "\n", "end.sql": "🚀;", "empty": ""}
    assert sum(len(value.encode("utf-8")) for value in first.data.values()) == 1024 * 1024
    assert second.data == {"q.sql": "ok"}

    sources[1]["text"] += " "
    with pytest.raises(ValueError, match="report-123-0.*1 MiB"):
        SparkAppManager.create_configmap_objects(app_name="report", app_id="report-123", configmaps=maps)


def test_configmap_limit_counts_only_the_final_value_of_each_key(tmp_path):
    path = tmp_path / "replacement.txt"
    path.write_text("é", encoding="utf-8")
    sources = [
        {"name": "value", "text": "x" * (1024 * 1024 + 1)},
        {"name": "padding", "text": "y" * (1024 * 1024 - 2)},
        {"name": "value", "text_path": str(path)},
    ]
    [configmap] = SparkAppManager.create_configmap_objects(
        app_name="report",
        app_id="report-123",
        configmaps=[{"mount_path": "/data", "sources": sources}],
    )
    assert list(configmap.data) == ["value", "padding"]
    assert configmap.data == {"value": "é", "padding": sources[1]["text"]}


@pytest.mark.parametrize("from_file", [False, True])
def test_configmap_stops_reading_at_the_first_oversized_entry(tmp_path, from_file):
    path = tmp_path / "tail.txt"
    path.write_text("é", encoding="utf-8")
    tail = {"text_path": str(path)} if from_file else {"text": "é"}
    sources = [
        {"name": "first", "text": "x" * (1024 * 1024 - 1)},
        {"name": "second", **tail},
        {"name": "later", "text_path": str(tmp_path / "absent.txt")},
    ]
    with pytest.raises(ValueError, match="report-123-0.*1 MiB"):
        SparkAppManager.create_configmap_objects(
            app_name="report",
            app_id="report-123",
            configmaps=[{"mount_path": "/data", "sources": sources}],
        )


def test_missing_configmap_file_preserves_filename(tmp_path):
    missing = tmp_path / "missing.sql"

    with pytest.raises(FileNotFoundError) as raised:
        SparkAppManager.create_configmap_objects(
            app_name="report",
            app_id="report-123",
            configmaps=[
                {"mount_path": "/queries", "sources": [{"name": "query.sql", "text_path": str(missing)}]}
            ],
        )

    assert raised.value.filename == str(missing)
