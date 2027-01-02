from __future__ import annotations

import json
import stat
import subprocess
import sys
from dataclasses import replace
from unittest.mock import patch

import pytest
from spark_on_k8s.cli.connect_server import _read_server_receipt
from spark_on_k8s.cli.receipts import read_receipt, receipt_writer
from spark_on_k8s.connect_server import ConnectServerHandle
from spark_on_k8s.utils.run import RunHandle

RUN = RunHandle(namespace="spark", app_id="demo", driver_pod="demo-driver", driver_uid="pod-uid")
SERVER = ConnectServerHandle(
    run=RUN,
    service_name="demo-connect",
    service_uid="connect-uid",
    driver_service_uid="driver-uid",
    port=15002,
)


@pytest.mark.parametrize(
    ("handle", "field", "cli_reader"),
    [(RUN, "run", read_receipt), (SERVER, "server", _read_server_receipt)],
)
def test_sdk_and_cli_receipts_are_interchangeable(tmp_path, handle, field, cli_reader):
    sdk_path = tmp_path / "sdk.json"
    handle.save_receipt(str(sdk_path))
    assert json.loads(sdk_path.read_bytes()) == {"schema_version": 1, field: handle.to_dict()}
    assert stat.S_IMODE(sdk_path.stat().st_mode) == 0o600
    assert cli_reader(sdk_path) == handle

    cli_path = tmp_path / "cli.json"
    with receipt_writer(cli_path, field=field) as save:
        save(handle)
    assert cli_path.read_bytes() == sdk_path.read_bytes()
    assert type(handle).from_receipt(str(cli_path)) == handle


@pytest.mark.parametrize("handle", [RUN, SERVER])
def test_sdk_publication_never_replaces_files_and_cleans_up(tmp_path, handle):
    path = tmp_path / "receipt.json"
    with patch("os.link", side_effect=PermissionError("denied")), pytest.raises(PermissionError):
        handle.save_receipt(path)
    assert not list(tmp_path.iterdir())
    path.write_text("original")
    with pytest.raises(FileExistsError):
        handle.save_receipt(path)
    assert path.read_text() == "original"
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize("handle", [RUN, SERVER])
def test_receipt_size_boundary(tmp_path, handle):
    path = tmp_path / "receipt.json"
    handle.save_receipt(path)
    path.write_bytes(path.read_bytes().ljust(65536))
    assert type(handle).from_receipt(path) == handle
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(ValueError, match="64 KiB"):
        type(handle).from_receipt(path)


@pytest.mark.parametrize("handle", [RUN, SERVER])
def test_ambiguous_or_incompatible_receipts_are_rejected(tmp_path, handle):
    path = tmp_path / "receipt.json"
    handle.save_receipt(path)
    data = path.read_text()
    other = ConnectServerHandle if handle is RUN else RunHandle
    with pytest.raises(ValueError):
        other.from_receipt(path)
    for invalid in (
        data.replace('"driver_uid":', '"driver_uid": "other", "driver_uid":'),
        data.replace('"schema_version": 1', '"schema_version": true'),
        data.replace('"schema_version": 1', '"schema_version": 2'),
        data.replace('"pod-uid"', '""'),
        data.replace('"demo-driver"', '"invalid/pod"'),
        "[]",
        "{",
    ):
        path.write_text(invalid)
        with pytest.raises(ValueError):
            type(handle).from_receipt(path)


@pytest.mark.parametrize(
    "invalid",
    [
        replace(RUN, driver_uid=None),
        replace(RUN, driver_uid=" "),
        replace(RUN, driver_uid="u" * 65536),
        replace(RUN, namespace="bad/name"),
        replace(RUN, driver_pod="bad/name"),
    ],
)
def test_invalid_run_is_never_published(tmp_path, invalid):
    with pytest.raises(ValueError):
        invalid.save_receipt(tmp_path / "run.json")
    assert not list(tmp_path.iterdir())


def test_run_reader_keeps_only_the_supported_identity_fields(tmp_path):
    path = tmp_path / "run.json"
    path.write_text(json.dumps({"schema_version": 1, "run": {**RUN.to_dict(), "extra": 1}, "extra": 2}))
    assert RunHandle.from_receipt(path) == RUN


def test_server_receipt_requires_exact_fields_and_matching_resources(tmp_path):
    path = tmp_path / "server.json"
    fields = SERVER.to_dict()
    for document in (
        {"server": fields, "extra": 1},
        {"server": {**fields, "extra": 1}},
        {"server": {**fields, "run": {**RUN.to_dict(), "extra": 1}}},
        {"server": {**fields, "service_name": "other-connect"}},
        {"server": {**fields, "port": True}},
        {"server": {**fields, "driver_service_uid": ""}},
    ):
        path.write_text(json.dumps({"schema_version": 1, **document}))
        with pytest.raises(ValueError):
            ConnectServerHandle.from_receipt(path)


def test_cli_without_receipt_destination_skips_publication():
    with receipt_writer(None) as save:
        assert save(RUN) is None


def test_sdk_receipt_io_does_not_import_cli_or_click(tmp_path):
    path = tmp_path / "server.json"
    SERVER.save_receipt(path)
    code = """
import sys
from pathlib import Path

sys.modules["click"] = None
sys.modules["spark_on_k8s.cli"] = None
from spark_on_k8s.connect_server import ConnectServerHandle
from spark_on_k8s.utils.run import RunHandle

path = Path(sys.argv[1])
server = ConnectServerHandle.from_receipt(path)
server.save_receipt(path.with_name("copy.json"))
run_path = path.with_name("run.json")
server.run.save_receipt(run_path)
assert RunHandle.from_receipt(run_path) == server.run
"""
    flags = ["-I"] if sys.flags.isolated else []
    subprocess.run([sys.executable, *flags, "-B", "-c", code, str(path)], check=True)


def test_receipt_writer_cannot_append_to_a_published_inode(tmp_path):
    path = tmp_path / "receipt.json"
    with receipt_writer(path) as publish:
        publish(RUN)
        with pytest.raises(FileExistsError):
            publish(RUN)
    assert RunHandle.from_receipt(path) == RUN
