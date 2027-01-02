from __future__ import annotations

import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socketserver import TCPServer
from unittest.mock import patch

import pytest
from click.testing import CliRunner
from spark_on_k8s import stage_analysis
from spark_on_k8s.cli.run import run_cli
from spark_on_k8s.stage_analysis import StageAnalysisError, analyze_stages
from spark_on_k8s.utils.run import RunHandle

RUN = RunHandle(namespace="private", app_id="private-app", driver_pod="private-pod", driver_uid="private-id")
ATTEMPT = {"startTimeEpoch": 1000, "completed": True, "sparkUser": "private-user"}
APP = {"id": RUN.app_id, "attempts": [ATTEMPT]}
PATH = "/history/api/v1/applications/private-app"
SUMMARY = "?details=false&withSummaries=true&quantiles=0.5,0.95,1.0"


def stage(**changes):
    return {
        "stageId": 2,
        "attemptId": 0,
        "status": "COMPLETE",
        "numTasks": 40,
        "numCompleteTasks": 40,
        "numFailedTasks": 0,
        "numKilledTasks": 0,
        "executorRunTime": 50000,
        "jvmGcTime": 10000,
        "memoryBytesSpilled": 10,
        "diskBytesSpilled": 3,
        "shuffleReadBytes": 500000000,
        "shuffleWriteBytes": 20,
        "taskMetricsDistributions": {
            "quantiles": [0.5, 0.95, 1.0],
            "duration": [500.0, 1500.0, 2300.0],
            "inputMetrics": {"bytesRead": [0, 1, 200]},
            "shuffleReadMetrics": {"readBytes": [1048576, 8388608, 9437184]},
        },
        "name": "private-stage",
        "failureReason": "private-message",
        "details": "private-query",
        "tasks": {"raw": "private-data"},
        **changes,
    }


@pytest.fixture
def history():
    requests = []
    replies = []
    stop = threading.Event()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            requests.append((self.path, dict(self.headers)))
            code, payload, *overrides = replies.pop(0)
            body = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
            self.send_response(code)
            headers = {
                "Content-Type": "application/json; charset=utf-8",
                "Location": "/private-redirect",
                "Content-Length": None if payload == b"trickle" else str(len(body)),
            }
            if overrides:
                headers.update(overrides[0])
            for name, value in headers.items():
                if value is not None:
                    self.send_header(name, value)
            self.end_headers()
            try:
                if payload == b"trickle":
                    for _ in range(200):
                        self.wfile.write(b" ")
                        self.wfile.flush()
                        if stop.wait(0.02):
                            break
                else:
                    self.wfile.write(body)
            except OSError:
                pass  # The client closes early on errors and timeouts.

        def log_message(self, *_):
            pass

    class Loopback(ThreadingHTTPServer):
        def server_bind(self):
            TCPServer.server_bind(self)  # No reverse DNS.

    with Loopback(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_address[1]}/history/", replies, requests
        finally:
            stop.set()
            server.shutdown()
            thread.join(timeout=3)
            assert not thread.is_alive()


def test_single_application_uses_only_exact_stage_summaries_and_rechecks_identity(history):
    url, replies, requests = history
    replies.extend([(200, APP), (200, stage()), (200, APP)])
    report = analyze_stages(RUN, history_url=url, stages=[(2, 0)])
    assert [path for path, _ in requests] == [PATH, PATH + "/stages/2/0" + SUMMARY, PATH]
    for _, headers in requests:
        assert headers["Accept-Encoding"] == "identity"
        assert not {"Authorization", "Cookie"}.intersection(headers)
    assert "private" not in json.dumps(report)
    assert report["application_phase"] == "completed"
    assert report["driver_uid_verified"] is report["incomplete"] is False
    assert report["correlation"] == "application_id"
    [row] = report["stages"]
    assert row["hints"] == ["spill", "gc_pressure", "duration_tail", "possible_shuffle_read_skew"]
    assert row["gaps"] == []
    assert row["task_duration_ms"] == {"p50": 500.0, "p95": 1500.0, "max": 2300.0}
    assert row["gc_ms"] == 10000 and row["executor_run_ms"] == 50000
    assert row["disk_spill_bytes"] == 3 and row["memory_spill_bytes"] == 10


def test_cli_selects_explicit_application_attempt_and_keeps_missing_stage_unknown(history, tmp_path):
    url, replies, requests = history
    app = {"id": RUN.app_id, "attempts": [{**ATTEMPT, "attemptId": i} for i in ("1", "2")]}
    failed = stage(attemptId=1, status="FAILED", numCompleteTasks=32, numFailedTasks=8)
    replies.extend([(200, app), (200, failed), (404, b"private-error"), (200, app)])
    file = tmp_path / "receipt.json"
    RUN.save_receipt(file)
    args = [
        "stages",
        str(file),
        "--history-url",
        url,
        "--application-attempt-id",
        "2",
        "--stage",
        "2:1",
        "--stage",
        "4:0",
        "--output",
        "json",
    ]
    result = CliRunner().invoke(run_cli, args)
    assert result.exit_code == 0, result.output
    assert "private" not in result.output
    report = json.loads(result.stdout)
    assert report["operation"] == "run_stages" and report["schema_version"] == 1
    assert report["correlation"] == "application_attempt" and report["incomplete"]
    first, second = report["stages"]
    assert first["hints"] == ["stage_failed", "stage_retry", "task_failures", "spill", "gc_pressure"]
    assert second["status"] == "UNKNOWN" and second["num_tasks"] is None
    assert second["gaps"] == ["stage_not_found"] and second["hints"] == []
    assert [path for path, _ in requests] == [
        PATH,
        PATH + "/2/stages/2/1" + SUMMARY,
        PATH + "/2/stages/4/0" + SUMMARY,
        PATH,
    ]


@pytest.mark.parametrize(
    "first, code",
    [
        ((200, {"id": "private-wrong", "attempts": [ATTEMPT]}), "identity_mismatch"),
        ((200, {**APP, "attempts": [ATTEMPT, ATTEMPT]}), "ambiguous_attempt"),
        ((200, {**APP, "attempts": [{**ATTEMPT, "attemptId": "../private"}]}), "invalid_response"),
        ((200, {**APP, "attempts": [{**ATTEMPT, "completed": 1}]}), "invalid_response"),
        ((200, {**APP, "attempts": [ATTEMPT] * 65}), "invalid_response"),
        ((200, {**APP, "attempts": [ATTEMPT, None]}), "invalid_response"),
        ((200, [APP]), "invalid_response"),
        ((200, APP, {"Content-Type": "text/html"}), "invalid_response"),
        ((200, APP, {"Content-Encoding": "gzip"}), "invalid_response"),
        ((200, APP, {"Content-Length": "1024"}), "invalid_response"),
        ((200, b'{"id":"private-app","id":"private-app"}'), "invalid_response"),
        ((200, b"private" * 40000), "response_too_large"),
        ((200, b"private" * 40000, {"Content-Length": None}), "response_too_large"),
        ((302, b"private"), "redirect_refused"),
        ((403, b"private"), "access_denied"),
        ((404, b"private"), "not_found"),
        ((503, b"private"), "history_unavailable"),
    ],
)
def test_cli_discards_server_text_and_stops_before_stage_read(history, tmp_path, first, code):
    url, replies, requests = history
    replies.append(first)
    path = tmp_path / "private-receipt.json"
    RUN.save_receipt(path)
    result = CliRunner().invoke(run_cli, ["stages", str(path), "--history-url", url, "--stage", "2:0"])
    assert result.exit_code == (4 if code == "not_found" else 1)
    assert json.loads(result.stdout) == {
        "operation": "run_stages",
        "schema_version": 1,
        "error": {"code": code},
    }
    assert "private" not in result.output and len(requests) == 1


def test_stage_denial_discards_earlier_rows_and_stops_before_next_stage(history):
    url, replies, requests = history
    replies.extend([(200, APP), (200, stage()), (403, b"private-error")])
    with pytest.raises(StageAnalysisError, match="^access_denied$"):
        analyze_stages(RUN, history_url=url, stages=[(2, 0), (3, 0), (4, 0)])
    assert [path for path, _ in requests] == [
        PATH,
        PATH + "/stages/2/0" + SUMMARY,
        PATH + "/stages/3/0" + SUMMARY,
    ]


@pytest.mark.parametrize("selection", ["1", "3"])
def test_explicit_application_attempt_must_be_unique_and_present(history, selection):
    url, replies, requests = history
    replies.append((200, {**APP, "attempts": [{**ATTEMPT, "attemptId": "1"}] * 2}))
    code = "ambiguous_attempt" if selection == "1" else "identity_mismatch"
    with pytest.raises(StageAnalysisError, match=code):
        analyze_stages(RUN, history_url=url, stages=[(2, 0)], application_attempt_id=selection)
    assert len(requests) == 1


@pytest.mark.parametrize("row", [stage(stageId=1), stage(attemptId=1), stage(attemptId=False), stage()])
def test_wrong_stage_or_replaced_application_discards_the_whole_snapshot(history, row):
    url, replies, _ = history
    changed = {**APP, "attempts": [{**ATTEMPT, "startTimeEpoch": 1001}]}
    replies.extend([(200, APP), (200, row), (200, changed)])
    with pytest.raises(StageAnalysisError, match="identity_mismatch"):
        analyze_stages(RUN, history_url=url, stages=[(2, 0)])


@pytest.mark.parametrize("initial", [True, False])
def test_completion_changes_mark_the_read_incomplete(history, initial):
    url, replies, _ = history
    before = {**APP, "attempts": [{**ATTEMPT, "completed": initial}]}
    after = {**APP, "attempts": [{**ATTEMPT, "completed": not initial}]}
    replies.extend([(200, before), (200, stage()), (200, after)])
    result = analyze_stages(RUN, history_url=url, stages=[(2, 0)])
    assert result["application_phase"] == "incomplete" and result["incomplete"]


def test_partial_history_cannot_turn_untrusted_fields_into_evidence(history):
    url, replies, _ = history
    active = {**APP, "attempts": [{**ATTEMPT, "completed": False}]}
    row = stage(
        status="private", numTasks="40", jvmGcTime=False, memoryBytesSpilled=-1, diskBytesSpilled=2**53
    )
    row["taskMetricsDistributions"]["duration"] = [900, 2, 800]
    replies.extend([(200, active), (200, row), (200, active)])
    report = analyze_stages(RUN, history_url=url, stages=[(2, 0)])
    assert report["incomplete"] and report["application_phase"] == "incomplete"
    [item] = report["stages"]
    assert item["status"] == "UNKNOWN" and "private" not in json.dumps(report)
    assert item["gaps"] == ["stage_unfinished_or_unknown", "counters_missing", "task_summary_missing"]
    assert all(
        item[key] is None
        for key in ("num_tasks", "gc_ms", "memory_spill_bytes", "disk_spill_bytes", "task_duration_ms")
    )
    assert not item["hints"]


@pytest.mark.parametrize("change", ["small", "zero", "wrong_quantiles", "slow_only", "bytes_only", "input"])
def test_skew_needs_both_size_and_duration_evidence(change):
    row = stage()
    values = row["taskMetricsDistributions"]
    if change == "small":
        row["numCompleteTasks"] = 19
    if change == "zero":
        values["duration"][0] = 0
    if change == "wrong_quantiles":
        values["quantiles"] = [0.25, 0.5, 0.75]
    if change in {"slow_only", "input"}:
        values["shuffleReadMetrics"]["readBytes"] = [1, 1, 1]
    if change == "bytes_only":
        values["duration"] = [10, 30, 70]
    if change == "input":
        values["inputMetrics"]["bytesRead"] = [0, 9000000, 19000000]
    hints = stage_analysis._stage(row, 2, 0)["hints"]
    assert "possible_shuffle_read_skew" not in hints
    assert ("possible_input_skew" in hints) == (change == "input")


def test_one_hot_partition_is_reported_when_p95_looks_normal():
    row = stage()
    values = row["taskMetricsDistributions"]
    # Recorded from a Spark 4.3 stage with one hot key among 40 partitions.
    values["duration"] = [156.0, 200.0, 3439.0]
    values["shuffleReadMetrics"]["readBytes"] = [3386292.0, 3406119.0, 132161807.0]
    hints = stage_analysis._stage(row, 2, 0)["hints"]
    assert hints[-2:] == ["duration_tail", "possible_shuffle_read_skew"]
    # Just under five times the median on each measure.
    values["duration"][2] = 779.0
    values["shuffleReadMetrics"]["readBytes"][2] = 16000000.0
    assert "duration_tail" not in stage_analysis._stage(row, 2, 0)["hints"]
    values["duration"][2] = 3439.0
    assert stage_analysis._stage(row, 2, 0)["hints"][-1] == "duration_tail"


@pytest.mark.parametrize(
    "url",
    [
        "http://example.org",
        "https://private:secret@example.org",
        "https://example.org?x=1",
        "https://example.org#",
        "https://example.org/../a",
        "https://example.org/%2e",
        "https://example.org//x",
        "https://example.org:0",
        "https://example.org:70000",
        "https://example.org/\n",
        "https://example.org\\evil",
        "http://[::1]other",
        "file:///x",
    ],
)
def test_unsafe_base_urls_fail_before_access(monkeypatch, url):
    monkeypatch.setattr(stage_analysis, "_get", lambda *_: pytest.fail("unexpected request"))
    with pytest.raises(StageAnalysisError, match="invalid_history_url"):
        analyze_stages(RUN, history_url=url, stages=[(2, 0)])


@pytest.mark.parametrize(
    "changes",
    [
        {"timeout": float("nan")},
        {"timeout": 31},
        {"timeout": True},
        {"stages": []},
        {"stages": [(n, 0) for n in range(11)]},
        {"stages": [(1, 0), (1, 0)]},
        {"stages": [(1, False)]},
        {"stages": [(-1, 0)]},
        {"stages": [(1, 2**31)]},
        {"application_attempt_id": "../x"},
        {"run": RunHandle(namespace="ns", app_id="app", driver_pod="driver")},
        {"run": RunHandle(namespace="ns", app_id="../bad", driver_pod="driver", driver_uid="uid")},
    ],
)
def test_invalid_selections_fail_before_access(monkeypatch, changes):
    monkeypatch.setattr(stage_analysis, "_get", lambda *_: pytest.fail("unexpected request"))
    with pytest.raises(StageAnalysisError, match="invalid_selection"):
        analyze_stages(**{"run": RUN, "history_url": "https://example.org", "stages": [(1, 0)], **changes})


@pytest.mark.parametrize("selection", ["2", "2:3:4", "2:0/../private", "12345678901:1"])
def test_cli_rejects_malformed_stage_before_access(monkeypatch, tmp_path, selection):
    monkeypatch.setattr(stage_analysis, "_get", lambda *_: pytest.fail("unexpected request"))
    path = tmp_path / "receipt.json"
    RUN.save_receipt(path)
    args = ["stages", str(path), "--history-url", "https://example.org", "--stage", selection]
    result = CliRunner().invoke(run_cli, args)
    assert result.exit_code == 1
    assert json.loads(result.stdout)["error"] == {"code": "invalid_selection"}
    assert "private" not in result.output


def test_disconnect_during_deadline_shutdown_cleans_up_and_hides_transport_errors():
    with patch("http.client.HTTPConnection") as client, patch("threading.Timer") as timer:
        connection = client.return_value
        connection.sock.shutdown.side_effect = OSError("private-socket")

        def disconnected():
            # Fire the deadline callback while the peer is already gone.
            timer.call_args.args[1]()
            raise ConnectionResetError("private-server")

        connection.getresponse.side_effect = disconnected
        with pytest.raises(StageAnalysisError, match="^history_unavailable$"):
            analyze_stages(RUN, history_url="http://127.0.0.1:18080", stages=[(2, 0)])
        connection.sock.shutdown.assert_called_once_with(socket.SHUT_RDWR)
        timer.return_value.cancel.assert_called_once_with()
        timer.return_value.join.assert_called_once_with()
        connection.close.assert_called_once_with()


def test_slow_trickle_hits_the_shared_deadline_without_retry(history):
    url, replies, requests = history
    replies.extend([(200, APP), (200, b"trickle")])
    before = time.monotonic()
    with pytest.raises(StageAnalysisError, match="timeout"):
        analyze_stages(RUN, history_url=url, stages=[(2, 0)], timeout=0.4)
    assert time.monotonic() - before < 3
    assert len(requests) == 2
