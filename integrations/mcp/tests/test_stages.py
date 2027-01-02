"""The stage binding imports the optional SDK only when an operator selects a live read."""

from __future__ import annotations

import asyncio
import json
import sys
import threading
from importlib.util import find_spec

import pytest
from spark_on_k8s.utils.run import RunHandle
from spark_on_k8s_mcp.stages import StageReport, bind_stages

RUN = RunHandle(namespace="private", app_id="private-app", driver_pod="private-pod", driver_uid="private-id")
URL = "https://private.example.org/history"


def report():
    return {
        "schema_version": 1,
        "operation": "run_stages",
        "error": None,
        "application_phase": "completed",
        "correlation": "application_id",
        "driver_uid_verified": False,
        "incomplete": False,
        "stages": [
            {
                "stage_id": 3,
                "attempt_id": 1,
                "status": "FAILED",
                "num_tasks": 40,
                "completed_tasks": 38,
                "failed_tasks": 2,
                "killed_tasks": 0,
                "executor_run_ms": 1000,
                "gc_ms": 100,
                "memory_spill_bytes": 0,
                "disk_spill_bytes": 0,
                "shuffle_read_bytes": 0,
                "shuffle_write_bytes": 0,
                "task_duration_ms": {"p50": 10, "p95": 50, "max": 80},
                "task_input_bytes": {"p50": 0, "p95": 0, "max": 0},
                "task_shuffle_read_bytes": {"p50": 0, "p95": 0, "max": 0},
                "hints": ["stage_failed", "stage_retry", "task_failures"],
                "gaps": [],
            }
        ],
    }


def test_closed_stage_model_does_not_accept_free_text_or_invalid_metrics():
    value = report()
    assert StageReport.model_validate(value).model_dump() == value
    assert not StageReport.model_json_schema()["additionalProperties"]
    for field, invalid in (
        ("name", "private"),
        ("status", "private"),
        ("gaps", ["private"]),
        ("hints", ["private"]),
        ("failed_tasks", True),
        ("gc_ms", 2**53),
        ("task_duration_ms", {"p50": 10, "p95": 1, "max": 80}),
    ):
        changed = report()
        changed["stages"][0][field] = invalid
        with pytest.raises(ValueError):
            StageReport.model_validate(changed)
    for field in ("driver_uid_verified", "incomplete"):
        with pytest.raises(ValueError):
            StageReport.model_validate({**value, field: True})


def test_stage_tool_refuses_missing_sdk(monkeypatch):
    monkeypatch.setitem(sys.modules, "spark_on_k8s.stage_analysis", None)
    with pytest.raises(ValueError, match="compatible"):
        bind_stages(RUN, history_url=URL, stages=["3:1"])


def test_stage_binding_on_released_and_checkout_wheels(monkeypatch):
    if find_spec("spark_on_k8s.stage_analysis") is None:
        # The CI matrix also exercises the released CLI before installing the checkout.
        with pytest.raises(ValueError, match="compatible"):
            bind_stages(RUN, history_url=URL, stages=["3:1"])
        return

    from spark_on_k8s import stage_analysis

    requests = []

    def read(url, path, deadline):
        requests.append((url.hostname, path))
        assert 0 < deadline.remaining() <= 10
        if path == RUN.app_id:
            return {"id": RUN.app_id, "attempts": [{"startTimeEpoch": 1, "completed": True}]}
        return {"stageId": 3, "attemptId": 1, "status": "FAILED", "failureReason": "private-text"}

    monkeypatch.setattr(stage_analysis, "_get", read)
    for selection in ([], ["3:1", "3:1"], ["3/1"], ["-1:0"], ["0:0"] * 11):
        with pytest.raises(ValueError):
            bind_stages(RUN, history_url=URL, stages=selection)
    stages = ["3:1"]
    call = bind_stages(RUN, history_url=URL, stages=stages)
    stages[0] = "123:9"
    assert not requests
    result = asyncio.run(call())
    assert len(requests) == 3 and "/stages/3/1?" in requests[1][1]
    assert all(host == "private.example.org" for host, _ in requests)
    assert "private" not in json.dumps(result.model_dump())
    assert result.incomplete and result.stages[0].hints == ["stage_failed", "stage_retry"]
    assert result.stages[0].gaps == ["counters_missing", "task_summary_missing"]

    async def verify_budget():
        for _ in range(59):
            await call()
        with pytest.raises(ValueError, match="limit reached"):
            await call()
        assert len(requests) == 60 * 3

    asyncio.run(verify_budget())


def test_binding_checks_selection_and_limits_outstanding_work(monkeypatch):
    if find_spec("spark_on_k8s.stage_analysis") is None:
        with pytest.raises(ValueError, match="compatible"):
            bind_stages(RUN, history_url=URL, stages=["3:1"])
        return

    from spark_on_k8s import stage_analysis

    def unexpected(*_, **__):
        return {**report(), "private-value": "private-error"}

    monkeypatch.setattr(stage_analysis, "analyze_stages", unexpected)
    with pytest.raises(ValueError, match="^Invalid stage report.$"):
        asyncio.run(bind_stages(RUN, history_url=URL, stages=["3:1"])())

    monkeypatch.setattr(stage_analysis, "analyze_stages", lambda *_, **__: report())
    with pytest.raises(ValueError, match="^Invalid stage report.$"):
        asyncio.run(bind_stages(RUN, history_url=URL, stages=["3:9"])())

    release = threading.Event()

    def stall(*_, **__):
        release.wait(5)
        return report()

    monkeypatch.setattr(stage_analysis, "analyze_stages", stall)
    call = bind_stages(RUN, history_url=URL, stages=["3:1"], timeout=0.1)

    async def verify():
        try:
            with pytest.raises(TimeoutError):
                await call()
            with pytest.raises(ValueError, match="already in progress"):
                await call()
        finally:
            release.set()

    asyncio.run(verify())


@pytest.mark.skipif(find_spec("spark_on_k8s.stage_analysis") is None, reason="Requires the checkout SDK")
def test_fixed_history_session_over_stdio(tmp_path):
    from http.server import BaseHTTPRequestHandler, HTTPServer

    from mcp import Client, StdioServerParameters

    requests = []
    root = "/api/v1/applications/" + RUN.app_id

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            requests.append(self.path)
            if self.path == root:
                result = {"id": RUN.app_id, "attempts": [{"startTimeEpoch": 1, "completed": True}]}
            else:
                result = {"stageId": 3, "attemptId": 1, "status": "FAILED", "failureReason": "private-text"}
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(result).encode())

    receipt = tmp_path / "receipt.json"
    RUN.save_receipt(receipt)

    async def exercise(url):
        server = StdioServerParameters(
            command=sys.executable,
            args=[
                "-I",
                "-m",
                "spark_on_k8s_mcp",
                "--history-url",
                url,
                "--receipt",
                str(receipt),
                "--stage",
                "3:1",
            ],
        )
        async with Client(server, read_timeout_seconds=30) as client:
            (tool,) = (await client.list_tools()).tools
            assert tool.name == "analyze_spark_stages" and tool.annotations.open_world_hint
            assert tool.annotations.read_only_hint
            refusal = await client.call_tool(tool.name, {"stage": "0:0"})
            assert refusal.is_error and not requests
            result = await client.call_tool(tool.name, {})
            assert not result.is_error and "private" not in str(result)
            assert result.structured_content["driver_uid_verified"] is False
            assert result.structured_content["stages"][0]["hints"] == ["stage_failed", "stage_retry"]
            assert len(requests) == 3 and requests[0] == requests[2] == root
            assert requests[1].startswith(root + "/stages/3/1?")

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            asyncio.run(exercise(f"http://127.0.0.1:{server.server_port}"))
        finally:
            server.shutdown()
            thread.join(5)


@pytest.mark.skipif(find_spec("spark_on_k8s.stage_analysis") is None, reason="Requires the checkout SDK")
def test_completed_read_releases_slot_before_next_call(monkeypatch):
    from spark_on_k8s import stage_analysis

    monkeypatch.setattr(stage_analysis, "analyze_stages", lambda *_, **__: report())
    call = bind_stages(RUN, history_url=URL, stages=["3:1"])

    async def verify():
        loop = asyncio.get_running_loop()

        # A fast worker may finish before the reader starts awaiting the result.
        # Done callbacks on an already resolved Future run on the next loop turn.
        def immediate(_executor, function, *args):
            future = loop.create_future()
            future.set_result(function(*args))
            return future

        monkeypatch.setattr(loop, "run_in_executor", immediate)
        first = await call()
        assert await call() == first

    asyncio.run(verify())


@pytest.mark.skipif(find_spec("spark_on_k8s.stage_analysis") is None, reason="Requires the checkout SDK")
@pytest.mark.parametrize("cancel", [True, False])
def test_late_worker_error_is_drained_without_logging(monkeypatch, cancel):
    async def verify():
        loop = asyncio.get_running_loop()
        errors = []
        loop.set_exception_handler(lambda _loop, context: errors.append(context))
        worker = loop.create_future()
        submitted = asyncio.Event()

        def dispatch(*_args):
            submitted.set()
            return worker

        monkeypatch.setattr(loop, "run_in_executor", dispatch)
        call = bind_stages(RUN, history_url=URL, stages=["3:1"], timeout=0.1)
        task = asyncio.create_task(call())
        await asyncio.wait_for(submitted.wait(), 2)
        if cancel:
            task.cancel()
        with pytest.raises(asyncio.CancelledError if cancel else TimeoutError):
            await task
        assert not worker.done()
        with pytest.raises(ValueError, match="already in progress"):
            await call()
        worker.set_exception(ValueError("private-message"))
        await asyncio.sleep(0)
        assert not errors

        next_result = loop.create_future()
        next_result.set_result(StageReport.model_validate(report()))
        worker = next_result
        assert await call() == next_result.result()

    asyncio.run(verify())
