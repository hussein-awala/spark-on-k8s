"""A dedicated runner can start only the selected check. Exercise real stdio and TLS."""

from __future__ import annotations

import asyncio
import hashlib
import json
import ssl
import subprocess
import sys
import threading
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from mcp import Client, StdioServerParameters
from spark_on_k8s_mcp.agent import Decision, Runner, execution_tools


def now(offset=0):
    return (datetime.now(UTC) + timedelta(seconds=offset)).isoformat()


@pytest.fixture(scope="module")
def tls(tmp_path_factory):
    directory = tmp_path_factory.mktemp("agent-tls")
    cert, key = directory / "cert.pem", directory / "key.pem"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-nodes",
            "-newkey",
            "rsa:2048",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        capture_output=True,
        check=True,
    )
    return cert, key


@pytest.fixture
def case(tmp_path, tls):
    state = SimpleNamespace(
        directory=tmp_path,
        posts=[],
        reads=[],
        lose_reply=False,
        before_reply=lambda: None,
        mismatched=False,
        template={
            "template": "coverage",
            "revision": "r1",
            "cpu_millis": 1000,
            "memory_mib": 1024,
            "max_runtime": 180,
        },
        job={"id": str(uuid4()), "driver_uid": str(uuid4()), "state": "succeeded", "ended_at": now()},
    )

    class Scheduler(BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def respond(self, obj, status=200):
            assert self.headers["authorization"] == "Bearer private-token"
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(obj).encode())

        def do_GET(self):
            state.reads.append(self.path)
            if self.path == "/v1/templates/coverage":
                self.respond(state.template)
            else:
                assert self.path == "/v1/jobs/" + state.job["id"]
                self.respond(state.job)

        def do_POST(self):
            assert self.path == "/v1/jobs"
            intent = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            state.posts.append(intent)
            state.job.update(state.template, **intent)
            state.before_reply()
            if state.lose_reply:
                self.respond({"private": "internal"}, 503)
                state.lose_reply = False
            elif state.mismatched:
                self.respond(dict(state.job, request_id=str(uuid4())))
            else:
                self.respond(state.job, 201)

    tmp_path.chmod(0o700)
    cert, key = tls
    (tmp_path / "ca.pem").write_bytes(cert.read_bytes())
    (tmp_path / "token").write_text("private-token")
    incident = json.loads((Path(__file__).parents[1] / "examples/A.json").read_text())
    incident["captured_at"] = now(-60)
    data = json.dumps(incident).encode()
    (tmp_path / "report.json").write_bytes(data)
    with ThreadingHTTPServer(("127.0.0.1", 0), Scheduler) as server:
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        state.policy = {
            "origin": f"https://127.0.0.1:{server.server_port}",
            "request_id": str(uuid4()),
            "expires_at": now(600),
            "report_sha256": hashlib.sha256(data).hexdigest(),
            "template": "coverage",
            "revision": "r1",
            "snapshot": "weekly",
            "max_cpu_millis": 1000,
            "max_memory_mib": 1024,
            "max_runtime": 180,
            "wait_seconds": 2,
        }
        (tmp_path / "approval.json").write_text(json.dumps(state.policy))
        state.runner = Runner(tmp_path)
        state.decision = {"case_id": state.runner.case.case_id, "decision": "verify_output"}
        worker = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
        worker.start()
        try:
            yield state
        finally:
            server.shutdown()
            worker.join(3)


def execute(case, **changes):
    return asyncio.run(case.runner.execute(Decision.model_validate({**case.decision, **changes}))).state


def check(case, **changes):
    payload = {
        "job_id": case.job["id"],
        "driver_uid": case.job["driver_uid"],
        "request_id": case.policy["request_id"],
        "snapshot": "weekly",
        "result": "passed",
        "checked_at": now(),
        "source": "commit_manifest",
    }
    (case.directory / "check.json").write_text(json.dumps({**payload, **changes}))


def test_stdio_decision_then_independent_check(case):
    async def run():
        server = StdioServerParameters(
            command=sys.executable,
            args=["-I", "-m", "spark_on_k8s_mcp.agent", "serve", "--directory", str(case.directory)],
        )
        async with Client(server, read_timeout_seconds=10) as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
            name = "decide_spark_verification"
            assert set(tools) == {name, "inspect_approved_incident"}
            assert not tools[name].annotations.read_only_hint
            assert tools[name].annotations.destructive_hint
            result = await client.call_tool("inspect_approved_incident", {})
            assert result.structured_content["case_id"] == case.decision["case_id"]
            assert "private-token" not in str(result) and case.policy["request_id"] not in str(result)
            assert (await client.call_tool(name, {**case.decision, "sql": "DELETE FROM raw"})).is_error
            assert not case.posts
            assert (await client.call_tool(name, case.decision)).structured_content == {
                "state": "awaiting_check"
            }
            check(case)
            assert (await client.call_tool(name, case.decision)).structured_content == {"state": "verified"}

    asyncio.run(run())
    assert len(case.posts) == 1
    assert case.posts[0] == {k: case.policy[k] for k in ("request_id", "template", "revision", "expires_at")}
    journal = (case.directory / "audit.jsonl").read_text()
    assert "private-token" not in journal
    states = [json.loads(line)["state"] for line in journal.splitlines()]
    assert states == ["authorized", "submitting", "accepted", "awaiting_check", "verified"]


def test_cli_lost_ack_reuses_exact_request_and_waits_for_check(case):
    case.lose_reply = True
    for result, status in [("unknown", 1), ("verified", 0)]:
        if result == "verified":
            check(case)
        proc = subprocess.run(
            [sys.executable, "-I", "-m", "spark_on_k8s_mcp.agent", "run", "--directory", str(case.directory)],
            input=json.dumps(case.decision),
            text=True,
            capture_output=True,
            timeout=10,
        )
        assert proc.returncode == status
        assert json.loads(proc.stdout) == {"state": result}
        assert "private-token" not in proc.stderr
    assert len(case.posts) == 2 and case.posts[0] == case.posts[1]


def test_decline_hold_and_replay(case):
    assert execute(case, case_id="0" * 64) == "declined"
    assert execute(case, decision="hold") == "held"
    assert execute(case) == "declined"
    assert not case.reads and not case.posts


@pytest.mark.parametrize(
    "change", [{"cpu_millis": 1001}, {"memory_mib": 1025}, {"max_runtime": 181}, {"revision": "r2"}]
)
def test_preflight_denies_budget_and_revision_changes(case, change):
    case.template.update(change)
    assert execute(case) == "unknown"
    assert not case.posts


@pytest.mark.parametrize("field", ["expires_at", "origin", "report_sha256", "token"])
def test_expired_or_replaced_authority_cannot_launch(case, field):
    if field == "token":
        (case.directory / "token").write_text("rotated")
        assert execute(case) == "declined"
    else:
        changes = {"expires_at": now(-1), "origin": "http://example.org", "report_sha256": "0" * 64}
        case.policy[field] = changes[field]
        (case.directory / "approval.json").write_text(json.dumps(case.policy))
        with pytest.raises(ValueError):
            execute(case)
    assert not case.posts


def test_independent_sink_evidence_and_unconfirmed_identity(case):
    case.mismatched = True
    assert execute(case) == "unknown"
    case.mismatched = False
    for change in [
        {"job_id": str(uuid4())},
        {"snapshot": "other"},
        {"driver_uid": "other"},
        {"checked_at": now(-3600)},
    ]:
        check(case, **change)
        assert execute(case) == "unknown"
    check(case, result="failed")
    assert execute(case) == "check_failed"
    assert len(case.posts) == 2


def test_poll_timeout_never_creates_another_job(case):
    case.job["state"] = "running"
    assert execute(case) == "unknown"
    case.job["state"] = "failed"
    assert execute(case) == "job_failed"
    assert len(case.posts) == 1 and len(case.reads) >= 2


def test_repeated_observations_can_still_verify_after_restart(case, monkeypatch):
    async def run():
        # Advance only the observation clock after each missing check. The
        # scheduler, file locks and durable journal remain real across restarts.
        loop = asyncio.get_running_loop()
        clock, elapsed = loop.time, 0
        original = Runner._check

        def observe(runner, job):
            nonlocal elapsed
            result = original(runner, job)
            if result.state == "awaiting_check":
                elapsed += case.policy["wait_seconds"]
            return result

        monkeypatch.setattr(loop, "time", lambda: clock() + elapsed)
        monkeypatch.setattr(Runner, "_check", observe)
        decision = Decision.model_validate(case.decision)
        for _ in range(70):
            assert (await Runner(case.directory).execute(decision)).state == "awaiting_check"
        check(case)
        for _ in range(2):
            assert (await Runner(case.directory).execute(decision)).state == "verified"

    asyncio.run(run())
    assert len(case.posts) == 1
    states = [json.loads(line)["state"] for line in (case.directory / "audit.jsonl").read_text().splitlines()]
    assert states == ["authorized", "submitting", "accepted", "awaiting_check", "verified"]


def test_full_legacy_journal_is_resumable_without_rewriting_history(case):
    case.job["state"] = "unknown"
    assert execute(case) == "unknown"
    path = case.directory / "audit.jsonl"
    first, _, _, pending = path.read_bytes().splitlines(keepends=True)
    repeat = json.dumps({**json.loads(first), "job_id": case.job["id"]}).encode() + b"\n"
    history = path.read_bytes() + (repeat + pending) * 30
    assert len(history.splitlines()) == 64
    path.write_bytes(history)
    case.job["state"] = "succeeded"
    check(case)
    assert execute(case) == "verified"
    assert len(case.posts) == 1 and path.read_bytes().startswith(history)
    assert len(path.read_bytes().splitlines()) == 65


@pytest.mark.parametrize("change", [{"binding": "0" * 64}, {"job_id": str(uuid4())}, {"decision": "hold"}])
def test_conflicting_legacy_authorization_cannot_be_coalesced(case, change):
    case.job["state"] = "unknown"
    assert execute(case) == "unknown"
    path = case.directory / "audit.jsonl"
    first = json.loads(path.read_bytes().splitlines()[0])
    with path.open("a") as log:
        log.write(json.dumps({**first, "job_id": case.job["id"], **change}) + "\n")
    with pytest.raises(ValueError):
        execute(case)
    assert len(case.posts) == 1 and case.reads == ["/v1/templates/coverage"]


def test_late_check_resolves_in_same_call_while_other_runner_is_locked_out(case, monkeypatch):
    async def run():
        waiting = asyncio.Event()
        original = case.runner._check

        def observe(job):
            result = original(job)
            if result.state == "awaiting_check":
                waiting.set()
            return result

        monkeypatch.setattr(case.runner, "_check", observe)
        decision = Decision.model_validate(case.decision)
        first = asyncio.create_task(case.runner.execute(decision))
        await asyncio.wait_for(waiting.wait(), timeout=5)
        with pytest.raises(BlockingIOError):
            await Runner(case.directory).execute(decision)
        check(case)
        assert (await first).state == "verified"

    asyncio.run(run())
    assert len(case.posts) == 1 and case.reads == ["/v1/templates/coverage"]


@pytest.mark.parametrize("filename", ["approval.json", "ca.pem", "token"])
def test_authority_change_while_waiting_withholds_late_verdict(case, monkeypatch, filename):
    original = case.runner._check

    def observe(job):
        result = original(job)
        if result.state == "awaiting_check":
            (case.directory / filename).unlink()
            check(case)
        return result

    monkeypatch.setattr(case.runner, "_check", observe)
    assert execute(case) == "unknown"
    assert len(case.posts) == 1
    assert "verified" not in (case.directory / "audit.jsonl").read_text()


def test_withdrawn_grant_stops_inspection_and_suppresses_late_verdict(case):
    tools = execution_tools(case.runner)
    check(case)
    case.before_reply = lambda: (case.directory / "approval.json").unlink()
    assert execute(case) == "unknown"
    with pytest.raises(ValueError):
        asyncio.run(tools["inspect_approved_incident"].invoke({}))
    assert len(case.posts) == 1


def test_replaced_trust_anchor_cannot_change_active_destination(case):
    (case.directory / "ca.pem").unlink()
    assert execute(case) == "declined"
    assert not case.reads and not case.posts


def test_concurrent_runner_and_torn_journal_cannot_issue_requests(case):
    import fcntl

    with (case.directory / "audit.jsonl").open("xb") as journal:
        fcntl.flock(journal, fcntl.LOCK_EX)
        with pytest.raises(BlockingIOError):
            execute(case)
        journal.write(b'{"state":"authorized"')
    with pytest.raises(ValueError):
        execute(case)
    assert not case.reads and not case.posts
