"""One operator-approved Spark verification job per incident, via CLI or dedicated MCP."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import re
import ssl
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit
from uuid import UUID

import httpx2
from pydantic import Field

from spark_on_k8s_mcp.reports import ClosedModel, Incident
from spark_on_k8s_mcp.server import _finite, _load, _Parser, _unique, serve
from spark_on_k8s_mcp.tools import Tool

Digest = Annotated[str, Field(pattern=r"^[a-f0-9]{64}$")]


class Approval(ClosedModel):
    request_id: str
    report_sha256: Digest
    origin: str
    template: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$")
    revision: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,62}$")
    snapshot: str = Field(min_length=1, max_length=128)
    expires_at: str
    max_cpu_millis: int = Field(gt=0)
    max_memory_mib: int = Field(gt=0)
    max_runtime: int = Field(gt=0)
    wait_seconds: int = Field(ge=1, le=60)


class Case(ClosedModel):
    case_id: Digest
    incident: Incident


class Decision(ClosedModel):
    case_id: Digest
    decision: Literal["verify_output", "hold"]


class Check(ClosedModel):
    request_id: str
    job_id: str
    driver_uid: str
    snapshot: str
    checked_at: str
    source: Literal["commit_manifest", "catalog_transaction", "dataset_validation"]
    result: Literal["passed", "failed"]


class Outcome(ClosedModel):
    state: Literal["held", "declined", "job_failed", "unknown", "awaiting_check", "check_failed", "verified"]


def _require(ok):
    if not ok:
        raise ValueError("Invalid execution contract")


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    _require(parsed.tzinfo is not None)
    return parsed.astimezone(UTC)


def _json(data: bytes):
    return json.loads(data.decode(), object_pairs_hook=_unique, parse_constant=_finite)


def _read(path: Path, limit: int) -> bytes:
    _require(path.is_file() and not path.is_symlink())
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    _require(len(raw) <= limit)
    return raw


class Runner:
    """The host chooses an action. All authority comes from the operator directory."""

    def __init__(self, directory: Path):
        _require(directory.is_dir() and not directory.is_symlink() and directory.stat().st_mode & 0o077 == 0)
        self.directory = directory
        approval = _read(directory / "approval.json", 8192)
        self.policy = policy = Approval.model_validate(_json(approval))
        self.expiry = _timestamp(policy.expires_at)
        _require(str(UUID(policy.request_id)) == policy.request_id)
        origin = urlsplit(policy.origin)
        _require(origin.scheme == "https" and origin.hostname and not origin.username and not origin.password)
        _require(policy.origin == f"https://{origin.netloc}" and "@" not in origin.netloc)
        token = _read(directory / "token", 4096).decode("ascii").strip()
        _require(re.fullmatch(r"[!-~]{1,4096}", token) and "," not in token)
        self.token = token
        ca = directory / "ca.pem"
        self.trust = _read(ca, 1024 * 1024).decode("ascii") if ca.exists() else None
        binding = b"\x00".join((approval, token.encode(), (self.trust or "").encode()))
        self.fingerprint = hashlib.sha256(binding).hexdigest()
        report = _read(directory / "report.json", 65536)
        _require(hashlib.sha256(report).hexdigest() == policy.report_sha256)
        incident = Incident.model_validate(_json(report))
        _require(incident.captured_at is not None and incident.driver_phase in ("Succeeded", "Failed"))
        self.case = Case(case_id=hashlib.sha256(approval).hexdigest(), incident=incident)
        self._active()

    def _active(self):
        now = datetime.now(UTC)
        _require(now - timedelta(hours=1) <= _timestamp(self.case.incident.captured_at) <= now < self.expiry)
        _require(self.expiry <= now + timedelta(hours=1))

    def _revalidate(self):
        # A long-lived host must stop on changed or withdrawn operator inputs,
        # including a CA change while a job is being observed.
        _require(Runner(self.directory).fingerprint == self.fingerprint)

    def _budget(self, data):
        p = self.policy
        _require(data["template"] == p.template and data["revision"] == p.revision)
        for key, limit in (
            ("cpu_millis", p.max_cpu_millis),
            ("memory_mib", p.max_memory_mib),
            ("max_runtime", p.max_runtime),
        ):
            _require(type(data[key]) is int and 0 < data[key] <= limit)

    async def _request(self, client, path, body=None):
        self._revalidate()
        async with client.stream(
            "GET" if body is None else "POST",
            self.policy.origin + "/v1/" + path,
            **({"json": body} if body is not None else {}),
        ) as response:
            _require(200 <= response.status_code < 300)
            payload = bytearray()
            async for chunk in response.aiter_raw():
                _require(len(payload) + len(chunk) <= 65536)
                payload.extend(chunk)
        self._revalidate()
        data = _json(payload)
        self._budget(data)
        return data

    def _check(self, job) -> Outcome:
        path = self.directory / "check.json"
        if not path.exists():
            return Outcome(state="awaiting_check")
        check = Check.model_validate(_load(path, 4096))
        _require(
            check.request_id == self.policy.request_id
            and check.snapshot == self.policy.snapshot
            and check.job_id == job["id"]
            and check.driver_uid
            and check.driver_uid == job["driver_uid"]
        )
        _require(_timestamp(job["ended_at"]) <= _timestamp(check.checked_at) <= datetime.now(UTC))
        return Outcome(state="verified" if check.result == "passed" else "check_failed")

    async def _wait_for_check(self, job, deadline) -> Outcome:
        # The job is terminal. Poll only the independent observer's file with
        # the time left from this call, while retaining the approval lock.
        while True:
            self._revalidate()
            result = self._check(job)
            remaining = deadline - asyncio.get_running_loop().time()
            if result.state != "awaiting_check" or remaining <= 0:
                self._revalidate()
                return result
            await asyncio.sleep(min(remaining, 0.25))

    async def _run(self, client, job_id, record) -> Outcome | dict:
        p = self.policy
        if not job_id:
            await self._request(client, f"templates/{p.template}")
            record("submitting")
            job = await self._request(
                client,
                "jobs",
                {
                    "template": p.template,
                    "revision": p.revision,
                    "request_id": p.request_id,
                    "expires_at": p.expires_at,
                },
            )
        else:
            job = await self._request(client, f"jobs/{job_id}")
        while True:
            self._active()
            _require(str(UUID(job["id"])) == job["id"] and job["request_id"] == p.request_id)
            _require(_timestamp(job["expires_at"]) == self.expiry)
            if job_id is None:
                job_id = job["id"]
                record("accepted", job_id)
            _require(job_id == job["id"])
            state = job["state"]
            if state == "succeeded":
                return job
            if state in ("failed", "cancelled", "blocked"):
                return Outcome(state="job_failed")
            if state not in ("queued", "dispatching", "running", "cancelling"):
                return Outcome(state="unknown")
            await asyncio.sleep(1)
            job = await self._request(client, f"jobs/{job_id}")

    def _history(self, raw):
        # Older journals repeated "authorized" with the accepted ID before
        # every poll. Count transitions in memory, never rewrite the locked file.
        events = []
        accepted = None
        for line in raw.splitlines():
            event = _json(line)
            _require(event["binding"] == self.fingerprint and event["request_id"] == self.policy.request_id)
            event.pop("at")
            if event["state"] != "declined":
                _require(event["decision"] == ("hold" if event["state"] == "held" else "verify_output"))
            if event["state"] == "accepted":
                accepted_id = event["job_id"]
                _require(events and events[-1]["state"] == "submitting")
                _require(accepted is None and accepted_id and str(UUID(accepted_id)) == accepted_id)
                accepted = accepted_id
            elif event["job_id"] is not None:
                _require(event["state"] == "authorized" and event["job_id"] == accepted)
                continue
            if event["state"] == "submitting" or not events or events[-1] != event:
                events.append(event)
        _require(len(events) < 64)
        return events

    async def execute(self, decision: Decision) -> Outcome:
        # One durable directory per approval. A competing process cannot submit
        # while this lock is held. A crash before recording the job ID can only
        # resubmit the exact same idempotency key to the same scheduler.
        import fcntl

        self._active()
        path = self.directory / "audit.jsonl"
        with os.fdopen(
            os.open(path, os.O_APPEND | os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600), "a+b"
        ) as log:
            fcntl.flock(log, fcntl.LOCK_EX | fcntl.LOCK_NB)
            log.seek(0)
            raw = log.read(65537)
            _require(len(raw) <= 65536 and (not raw or raw.endswith(b"\n")))
            events = self._history(raw)

            def record(state, job_id=None):
                entry = {
                    "request_id": self.policy.request_id,
                    "binding": self.fingerprint,
                    "decision": decision.decision,
                    "state": state,
                    "job_id": job_id,
                }
                if state != "submitting" and events and events[-1] == entry:
                    return
                log.write(json.dumps({"at": datetime.now(UTC).isoformat(), **entry}).encode() + b"\n")
                log.flush()
                os.fsync(log.fileno())
                events.append(entry)

            committed = [e for e in events if e["state"] != "declined"]
            _require(not committed or committed[0]["state"] in ("held", "authorized"))
            if (
                decision.case_id != self.case.case_id
                or (committed and committed[0]["decision"] != decision.decision)
                or Runner(self.directory).fingerprint != self.fingerprint
            ):
                record("declined")
                return Outcome(state="declined")
            if decision.decision == "hold":
                record("held")
                return Outcome(state="held")

            job_id = next((e["job_id"] for e in committed if e["job_id"]), None)
            if not committed:
                record("authorized")
            try:
                deadline = asyncio.get_running_loop().time() + self.policy.wait_seconds
                async with asyncio.timeout_at(deadline):
                    context = ssl.create_default_context(cadata=self.trust)
                    async with httpx2.AsyncClient(
                        verify=context,
                        trust_env=False,
                        follow_redirects=False,
                        timeout=5,
                        headers={"Authorization": f"Bearer {self.token}", "Accept-Encoding": "identity"},
                    ) as client:
                        result = await self._run(client, job_id, record)
                if isinstance(result, dict):
                    result = await self._wait_for_check(result, deadline)
            except (TimeoutError, httpx2.HTTPError, OSError, ValueError, TypeError, KeyError, RecursionError):
                result = Outcome(state="unknown")
            record(result.state)
            return result


def execution_tools(runner: Runner):
    async def inspect(_args):
        runner._revalidate()
        return runner.case

    async def decide(args):
        return await runner.execute(Decision.model_validate(args))

    return {
        "inspect_approved_incident": Tool(
            "Inspect the selected terminal Spark incident. The output commit remains unknown.",
            Case.model_json_schema(),
            inspect,
        ),
        "decide_spark_verification": Tool(
            "Hold or launch the one approved Spark verification job. Same decision resumes observation. "
            "Only verified means the independent owner check passed. Never resubmit the original write.",
            Outcome.model_json_schema(),
            decide,
            remote=True,
            request_model=Decision,
            writes=True,
        ),
    }


def main():
    parser = _Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("mode", choices=["inspect", "run", "serve"])
    parser.add_argument("--directory", type=Path, required=True)
    args = parser.parse_args()
    try:
        runner = Runner(args.directory)
        if args.mode == "serve":
            asyncio.run(serve(execution_tools(runner)))
        elif args.mode == "inspect":
            print(runner.case.model_dump_json())
        else:
            line = sys.stdin.buffer.readline(1025)
            _require(len(line) <= 1024)
            result = asyncio.run(runner.execute(Decision.model_validate(_json(line))))
            print(result.model_dump_json())
            if result.state != "verified":
                raise SystemExit(1)
    except Exception:
        parser.exit(2, "Agent unavailable. Inspect the private audit and scheduler before retrying.\n")


if __name__ == "__main__":
    main()
