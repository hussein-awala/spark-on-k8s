"""Receipt slots, bounded live observations and evidence-based operator checks."""

from __future__ import annotations

import asyncio
import sys
from contextlib import asynccontextmanager
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Literal

from pydantic import TypeAdapter

from spark_on_k8s_mcp.reports import Check, ClosedModel, FailedInspection, Incident, InspectionError
from spark_on_k8s_mcp.tools import Tool

if TYPE_CHECKING:
    from pathlib import Path

MAX_RECEIPTS = 10
MAX_READS = 60
HARD_TIMEOUT = 12
OBSERVATION = TypeAdapter(Incident | FailedInspection)


class Runs(ClosedModel):
    slots: list[str]


class Explanation(ClosedModel):
    decision: Literal[
        "stop_identity_mismatch",
        "recover_retained_evidence",
        "observation_unavailable",
        "investigate_failed_driver",
        "observe_driver",
        "verify_output",
        "collect_evidence",
    ]
    scheduler_state: Literal["unknown"] = "unknown"
    output_verification: Literal["unknown"] = "unknown"
    checks: list[
        Check
        | Literal[
            "verify_receipt_binding",
            "check_retained_history",
            "request_new_observation",
            "check_driver_phase",
            "verify_output_commit",
            "confirm_retry_ownership",
        ]
    ]
    evidence: Incident | FailedInspection


def explain(report: Incident | FailedInspection) -> Explanation:
    if report.error:
        if report.error.code == "identity_mismatch":
            decision, checks = "stop_identity_mismatch", ["verify_receipt_binding", "check_retained_history"]
        elif report.error.code == "not_found":
            decision, checks = "recover_retained_evidence", ["check_retained_history"]
        else:
            decision, checks = "observation_unavailable", ["request_new_observation"]
            if report.error.code == "api_error":
                checks.insert(0, "check_permissions")
    else:
        checks = list(report.next_checks)
        if report.coverage.incomplete and "check_coverage" not in checks:
            checks.append("check_coverage")
        if report.driver_phase == "Failed":
            decision = "investigate_failed_driver"
            checks.extend(["verify_output_commit", "confirm_retry_ownership"])
        elif report.driver_phase == "Succeeded":
            decision = "verify_output"
            checks.append("verify_output_commit")
        elif report.driver_phase in {"Pending", "Running"}:
            decision = "observe_driver"
            checks.append("check_driver_phase")
        else:
            decision = "collect_evidence"
            checks.append("request_new_observation")
    return Explanation(decision=decision, checks=checks, evidence=report)


def failure(code: str) -> FailedInspection:
    return FailedInspection(schema_version=1, operation="run_inspect", error=InspectionError(code=code))


class Session:
    def __init__(self, process: asyncio.subprocess.Process, slots: tuple[str, ...]):
        self.process = process
        self.slots = slots
        self.remaining = MAX_READS
        self.busy = False
        self.closed = False

    def stop(self):
        self.closed = True
        if self.process.returncode is None:
            try:
                self.process.kill()
            except ProcessLookupError:
                pass

    async def inspect(self, args):
        # Admission is atomic on the server event loop. Never queue another cluster read.
        if self.closed or self.busy or not self.remaining:
            raise RuntimeError("Live read unavailable")
        index = self.slots.index(args["slot"])
        self.busy = True
        self.remaining -= 1
        try:
            async with asyncio.timeout(HARD_TIMEOUT):
                self.process.stdin.write(f"{index}\n".encode())
                await self.process.stdin.drain()
                data = await self.process.stdout.readline()
                return OBSERVATION.validate_json(data)
        except asyncio.CancelledError:
            # A late response must never be attached to a different request.
            self.stop()
            raise
        except TimeoutError:
            self.stop()
            return failure("timeout")
        except (ValueError, OSError, RuntimeError):
            self.stop()
            return failure("operation_error")
        finally:
            self.busy = False

    async def explain_failure(self, args):
        return explain(await self.inspect(args))

    async def list_runs(self, _args):
        return Runs(slots=list(self.slots))

    def tools(self):
        return {
            "list_spark_runs": Tool(
                "List only operator-approved slots in startup order. No cluster access or status inference.",
                Runs.model_json_schema(),
                self.list_runs,
            ),
            "inspect_spark_run": Tool(
                "Read UID-checked Kubernetes evidence for one approved slot. Output remains unverified.",
                {"type": "object", **OBSERVATION.json_schema()},
                self.inspect,
                self.slots,
            ),
            "explain_spark_failure": Tool(
                "Read a fresh snapshot and suggest checks. No proof of root cause or permission to retry.",
                Explanation.model_json_schema(),
                self.explain_failure,
                self.slots,
            ),
        }


@asynccontextmanager
async def live_tools(kubeconfig: Path, context: str, namespace: str, receipts: list[Path]):
    if not 1 <= len(receipts) <= MAX_RECEIPTS:
        raise ValueError("Invalid receipt count")
    slots = tuple(f"run-{n + 1}" for n in range(len(receipts)))
    # Isolate all SDK output from the MCP wire. A stalled transport or credential
    # setup can then be stopped without leaving a background reader or unbounded queue.
    with TemporaryDirectory() as certs:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-I",
            "-m",
            "spark_on_k8s_mcp.worker",
            certs,
            kubeconfig,
            context,
            namespace,
            *receipts,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
            limit=64 * 1024,
        )
        session = Session(process, slots)
        try:
            async with asyncio.timeout(HARD_TIMEOUT):
                if await process.stdout.readline() != b"ready\n":
                    raise RuntimeError("Live worker unavailable")
            yield session.tools()
        finally:
            session.stop()
            await process.wait()
