"""Correlate one dbt write with a trusted, independent observation of its destination."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

_Key = Annotated[str, Field(pattern=r"^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$")]
_Name = Annotated[str, Field(pattern=r"^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,191}$")]
_Count = Annotated[int, Field(ge=0)]


class _Record(BaseModel):
    model_config = ConfigDict(
        extra="forbid", strict=True, frozen=True, hide_input_in_errors=True, revalidate_instances="always"
    )


class WriteAttempt(_Record):
    """Private receipt and dbt artifact identities recorded by the job owner."""

    lease_id: _Key
    request_id: _Key
    driver_id: _Key
    driver_uid: _Key
    app_id: _Name
    principal: _Name
    profile: _Name
    dbt_invocation_id: _Key
    model: Annotated[str, Field(pattern=r"^model\.[a-zA-Z0-9_]+\.[a-zA-Z0-9_.-]{1,160}$")]
    input_snapshot: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
    destination: _Name
    marker: _Key


class SinkCheck(_Record):
    """Trusted reader counts all instances of the marker, then exact identity and data matches."""

    attempt: WriteAttempt
    checked_at: AwareDatetime
    marker_rows: _Count
    matching_rows: _Count
    settled: bool


class WriteOutcome(_Record):
    schema_version: Literal[1] = 1
    attempt: WriteAttempt
    check: SinkCheck | None
    lease_state: Literal["released", "failed", "expired"]
    status: Literal["committed", "absent", "unknown"]

    @property
    def publication_allowed(self) -> bool:
        return self.status == "committed" and self.lease_state == "released"

    @property
    def retry_allowed(self) -> bool:
        # Absence alone does not grant authorization or fence retries by another caller.
        return False


def verify_write(attempt: WriteAttempt, run: dict, check: SinkCheck | None) -> WriteOutcome:
    """Compare trusted sources. A terminal lease does not require the Spark driver to stop."""
    attempt = WriteAttempt.model_validate(attempt)
    lease = run.get("lease")
    if not isinstance(lease, dict) or lease.get("id") != attempt.lease_id:
        raise ValueError("Wrong lease for write attempt")
    for key in ("request_id", "driver_id", "driver_uid", "app_id", "principal", "profile"):
        if lease.get(key) != getattr(attempt, key):
            raise ValueError("Gateway run identity mismatch")
    if lease.get("state") not in {"released", "expired", "failed"}:
        raise ValueError("Gateway run is still active")
    try:
        start, end = (datetime.fromisoformat(lease[key]) for key in ("created_at", "ended_at"))
    except (ValueError, KeyError, TypeError):
        raise ValueError("Missing or invalid gateway run times") from None
    if not start.tzinfo or not end.tzinfo or end < start:
        raise ValueError("Invalid gateway run window")

    status = "unknown"
    if check is not None:
        check = SinkCheck.model_validate(check)
        if check.attempt != attempt:
            raise ValueError("Sink evidence belongs to a different attempt")
        now = datetime.now(UTC)
        if not max(end, now - timedelta(minutes=5)) <= check.checked_at <= now:
            raise ValueError("Observation outside the verification window")
        if check.matching_rows > check.marker_rows:
            raise ValueError("Inconsistent marker counts")
        if check.settled:
            if check.marker_rows == check.matching_rows == 1:
                status = "committed"
            elif check.marker_rows == 0:
                status = "absent"
    return WriteOutcome(attempt=attempt, check=check, lease_state=lease["state"], status=status)


def read_outcome(attempt: WriteAttempt, run: dict, document: str | bytes) -> WriteOutcome:
    """Revalidate a saved report against the independently supplied owner and operator records."""
    recorded = WriteOutcome.model_validate_json(document)
    verified = verify_write(attempt, run, recorded.check)
    if verified != recorded:
        raise ValueError("Saved write outcome is inconsistent with the evidence")
    return verified
