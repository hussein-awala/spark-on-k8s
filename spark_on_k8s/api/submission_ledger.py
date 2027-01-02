"""Optional, durable admission fences for one authenticated remote operator."""

from __future__ import annotations

import os
import re
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from time import monotonic, sleep

from spark_on_k8s.utils.run import RunHandle, valid_driver_uid

_RECEIPT_SECONDS = 5.0
_SCHEMA = """
CREATE TABLE IF NOT EXISTS remote_submission_v1 (
    request_id uuid PRIMARY KEY,
    principal text NOT NULL,
    fingerprint text NOT NULL,
    namespace text NOT NULL,
    app_id text NOT NULL,
    driver_pod text NOT NULL,
    driver_uid text,
    accepted boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (NOT accepted OR driver_uid IS NOT NULL)
)
"""


class LedgerError(Exception):
    """Only these sanitized diagnostics may be passed to the caller."""

    def __init__(self, status, code, message, attempt=None, *, retryable=True):
        super().__init__(message)
        self.status = status
        self.code = code
        self.attempt = attempt
        self.retryable = retryable and code == "ledger_unavailable"


def _unavailable(*, retryable=False):
    return LedgerError(
        503,
        "ledger_unavailable",
        "Submission record unavailable. Check the original request before taking further action.",
        retryable=retryable,
    )


@dataclass(frozen=True)
class SubmissionLedger:
    dsn: str = field(repr=False)
    principal: str

    @contextmanager
    def _transaction(self, *, deadline=None):
        try:
            import psycopg
            from psycopg.rows import dict_row
        except ImportError:
            raise RuntimeError("The remote submission ledger requires psycopg 3.") from None

        try:
            # libpq has a minimum connection timeout of two seconds. Limit
            # individual receipt attempts so one stalled connection can recover.
            timeout = 5 if deadline is None else 2
            with psycopg.connect(self.dsn, connect_timeout=timeout, row_factory=dict_row) as db:
                ms = 5000 if deadline is None else min(1000, int((deadline - monotonic()) * 1000))
                if ms < 1:
                    raise _unavailable()
                db.execute(
                    "SELECT set_config('statement_timeout', %s, true), "
                    "set_config('synchronous_commit','on',true)",
                    (str(ms),),
                )
                yield db
        except psycopg.Error as error:
            # Retry a lost connection, serialization failure, deadlock, exhausted
            # connections, lock/statement timeout or database restart. Authentication,
            # schema and integrity errors require intervention.
            state = error.sqlstate
            transient = (
                isinstance(error, psycopg.OperationalError)
                if state is None
                else state.startswith("08")
                or state in {"40001", "40P01", "53300", "55P03", "57014", "57P01", "57P02", "57P03"}
            )
            raise _unavailable(retryable=transient) from None

    def migrate(self):
        with self._transaction() as db:
            db.execute("SELECT pg_advisory_xact_lock(71648212)")
            db.execute(_SCHEMA)

    def check(self):
        with self._transaction() as db:
            db.execute(
                """SELECT request_id, principal, fingerprint, namespace, app_id,
                          driver_pod, driver_uid, accepted FROM remote_submission_v1 LIMIT 0"""
            )

    def resolve(self, request_id, fingerprint, *, plan=None) -> RunHandle | None:
        """Only the handler that committed a fresh reservation can return None and dispatch."""
        with self._transaction() as db:
            if plan is not None:
                inserted = db.execute(
                    """INSERT INTO remote_submission_v1
                       (request_id,principal,fingerprint,namespace,app_id,driver_pod)
                       VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (request_id) DO NOTHING""",
                    (request_id, self.principal, fingerprint, plan.namespace, plan.app_id, plan.driver_pod),
                ).rowcount
                if inserted:
                    return None
            # A separate statement sees the winning transaction at READ COMMITTED.
            row = db.execute(
                """SELECT principal,fingerprint,namespace,app_id,driver_pod,driver_uid,accepted
                   FROM remote_submission_v1 WHERE request_id=%s""",
                (request_id,),
            ).fetchone()
        if row is None:
            raise LedgerError(
                404, "request_unknown", "No record found. This does not establish that no driver exists."
            )
        if row["principal"] != self.principal or row["fingerprint"] != fingerprint:
            raise LedgerError(409, "request_conflict", "This key is bound to another submission.")
        run = RunHandle(**{k: row[k] for k in ("namespace", "app_id", "driver_pod", "driver_uid")})
        if not row["accepted"]:
            raise LedgerError(
                503,
                "submission_unconfirmed",
                "Submission is in progress or uncertain. Inspect this attempt before taking further action.",
                run.to_dict(),
            )
        if not valid_driver_uid(run.driver_uid):
            raise _unavailable()
        return run

    def persist(self, request_id, fingerprint, run: RunHandle, *, accepted: bool):
        """Retry only this worker's receipt. Never reopen admission or invoke Kubernetes."""
        deadline = monotonic() + _RECEIPT_SECONDS
        delay = 0.1
        while True:
            try:
                self.record(
                    request_id=request_id,
                    fingerprint=fingerprint,
                    run=run,
                    accepted=accepted,
                    deadline=deadline,
                )
                return
            except LedgerError as error:
                if not error.retryable or monotonic() + delay >= deadline:
                    raise
                sleep(delay)
                if monotonic() >= deadline:
                    raise
                delay = min(1.0, delay * 2)

    def record(self, request_id, fingerprint, run: RunHandle, *, accepted: bool, deadline=None):
        if not valid_driver_uid(run.driver_uid) or type(accepted) is not bool:
            raise _unavailable()
        with self._transaction(deadline=deadline) as db:
            # A zero-row update can mean our previous commit succeeded. Confirm
            # every field without rewriting a partial or accepted receipt.
            values = (
                run.driver_uid,
                accepted,
                request_id,
                self.principal,
                fingerprint,
                run.namespace,
                run.app_id,
                run.driver_pod,
            )
            updated = db.execute(
                """UPDATE remote_submission_v1 SET driver_uid=%s,accepted=%s
                   WHERE request_id=%s AND principal=%s AND fingerprint=%s AND namespace=%s
                   AND app_id=%s AND driver_pod=%s AND driver_uid IS NULL AND NOT accepted""",
                values,
            ).rowcount
            if (
                not updated
                and not db.execute(
                    """SELECT 1 FROM remote_submission_v1 WHERE driver_uid=%s AND accepted=%s
                   AND request_id=%s AND principal=%s AND fingerprint=%s AND namespace=%s
                   AND app_id=%s AND driver_pod=%s""",
                    values,
                ).fetchone()
            ):
                raise _unavailable()


@lru_cache(maxsize=1)
def submission_ledger() -> SubmissionLedger | None:
    path = os.getenv("SPARK_ON_K8S_SUBMISSION_DATABASE_FILE")
    principal = os.getenv("SPARK_ON_K8S_SUBMISSION_OPERATOR")
    if path is None and principal is None:
        return None
    if not path or not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,62}", principal or ""):
        raise ValueError("Configure both the submission database file and a stable operator name.")
    try:
        dsn = Path(path).read_text(encoding="utf-8").strip()
    except (OSError, UnicodeError):
        raise ValueError("The submission database file is unreadable.") from None
    if not dsn:
        raise ValueError("The submission database file is empty.")
    return SubmissionLedger(dsn, principal)


if __name__ == "__main__":
    ledger = submission_ledger()
    if ledger is None:
        raise SystemExit("Configure the remote submission ledger before migration.")
    ledger.migrate()
    ledger.check()
