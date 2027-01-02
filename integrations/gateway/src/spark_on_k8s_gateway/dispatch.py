"""One-way Spark batch dispatch with durable PostgreSQL admission and UID-bound observation."""

from __future__ import annotations

import hashlib
import json
import logging
import math
import signal
import time
from datetime import UTC, timedelta
from importlib.resources import files
from threading import Event
from typing import Annotated
from uuid import UUID, uuid4, uuid5

from kubernetes.client import ApiException
from psycopg.types.json import Jsonb
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, StrictInt, model_validator
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.jobs import JobSpec
from spark_on_k8s.utils.run import RunHandle, WaitDeadline

from spark_on_k8s_gateway.contracts import GatewayError
from spark_on_k8s_gateway.controller import _Manager

_Name = Annotated[str, Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$")]
_LOG = logging.getLogger(__name__)
_DISPATCH_SECONDS = 90
_OBSERVE_SECONDS = 60


class Template(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)
    revision: _Name
    profile: _Name
    principals: list[_Name] = Field(min_length=1, max_length=1024)
    job: dict = Field(repr=False)


class SchedulerConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)
    templates: dict[_Name, Template] = Field(min_length=1, max_length=256)
    max_running: int = Field(ge=1, le=10000)
    max_per_principal: int = Field(ge=1, le=10000)
    max_queued: int = Field(ge=1, le=10000)
    max_queued_per_principal: int = Field(ge=1, le=10000)
    cpu_millis: int = Field(ge=1, le=10**12)
    memory_mib: int = Field(ge=1, le=10**12)


class Series(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    request_id: UUID
    template: _Name
    revision: _Name
    run_at: AwareDatetime
    priority: StrictInt = Field(default=0, ge=0, le=9)
    every_seconds: StrictInt = Field(ge=60, le=604800)
    occurrences: StrictInt = Field(ge=2, le=16)

    @model_validator(mode="after")
    def check_range(self):
        try:
            self.run_at.astimezone(UTC) + timedelta(seconds=self.every_seconds * self.occurrences)
        except OverflowError:
            raise ValueError("Invalid series end") from None
        return self


class Intent(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)
    request_id: UUID
    template: _Name
    revision: _Name
    run_at: AwareDatetime | None = None
    expires_at: AwareDatetime | None = None
    priority: StrictInt = Field(default=0, ge=0, le=9)
    depends_on: list[UUID] = Field(default_factory=list, max_length=16)

    @model_validator(mode="after")
    def validate_order(self):
        if len(set(self.depends_on)) != len(self.depends_on):
            raise ValueError("Duplicate dependency")
        if self.expires_at and self.run_at and self.expires_at <= self.run_at:
            raise ValueError("Empty dispatch window")
        return self


def _fingerprint(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, allow_nan=False).encode()).hexdigest()


def _job(row):
    if not row:
        raise GatewayError("lost", "Job is unavailable.")
    fields = (
        "id",
        "request_id",
        "template",
        "revision",
        "priority",
        "state",
        "run_at",
        "expires_at",
        "depends_on",
        "created_at",
        "started_at",
        "ended_at",
        "cpu_millis",
        "memory_mib",
        "max_runtime",
        "cancel_requested",
        "reconciled_at",
    )
    receipt = row["receipt"] or {}
    return {
        **{k: row[k] for k in fields},
        "driver_uid": receipt.get("driver_uid"),
        "app_id": receipt.get("app_id"),
    }


def _envelope(name, template, limits):
    spec = JobSpec.from_mapping(template.job)
    args = spec.to_submit_kwargs()
    if (
        spec.kubernetes
        or "profiles" in template.job
        or args["app_waiter"] != "no_wait"
        or not args.get("max_runtime")
        or args.get("secret_values")
        or args.get("driver_pod_template")
        or args.get("executor_pod_template")
        or args.get("executor_pod_template_path")
    ):
        raise ValueError("Expected fixed in-cluster job with max_runtime, no_wait and no embedded secrets")
    capacity = spec.plan().capacity
    maximum = capacity["total_requests"]["maximum"]
    if not maximum or capacity["unknown"]:
        raise ValueError("Scheduler requires bounded CPU and memory requests")
    cpu = math.ceil(maximum["cpu_cores"] * 1000)
    memory = math.ceil(maximum["memory_mib"])
    if not (0 < cpu <= limits.cpu_millis and 0 < memory <= limits.memory_mib):
        raise ValueError("Job exceeds scheduler capacity")
    return {
        "template": name,
        "revision": template.revision,
        "cpu_millis": cpu,
        "memory_mib": memory,
        "max_runtime": args["max_runtime"],
    }


class Scheduler:
    def __init__(self, store, config: SchedulerConfig):
        self.store = store
        self.config = config
        self.envelopes = {k: _envelope(k, v, config) for k, v in config.templates.items()}
        self.fingerprint = _fingerprint([config.model_dump(), self.envelopes])

    def configure(self):
        """Install the manifest once on rollout. Stale replicas lose admission immediately."""
        ddl = files("spark_on_k8s_gateway").joinpath("dispatch.sql").read_text(encoding="utf-8")
        with self.store._db() as db:
            db.execute("SELECT pg_advisory_xact_lock(71648212)")
            db.execute(ddl)
            for name, spec in self.config.templates.items():
                if not db.execute(
                    """INSERT INTO scheduler_revisions VALUES (%s,%s,%s)
                        ON CONFLICT (template,revision) DO UPDATE SET fingerprint=excluded.fingerprint
                        WHERE scheduler_revisions.fingerprint=excluded.fingerprint""",
                    (name, spec.revision, _fingerprint([spec.job, self.envelopes[name]])),
                ).rowcount:
                    raise GatewayError("conflict", "Template revision is immutable.")
            grants = {
                name: template.model_dump(exclude={"job"}) for name, template in self.config.templates.items()
            }
            db.execute(
                """UPDATE scheduler_jobs q SET state='blocked',ended_at=clock_timestamp()
                   WHERE state='queued' AND NOT EXISTS (
                     SELECT FROM jsonb_each(%s) t
                     WHERE t.key=q.template AND t.value->>'revision'=q.revision
                       AND t.value->>'profile'=q.profile AND (t.value->'principals') ? q.principal)""",
                (Jsonb(grants),),
            )
            db.execute(
                """INSERT INTO scheduler_config VALUES (true,%s)
                    ON CONFLICT (singleton) DO UPDATE SET fingerprint=excluded.fingerprint""",
                (self.fingerprint,),
            )

    def _lock(self, db):
        # Serialize only short admission decisions, not cluster or client IO.
        db.execute("SELECT pg_advisory_xact_lock(71648212)")
        if not db.execute(
            "SELECT 1 FROM scheduler_config WHERE singleton AND fingerprint=%s", (self.fingerprint,)
        ).fetchone():
            raise GatewayError("unavailable", "Scheduler configuration changed.")

    def check(self):
        with self.store._db() as db:
            self._lock(db)

    def template(self, user, name):
        spec = self.config.templates.get(name)
        if not spec or spec.profile != user.profile or user.name not in spec.principals:
            raise GatewayError("forbidden", "Job template denied.")
        return self.envelopes[name]

    def submit(self, user, intent: Intent):
        with self.store._db() as db:
            self._lock(db)
            return self._submit(db, user, intent)

    def series(self, user, series: Series):
        """Materialize a finite, nonoverlapping schedule. A lost reply can replay the entire request."""
        request = str(series.request_id)
        digest = _fingerprint(series.model_dump(mode="json"))
        with self.store._db() as db:
            self._lock(db)
            previous = db.execute(
                "SELECT * FROM scheduler_series WHERE principal=%s AND request_id=%s", (user.name, request)
            ).fetchone()
            if previous:
                if previous["profile"] != user.profile or previous["intent"] != digest:
                    raise GatewayError("conflict", "Series request ID already in use.")
                jobs = db.execute(
                    """SELECT * FROM scheduler_jobs WHERE principal=%s AND profile=%s AND id=ANY(%s)
                       ORDER BY run_at""",
                    (user.name, user.profile, previous["job_ids"]),
                ).fetchall()
                return {"request_id": request, "jobs": [_job(job) for job in jobs]}
            if db.execute(
                "SELECT 1 FROM scheduler_jobs WHERE principal=%s AND request_id=%s",
                (user.name, request),
            ).fetchone():
                raise GatewayError("conflict", "Request ID already in use.")
            interval = timedelta(seconds=series.every_seconds)
            start = series.run_at.astimezone(UTC)
            jobs = []
            for index in range(series.occurrences):
                intent = Intent(
                    request_id=uuid5(series.request_id, f"occurrence-{index}"),
                    template=series.template,
                    revision=series.revision,
                    priority=series.priority,
                    run_at=start,
                    expires_at=start + interval,
                    depends_on=[jobs[-1]["id"]] if jobs else [],
                )
                jobs.append(self._submit(db, user, intent, occurrence=True))
                start += interval
            db.execute(
                "INSERT INTO scheduler_series VALUES (%s,%s,%s,%s,%s)",
                (user.name, request, user.profile, digest, [j["id"] for j in jobs]),
            )
            return {"request_id": request, "jobs": jobs}

    def _submit(self, db, user, intent, *, occurrence=False):
        cfg = self.config
        request = str(intent.request_id)
        digest = _fingerprint(intent.model_dump(mode="json"))
        if db.execute(
            "SELECT 1 FROM scheduler_series WHERE principal=%s AND request_id=%s", (user.name, request)
        ).fetchone():
            raise GatewayError("conflict", "Request ID already in use.")
        prior = db.execute(
            "SELECT * FROM scheduler_jobs WHERE principal=%s AND request_id=%s", (user.name, request)
        ).fetchone()
        if prior:
            if occurrence or prior["profile"] != user.profile or prior["intent"] != digest:
                raise GatewayError("conflict", "Request ID already in use.")
            return _job(prior)
        env = self.template(user, intent.template)
        if env["revision"] != intent.revision:
            raise GatewayError("conflict", "Template revision changed.")
        deps = [str(d) for d in intent.depends_on]
        if (
            deps
            and len(deps)
            != db.execute(
                """SELECT count(*) n FROM scheduler_jobs
               WHERE principal=%s AND profile=%s AND id=ANY(%s)""",
                (user.name, user.profile, deps),
            ).fetchone()["n"]
        ):
            raise GatewayError("invalid", "Invalid dependency.")
        # A dispatch still checking its grant may have to return to the queue.
        count = db.execute(
            """SELECT count(*) total,count(*) FILTER (WHERE principal=%s) owned
               FROM scheduler_jobs WHERE state IN ('queued','dispatching')""",
            (user.name,),
        ).fetchone()
        if count["total"] >= cfg.max_queued or count["owned"] >= cfg.max_queued_per_principal:
            raise GatewayError("busy", "Queue is full.")
        row = db.execute(
            """INSERT INTO scheduler_jobs
                (id,principal,profile,request_id,intent,template,revision,cpu_millis,memory_mib,
                 max_runtime,priority,depends_on,run_at,expires_at,state)
               SELECT %s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,COALESCE(%s,clock_timestamp()),%s,'queued'
               WHERE %s::timestamptz IS NULL OR %s > clock_timestamp() RETURNING *""",
            (
                str(uuid4()),
                user.name,
                user.profile,
                request,
                digest,
                intent.template,
                intent.revision,
                env["cpu_millis"],
                env["memory_mib"],
                env["max_runtime"],
                intent.priority,
                deps,
                intent.run_at,
                intent.expires_at,
                intent.expires_at,
                intent.expires_at,
            ),
        ).fetchone()
        if not row:
            raise GatewayError("invalid", "Dispatch window expired.")
        return _job(row)

    def recent(self, user):
        with self.store._db() as db:
            rows = db.execute(
                """SELECT * FROM scheduler_jobs WHERE principal=%s AND profile=%s
                   ORDER BY created_at DESC,id LIMIT 100""",
                (user.name, user.profile),
            ).fetchall()
            return {"jobs": [_job(r) for r in rows]}

    def get(self, user, job_id, *, cancel=False):
        with self.store._db() as db:
            row = db.execute(
                """SELECT * FROM scheduler_jobs WHERE principal=%s AND profile=%s AND id=%s FOR UPDATE""",
                (user.name, user.profile, job_id),
            ).fetchone()
            if cancel and row and row["state"] in ("queued", "dispatching", "running"):
                row = db.execute(
                    """UPDATE scheduler_jobs SET cancel_requested=true,
                       ended_at=CASE WHEN state='queued' THEN clock_timestamp() END,
                       state=CASE state WHEN 'queued' THEN 'cancelled' WHEN 'running' THEN 'cancelling'
                              ELSE state END WHERE id=%s RETURNING *""",
                    (job_id,),
                ).fetchone()
            return _job(row)

    def reconcile(self, operator, job_id):
        # Unknown remains unknown for all downstream dependencies and replays.
        if not operator.operator:
            raise GatewayError("forbidden", "Operator access required.")
        with self.store._db() as db:
            if not db.execute(
                """UPDATE scheduler_jobs SET reconciled_by=%s, reconciled_at=clock_timestamp()
                   WHERE id=%s AND state='unknown' AND reconciled_at IS NULL""",
                (operator.name, job_id),
            ).rowcount:
                raise GatewayError("conflict", "Only unresolved jobs can be reconciled.")

    def claim(self):
        cfg = self.config
        with self.store._db() as db:
            self._lock(db)
            db.execute(
                """UPDATE scheduler_jobs SET state='unknown',ended_at=clock_timestamp(),claim=NULL
                   WHERE state='dispatching' AND due<=clock_timestamp()"""
            )
            db.execute(
                """UPDATE scheduler_jobs q SET state='blocked',ended_at=clock_timestamp()
                   WHERE state='queued' AND (expires_at<=clock_timestamp() OR EXISTS (
                     SELECT 1 FROM scheduler_jobs dep WHERE dep.id=ANY(q.depends_on)
                      AND dep.state IN ('failed','cancelled','blocked','unknown')))"""
            )
            # One fair turn per eligible owner. Priority is local to that owner.
            # Aging adds a priority level every minute to limit priority inversion.
            row = db.execute(
                """WITH active AS (
                     SELECT principal,cpu_millis,memory_mib FROM scheduler_jobs
                      WHERE state IN ('dispatching','running','cancelling')
                         OR (state='unknown' AND reconciled_at IS NULL)
                   ), used AS (
                     SELECT count(*) n,coalesce(sum(cpu_millis),0) cpu,
                            coalesce(sum(memory_mib),0) mem FROM active
                   ), owners AS (SELECT principal,count(*) n FROM active GROUP BY principal)
                   SELECT q.* FROM scheduler_jobs q CROSS JOIN used
                   LEFT JOIN owners o ON o.principal=q.principal
                   LEFT JOIN scheduler_turns t ON t.principal=q.principal
                   WHERE q.state='queued' AND q.run_at<=statement_timestamp()
                     AND (q.due IS NULL OR q.due<=statement_timestamp())
                     AND used.n<%s AND coalesce(o.n,0)<%s
                     AND used.cpu+q.cpu_millis<=%s AND used.mem+q.memory_mib<=%s
                     AND NOT EXISTS (SELECT 1 FROM scheduler_jobs dep
                                      WHERE dep.id=ANY(q.depends_on) AND dep.state<>'succeeded')
                   ORDER BY t.last_turn NULLS FIRST, q.priority +
                     floor(extract(epoch FROM statement_timestamp()-greatest(q.run_at,q.created_at))/60) DESC,
                     q.created_at,q.id
                   LIMIT 1 FOR UPDATE OF q""",
                (cfg.max_running, cfg.max_per_principal, cfg.cpu_millis, cfg.memory_mib),
            ).fetchone()
            if not row:
                return None
            spec = cfg.templates.get(row["template"])
            if (
                not spec
                or spec.revision != row["revision"]
                or spec.profile != row["profile"]
                or row["principal"] not in spec.principals
            ):
                db.execute(
                    "UPDATE scheduler_jobs SET state='blocked',ended_at=clock_timestamp() WHERE id=%s",
                    (row["id"],),
                )
                return None
            # Measure from before the query, so network and SDK time consume
            # this claim's local retry budget. PostgreSQL still fences each write.
            deadline = time.monotonic() + _DISPATCH_SECONDS
            claimed = db.execute(
                """UPDATE scheduler_jobs SET state='dispatching',started_at=clock_timestamp(),
                    claim=%s,due=clock_timestamp()+%s*interval '1 second'
                    WHERE id=%s AND state='queued' AND (expires_at IS NULL OR expires_at>clock_timestamp())
                    RETURNING *""",
                (str(uuid4()), _DISPATCH_SECONDS, row["id"]),
            ).fetchone()
            if claimed:
                claimed["_deadline"] = deadline
                db.execute(
                    """INSERT INTO scheduler_turns VALUES (%s,clock_timestamp())
                       ON CONFLICT (principal) DO UPDATE SET last_turn=excluded.last_turn""",
                    (row["principal"],),
                )
            return claimed

    def defer_grant_check(self, row):
        """Only for a failed authority read before any SDK submission."""
        with self.store._db(row["_deadline"]) as db:
            db.execute(
                """UPDATE scheduler_jobs SET
                     state=CASE WHEN cancel_requested THEN 'cancelled' ELSE 'queued' END,
                     started_at=NULL,ended_at=CASE WHEN cancel_requested THEN clock_timestamp() END,
                     claim=NULL,due=clock_timestamp()+interval '3 seconds'
                   WHERE id=%s AND claim=%s AND state='dispatching' AND due>clock_timestamp()""",
                (row["id"], row["claim"]),
            )

    def observer(self):
        with self.store._db() as db:
            deadline = time.monotonic() + _OBSERVE_SECONDS
            row = db.execute(
                """UPDATE scheduler_jobs SET claim=%s,due=clock_timestamp()+%s*interval '1 second'
                   WHERE id=(SELECT id FROM scheduler_jobs WHERE state IN ('running','cancelling')
                             AND due<=clock_timestamp() ORDER BY due LIMIT 1 FOR UPDATE SKIP LOCKED)
                   RETURNING *""",
                (str(uuid4()), _OBSERVE_SECONDS),
            ).fetchone()
            if row:
                row["_deadline"] = deadline
            return row

    def record(self, row, state, *, receipt=None, deleted=False):
        with self.store._db(min(row["_deadline"], time.monotonic() + 5)) as db:
            db.execute(
                """UPDATE scheduler_jobs SET
                   state=CASE WHEN cancel_requested AND %s='running' THEN 'cancelling' ELSE %s END,
                   receipt=COALESCE(%s,receipt), claim=NULL,
                   delete_confirmed=delete_confirmed OR %s,
                   ended_at=CASE WHEN %s NOT IN ('running','cancelling') THEN clock_timestamp() END,
                   due=clock_timestamp()+interval '3 seconds'
                   WHERE id=%s AND claim=%s AND due>clock_timestamp()
                     AND state IN ('dispatching','running','cancelling')""",
                (state, state, Jsonb(receipt) if receipt else None, deleted, state, row["id"], row["claim"]),
            )

    def snapshot(self, *, unknown, after):
        # Match claim's accounting without holding the admission lock or
        # trusting stale limits during a rolling policy change.
        with self.store._db() as db:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            if not db.execute(
                "SELECT 1 FROM scheduler_config WHERE singleton AND fingerprint=%s", (self.fingerprint,)
            ).fetchone():
                raise GatewayError("unavailable", "Scheduler configuration changed.")
            totals = db.execute(
                """SELECT now() AS observed_at,
                          count(*) FILTER (WHERE state IN ('queued','dispatching')) AS queued,
                          count(*) FILTER (WHERE state='queued' AND run_at>now()) AS scheduled,
                          count(*) FILTER (WHERE state IN ('dispatching','running','cancelling')) AS active,
                          count(*) FILTER (WHERE state='unknown') AS unresolved,
                          coalesce(sum(cpu_millis) FILTER (WHERE state<>'queued'),0) AS held_cpu_millis,
                          coalesce(sum(memory_mib) FILTER (WHERE state<>'queued'),0) AS held_memory_mib
                   FROM scheduler_jobs WHERE state IN ('queued','dispatching','running','cancelling')
                   OR (state='unknown' AND reconciled_at IS NULL)"""
            ).fetchone()
            # Sort just the bounded held set. A primary-key scan for the first
            # 51 matching IDs could otherwise walk the entire terminal history.
            rows = db.execute(
                """WITH held AS MATERIALIZED (
                       SELECT id, state, coalesce(ended_at,started_at) AS since, cpu_millis, memory_mib
                       FROM scheduler_jobs WHERE id>%s AND (
                           (%s AND state='unknown' AND reconciled_at IS NULL)
                           OR (NOT %s AND state IN ('dispatching','running','cancelling')))
                   ) SELECT * FROM held ORDER BY id LIMIT 51""",
                (after, unknown, unknown),
            ).fetchall()
        return {
            **totals,
            "max_running": self.config.max_running,
            "max_queued": self.config.max_queued,
            "cpu_millis": self.config.cpu_millis,
            "memory_mib": self.config.memory_mib,
            "jobs": rows[:50],
            "next_after": rows[49]["id"] if len(rows) > 50 else None,
        }

    def unresolved(self):
        with self.store._db() as db:
            rows = db.execute(
                """SELECT * FROM scheduler_jobs WHERE state='unknown' AND reconciled_at IS NULL
                   ORDER BY ended_at,id LIMIT 100"""
            ).fetchall()
            return {"jobs": [_job(r) for r in rows]}


def _client():
    return SparkOnK8S(k8s_client_manager=_Manager(WaitDeadline(45)))


class Worker:
    """Never replay submit_run. Only observation and UID-preconditioned cancellation can be reclaimed."""

    def __init__(self, queue, client_factory=_client, *, grant_active=None):
        self.grant_active = grant_active
        self.queue = queue
        self.client_factory = client_factory
        self.prefer_observe = True

    def step(self):
        self.prefer_observe = not self.prefer_observe
        order = (self.queue.observer, self.queue.claim)
        for choose in order if self.prefer_observe else reversed(order):
            row = choose()
            if row:
                if row["state"] == "dispatching":
                    self._submit(row)
                else:
                    self._poll(row)
                return True
        return False

    def _persist(self, row, state, **evidence):
        # The same immutable receipt or deletion acknowledgement may be
        # retried. A committed update clears the claim, so replay is a no-op.
        delay = 0.1
        while time.monotonic() < row["_deadline"]:
            try:
                self.queue.record(row, state, **evidence)
                return
            except GatewayError as error:
                if error.code != "unavailable":
                    raise
                remaining = row["_deadline"] - time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(delay, remaining))
                delay = min(2, delay * 2)
        raise GatewayError("unavailable", "Scheduler claim expired during persistence.")

    def _submit(self, row):
        if self.grant_active is not None:
            try:
                allowed = self.grant_active(row["principal"], row["profile"])
            except Exception:
                self.queue.defer_grant_check(row)
                return
            if not allowed:
                self.queue.record(row, "blocked")
                return
        try:
            spec = JobSpec.from_mapping(self.queue.config.templates[row["template"]].job)
            args = spec.to_submit_kwargs()
            args["driver_labels"]["spark-on-k8s.io/scheduler-job"] = row["id"]
            client = self.client_factory()
        except Exception:
            self.queue.record(row, "failed")
            return
        # The dispatch claim was already committed. A stalled worker can never
        # convert a superseded claim into a second launch.
        with self.queue.store._db() as db:
            self.queue._lock(db)
            check = db.execute(
                """SELECT cancel_requested,expires_at<=clock_timestamp() AS expired
                   FROM scheduler_jobs WHERE id=%s AND claim=%s AND state='dispatching'
                   AND due>clock_timestamp()""",
                (row["id"], row["claim"]),
            ).fetchone()
        if not check or time.monotonic() >= row["_deadline"]:
            return
        if check["cancel_requested"] or check["expired"]:
            self.queue.record(row, "cancelled" if check["cancel_requested"] else "blocked")
            return
        try:
            run = client.submit_run(**args)
            if not run.driver_uid:
                raise ValueError("Missing driver UID")
        except Exception as error:
            partial = client.last_submitted_run
            if not partial and isinstance(error, ApiException) and error.status in (401, 403, 422):
                self.queue.record(row, "failed")
            elif partial:
                self._persist(row, "unknown", receipt=partial.to_dict())
            else:
                self.queue.record(row, "unknown")
            return
        self._persist(row, "running", receipt=run.to_dict())

    def _poll(self, row):
        run = RunHandle(**row["receipt"])
        client = self.client_factory()
        try:
            phase = client.run_status(run)
            if phase in ("Succeeded", "Failed"):
                state = "cancelled" if row["delete_confirmed"] else phase.lower()
            elif row["cancel_requested"] and not row["delete_confirmed"]:
                client.cancel_run(run, timeout=10)
                self._persist(row, "cancelling", deleted=True)
                return
            else:
                state = "running"
        except ApiException as error:
            if error.status != 404:
                raise
            state = "cancelled" if row["delete_confirmed"] else "unknown"
        except ValueError:
            state = "unknown"
        self.queue.record(row, state)


def work(queue, grant_active):
    stop = Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    worker = Worker(queue, grant_active=grant_active)
    while not stop.is_set():
        try:
            if not worker.step():
                stop.wait(1)
        except Exception as error:
            _LOG.warning("Scheduler unavailable (%s)", type(error).__name__)
            stop.wait(2)
