"""Promote a private physical replica while the gateway finishes a registered operation."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import psycopg
from psycopg.conninfo import make_conninfo
from spark_on_k8s_gateway.contracts import GatewayError, Policy, Principal
from spark_on_k8s_gateway.proxy import _WRITE_SECONDS, _registry_write
from spark_on_k8s_gateway.store import Store

PORT = "54911"


def command(*args):
    subprocess.run(args, check=True, stdout=subprocess.DEVNULL, timeout=30)


def control(data, *args):
    command("pg_ctl", "-D", data, "-w", "-t", "12", *args)


@contextmanager
def pair():
    # Keep socket paths short. Never read or write an existing cluster.
    root = Path(tempfile.mkdtemp(dir="/tmp", prefix="pilot-"))
    primary, standby = root / "p", root / "s"
    first, second = root / "a", root / "b"
    try:
        command(
            "initdb",
            "-D",
            primary,
            "--auth-local=trust",
            "--auth-host=reject",
            "--locale=C",
            "--encoding=UTF8",
            "--username=pilot",
        )
        for data, sock in ((primary, first), (standby, second)):
            sock.mkdir(mode=0o700)
            if data == standby:
                command(
                    "pg_basebackup",
                    "-D",
                    standby,
                    "-h",
                    first,
                    "-p",
                    PORT,
                    "-U",
                    "pilot",
                    "-R",
                    "--checkpoint=fast",
                    "--wal-method=stream",
                )
            control(data, "-l", root / (data.name + ".log"), "-o", f"-h '' -p {PORT} -k {sock}", "start")
        options = {"user": "pilot", "dbname": "postgres", "port": PORT, "connect_timeout": 3}
        yield (
            primary,
            standby,
            make_conninfo(host=f"{first},{second}", target_session_attrs="read-write", **options),
            make_conninfo(host=str(second), **options),
        )
    finally:
        try:
            if (standby / "postmaster.pid").exists():
                control(standby, "-m", "fast", "stop")
        finally:
            if (primary / "postmaster.pid").exists():
                control(primary, "-m", "fast", "stop")
        shutil.rmtree(root)


def barrier(dsn, replica):
    with psycopg.connect(dsn) as source, psycopg.connect(replica, autocommit=True) as follower:
        lsn, version = source.execute(
            "SELECT pg_current_wal_flush_lsn(),current_setting('server_version')"
        ).fetchone()
        deadline = time.monotonic() + 10
        while not follower.execute(
            "SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn() >= %s::pg_lsn", (lsn,)
        ).fetchone()[0]:
            if time.monotonic() >= deadline:
                raise TimeoutError("Standby has not confirmed the replay barrier")
            time.sleep(0.05)
    return version


def uid():
    return str(uuid4())


def trial(delay):
    user = Principal("pilot", "batch")
    policy = Policy("batch", "v1", 1, 2, 60, 60, 60, {})
    request, session, server, operation = uid(), uid(), uid(), uid()
    with pair() as (primary, standby, dsn, replica), closing(Store(dsn)) as store:
        store.migrate()
        lease = store.acquire(user, policy, request, 1)["id"]
        task = store.next_task()
        store.created(task, {"run": {"driver_uid": uid()}})
        store.ready(task, "unused.invalid:15002", "spark-pilot")
        store.activate(store.bind(user, policy, session, lease, create=True), server)
        route = store.bind(user, policy, session, lease, create=False, observed=server)
        confirmed = store.begin(route, operation, attempt_id=uid())
        version = barrier(dsn, replica)
        writes = 0

        def finish(deadline):
            nonlocal writes
            writes += 1
            store.finish(route, operation, success=True, deadline=deadline)

        def promote():
            time.sleep(delay)
            control(standby, "promote")
            return time.monotonic() - started

        context = SimpleNamespace(is_active=lambda: True, time_remaining=lambda: 10)
        started = time.monotonic()
        control(primary, "-m", "fast", "stop")
        with ThreadPoolExecutor(max_workers=1) as pool:
            promotion = pool.submit(promote)
            write_start = time.monotonic()
            outcome = "confirmed"
            try:
                _registry_write(context, confirmed, finish, finishing=True)
            except GatewayError as exc:
                if exc.code != "unavailable":
                    raise
                outcome = "unconfirmed"
            elapsed = time.monotonic() - write_start
            promoted = promotion.result()

        with psycopg.connect(replica) as conn:
            rows = conn.execute(
                "SELECT finished FROM gateway_operations WHERE lease_id=%s AND id=%s", (lease, operation)
            ).fetchall()
            if len(rows) != 1 or (outcome == "confirmed" and rows != [(True,)]):
                raise RuntimeError("Promoted database lost the operation or its confirmed completion")
        with closing(Store(dsn)) as other:
            if other.acquire(user, policy, request, 1)["id"] != lease:
                raise RuntimeError("Request fence lost")
            try:
                other.begin(route, operation, attempt_id=uid())
            except GatewayError as exc:
                if exc.code != "conflict":
                    raise
            else:
                raise RuntimeError("Duplicate operation admitted")
            other.touch(route)
            if outcome == "confirmed":
                other.closing(route)
                other.end_session(route, success=True)
                if other.release(user, lease, success=True)["state"] != "released":
                    raise RuntimeError("Release failed")
        return {
            "postgres": version,
            "promotion_delay_s": delay,
            "stop_to_promoted_s": promoted,
            "write_budget_s": _WRITE_SECONDS,
            "finish_s": elapsed,
            "attempts": writes,
            "finish": outcome,
            "replica_finished": rows[0][0],
            "duplicate_rejected": True,
            "lease_preserved": True,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--delay",
        type=int,
        choices=range(11),
        default=0,
        help="Seconds after stopping the writer before requesting promotion",
    )
    args = parser.parse_args()
    for name in list(os.environ):
        if name.startswith("PG"):
            del os.environ[name]
    result = trial(args.delay)
    print(json.dumps(result, indent=2))
    raise SystemExit(0 if result["finish"] == "confirmed" else 2)
