"""Airflow 3.4 LocalExecutor qualification. Only --in-cluster exercises Spark."""

from __future__ import annotations

import argparse
import json
import os
import secrets
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from contextlib import ExitStack, closing, contextmanager, suppress
from importlib.metadata import distribution, version
from pathlib import Path
from tempfile import TemporaryDirectory

SPARK_TRIGGER = "spark_on_k8s.airflow.triggers.SparkOnK8STrigger"
PROBE_TRIGGER = "airflow.providers.standard.triggers.temporal.DateTimeTrigger"


def environment(home, port, live):
    # Discard the image's DAG.test settings, inherited connections and database URLs.
    env = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL") if key in os.environ}
    if live:
        for key in (
            "KUBERNETES_SERVICE_HOST",
            "KUBERNETES_SERVICE_PORT",
            "AIRFLOW_K8S_NAMESPACE",
            "AIRFLOW_K8S_SPARK_IMAGE",
            "AIRFLOW_K8S_SPARK_VERSION",
            "AIRFLOW_CONN_KUBERNETES_DEFAULT",
        ):
            env[key] = os.environ[key]
        assert env["AIRFLOW_K8S_NAMESPACE"].startswith("airflow-compat-")
    return env | {
        "HOME": str(home),
        "AIRFLOW_HOME": str(home),
        "SPARK_QUALIFICATION_HOME": str(home),
        "SPARK_QUALIFICATION_MODE": "in-cluster" if live else "process-only",
        "AIRFLOW__CORE__DAGS_FOLDER": str(home / "dags"),
        "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
        "AIRFLOW__CORE__PARALLELISM": "1",
        "AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION": "false",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
        "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": f"http://127.0.0.1:{port}/execution/",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"sqlite:///{home}/airflow.db",
        "AIRFLOW__API_AUTH__JWT_SECRET": secrets.token_hex(32),
        "AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES": "1",
        "AIRFLOW__SCHEDULER__SCHEDULER_HEARTBEAT_SEC": "1",
        "AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_TIMEOUT": "30",
        "AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_TIMEOUT_DETECTION_INTERVAL": "2",
        "AIRFLOW__TRIGGERER__JOB_HEARTBEAT_SEC": "1",
        "NO_PROXY": "127.0.0.1,localhost",
        "PYTHONUNBUFFERED": "1",
    }


@contextmanager
def component(home, env, *args):
    with (home / f"{args[0]}.log").open("w") as log:
        proc = subprocess.Popen(
            [str(Path(sys.executable).with_name("airflow")), *args],
            env=env,
            cwd=home,
            start_new_session=True,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            yield proc
        finally:
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGTERM)
            with suppress(subprocess.TimeoutExpired):
                proc.wait(timeout=5)
            with suppress(ProcessLookupError):
                os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5)


def task(db):
    rows = db.execute(
        """SELECT ti.dag_id, ti.task_id, ti.run_id, ti.region_index AS map_index, ti.try_number, ti.state,
                  ti.id, ti.next_method, t.classpath, dr.state AS run_state
           FROM task_instance ti JOIN dag_run dr USING(dag_id,run_id)
           LEFT JOIN trigger t ON ti.trigger_id=t.id WHERE ti.dag_id='spark_worker_loss' AND ti.working_set"""
    ).fetchall()
    assert len(rows) <= 1, "Extra task or DAG run"
    return dict(rows[0]) if rows else None


def wait_for(check, deadline, processes):
    while time.monotonic() < deadline:
        for name, proc in processes.items():
            if proc.poll() is not None:
                raise RuntimeError(f"Airflow {name} stopped unexpectedly")
        if value := check():
            return value
        time.sleep(0.5)
    raise TimeoutError("Timed out waiting for Airflow")


def verify(home, db, deferred, completed, live):
    submitted = json.loads((home / "submitted").read_text())
    resumed = json.loads((home / "resumed").read_text())
    assert submitted["worker"] != resumed["worker"]
    assert submitted["driver_uid"] and submitted["driver_uid"] == resumed["driver_uid"]
    attempts = db.execute(
        """SELECT id, run_id, region_index, try_number, state FROM task_instance
           WHERE dag_id='spark_worker_loss' AND task_id='spark' ORDER BY try_number"""
    ).fetchall()
    assert [(row["try_number"], row["state"]) for row in attempts] == [(1, "failed"), (2, "success")]
    for evidence, row in zip((submitted, resumed), attempts, strict=True):
        assert evidence["id"].replace("-", "") == row["id"]
        assert evidence["try_number"] == row["try_number"]
        assert evidence["map_index"] == row["region_index"] == -1
        assert evidence["run_id"] == row["run_id"] == completed["run_id"]
        assert evidence["dag_id"] == "spark_worker_loss" and evidence["task_id"] == "spark"
    assert deferred["id"] == completed["id"] == attempts[1]["id"]
    assert not db.execute(
        "SELECT 1 FROM xcom_v2 WHERE task_instance_id=?", (attempts[0]["id"],)
    ).fetchone(), "Submission attempt unexpectedly wrote XCom"

    scheduler = (home / "scheduler.log").read_text()
    assert any(
        "SIGKILL" in line and "final_state=up_for_retry" in line and f"workload_id={submitted['id']}" in line
        for line in scheduler.splitlines()
    ), "Missing scheduler evidence for the killed worker"
    folder = home / "logs" / "dag_id=spark_worker_loss" / f"run_id={completed['run_id']}" / "task_id=spark"
    jobs = db.execute("SELECT id FROM job WHERE job_type='TriggererJob'").fetchall()
    assert len(jobs) == 1
    log = folder / f"attempt=2.log.trigger.{jobs[0]['id']}.log"
    events = [json.loads(line) for line in log.read_text().splitlines()]
    fired = [entry for entry in events if entry.get("event") == "Trigger fired event"]
    assert len(fired) == 1 and fired[0]["ti_id"] == resumed["id"] and fired[0]["try_number"] == 2
    if live:
        assert "found by its task-key label" in (folder / "attempt=2.log").read_text()
    return {
        "scenario": "scheduler-reattach" if live else "scheduler-process-probe",
        "airflow": version("apache-airflow"),
        "run_id": submitted["run_id"],
        "submission_task_instance": submitted["id"],
        "resumed_task_instance": resumed["id"],
        "submission_worker_signal": "SIGKILL",
        "task_try_number": 2,
        "trigger": deferred["classpath"],
        "driver_uid": submitted["driver_uid"] if live else None,
        "passed": True,
    }


def run(home, live):
    (home / "dags").mkdir()
    shutil.copy(Path(__file__).with_name("qualification_dag.py"), home / "dags")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = environment(home, port, live)
    with component(home, env, "db", "migrate") as migrate:
        if migrate.wait(timeout=90):
            raise RuntimeError("Airflow migration failed")
    processes = {}
    deadline = time.monotonic() + 390

    def ready():
        with socket.socket() as sock:
            sock.settimeout(1)
            return sock.connect_ex(("127.0.0.1", port)) == 0

    with ExitStack() as stack, closing(sqlite3.connect(home / "airflow.db")) as db:
        db.row_factory = sqlite3.Row

        def start(name, *args):
            processes[name] = stack.enter_context(component(home, env, name, *args))

        def state(expected):
            row = task(db)
            if row:
                if row["state"] == "failed" or row["run_state"] == "failed":
                    raise RuntimeError("Airflow task failed")
                if row["state"] == expected and (expected != "success" or row["run_state"] == "success"):
                    return row
            return None

        start("api-server", "--apps", "execution", "-H", "127.0.0.1", "-p", str(port), "-w", "1")
        wait_for(ready, time.monotonic() + 60, processes)
        start("dag-processor")
        start("scheduler", "--skip-serve-logs")
        deferred = wait_for(lambda: state("deferred"), deadline, processes)
        assert deferred["classpath"] == (SPARK_TRIGGER if live else PROBE_TRIGGER)
        assert deferred["try_number"] == 2 and deferred["next_method"] == "execute_complete"
        start("triggerer", "--skip-serve-logs")
        completed = wait_for(lambda: state("success"), deadline, processes)
        return verify(home, db, deferred, completed, live)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--process-only", action="store_true")
    mode.add_argument("--in-cluster", action="store_true")
    args = parser.parse_args()
    if not __debug__ or version("apache-airflow") != "3.4.1":
        parser.error("Use Airflow 3.4.1 with Python assertions enabled")
    installed = distribution("spark-on-k8s")
    assert not json.loads(installed.read_text("direct_url.json") or "{}").get("dir_info", {}).get("editable")
    with TemporaryDirectory() as work:
        home = Path(work).resolve()
        result = run(home, args.in_cluster)
        print("AIRFLOW_K8S_CASE_RESULT " + json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
