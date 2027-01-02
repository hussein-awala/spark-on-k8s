"""Run inside the disposable client Pod. Never connect to a driver directly."""

from __future__ import annotations

import json
import socket
import ssl
import sys
import time
from http.client import HTTPConnection
from pathlib import Path
from uuid import uuid4

HOST = "gw-ha.gateway.svc"
STATE = Path("/tmp/lease.json")


def call(path, *, token="operator", method="GET", body=None, target=HOST, expected=200):
    # For rotation only, connect to each Pod IP but still verify the Service SAN.
    tls = ssl.create_default_context(cafile="/client/ca.pem")
    conn = HTTPConnection(HOST, 8443, timeout=10)
    with socket.create_connection((target, 8443), timeout=10) as raw:
        conn.sock = tls.wrap_socket(raw, server_hostname=HOST)
        try:
            headers = {
                "Authorization": "Bearer " + Path("/client", token).read_text(),
                "Content-Type": "application/json",
            }
            conn.request(method, path, None if body is None else json.dumps(body), headers)
            response = conn.getresponse()
            data = response.read()
            if expected is None:
                return response.status
            assert response.status == expected, (method, path, response.status)
            return json.loads(data) if data else None
        finally:
            conn.close()


def wait_until(check, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(1)
    raise TimeoutError(check.__name__)


def acquire():
    intent = {"request_id": str(uuid4()), "slots": 1}
    lease = call("/v1/leases", token="old", method="POST", body=intent)

    def ready():
        current = call("/v1/leases/" + lease["id"], token="old")
        assert current["state"] in {"starting", "ready"}, current["state"]
        return current["state"] == "ready"

    wait_until(ready, 240)
    run = call("/v1/runs/" + lease["id"])["lease"]
    assert run["driver_uid"] and run["app_id"]
    STATE.write_text(json.dumps({"lease": run, "sessions": []}))


def exercise(state, token):
    from pyspark.sql.connect.session import SparkSession

    lease = state["lease"]
    path = "/v1/leases/" + lease["id"]
    renewal = call(path + "/renew", token=token, method="POST")
    assert renewal["state"] == "ready" and renewal["driver_id"] == lease["driver_id"]
    key = Path("/client", token).read_text()
    uri = f"sc://{HOST}:15002/;use_ssl=true;token={key};x-spark-reservation={lease['id']}"
    with SparkSession.builder.remote(uri).create() as spark:
        assert spark.conf.get("spark.app.id") == lease["app_id"]
        assert spark.session_id not in state["sessions"]
        assert spark.sql("SHOW VIEWS LIKE 'ha_private'").collect() == []
        spark.sql("CREATE TEMP VIEW ha_private AS SELECT id % 4 AS k, id FROM range(10000)").collect()
        rows = spark.sql("SELECT k, sum(id) FROM ha_private GROUP BY k ORDER BY k").collect()
        assert [tuple(row) for row in rows] == [(k, sum(range(k, 10000, 4))) for k in range(4)]
        state["sessions"].append(spark.session_id)
    run = call("/v1/runs/" + lease["id"])
    assert run["lease"]["driver_uid"] == lease["driver_uid"]
    assert {s["id"]: s["state"] for s in run["sessions"]} == dict.fromkeys(state["sessions"], "closed")
    STATE.write_text(json.dumps(state))


def verify_rotation(state, mode, addresses):
    assert len(set(addresses)) == 2
    path = "/v1/leases/" + state["lease"]["id"]
    wanted = {"old": 200 if mode == "overlap" else 401, "new": 200}

    def converged():
        return all(
            call(path, target=ip, token=token, expected=None) == status
            for ip in addresses
            for token, status in wanted.items()
        )

    wait_until(converged, 160)


def release(state):
    lease = state["lease"]
    result = call(
        "/v1/leases/" + lease["id"] + "/release", token="new", method="POST", body={"success": True}
    )
    assert result["state"] == "released"

    def idle():
        (driver,) = call("/v1/overview")["drivers"]
        assert driver["driver_uid"] == lease["driver_uid"]
        assert driver["state"] not in {"gone", "quarantined"}
        return driver["state"] == "idle"

    wait_until(idle, 60)
    call("/v1/drivers/" + lease["driver_id"] + "/drain", method="POST", expected=204)

    def gone():
        view = call("/v1/overview")
        return (
            view["counts"] == {"drivers": 0, "leases": 0, "sessions": 0}
            and view["drivers"][0]["state"] == "gone"
        )

    wait_until(gone, 120)
    assert len(state["sessions"]) == 3
    print(json.dumps({"driver_uid": lease["driver_uid"], "app_id": lease["app_id"], "closed_sessions": 3}))


if __name__ == "__main__":
    step = sys.argv[1]
    if step == "acquire":
        acquire()
        exercise(json.loads(STATE.read_text()), "old")
    elif step in {"overlap", "revoked"}:
        verify_rotation(json.loads(STATE.read_text()), step, sys.argv[2:])
    elif step == "query":
        exercise(json.loads(STATE.read_text()), "new")
    elif step == "release":
        release(json.loads(STATE.read_text()))
    else:
        raise ValueError(step)
