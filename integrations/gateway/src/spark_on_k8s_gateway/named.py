"""Owner-only handoff of a live Spark Connect session between clients."""

from __future__ import annotations

import time
from uuid import UUID, uuid4

import grpc
from fastapi import Depends, Request
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from pyspark.sql.connect import proto as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc

from spark_on_k8s_gateway.contracts import GatewayError, Route
from spark_on_k8s_gateway.proxy import _BACKEND_OPTIONS, _verify
from spark_on_k8s_gateway.store import _confirmed_until, _extend, _holder_hash, _iso, _lost, _owned


class _Reserve(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$")
    request_id: UUID


def _holder(body):
    try:
        if set(body) == {"holder_id"} and isinstance(body["holder_id"], str):
            return str(UUID(body["holder_id"]))
    except ValueError:
        pass
    raise GatewayError("invalid", "Expected holder_id (UUID).")


def _view(row, policy):
    if row["named_ended"] or row["state"] == "released":
        state = "ended"
    elif row["expired"] or row["state"] in ("expired", "failed") or row["revision"] != policy.revision:
        state = "lost"
    elif row["state"] == "starting":
        state = "starting"
    elif row["holder_hash"]:
        state = "attached"
    elif row["opened"]:
        state = "detached"
    else:
        state = "available"
    return {
        "id": row["id"],
        "name": row["named_name"],
        "state": state,
        "app_id": row["app_id"],
        "expires_at": _iso(row["expires_at"]),
    }


def _lookup(store, user, policy, *, lease_id=None, after=""):
    with store._db() as db:
        rows = db.execute(
            """SELECT l.id,l.named_name,l.state,l.named_ended,l.holder_hash,l.expires_at,d.revision,d.app_id,
                      l.expires_at <= clock_timestamp() AS expired, s.server_id IS NOT NULL AS opened
               FROM gateway_leases l JOIN gateway_drivers d ON d.id=l.driver_id
               JOIN gateway_sessions s ON s.lease_id=l.id
               WHERE l.principal=%s AND l.profile=%s AND l.named_name IS NOT NULL
                AND d.team IS NOT DISTINCT FROM %s
                AND (d.isolation=%s OR l.state IN ('failed','expired')
                     OR (l.state IN ('starting','ready') AND l.expires_at <= clock_timestamp())) AND
                (l.id=%s OR (%s::text IS NULL AND l.named_name>%s
                 AND l.state<>'released' AND NOT l.named_ended))
               ORDER BY l.named_name LIMIT 101""",
            (user.name, user.profile, user.team, policy.isolation, lease_id, lease_id, after),
        ).fetchall()
    if lease_id:
        if not rows:
            raise _lost()
        return _view(rows[0], policy)
    return {
        "sessions": [_view(row, policy) for row in rows[:100]],
        "next_after": rows[99]["named_name"] if len(rows) > 100 else None,
    }


def _change(store, user, policy, lease_id, action, holder=None):
    """Serialize handoff with bind, begin, finish and expiry on the driver row."""
    with store._db() as db:
        driver, lease = _owned(db, user, lease_id, named=True)
        # Names are unique per principal, profile and team across isolation
        # changes. The same owner can still free a terminal name after rollout.
        if action == "acknowledge" and lease["state"] in ("failed", "expired"):
            db.execute("UPDATE gateway_leases SET named_ended=true WHERE id=%s", (lease_id,))
            return None
        if driver["isolation"] != policy.isolation:
            raise _lost()
        if driver["revision"] != policy.revision or lease["state"] not in ("starting", "ready"):
            raise _lost()
        if action == "acknowledge":
            raise GatewayError("conflict", "Only a lost session can be acknowledged.")
        if lease["state"] == "starting":
            raise GatewayError("busy", "Driver startup in progress.")
        if driver["state"] != "active":
            raise _lost()
        if action == "attach" and lease["holder_hash"]:
            raise GatewayError("conflict", "The session is already attached.")
        if lease["holder_hash"] != _holder_hash(holder):
            raise _lost()
        session = db.execute("SELECT * FROM gateway_sessions WHERE lease_id=%s", (lease_id,)).fetchone()
        opening = session and session["state"] == "opening" and not session["server_id"]
        if not session or not (
            (action == "attach" and opening) or (session["state"] == "active" and session["server_id"])
        ):
            raise _lost()
        if driver["draining"] and (action == "detach" or (action == "attach" and opening)):
            raise GatewayError("conflict", "This driver is draining. End the session.")
        if (
            action != "renew"
            and db.execute(
                """SELECT 1 FROM gateway_operations WHERE lease_id=%s
                   AND (NOT finished OR (%s AND awaiting_result)) LIMIT 1""",
                (lease_id, action != "end"),
            ).fetchone()
        ):
            raise GatewayError("conflict", "A Spark call or result is still outstanding.")
        if action == "detach":
            if not db.execute(
                """UPDATE gateway_leases SET holder_hash=NULL,
                       expires_at=clock_timestamp()+%s*interval '1 second'
                   WHERE id=%s AND expires_at>clock_timestamp()""",
                (policy.named_detach_seconds, lease_id),
            ).rowcount:
                raise _lost()
            return None

        if action == "attach":
            holder = str(uuid4())
            db.execute(
                "UPDATE gateway_leases SET holder_hash=%s WHERE id=%s", (_holder_hash(holder), lease_id)
            )
        _extend(db, lease)
        if action == "renew":
            return None
        if action == "end":
            # Fence concurrent begin() before releasing the driver-side session.
            db.execute("UPDATE gateway_sessions SET state='closing' WHERE lease_id=%s", (lease_id,))
        return Route(
            driver["id"],
            lease_id,
            driver["endpoint"],
            driver["app_id"],
            session["id"],
            session["server_id"],
            opening,
            _confirmed_until(db, lease_id),
            holder_id=holder,
        )


def _contact(store, user, route, *, end=False):
    """A first attach may create. Every reconnect must find the already pinned session."""

    def timeout():
        remaining = min(route.confirmed_until, user.valid_until) - time.monotonic()
        if remaining <= 0:
            raise _lost()
        return min(10, remaining)

    fields = {"session_id": route.session_id, "user_context": pb.UserContext(user_id=user.name)}
    try:
        with grpc.insecure_channel(route.endpoint, options=_BACKEND_OPTIONS) as channel:
            stub = rpc.SparkConnectServiceStub(channel)
            if route.bootstrap:
                request = pb.ConfigRequest(**fields)
                request.operation.get.keys.append("spark.app.id")
                result = stub.Config(request, timeout=timeout())
                _verify(route, result)
                if [(pair.key, pair.value) for pair in result.pairs] != [("spark.app.id", route.app_id)]:
                    raise _lost()
                store.activate(route, result.server_side_session_id)
            else:
                status = pb.GetStatusRequest(**fields, client_observed_server_side_session_id=route.server_id)
                _verify(route, stub.GetStatus(status, timeout=timeout()))
            if end:
                _verify(route, stub.ReleaseSession(pb.ReleaseSessionRequest(**fields), timeout=timeout()))
                store.end_session(route, success=True)
            timeout()
    except Exception:
        # Uncertain creation, identity mismatch or loss is terminal. A delayed
        # failure from an older attachment cannot invalidate a newer holder.
        store.poison(route)
        raise _lost() from None


def install_named(router, store, policies, authorize, body):
    """Reuse the control plane's authentication, bounded body reader and sanitized errors."""

    def grant(request):
        user = authorize(request)
        policy = policies[user.profile]
        if not policy.named_detach_seconds:
            raise GatewayError("forbidden", "Named sessions are disabled for this profile.")
        return user, policy

    payload = Depends(body)
    path = "/v1/named"
    resource = path + "/{lease_id}"

    @router.post(path)
    def reserve(request: Request, data: dict = payload):
        user, policy = grant(request)
        try:
            intent = _Reserve.model_validate(data)
        except ValidationError:
            raise GatewayError("invalid", "Expected a name and a request_id (UUID).") from None
        lease = store.acquire(user, policy, str(intent.request_id), 1, named_name=intent.name)
        return _lookup(store, user, policy, lease_id=lease["id"])

    @router.get(path)
    def listing(request: Request, after: str = ""):
        return _lookup(store, *grant(request), after=after)

    @router.get(resource)
    def status(request: Request, lease_id: UUID):
        return _lookup(store, *grant(request), lease_id=str(lease_id))

    @router.post(resource + "/attach")
    def attach(request: Request, lease_id: UUID):
        user, policy = grant(request)
        route = _change(store, user, policy, str(lease_id), "attach")
        _contact(store, user, route)
        if grant(request)[0] != user:
            raise _lost()
        result = _lookup(store, user, policy, lease_id=str(lease_id))
        if result["state"] != "attached":
            raise _lost()
        return {**result, "holder_id": route.holder_id, "session_id": route.session_id}

    def transition(request, lease_id, action, data):
        user, policy = grant(request)
        if action == "end" and set(data) == {"acknowledge_lost"} and data["acknowledge_lost"] is True:
            _change(store, user, policy, str(lease_id), "acknowledge")
        else:
            route = _change(store, user, policy, str(lease_id), action, _holder(data))
            if action == "end":
                _contact(store, user, route, end=True)
        return _lookup(store, user, policy, lease_id=str(lease_id))

    @router.post(resource + "/detach")
    def detach(request: Request, lease_id: UUID, data: dict = payload):
        return transition(request, lease_id, "detach", data)

    @router.post(resource + "/renew")
    def renew(request: Request, lease_id: UUID, data: dict = payload):
        return transition(request, lease_id, "renew", data)

    @router.post(resource + "/end")
    def end(request: Request, lease_id: UUID, data: dict = payload):
        return transition(request, lease_id, "end", data)
