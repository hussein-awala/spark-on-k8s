"""Read-only operator snapshot of one driver generation and its live members."""

from __future__ import annotations

from datetime import datetime  # noqa: TC003
from typing import Literal
from uuid import UUID  # noqa: TC003

from pydantic import BaseModel

from spark_on_k8s_gateway.contracts import GatewayError, Isolation


class Member(BaseModel):
    lease_id: UUID
    principal: str
    slots: int
    expires_at: datetime
    state: Literal["starting", "ready", "expired"]
    kind: Literal["implicit", "reserved", "named"]
    attachment: Literal["available", "attached", "detached"] | None


class Placement(BaseModel):
    driver_id: UUID
    profile: str
    revision: str
    current_policy: bool
    isolation: Isolation
    team: str | None
    state: str
    draining: bool
    slot_limit: int | None
    grant_floor: int | None
    runtime_until: datetime | None
    named_detach_seconds: int | None
    members: list[Member]


def placement(store, policies, driver_id: str) -> Placement:
    # Query the complete membership independently of the 100 recent overview
    # rows. The creator shown on the driver is not necessarily its current user.
    with store._db() as db:
        db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        driver = db.execute(
            """SELECT id AS driver_id, profile, revision, state, draining, isolation,
                      team, slot_limit, grant_floor, runtime_until
               FROM gateway_drivers WHERE id=%s""",
            (driver_id,),
        ).fetchone()
        if not driver:
            raise GatewayError("lost", "Driver not found.")
        policy = policies.get(driver["profile"])
        current = bool(
            policy and policy.revision == driver["revision"] and policy.isolation == driver["isolation"]
        )
        # Resolve only the occupancy flag in PostgreSQL. Never select holder
        # material, user-chosen names, session identifiers or private receipts.
        members = db.execute(
            """SELECT id AS lease_id, principal, slots, expires_at,
                      CASE WHEN expires_at<=now() THEN 'expired' ELSE state END AS state,
                      CASE WHEN named_name IS NOT NULL THEN 'named'
                           WHEN implicit THEN 'implicit' ELSE 'reserved' END AS kind,
                      CASE WHEN named_name IS NULL OR state<>'ready' OR expires_at<=now() THEN NULL
                           WHEN holder_hash IS NOT NULL THEN 'attached'
                           WHEN EXISTS(SELECT 1 FROM gateway_sessions s
                                       WHERE s.lease_id=l.id AND s.server_id IS NOT NULL) THEN 'detached'
                           ELSE 'available' END AS attachment
               FROM gateway_leases l WHERE driver_id=%s AND state IN ('starting','ready')
               ORDER BY created_at,id LIMIT 257""",
            (driver_id,),
        ).fetchall()
        # A profile supports at most 256 slots. Never silently omit members.
        if len(members) > 256:
            raise GatewayError("unavailable", "Incomplete driver membership.")
    return Placement(
        **driver,
        current_policy=current,
        named_detach_seconds=policy.named_detach_seconds if current else None,
        members=members,
    )
