"""Shared values at the admission, Spark and Kubernetes boundaries."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

Isolation = Literal["exclusive", "session", "dedicated", "user", "team"]


class GatewayError(Exception):
    """Only public, sanitized explanations can cross a service boundary."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


@dataclass(frozen=True)
class Principal:
    name: str
    profile: str
    operator: bool = False
    # Monotonic expiry of this specific credential, independent of grant equality.
    valid_until: float = field(default=float("inf"), repr=False, compare=False)
    team: str | None = None


@dataclass(frozen=True)
class Policy:
    name: str
    revision: str
    max_drivers: int
    max_sessions: int
    idle_seconds: int
    lease_seconds: int
    startup_seconds: int
    compute: dict = field(repr=False)
    isolation: Isolation = "exclusive"
    min_remaining_seconds: int = 0
    named_detach_seconds: int = 0
    strict_handoff: bool = False
    reclaim_idle_seconds: int = 0

    @property
    def grant_floor(self) -> int:
        return max(self.lease_seconds, self.min_remaining_seconds)


@dataclass(frozen=True)
class Route:
    driver_id: str
    lease_id: str
    endpoint: str
    app_id: str
    session_id: str
    server_id: str | None
    bootstrap: bool
    confirmed_until: float = field(repr=False, compare=False)
    holder_id: str | None = field(default=None, repr=False)


@dataclass(frozen=True)
class Task:
    driver_id: str
    action: str
    profile: str
    revision: str
    receipt: dict | None = field(repr=False)
    claim: str = ""
    namespace_uid: str | None = None
