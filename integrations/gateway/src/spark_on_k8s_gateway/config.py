"""Static deployment policy and reloadable, role-separated workload credentials."""

from __future__ import annotations

import hmac
import json
import time
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, SecretStr

from spark_on_k8s_gateway.contracts import GatewayError, Isolation, Policy, Principal
from spark_on_k8s_gateway.controller import server_config
from spark_on_k8s_gateway.dispatch import SchedulerConfig  # noqa: TC001 - Pydantic

_Name = Annotated[str, Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,62}$")]


class _Config(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)


class _Profile(_Config):
    revision: _Name
    max_drivers: int = Field(ge=1, le=10000)
    max_sessions: int = Field(ge=1, le=256)
    idle_seconds: int = Field(ge=0, le=86400)
    lease_seconds: int = Field(ge=15, le=3600)
    startup_seconds: int = Field(ge=1, le=3600)
    compute: dict
    isolation: Isolation = "exclusive"
    min_remaining_seconds: int = Field(default=0, ge=0, le=2**31 - 1)
    named_detach_seconds: int = Field(default=0, ge=0, le=3600)
    strict_handoff: bool = False
    reclaim_idle_seconds: int = Field(default=0, ge=0, le=86400)


class Settings(_Config):
    scheduler: SchedulerConfig | None = None
    database_file: str
    cert_file: str
    key_file: str
    identity_file: str
    profiles: dict[_Name, _Profile] = Field(min_length=1, max_length=256)

    def policies(self) -> dict[str, Policy]:
        result = {}
        for name, profile in self.profiles.items():
            config = server_config(profile.compute)
            policy = Policy(name=name, **profile.model_dump())
            idle = 0 if policy.isolation in ("session", "dedicated") else policy.idle_seconds
            if config.max_runtime <= policy.startup_seconds + policy.grant_floor + idle:
                raise ValueError("Driver lifetime must exceed startup, minimum grant and idle windows")
            result[name] = policy
        return result


class _Identity(_Config):
    name: _Name
    token: SecretStr
    expires_at: AwareDatetime
    operator: bool = False
    profile: _Name | None = None
    team: _Name | None = None


class _Directory(_Config):
    identities: list[_Identity] = Field(min_length=1, max_length=1024)


def _unique(items):
    values = {}
    for key, value in items:
        if key in values:
            raise ValueError("Duplicate configuration key")
        values[key] = value
    return values


def _read(path):
    with Path(path).open("rb") as stream:
        raw = stream.read(1024 * 1024 + 1)
    if len(raw) > 1024 * 1024:
        raise ValueError("Configuration file too large")
    json.loads(raw, object_pairs_hook=_unique)
    return raw


def load_settings(path: Path) -> Settings:
    return Settings.model_validate_json(_read(path))


class Identities:
    """Read an atomically replaced Secret volume on each authentication check."""

    def __init__(self, path: str, profiles: dict[str, Policy]):
        self.path = path
        self.profiles = profiles
        self._load()

    def _load(self):
        data = _Directory.model_validate_json(_read(self.path))
        tokens = set()
        grants = {}
        entries = []
        for record in data.identities:
            token = record.token.get_secret_value()
            if (
                len(token) < 32
                or len(token) > 4096
                or not token.isascii()
                or not token.isprintable()
                or " " in token
                or "," in token
                or token in tokens
            ):
                raise ValueError("Invalid credential")
            if record.operator:
                if record.profile is not None or record.team is not None:
                    raise ValueError("Operators cannot have a compute profile")
            elif record.profile not in self.profiles:
                raise ValueError("Unknown compute profile")
            elif (getattr(self.profiles[record.profile], "isolation", "exclusive") == "team") != bool(
                record.team
            ):
                raise ValueError("A team grant is required exactly for team profiles")
            principal = Principal(record.name, record.profile or "", record.operator, team=record.team)
            if grants.setdefault(record.name, principal) != principal:
                raise ValueError("A principal may have only one grant")
            tokens.add(token)
            entries.append((token, record.expires_at, principal))
        return entries

    def grant_active(self, name: str, profile: str) -> bool:
        """A queued batch job may outlive token rotation, but not removal of the named grant."""
        return any(
            principal.name == name
            and principal.profile == profile
            and not principal.operator
            and expires_at > datetime.now(UTC)
            for _, expires_at, principal in self._load()
        )

    def __call__(self, header: str) -> Principal:
        try:
            entries = self._load()
        except Exception:
            raise GatewayError("unavailable", "Identity service unavailable.") from None
        match = None
        if header.startswith("Bearer ") and header.isascii() and len(header) <= 4103:
            observed = time.monotonic()
            now = datetime.now(UTC)
            for token, expires_at, principal in entries:
                if hmac.compare_digest(token, header[7:]) and now < expires_at:
                    match = replace(principal, valid_until=observed + (expires_at - now).total_seconds())
        if match is None:
            raise GatewayError("unauthenticated", "A valid bearer credential is required.")
        return match
