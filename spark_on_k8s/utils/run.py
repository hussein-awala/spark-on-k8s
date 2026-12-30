from __future__ import annotations

import math
import re
import time
from dataclasses import asdict, dataclass
from pathlib import Path

from spark_on_k8s.utils.receipts import read_receipt, receipt_writer

# Kubernetes accepts any positive int64 deadline; a bound catches unit mistakes such as milliseconds.
MAX_RUNTIME_LIMIT = 30 * 24 * 60 * 60


def valid_driver_uid(value: str) -> bool:
    """An opaque driver identity accepted by the console's run and action routes."""
    return isinstance(value, str) and "," not in value and re.fullmatch(r"[!-~]{1,128}", value) is not None


def validate_max_runtime(value: int | None, name: str = "max_runtime") -> int | None:
    """Validate an optional driver lifetime in whole seconds; None means no limit."""
    if value is not None and (type(value) is not int or not 1 <= value <= MAX_RUNTIME_LIMIT):
        raise ValueError(
            f"{name} must be a whole number of seconds from 1 to {MAX_RUNTIME_LIMIT} (30 days), or unset"
        )
    return value


@dataclass(frozen=True, kw_only=True)
class RunHandle:
    """Stable identity of a submitted run, without credentials or live client state."""

    namespace: str
    app_id: str
    driver_pod: str
    driver_uid: str | None = None

    def to_dict(self) -> dict[str, str]:
        """Return JSON-serializable identity fields."""
        result = asdict(self)
        if self.driver_uid is None:
            result.pop("driver_uid")
        return result

    @staticmethod
    def _receipt_fields(run: object) -> dict[str, str]:
        from spark_on_k8s.diagnostics import validate_target

        fields = {"namespace", "app_id", "driver_pod", "driver_uid"}
        if not isinstance(run, dict) or any(
            not isinstance(run.get(key), str) or not run[key].strip() for key in fields
        ):
            raise ValueError("Receipt must contain namespace, app_id, driver_pod and driver_uid")
        validate_target(run["namespace"], run["app_id"], label=True)
        validate_target(run["namespace"], run["driver_pod"])
        return {key: run[key] for key in fields}

    @classmethod
    def from_receipt(cls, path: str | Path) -> RunHandle:
        """Load a version 1 run receipt without contacting Kubernetes."""
        return cls(**cls._receipt_fields(read_receipt(path, field="run")))

    def save_receipt(self, path: str | Path) -> None:
        """Atomically save a UID-bearing run receipt without replacing an existing file."""
        self._receipt_fields(self.to_dict())
        with receipt_writer(Path(path)) as save:
            save(self)

    def console_url(self, api_url: str) -> str:
        """Build a read-only console link without contacting the cluster or opening a browser.

        Pass the deployment base URL including any path prefix. The URL carries the four
        run identifiers and requires a driver UID. Only the console can verify the live run.
        """
        from urllib.parse import urlencode

        from spark_on_k8s.diagnostics import validate_target
        from spark_on_k8s.remote import _api_url

        validate_target(self.namespace, self.app_id, label=True)
        validate_target(self.namespace, self.driver_pod)
        if not self.driver_uid or not valid_driver_uid(self.driver_uid):
            raise ValueError("A valid driver UID is required for a console link")
        try:
            url = _api_url(api_url)
            port = url.port
        except ValueError:
            raise ValueError(
                "Use an HTTPS API URL without credentials, query or fragment. HTTP is allowed on loopback."
            ) from None
        if (
            port == 0
            or "\\" in api_url
            or any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in api_url)
        ):
            raise ValueError("Invalid console base URL")
        path = url.path.rstrip("/") + "/webserver/run"
        return url._replace(path=path, query=urlencode(self.to_dict())).geturl()


def is_transport_timeout(error: BaseException) -> bool:
    """Kubernetes request timeouts arrive wrapped in MaxRetryError; refused connections are not timeouts."""
    from urllib3.exceptions import MaxRetryError, NewConnectionError, TimeoutError as HTTPTimeoutError

    reason = error.reason if isinstance(error, MaxRetryError) else error
    return isinstance(reason, HTTPTimeoutError) and not isinstance(reason, NewConnectionError)


class WaitDeadline:
    """A monotonic timeout shared by polling, requests, and log streaming."""

    def __init__(self, timeout: float | None = None):
        if timeout is not None and (not math.isfinite(timeout) or timeout <= 0):
            raise ValueError("Wait timeout must be a positive finite number of seconds")
        self.end = None if timeout is None else time.monotonic() + timeout

    def remaining(self) -> float | None:
        if self.end is None:
            return None
        remaining = self.end - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Application wait timeout exceeded")
        return remaining

    def request_options(self) -> dict[str, float]:
        remaining = self.remaining()
        return {} if remaining is None else {"_request_timeout": remaining}

    def sleep(self, seconds: float) -> None:
        remaining = self.remaining()
        time.sleep(seconds if remaining is None else min(seconds, remaining))
        self.remaining()
