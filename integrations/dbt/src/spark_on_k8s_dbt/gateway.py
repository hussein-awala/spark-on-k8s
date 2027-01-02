"""One exclusive gateway reservation per dbt invocation. No Kubernetes client."""

from __future__ import annotations

import json
import re
import ssl
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from http.client import HTTPSConnection, IncompleteRead
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID, uuid4

from dbt_common.exceptions import DbtRuntimeError

_CONTROL_TIMEOUT = 5


class _Unavailable(DbtRuntimeError):
    """A temporary control-plane failure gives no new ownership evidence."""


class _Busy(_Unavailable):
    """The gateway rejected admission before assigning capacity."""


@dataclass(frozen=True)
class GatewayConfig:
    api_url: str
    endpoint: str
    credential_file: str
    slots: int = 4
    startup_timeout: int = 180
    ca_file: str | None = None
    sql_retries: int = 0

    @classmethod
    def parse(cls, method, values):
        if method not in {"connect", "adbc"}:
            raise DbtRuntimeError("A gateway requires method: connect or method: adbc")
        try:
            cfg = cls(**values)
            for url, prefix in ((cfg.api_url, "https://"), (cfg.endpoint, "sc://")):
                if not isinstance(url, str) or not re.fullmatch(
                    re.escape(prefix) + r"(?:[a-zA-Z0-9._-]+|\[[a-fA-F0-9:]+\])(?::[0-9]+)?", url
                ):
                    raise ValueError
                port = urlsplit(url).port
                if port == 0 or (prefix == "sc://" and port is None):
                    raise ValueError
            for path in (cfg.credential_file, cfg.ca_file):
                if path is not None and (not isinstance(path, str) or not Path(path).is_absolute()):
                    raise ValueError
            if not cfg.credential_file:
                raise ValueError
        except (ValueError, TypeError):
            raise DbtRuntimeError(
                "Invalid gateway mapping. Use api_url: https://host[:port], endpoint: sc://host:port "
                "and absolute credential_file and optional ca_file paths."
            ) from None
        if type(cfg.slots) is not int or cfg.slots < 1:
            raise DbtRuntimeError("gateway.slots must be a positive integer")
        if type(cfg.startup_timeout) is not int or not 1 <= cfg.startup_timeout <= 3600:
            raise DbtRuntimeError("gateway.startup_timeout must be 1 to 3600 whole seconds")
        if type(cfg.sql_retries) is not int or not 0 <= cfg.sql_retries <= 3:
            raise DbtRuntimeError("gateway.sql_retries must be a whole number from 0 to 3")
        if method == "adbc" and cfg.ca_file:
            raise DbtRuntimeError("ADBC requires a system-trusted certificate. Use Connect for ca_file.")
        return cfg

    def token(self):
        # Reopen the path after every rotation, including atomic symlink swaps.
        try:
            with Path(self.credential_file).open("rb") as stream:
                raw = stream.read(16385)
            token = raw.strip().decode("ascii")
            if len(raw) <= 16384 and token and all(32 < ord(c) < 127 for c in token):
                return token
        except (OSError, ValueError):
            pass
        raise DbtRuntimeError("Gateway credential file is missing or invalid")


class GatewayLease:
    def __init__(self, config: GatewayConfig):
        self.config = config
        self.endpoint = config.endpoint
        self.request_id = str(uuid4())
        self.id = self.driver_id = self.app_id = None
        self._stop = threading.Event()
        self._failed = threading.Event()
        self._expires = 0.0
        self._thread = None

    def invalidate(self):
        self._failed.set()

    def require_active(self):
        if self._failed.is_set() or self._stop.is_set() or time.monotonic() >= self._expires:
            self.invalidate()
            raise DbtRuntimeError("Gateway reservation lost. Check any writes before retrying.")

    def token(self):
        try:
            return self.config.token()
        except Exception:
            self.invalidate()
            raise

    def _call(self, method, suffix="", payload=None, *, timeout=_CONTROL_TIMEOUT):
        # Do not follow redirects, forward environment credentials or log error bodies.
        host = urlsplit(self.config.api_url)
        try:
            context = ssl.create_default_context(cafile=self.config.ca_file)
            client = HTTPSConnection(host.hostname, host.port, timeout=timeout, context=context)
            try:
                client.request(
                    method,
                    "/v1/leases" + suffix,
                    body=json.dumps(payload).encode() if payload is not None else None,
                    headers={"Authorization": "Bearer " + self.token(), "Content-Type": "application/json"},
                )
                response = client.getresponse()
                if not 200 <= response.status < 300:
                    message = f"Gateway reservation request failed (HTTP {response.status})"
                    if response.status == 429:
                        raise _Busy(message)
                    if response.status in (408, 502, 503, 504):
                        raise _Unavailable(message)
                    raise DbtRuntimeError(message)
                data = response.read(65537)
            except ssl.SSLError:
                # Never turn a TLS verification failure into a renewal grace period.
                raise
            except (OSError, IncompleteRead):
                raise _Unavailable("Gateway control request interrupted") from None
            finally:
                client.close()
            if len(data) > 65536:
                raise ValueError
            lease = json.loads(data)
            if (
                lease["request_id"] != self.request_id
                or type(lease["slots"]) is not int
                or lease["slots"] != self.config.slots
                or str(UUID(lease["id"])) != lease["id"]
                or str(UUID(lease["driver_id"])) != lease["driver_id"]
                or (self.id and (lease["id"], lease["driver_id"]) != (self.id, self.driver_id))
                or (self.app_id and lease["app_id"] != self.app_id)
            ):
                raise ValueError
            return lease
        except DbtRuntimeError:
            raise
        except Exception:
            raise DbtRuntimeError("Could not verify the gateway reservation response") from None

    def _ready(self, lease):
        try:
            observed = time.monotonic()
            expires = datetime.fromisoformat(lease["expires_at"])
            remaining = (expires - datetime.now(UTC)).total_seconds()
            if (
                lease["state"] != "ready"
                or remaining <= 0
                or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", lease["app_id"])
                or (self.app_id and self.app_id != lease["app_id"])
                # A delayed reply cannot revive a previously expired lease.
                or (self.app_id and time.monotonic() >= self._expires)
            ):
                raise ValueError
        except (KeyError, ValueError, TypeError):
            raise DbtRuntimeError("Gateway did not confirm a live reservation for this driver") from None
        self.app_id = lease["app_id"]
        self._expires = observed + remaining

    def acquire(self, cancelled, record):
        deadline = time.monotonic() + self.config.startup_timeout

        def budget():
            if cancelled.is_set():
                raise DbtRuntimeError("Gateway startup cancelled")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise DbtRuntimeError("Gateway startup timed out")
            return min(remaining, _CONTROL_TIMEOUT)

        intent = {"request_id": self.request_id, "slots": self.config.slots}
        delay = 1.0
        while True:
            try:
                lease = self._call("POST", payload=intent, timeout=budget())
                break
            except _Unavailable:
                # A reply can be lost after allocation. The registry resolves
                # the original request under the same identity, including on
                # another replica. Never generate a new request ID here.
                cancelled.wait(min(delay, budget()))
                delay = min(4.0, delay * 2)
        self.id, self.driver_id = lease["id"], lease["driver_id"]
        record()
        delay = 0.5
        while lease.get("state") == "starting":
            cancelled.wait(min(delay, budget()))
            try:
                lease = self._call("GET", f"/{self.id}", timeout=budget())
                delay = 0.5
            except _Unavailable:
                delay = min(4.0, delay * 2)
        budget()
        self._ready(lease)
        self._thread = threading.Thread(target=self._renew, name="dbt-gateway-renew", daemon=True)
        self._thread.start()

    def _renew(self):
        retry = 0.0
        while True:
            remaining = max(0.0, self._expires - time.monotonic())
            delay = retry or max(0.1, min(30, remaining / 3))
            if self._stop.wait(min(delay, remaining)):
                return
            remaining = self._expires - time.monotonic()
            if remaining <= 0 or self._failed.is_set():
                self.invalidate()
                return
            try:
                lease = self._call("POST", f"/{self.id}/renew", timeout=min(_CONTROL_TIMEOUT, remaining))
                self._ready(lease)
                retry = 0.0
            except _Unavailable:
                # Workers remain bounded by the previous confirmed expiry.
                retry = min(2.0, retry * 2) if retry else 0.25
            except Exception:
                self.invalidate()
                return

    def release(self, success):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(_CONTROL_TIMEOUT + 1)
            if self._thread.is_alive():
                self.invalidate()
        if not self.id:
            raise DbtRuntimeError("Reservation acquisition unconfirmed. Verify expiry at the gateway.")
        clean = success and not self._failed.is_set() and time.monotonic() < self._expires
        lease = self._confirm_release(clean)
        if lease.get("state") not in {"released", "failed", "expired"}:
            raise DbtRuntimeError("Gateway release unconfirmed")
        if success and (not clean or lease["state"] != "released"):
            raise DbtRuntimeError("Gateway reservation ended without a confirmed clean return")
        return lease["state"]

    def _confirm_release(self, clean):
        # A failed cleanup reply does not tell us whether the run committed.
        # Look up the original reservation before repeating its terminal intent.
        deadline = time.monotonic() + 2 * _CONTROL_TIMEOUT
        delay = 0.25
        lookup = False
        while (remaining := deadline - time.monotonic()) > 0:
            timeout = min(_CONTROL_TIMEOUT, remaining)
            try:
                if not lookup:
                    return self._call("POST", f"/{self.id}/release", {"success": clean}, timeout=timeout)
                state = self._call("GET", f"/{self.id}", timeout=timeout)
                if state.get("state") not in {"starting", "ready"}:
                    return state
                if clean and time.monotonic() >= self._expires:
                    break
                lookup = False
            except _Unavailable:
                lookup = True
                time.sleep(min(delay, max(0, deadline - time.monotonic())))
                delay = min(2.0, delay * 2)
        raise DbtRuntimeError("Gateway release unconfirmed. Verify write outcomes before retrying.")

    def _metadata(self, context, callback):
        try:
            if context.method_name.rsplit("/", 1)[-1] not in {
                "GetStatus",
                "Interrupt",
                "ReleaseExecute",
                "ReleaseSession",
            }:
                self.require_active()
            metadata = (("authorization", "Bearer " + self.token()), ("x-spark-reservation", self.id))
        except Exception:
            callback((), RuntimeError("Gateway reservation or credential unavailable"))
        else:
            callback(metadata, None)

    def channel(self, options=None):
        import grpc

        roots = Path(self.config.ca_file).read_bytes() if self.config.ca_file else None
        credentials = grpc.composite_channel_credentials(
            grpc.ssl_channel_credentials(roots), grpc.metadata_call_credentials(self._metadata)
        )
        return grpc.secure_channel(urlsplit(self.endpoint).netloc, credentials, options=options)

    @contextmanager
    def session(self, *, expected_app_id: str):
        from pyspark.sql.connect.client.core import DefaultChannelBuilder
        from pyspark.sql.connect.session import SparkSession

        lease = self

        class Builder(DefaultChannelBuilder):
            def toChannel(self):
                return lease.channel(self._effective_channel_options())

        self.require_active()
        # Construct directly to avoid applying environment settings before the app check.
        spark = SparkSession(connection=Builder(self.endpoint + "/;use_ssl=true"))
        # No client-side plan replay or asynchronous ReleaseExecute racing close.
        spark.client.set_retry_policies([])
        spark.client.disable_reattachable_execute()
        try:
            if spark.conf.get("spark.app.id") != expected_app_id:
                raise DbtRuntimeError("The gateway did not reach the expected Spark application")
            yield spark
        except BaseException as error:
            self.invalidate()
            try:
                self._close_session(spark)
            except Exception:
                error.add_note("Gateway session release unconfirmed")
            raise
        else:
            self._close_session(spark)

    def _close_session(self, spark):
        # SparkSession.stop() suppresses release failures. Require the proxy's
        # verified acknowledgement and always close the local channel.
        try:
            try:
                spark.client.release_session()
            finally:
                spark.client.close()
        except Exception:
            self.invalidate()
            raise DbtRuntimeError("Gateway session release unconfirmed") from None
