"""Process-local ownership of an on-demand Spark Connect driver."""

from __future__ import annotations

import logging
import math
import os
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from threading import TIMEOUT_MAX, Lock, Timer
from typing import TYPE_CHECKING

from spark_on_k8s.adbc import TableRead, _validate, stream
from spark_on_k8s.connect import ConnectProfile, _check_adbc_driver
from spark_on_k8s.connect_server import ConnectServerConfig, ConnectServerCreateError, ConnectServerError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator
    from contextlib import AbstractContextManager

    from spark_on_k8s.client import SparkOnK8S
    from spark_on_k8s.connect_server import ConnectServerHandle


class ConnectEngine:
    """Lazily provision one private server for one trusted workload in one process.

    Each lease keeps the driver alive through connection and reader cleanup.
    Provide a per-lease access context (e.g. a protected tunnel), or explicitly
    allow the private plaintext Service on a trusted network. No external
    sessions, other managers or processes are tracked.
    """

    def __init__(
        self,
        client: SparkOnK8S,
        config: ConnectServerConfig,
        *,
        idle_timeout: float,
        startup_timeout: float = 120,
        allow_insecure: bool = False,
        access: Callable[[ConnectServerHandle], AbstractContextManager[ConnectProfile]] | None = None,
    ):
        for name, value in (("idle_timeout", idle_timeout), ("startup_timeout", startup_timeout)):
            if type(value) not in (int, float) or not 0 < value <= TIMEOUT_MAX or not math.isfinite(value):
                raise ValueError(f"{name} must be a positive finite duration within the system timer limit")
        if type(allow_insecure) is not bool or not (allow_insecure or callable(access)):
            raise ValueError("Provide an access context or set allow_insecure=True on a trusted network")
        if access is not None and not callable(access):
            raise ValueError("access must be a context manager factory")
        if not isinstance(config, ConnectServerConfig):
            raise ValueError("config must be ConnectServerConfig")
        if config.max_runtime is None:
            raise ValueError("Set max_runtime as a backstop if the owning process exits")
        self._owner_pid = os.getpid()
        self._client = client
        self._config = deepcopy(config)
        self._config.__post_init__()
        self._access = access
        self._startup_timeout = startup_timeout
        self._idle_timeout = idle_timeout
        self._lock = Lock()
        self._handle: ConnectServerHandle | None = None
        self._leases = 0
        self._timer: Timer | None = None
        self._closed = False
        self._ready = False

    def _require_owner(self):
        # Check before touching a possibly inherited, locked mutex.
        if os.getpid() != self._owner_pid:
            raise ConnectServerError("Engine belongs to another process")

    @property
    def handle(self) -> ConnectServerHandle | None:
        """Return the current credential-free receipt, including after a failed deletion."""
        self._require_owner()
        with self._lock:
            return self._handle

    def _cancel_timer(self):
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None

    def _reserve(self) -> tuple[ConnectServerHandle, bool]:
        # Serialize creation and retirement. Never hold this lock while running
        # caller code, opening a tunnel, probing Spark or consuming results.
        self._require_owner()
        with self._lock:
            if self._closed:
                raise ConnectServerError("Engine is closed. Check the last receipt.", handle=self._handle)
            if self._handle is not None:
                status = self._client.connect_server_status(self._handle)
                if status["status"] in {"terminated", "missing", "deleting"}:
                    if self._leases:
                        raise ConnectServerError("Leased server is unavailable", handle=self._handle)
                    self._cancel_timer()
                    self._delete()
                elif status["status"] not in {"running", "starting"}:
                    raise ConnectServerError("Cannot establish server state", handle=self._handle)
                elif status["status"] == "starting":
                    self._ready = False
            if self._handle is None:
                try:
                    self._handle = self._client.create_connect_server(self._config)
                except BaseException as error:
                    if isinstance(error, ConnectServerCreateError):
                        self._handle = error.handle
                    # An interrupted or unconfirmed create may still have created
                    # resources. Require reconciliation before any new manager.
                    self._closed = True
                    raise
            self._cancel_timer()
            self._leases += 1
            return self._handle, self._ready

    def _delete(self):
        # Called under the lock only after the final lease has gone away.
        try:
            self._client.delete_connect_server(self._handle)
            observed = self._client.wait_connect_server_deleted(self._handle)
            if observed.get("status") != "absent" or observed.get("remaining_resources") != []:
                raise ConnectServerError("Server deletion unconfirmed", handle=self._handle)
        except BaseException:
            self._closed = True
            raise
        self._handle = None
        self._ready = False

    def _release(self):
        self._require_owner()
        with self._lock:
            self._leases -= 1
            if self._leases:
                return

            def expire():
                with self._lock:
                    # cancel() can race with a callback already waiting for the lock.
                    if self._timer is timer and not self._leases:
                        self._retire_idle()

            try:
                timer = Timer(self._idle_timeout, expire)
                timer.daemon = True
                self._timer = timer
                timer.start()
            except RuntimeError:
                # The interpreter may be shutting down or unable to start another thread.
                logging.getLogger(__name__).warning("Could not start idle timer. Retiring driver now.")
                self._retire_idle()

    def _retire_idle(self):
        self._timer = None
        try:
            self._delete()
        except Exception:
            logging.getLogger(__name__).error(
                "Idle deletion failed for %s. Inspect engine.handle and retry close().",
                self._handle.run.app_id,
            )

    def lease(self) -> AbstractContextManager[ConnectProfile]:
        """Borrow a PySpark-ready profile. Finish all Spark work before exiting the context."""
        return self._lease("pyspark")

    @contextmanager
    def _lease(self, method: str) -> Iterator[ConnectProfile]:
        handle, ready = self._reserve()
        try:
            access = (
                self._access(handle)
                if self._access is not None
                else nullcontext(ConnectProfile(endpoint=handle.endpoint, tls=False, allow_insecure=True))
            )
            with access as profile:
                # A new tunnel or proxy can point at a different application.
                if not ready or self._access is not None:
                    self._client.wait_connect_server_ready(
                        handle, profile=profile, timeout=self._startup_timeout, probe_method=method
                    )
                    with self._lock:
                        self._ready = True
                yield profile
        finally:
            self._release()

    @contextmanager
    def session(self):
        """Check the application on a new PySpark session before exposing it."""
        with self.lease() as profile, profile.session(expected_app_id=self.handle.run.app_id) as session:
            yield session

    @contextmanager
    def adbc(self):
        """Borrow an independent SQL connection and keep its engine leased until close."""
        _check_adbc_driver()  # Fail before provisioning compute if either driver component is missing.
        with (
            self._lease("adbc") as profile,
            profile.adbc(expected_app_id=self.handle.run.app_id) as connection,
        ):
            yield connection

    @contextmanager
    def stream(self, statement: TableRead | str, *, retries: int = 0):
        """Hold one engine lease through all attempts and the entire Arrow stream."""
        _validate(statement, retries)
        _check_adbc_driver()
        with (
            self._lease("adbc") as profile,
            stream(profile, statement, retries=retries, expected_app_id=self.handle.run.app_id) as reader,
        ):
            yield reader

    def close(self):
        """Permanently stop accepting leases and confirm deletion. Reject close while busy."""
        self._require_owner()
        with self._lock:
            if self._leases:
                raise ConnectServerError(
                    "Release active leases before closing the engine", handle=self._handle
                )
            self._closed = True
            self._cancel_timer()
            if self._handle is not None:
                self._delete()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        try:
            self.close()
        except Exception:
            if exc is None:
                raise
            exc.add_note("Connect engine cleanup also failed. Inspect engine.handle and retry close().")
