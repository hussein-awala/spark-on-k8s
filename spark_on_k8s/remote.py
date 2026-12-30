from __future__ import annotations

import http.client
import ipaddress
import json
import math
import socket
import ssl
import threading
import time
from urllib.parse import urlsplit

from spark_on_k8s.diagnostics import validate_target
from spark_on_k8s.utils.receipts import _receipt_object
from spark_on_k8s.utils.run import RunHandle, valid_driver_uid

MAX_RESPONSE_BYTES = 4 * 1024 * 1024
UNCERTAIN_SUBMISSION = "A submission may still have succeeded; inspect existing runs before retrying."


class RemoteError(Exception):
    """A sanitized failure from the remote API or transport."""

    def __init__(self, code: str, message: str, *, status: int | None = None):
        super().__init__(message)
        self.code = code
        self.status = status


def _api_url(api_url: str):
    url = urlsplit(api_url)
    try:
        loopback = ipaddress.ip_address(url.hostname or "").is_loopback
    except ValueError:
        loopback = url.hostname == "localhost"
    if (
        url.scheme not in {"https", "http"}
        or not url.hostname
        or url.username is not None
        or url.password is not None
        or url.query
        or url.fragment
        or url.scheme == "http"
        and not loopback
    ):
        raise ValueError(
            "Use an HTTPS API URL without credentials, query or fragment; HTTP is allowed only on loopback."
        )
    return url


class RemoteClient:
    """Bounded, authenticated requests without local Kubernetes credentials or automatic retries."""

    def __init__(self, api_url: str, token: str, *, timeout: float = 30):
        url = _api_url(api_url)
        if not isinstance(token, str) or not token or any(ord(c) < 33 or ord(c) > 126 for c in token):
            raise ValueError("A nonempty printable ASCII API token without spaces is required.")
        if not math.isfinite(timeout) or not 0 < timeout <= 300:
            raise ValueError("Remote timeout must be greater than zero and at most 300 seconds.")
        self._url, self._token, self.timeout = url, token, timeout

    def submit_run(self, document: dict) -> RunHandle:
        """Submit one SparkJob and return its confirmed driver identity without waiting.

        The API must return a usable driver UID. A RemoteError after submission
        does not establish that the job was rejected. Check before retrying.
        Use request("submit", document) for older servers that omit the UID.
        """
        return _submitted_run(self.request("submit", document))

    def request(self, operation: str, document: dict) -> dict:
        if operation not in {"plan", "submit"}:
            raise ValueError("Unsupported remote operation.")
        payload = json.dumps(document, allow_nan=False).encode("utf-8")
        if len(payload) > 1024 * 1024:
            raise ValueError("Remote job documents cannot exceed 1 MiB.")
        connection_type = (
            http.client.HTTPSConnection if self._url.scheme == "https" else http.client.HTTPConnection
        )
        kwargs = {"context": ssl.create_default_context()} if self._url.scheme == "https" else {}
        # An explicit port stops http.client from parsing the tail of a bare IPv6 address as one.
        port = connection_type.default_port if self._url.port is None else self._url.port
        connection = connection_type(self._url.hostname, port, timeout=self.timeout, **kwargs)
        deadline = time.monotonic() + self.timeout
        timer = None
        expired = threading.Event()

        def invalid(message, status):
            # Only a client-error status shows the request was rejected; anything else may follow creation.
            if operation == "submit" and not 400 <= status < 500:
                message += " " + UNCERTAIN_SUBMISSION
            return RemoteError("invalid_response", message, status=status)

        try:
            connection.connect()
            transport = connection.sock

            def interrupt():
                expired.set()
                try:
                    transport.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError
            # Shut down the actual socket, including HTTP/1.0 bodies after HTTPConnection detaches it.
            timer = threading.Timer(remaining, interrupt)
            timer.daemon = True
            timer.start()
            connection.request(
                "POST",
                self._url.path.rstrip("/") + "/jobs/v1/" + operation,
                body=payload,
                headers={
                    "Authorization": "Bearer " + self._token,
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                },
            )
            response = connection.getresponse()
            if 300 <= response.status < 400:
                raise RemoteError(
                    "redirect_refused",
                    "The API redirected the request; redirects are not followed.",
                    status=response.status,
                )
            data = bytearray()
            while chunk := response.read1(65536):
                data.extend(chunk)
                if len(data) > MAX_RESPONSE_BYTES:
                    raise invalid("The API response exceeded the size limit.", response.status)
            if expired.is_set() or time.monotonic() >= deadline:
                raise TimeoutError
            try:
                result = json.loads(data, object_pairs_hook=_receipt_object)
                if (
                    not isinstance(result, dict)
                    or type(result.get("schema_version")) is not int
                    or result.get("schema_version") != 1
                    or "error" not in result
                ):
                    raise ValueError
            except (ValueError, UnicodeError) as error:
                raise invalid("The API did not return a supported JSON result.", response.status) from error
            if response.status >= 400:
                error = result.get("error")
                if not isinstance(error, dict) or not all(
                    isinstance(error.get(k), str) for k in ("code", "message")
                ):
                    raise invalid("The API returned an invalid error response.", response.status)
                raise RemoteError(error["code"], error["message"], status=response.status)
            if (
                response.status != (200 if operation == "plan" else 201)
                or result.get("operation") != operation
                or result["error"] is not None
            ):
                raise invalid("The API returned an unexpected operation result.", response.status)
            if operation == "submit":
                if not _valid_run(result.get("run"), document):
                    raise invalid("The API returned an invalid run receipt.", response.status)
            elif not isinstance(result.get("plan"), dict):
                raise invalid("The API returned an invalid plan.", response.status)
            return result
        except (TimeoutError, OSError, http.client.HTTPException) as error:
            if expired.is_set() or isinstance(error, TimeoutError):
                raise RemoteError("timeout", "Remote request timed out. " + UNCERTAIN_SUBMISSION) from error
            raise RemoteError(
                "connection_error", "The remote API connection failed. " + UNCERTAIN_SUBMISSION
            ) from error
        finally:
            if timer is not None:
                timer.cancel()
                timer.join()
            connection.close()


def _submitted_run(result: dict) -> RunHandle:
    """Select only identity fields from a validated v1 submit response."""
    run = result["run"]
    if not valid_driver_uid(run.get("driver_uid")):
        raise RemoteError(
            "invalid_response",
            "The API accepted the job without a usable driver UID. Inspect existing runs before retrying.",
            status=201,
        )
    return RunHandle(
        namespace=run["namespace"],
        app_id=run["app_id"],
        driver_pod=run["driver_pod"],
        driver_uid=run["driver_uid"],
    )


def _valid_run(run: object, document: dict) -> bool:
    if not isinstance(run, dict):
        return False
    try:
        validate_target(run.get("namespace"), run.get("app_id"), label=True)
        validate_target(run.get("namespace"), run.get("driver_pod"))
    except ValueError:
        return False
    # Older receipts omit the UID. A supplied UID must still be usable as an identity.
    if "driver_uid" in run and (not isinstance(run["driver_uid"], str) or not run["driver_uid"].strip()):
        return False
    spec = document.get("spec") if isinstance(document, dict) else None
    return not isinstance(spec, dict) or run["namespace"] == spec.get("namespace", "default")
