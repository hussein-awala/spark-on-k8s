from __future__ import annotations

import ipaddress
import json
import math
import os
import re
import subprocess
import sys
import tomllib
from contextlib import contextmanager, redirect_stdout
from dataclasses import asdict, dataclass
from pathlib import Path
from urllib.parse import quote, urlsplit

_CHECK_ERROR = "Spark Connect check failed; verify the client, endpoint, TLS, and credentials."


class ConnectError(ValueError):
    """Invalid connection settings or a failed bounded connection check."""


class ConnectClientUnavailable(ConnectError):
    """This interpreter has no compatible Spark Connect client; retrying cannot succeed."""


def _adbc_client():
    try:
        from adbc_driver_manager import dbapi
    except ImportError:
        raise ConnectClientUnavailable(
            "Install spark-on-k8s[adbc] on Python 3.11–3.14 and run dbc install spark=0.5.0."
        ) from None
    return dbapi


class _AdbcUnavailable(ConnectError):
    """The client has not submitted the caller's statement."""


def _transient_adbc(error: Exception) -> bool:
    if isinstance(error, (ConnectionError, TimeoutError, _AdbcUnavailable)):
        return True
    if isinstance(error, ConnectError):
        return False
    from adbc_driver_manager import AdbcStatusCode, Error

    return (
        isinstance(error, Error)
        and error.status_code in {AdbcStatusCode.IO, AdbcStatusCode.TIMEOUT}
        and (not error.sqlstate or error.sqlstate.startswith("08"))
    )


_CLIENT_UNAVAILABLE = "client_unavailable"
# Bounded digits: a remote server controls its version string.
_MAJOR_MINOR = re.compile(r"([0-9]{1,9})\.([0-9]{1,9})(?![0-9])")


def version_warnings(client_version: str | None, server_version: str | None) -> list[dict[str, str]]:
    """Return a ``version_skew`` warning when client and server major.minor versions differ.

    Patch releases are not compared. An unknown or unparseable version yields no warning,
    which does not establish compatibility. A warning never fails a successful query.
    """
    versions = []
    for value in (client_version, server_version):
        match = _MAJOR_MINOR.match(value) if isinstance(value, str) else None
        if match is None:
            return []
        versions.append((int(match[1]), int(match[2])))
    (client_major, client_minor), (server_major, server_minor) = versions
    if (client_major, client_minor) == (server_major, server_minor):
        return []
    return [
        {
            "code": "version_skew",
            "message": (
                f"Spark Connect client {client_major}.{client_minor} and server "
                f"{server_major}.{server_minor} differ in major or minor version; later queries can "
                "fail with errors unrelated to your code. Use a client matching the server's "
                "major.minor version."
            ),
        }
    ]


def _client_version() -> str | None:
    try:
        from pyspark.version import __version__
    except ImportError:
        return None
    return __version__ if isinstance(__version__, str) else None


def _validate_expected_app_id(expected_app_id: str | None) -> None:
    if expected_app_id is not None and (
        not isinstance(expected_app_id, str) or not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", expected_app_id)
    ):
        raise ConnectError("expected_app_id must be a valid Spark application identifier")


def _checked_app_id(session, expected_app_id: str) -> str:
    try:
        app_id = session.conf.get("spark.app.id")
    except Exception:
        # The upstream exception can include connection details.
        raise ConnectError("Could not read the Spark Connect application ID.") from None
    if app_id != expected_app_id:
        raise ConnectError("The endpoint is not the expected Spark application")
    return app_id


@dataclass(frozen=True, kw_only=True)
class ConnectProfile:
    """Connection to an existing Spark Connect service; no cluster is created."""

    endpoint: str
    tls: bool = True
    token_env: str | None = None
    user_id: str | None = None
    allow_insecure: bool = False

    def __post_init__(self):
        if not isinstance(self.endpoint, str) or any(c.isspace() for c in self.endpoint):
            raise ConnectError("endpoint must be a Spark Connect URL without whitespace.")
        try:
            url = urlsplit(self.endpoint)
            port = url.port
        except ValueError:
            raise ConnectError("Invalid Spark Connect endpoint.") from None
        if (
            # PySpark requires this literal prefix; URL parsing alone also accepts "SC://".
            not self.endpoint.startswith("sc://")
            or not url.hostname
            or url.username is not None
            or url.password is not None
            or url.path not in {"", "/"}
            or url.query
            or url.fragment
            # Even an empty query or fragment would hide the appended TLS, token and user
            # parameters from the client, which then connects in plaintext without credentials.
            or any(separator in self.endpoint for separator in ";?#")
            or port == 0
        ):
            raise ConnectError("Use sc://host:port without credentials, parameters, query, or path.")
        if type(self.tls) is not bool or type(self.allow_insecure) is not bool:
            raise ConnectError("tls and allow_insecure must be booleans.")
        try:
            loopback = ipaddress.ip_address(url.hostname).is_loopback
        except ValueError:
            loopback = url.hostname.lower() == "localhost"
        if not self.tls and not loopback and not self.allow_insecure:
            raise ConnectError("Remote endpoints require TLS; use allow_insecure only on a trusted network.")
        if self.token_env is not None and (
            not isinstance(self.token_env, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", self.token_env)
        ):
            raise ConnectError("token_env must name an environment variable.")
        # PySpark Connect clients use TLS whenever a token is set, except local credentials for localhost.
        if self.token_env is not None and not self.tls and url.hostname.lower() != "localhost":
            raise ConnectError(
                "token_env requires tls = true unless the endpoint host is localhost; "
                "Spark Connect clients send tokens only over TLS or to localhost."
            )
        if self.user_id is not None and (not isinstance(self.user_id, str) or not self.user_id):
            raise ConnectError("user_id must be a non-empty string.")

    @classmethod
    def from_file(cls, path: str | Path, *, profile: str = "default") -> ConnectProfile:
        with Path(path).expanduser().open("rb") as stream:
            content = stream.read(1024 * 1024 + 1)
        if len(content) > 1024 * 1024:
            raise ConnectError("Connect profile files must be no larger than 1 MiB.")
        try:
            document = tomllib.loads(content.decode("utf-8"))
        except (UnicodeError, tomllib.TOMLDecodeError):
            raise ConnectError("Invalid Connect profile TOML.") from None
        if set(document) != {"profiles"} or not isinstance(document["profiles"], dict):
            raise ConnectError("Expected a TOML [profiles.NAME] table.")
        values = document["profiles"].get(profile)
        if not isinstance(values, dict):
            raise ConnectError("The selected Connect profile does not exist.")
        if set(values) - set(cls.__dataclass_fields__) or "endpoint" not in values:
            raise ConnectError("Connect profile has missing or unsupported fields.")
        return cls(**values)

    def _token(self) -> str:
        token = os.environ.get(self.token_env)
        if not token:
            raise ConnectError("The configured token environment variable is empty or missing.")
        return token

    def connection_string(self) -> str:
        """Build a private URI for PySpark. This return value may contain credentials."""
        url = self.endpoint.rstrip("/") + "/;use_ssl=" + str(self.tls).lower()
        if self.token_env:
            url += ";token=" + quote(self._token(), safe="")
        if self.user_id:
            url += ";user_id=" + quote(self.user_id, safe="")
        return url

    def _adbc_options(self) -> dict[str, str]:
        url = urlsplit(self.endpoint)
        host = url.hostname
        options = {
            "spark.api": "connect",
            "spark.host": f"[{host}]" if ":" in host else host,
            "spark.port": str(url.port or 15002),
            "spark.tls": str(self.tls).lower(),
            "spark.auth_type": "token" if self.token_env else "none",
        }
        if self.user_id:
            options["username"] = self.user_id
        if self.token_env:
            if not self.tls:
                raise ConnectError("ADBC token authentication requires TLS, including on localhost.")
            options["spark.validate_server_certificate"] = "true"
            options["password"] = self._token()
        return options

    @contextmanager
    def adbc(self, *, expected_app_id: str | None = None):
        """Open an independent Arrow DB-API connection using the Foundry Spark driver.

        Install the adbc extra and the native Spark driver separately. Keep cursors
        and Arrow readers inside this context. SQL errors propagate to the caller.
        """
        _validate_expected_app_id(expected_app_id)
        dbapi = _adbc_client()
        options = self._adbc_options()
        try:
            connection = dbapi.connect(driver="spark", db_kwargs=options, autocommit=True)
        except Exception as error:
            failure = _AdbcUnavailable if _transient_adbc(error) else ConnectError
            raise failure(
                "Could not open an ADBC connection. Check the native Spark driver (dbc install spark=0.5.0), "
                "endpoint, TLS and credentials."
            ) from None
        try:
            if expected_app_id is not None:
                # The readiness probe has its own connection. Verify the one used by the caller too.
                try:
                    with connection.cursor() as cursor:
                        cursor.execute("SET spark.app.id")
                        rows = cursor.fetchall()
                except Exception as error:
                    failure = _AdbcUnavailable if _transient_adbc(error) else ConnectError
                    raise failure("Could not read the ADBC application ID.") from None
                if rows != [("spark.app.id", expected_app_id)]:
                    raise ConnectError("The endpoint is not the expected Spark application")
            yield connection
        except BaseException as original:
            try:
                connection.close()
            except Exception:
                original.add_note("ADBC connection release also failed. Server expiry may be required.")
            raise
        else:
            try:
                connection.close()
            except Exception:
                raise ConnectError("ADBC connection release failed. Server expiry may be required.") from None

    @contextmanager
    def session(self, *, expected_app_id: str | None = None):
        """Create an independent session and attempt release without masking application failure.

        If supplied, check the remote ``spark.app.id`` against ``expected_app_id`` before
        yielding the session. This performs an additional RPC at context entry.
        """
        _validate_expected_app_id(expected_app_id)
        connection = self.connection_string()
        try:
            from pyspark.sql.connect.session import SparkSession
        except ImportError:
            raise ConnectClientUnavailable(
                "Install spark-on-k8s[connect] on Python 3.11–3.14, or a matching pyspark[connect] client."
            ) from None
        try:
            session = SparkSession.builder.remote(connection).create()
        except Exception:
            raise ConnectError(
                "Could not open a Spark Connect session; check endpoint and credentials."
            ) from None
        try:
            if expected_app_id is not None:
                _checked_app_id(session, expected_app_id)
            yield session
        except BaseException as original:
            try:
                session.stop()
            except Exception:
                original.add_note("Spark Connect session release also failed; server expiry may be required.")
            raise
        else:
            try:
                session.stop()
            except Exception:
                raise ConnectError(
                    "Spark Connect session release failed; server expiry may be required."
                ) from None

    def probe(
        self, *, timeout: float = 15, expected_app_id: str | None = None, method: str = "pyspark"
    ) -> dict:
        """Execute a tiny remote query in a child process with a hard total timeout.

        The result reports the server's ``spark_version``, the child's PySpark
        ``client_version`` (``None`` when unknown) and advisory ``warnings``.
        With ``method="adbc"``, the native driver runs the check without PySpark
        and ``client_version`` is always ``None``.
        """
        _validate_probe_method(method)
        if type(timeout) not in {int, float} or not math.isfinite(timeout) or timeout <= 0:
            raise ConnectError("timeout must be a positive finite number of seconds.")
        _validate_expected_app_id(expected_app_id)
        request = asdict(self)
        if method == "adbc":
            request["probe_method"] = method
        if expected_app_id is not None:
            request["expected_app_id"] = expected_app_id
        # Credentials remain in the environment/stdin, never process arguments or a temporary file.
        try:
            result = subprocess.run(
                # -P keeps the working directory off sys.path. Unlike -I, it keeps PYTHONPATH and the
                # user site, so the check imports the installation (and client) the caller imports.
                [
                    sys.executable,
                    "-P",
                    *(["-E"] if sys.flags.ignore_environment else []),
                    *(["-s"] if sys.flags.no_user_site else []),
                    "-m",
                    "spark_on_k8s.connect",
                ],
                input=json.dumps(request),
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired:
            raise TimeoutError("Spark Connect check timed out; the server was not stopped.") from None
        try:
            payload = json.loads(result.stdout)
        except (ValueError, TypeError, RecursionError):
            payload = None
        if (
            not isinstance(payload, dict)
            or type(payload.get("schema_version")) is not int
            or payload["schema_version"] != 1
        ):
            payload = {}
        if result.returncode:
            error = payload.get("error")
            if payload.get("status") != "error" or not isinstance(error, str) or not error.strip():
                raise ConnectError(_CHECK_ERROR)
            if payload.get("code") == _CLIENT_UNAVAILABLE:
                raise ConnectClientUnavailable(error)
            raise ConnectError(error)

        server = payload.get("spark_version")
        client = payload.setdefault("client_version", None)
        if (
            payload.get("status") != "ok"
            or payload.get("error") is not None
            or payload.get("code") == _CLIENT_UNAVAILABLE
            or not isinstance(server, str)
            or not server.strip()
            or (client is not None and (not isinstance(client, str) or not client.strip()))
            or (expected_app_id is not None and payload.get("app_id") != expected_app_id)
        ):
            raise ConnectError("Spark Connect check returned an invalid response.")
        # The query succeeded; a version skew is reported without turning it into a failure.
        payload["warnings"] = version_warnings(client, server)
        return payload


def _validate_probe_method(method: str) -> None:
    if method not in ("pyspark", "adbc"):
        raise ConnectError("Probe method must be pyspark or adbc.")


def _check_adbc_driver() -> None:
    """Load the native driver locally without connecting or reading credentials."""
    _adbc_client()
    try:
        from adbc_driver_manager import AdbcDatabase

        local = ConnectProfile(endpoint="sc://127.0.0.1", tls=False)
        with AdbcDatabase(driver="spark", **local._adbc_options()):
            pass
    except Exception:
        raise ConnectClientUnavailable(
            "Cannot load the Spark ADBC driver. Activate the environment and run dbc install spark=0.5.0."
        ) from None


def _probe_adbc(profile: ConnectProfile, expected_app_id: str | None) -> str:
    _check_adbc_driver()
    with profile.adbc(expected_app_id=expected_app_id) as connection, connection.cursor() as cursor:
        cursor.execute("SELECT count(*), version() FROM range(1)")
        ((count, version),) = cursor.fetchall()
        if count != 1 or not isinstance(version, str) or not version.strip():
            raise ConnectError("Spark Connect check returned an unexpected result.")
        return version.split()[0]


def _probe_worker():
    try:
        request = json.loads(sys.stdin.read(1024 * 1024))
        expected_app_id = request.pop("expected_app_id", None)
        method = request.pop("probe_method", "pyspark")
        _validate_probe_method(method)
        profile = ConnectProfile(**request)
        # Client diagnostics must not corrupt the machine-readable result.
        with redirect_stdout(sys.stderr):
            if method == "adbc":
                version = _probe_adbc(profile, expected_app_id)
            else:
                with profile.session() as session:
                    if expected_app_id is not None:
                        _checked_app_id(session, expected_app_id)
                    if session.range(1).count() != 1:
                        raise ConnectError("Spark Connect check returned an unexpected row count.")
                    version = session.version
        payload = {
            "schema_version": 1,
            "status": "ok",
            "spark_version": version,
            "client_version": _client_version() if method == "pyspark" else None,
        }
        if expected_app_id is not None:
            payload["app_id"] = expected_app_id
        code = 0
    except Exception as error:
        payload = {
            "schema_version": 1,
            "status": "error",
            # ConnectError messages are fixed text; other errors can echo endpoint credentials.
            "error": str(error) if isinstance(error, ConnectError) else _CHECK_ERROR,
        }
        if isinstance(error, ConnectClientUnavailable):
            payload["code"] = _CLIENT_UNAVAILABLE
        code = 1
    print(json.dumps(payload))
    return code


if __name__ == "__main__":
    raise SystemExit(_probe_worker())
