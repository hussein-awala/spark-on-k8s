"""Actual Arrow Flight RPCs and the native ADBC Flight SQL driver against a TLS Connect stub."""

from __future__ import annotations

import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event
from uuid import uuid4

import grpc
import pyarrow as pa
import pyarrow.flight as flight
import pytest
from adbc_driver_flightsql import dbapi
from adbc_driver_manager import AdbcStatement, Error
from pyspark.sql.connect import proto as pb
from pyspark.sql.connect.proto import base_pb2_grpc as rpc
from spark_on_k8s_gateway.contracts import GatewayError, Principal
from spark_on_k8s_gateway.flight import FlightSQL
from spark_on_k8s_gateway.flight_protocol import MESSAGES, pack


@pytest.fixture(scope="module")
def tls(tmp_path_factory):
    directory = tmp_path_factory.mktemp("flight")
    key, cert = directory / "key", directory / "cert"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-nodes",
            "-newkey",
            "rsa:2048",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )
    return cert.read_bytes(), key.read_bytes()


class Gateway(rpc.SparkConnectServiceServicer):
    def __init__(self):
        self.queries = []
        self.releases = []
        self.can_continue = Event()
        self.namespaces = ["sales", "default"]

    def ExecutePlan(self, request, context):
        sql = request.plan.root.sql.query
        if request.plan.root.HasField("catalog"):
            sql = "ListTables " + request.plan.root.catalog.list_tables.db_name
        metadata = dict(context.invocation_metadata())
        self.queries.append((sql, request.session_id, request.operation_id, metadata))
        assert not request.user_context.user_id
        for row in [42, 43]:
            if sql == "BLOCK" and row == 43:
                assert self.can_continue.wait(5)
            if sql == "FAIL" and row == 43:
                context.abort(grpc.StatusCode.INTERNAL, "private backend failure")
            batch = pa.record_batch([pa.array([row])], names=["n"])
            if sql == "SHOW CATALOGS":
                batch = pa.record_batch([pa.array(["spark_catalog"])], names=["catalog"])
            if sql == "SHOW NAMESPACES IN `spark_catalog`":
                batch = pa.record_batch([pa.array(self.namespaces)], names=["namespace"])
            if sql.startswith("ListTables "):
                batch = pa.record_batch(
                    {
                        "name": ["view1", "orders", "local"],
                        "catalog": ["spark_catalog"] * 3,
                        "namespace": [["default"]] * 3,
                        "description": [None] * 3,
                        "tableType": ["VIEW", "EXTERNAL", "TEMPORARY"],
                        "isTemporary": [False, False, True],
                    }
                )
            sink = pa.BufferOutputStream()
            with pa.ipc.new_stream(sink, batch.schema) as writer:
                writer.write_batch(batch)
            response = pb.ExecutePlanResponse(
                session_id=request.session_id,
                operation_id=request.operation_id,
                server_side_session_id="pinned" if sql != "MISMATCH" else str(uuid4()),
            )
            response.arrow_batch.data = sink.getvalue().to_pybytes()
            response.arrow_batch.row_count = batch.num_rows
            yield response
            if sql.startswith(("SHOW ", "ListTables ")):
                return

    def ReleaseSession(self, request, context):
        self.releases.append(request.session_id)
        return pb.ReleaseSessionResponse(session_id=request.session_id, server_side_session_id="pinned")


@contextmanager
def service(tls, **kwargs):
    def authenticate(header):
        if header not in {"Bearer alice", "Bearer bob", "Bearer operator"}:
            raise GatewayError("unauthenticated", "secret")
        return Principal(header.split()[1], "demo", operator=header == "Bearer operator")

    cert, key = tls
    backend = Gateway()
    with ThreadPoolExecutor(max_workers=8) as pool:
        server = grpc.server(pool)
        rpc.add_SparkConnectServiceServicer_to_server(backend, server)
        port = server.add_secure_port("127.0.0.1:0", grpc.ssl_server_credentials([(key, cert)]))
        server.start()
        try:
            with FlightSQL(
                host="127.0.0.1",
                port=0,
                cert=cert,
                key=key,
                authenticate=authenticate,
                gateway=f"127.0.0.1:{port}",
                roots=cert,
                **kwargs,
            ) as listener:
                uri = f"grpc+tls://127.0.0.1:{listener.port}"
                try:
                    with flight.connect(uri, tls_root_certs=cert) as client:
                        yield uri, client, backend
                finally:
                    listener.discard_pending()
        finally:
            server.stop(0).wait()


def options(user="alice"):
    return flight.FlightCallOptions(timeout=5, headers=[(b"authorization", b"Bearer " + user.encode())])


def cmd(name="CommandStatementQuery", **kwargs):
    return flight.FlightDescriptor.for_command(pack(MESSAGES[name](**kwargs)))


def test_native_adbc_sql_updates_and_metadata(tls):
    lease = str(uuid4())
    params = {
        "adbc.flight.sql.authorization_header": "Bearer alice",
        "adbc.flight.sql.client_option.tls_root_certs": tls[0].decode(),
        "adbc.flight.sql.rpc.call_header.x-spark-reservation": lease,
        "adbc.flight.sql.rpc.call_header.x-user-name": "spoofed",
    }
    with service(tls) as (uri, _, backend), dbapi.connect(uri, db_kwargs=params, autocommit=True) as db:
        with db.cursor() as cursor:
            cursor.execute("SELECT n FROM numbers")
            assert cursor.fetchall() == [(42,), (43,)]
        assert "Spark on Kubernetes" in db.adbc_get_info().values()
        with AdbcStatement(db.adbc_connection) as statement:
            statement.set_sql_query("INSERT INTO numbers VALUES (44)")
            assert statement.execute_update() == -1
        assert [row[0] for row in backend.queries] == [
            "SELECT n FROM numbers",
            "INSERT INTO numbers VALUES (44)",
        ]
        for _, session, operation, headers in backend.queries:
            assert session and operation and session != operation
            assert headers["authorization"] == "Bearer alice" and headers["x-spark-reservation"] == lease
            assert "x-user-name" not in headers
        assert backend.releases == [q[1] for q in backend.queries]
        # An error after a delivered batch must still fail DoPut. The server
        # must neither acknowledge success early nor dispatch a second update.
        with AdbcStatement(db.adbc_connection) as statement:
            statement.set_sql_query("FAIL")
            with pytest.raises(Error, match="Verify write outcomes"):
                statement.execute_update()
        assert [row[0] for row in backend.queries].count("FAIL") == 1
        assert backend.releases == [q[1] for q in backend.queries]


def test_ticket_owner_and_one_time_stream(tls):
    with service(tls) as (_, client, backend):
        info = client.get_flight_info(cmd(query="BLOCK"), options())
        ticket = info.endpoints[0].ticket
        with pytest.raises(flight.FlightUnauthorizedError):
            client.do_get(ticket, options("bob")).read_all()
        other_lease = flight.FlightCallOptions(
            headers=[(b"authorization", b"Bearer alice"), (b"x-spark-reservation", str(uuid4()).encode())]
        )
        with pytest.raises(flight.FlightUnauthorizedError):
            client.do_get(ticket, other_lease)
        stream = client.do_get(ticket, options())
        assert stream.read_chunk().data.column(0).to_pylist() == [42]
        backend.can_continue.set()
        assert stream.read_all().column(0).to_pylist() == [43]
        with pytest.raises(flight.FlightUnauthorizedError):
            client.do_get(ticket, options())
        assert len(backend.queries) == len(backend.releases) == 1


def test_abandoned_ticket_releases_capacity(tls):
    with service(tls, ttl=0.25, capacity=1) as (_, client, backend):
        ticket = client.get_flight_info(cmd(query="SELECT 42"), options()).endpoints[0].ticket
        with pytest.raises(flight.FlightUnavailableError):
            client.get_flight_info(cmd(query="DO NOT RUN"), options())
        deadline = time.monotonic() + 3
        while not backend.releases and time.monotonic() < deadline:
            time.sleep(0.02)
        with pytest.raises(flight.FlightUnauthorizedError):
            client.do_get(ticket, options())
        assert len(backend.releases) == len(backend.queries) == 1
        info = client.get_flight_info(cmd("CommandGetCatalogs"), options())
        assert client.do_get(info.endpoints[0].ticket, options()).read_all().to_pydict() == {
            "catalog_name": ["spark_catalog"]
        }


def test_rejects_bad_auth_transactions_and_planning_writes(tls):
    with service(tls) as (_, client, backend):
        with pytest.raises(flight.FlightUnauthenticatedError):
            client.get_flight_info(cmd(query="x"))
        with pytest.raises(flight.FlightUnauthorizedError):
            client.get_flight_info(cmd(query="x"), options("operator"))
        with pytest.raises(NotImplementedError):
            client.get_flight_info(cmd(query="x", transaction_id=b""), options())
        with pytest.raises(NotImplementedError):
            client.get_schema(cmd(query="DROP TABLE t"), options())
        with pytest.raises(pa.ArrowInvalid):
            client.get_flight_info(flight.FlightDescriptor.for_command(b"bad"), options())
        assert not backend.queries


@pytest.mark.parametrize("sql", ["FAIL", "MISMATCH"])
def test_failed_stream_is_not_replayed_or_logged(tls, sql, caplog):
    with service(tls) as (_, client, backend):
        ticket = client.get_flight_info(cmd(query=sql), options()).endpoints[0].ticket
        with pytest.raises(flight.FlightError) as caught:
            client.do_get(ticket, options()).read_all()
        assert "private backend" not in str(caught.value) + caplog.text
        assert "Bearer alice" not in str(caught.value) + caplog.text
        with pytest.raises(flight.FlightUnauthorizedError):
            client.do_get(ticket, options())
        assert len(backend.queries) == len(backend.releases) == 1


def test_cancel_after_first_batch_closes_blocked_gateway_stream(tls):
    with service(tls) as (_, client, backend):
        ticket = client.get_flight_info(cmd(query="BLOCK"), options()).endpoints[0].ticket
        stream = client.do_get(ticket, options())
        try:
            assert stream.read_chunk().data.column(0).to_pylist() == [42]
            stream.cancel()
            deadline = time.monotonic() + 3
            while not backend.releases and time.monotonic() < deadline:
                time.sleep(0.02)
            assert len(backend.queries) == len(backend.releases) == 1
        finally:
            backend.can_continue.set()


def test_readiness_checks_tls_name_and_http2_without_running_sql(tls, tmp_path):
    import ssl

    from spark_on_k8s_gateway.flight_probe import check

    cert = tmp_path / "ca.crt"
    cert.write_bytes(tls[0])
    with service(tls) as (uri, _, backend):
        port = int(uri.rsplit(":", 1)[1])
        check("127.0.0.1", port, "127.0.0.1", cert, leaf=True)
        check("127.0.0.1", port, "127.0.0.1", cert)
        with pytest.raises(ssl.SSLCertVerificationError):
            check("127.0.0.1", port, "wrong.invalid", cert)
        assert not backend.queries


def test_native_adbc_browsing(tls):
    params = {
        "adbc.flight.sql.authorization_header": "Bearer alice",
        "adbc.flight.sql.client_option.tls_root_certs": tls[0].decode(),
    }
    with service(tls) as (uri, _, backend), dbapi.connect(uri, db_kwargs=params, autocommit=True) as db:
        data = db.adbc_get_objects(depth="tables").read_all().to_pylist()
        assert len(data) == 1 and data[0]["catalog_name"] == "spark_catalog"
        schemas = data[0]["catalog_db_schemas"]
        assert {item["db_schema_name"] for item in schemas} == {"default", "sales"}
        for item in schemas:
            assert [(t["table_name"], t["table_type"]) for t in item["db_schema_tables"]] == [
                ("orders", "TABLE"),
                ("view1", "VIEW"),
            ]
        assert len(backend.releases) == 3
        assert all(q[1] in backend.releases for q in backend.queries)
        assert len({q[2] for q in backend.queries}) == len(backend.queries)


def test_discovery_patterns_do_not_become_sql(tls):
    with service(tls) as (_, client, backend):

        def read(**kwargs):
            descriptor = cmd("CommandGetTables", **kwargs)
            schema = client.get_schema(descriptor, options()).schema
            info = client.get_flight_info(descriptor, options())
            assert info.schema == schema
            return client.do_get(info.endpoints[0].ticket, options()).read_all().to_pylist()

        assert read(
            db_schema_filter_pattern="s_les", table_name_filter_pattern="v%", table_types=["VIEW"]
        ) == [
            {
                "catalog_name": "spark_catalog",
                "db_schema_name": "sales",
                "table_name": "view1",
                "table_type": "VIEW",
            }
        ]
        assert [q[0] for q in backend.queries] == [
            "SHOW CATALOGS",
            "SHOW NAMESPACES IN `spark_catalog`",
            "ListTables `spark_catalog`.`sales`",
        ]
        attack = "a`; DROP TABLE t; --"
        assert not read(catalog=attack)
        assert not read(catalog="")
        assert not read(db_schema_filter_pattern=attack)
        assert not read(table_name_filter_pattern=attack)
        assert not any(attack in q[0] for q in backend.queries)
        with pytest.raises(pa.ArrowInvalid):
            read(table_name_filter_pattern="%" * 257)
        with pytest.raises(NotImplementedError):
            read(include_schema=True)
        for names in [[attack], ["db"] * 10001]:
            backend.namespaces = names
            before = len(backend.releases)
            with pytest.raises(flight.FlightError):
                read()
            assert len(backend.releases) == before + 1
            assert backend.queries[-1][0] == "SHOW NAMESPACES IN `spark_catalog`"
