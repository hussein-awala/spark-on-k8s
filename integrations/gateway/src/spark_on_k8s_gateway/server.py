"""Entrypoint for the SQL and management listeners and independent controller workers."""

from __future__ import annotations

import argparse
import logging
import signal
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import grpc
import uvicorn
from starlette.responses import FileResponse
from starlette.staticfiles import StaticFiles

from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.config import Identities, load_settings
from spark_on_k8s_gateway.controller import Controller, KubernetesBackend
from spark_on_k8s_gateway.proxy import add_proxy
from spark_on_k8s_gateway.store import Store

_LOG = logging.getLogger(__name__)
_MAX_MESSAGE = 128 * 1024 * 1024


def _app(store, policies, identities):
    app = make_app(store, policies, identities)
    static = Path(__file__).parent / "static"
    if (static / "index.html").is_file():
        app.mount("/static", StaticFiles(directory=static), name="static")

        @app.get("/")
        def index():
            return FileResponse(static / "index.html", headers={"Cache-Control": "no-store"})

    @app.middleware("http")
    async def headers(request, call_next):
        response = await call_next(request)
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
        )
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        return response

    return app


def _serve(store, policies, settings):
    identities = Identities(settings.identity_file, policies)
    app = _app(store, policies, identities)
    cert = Path(settings.cert_file).read_bytes()
    key = Path(settings.key_file).read_bytes()
    with ThreadPoolExecutor(max_workers=32, thread_name_prefix="spark-rpc") as executor:
        server = grpc.server(
            executor,
            maximum_concurrent_rpcs=32,
            options=(
                ("grpc.so_reuseport", 0),
                ("grpc.max_receive_message_length", _MAX_MESSAGE),
                ("grpc.max_send_message_length", _MAX_MESSAGE),
            ),
        )
        add_proxy(server, store, policies, identities, max_streams=16)
        credentials = grpc.ssl_server_credentials(((key, cert),))
        if not server.add_secure_port("0.0.0.0:15002", credentials):
            raise RuntimeError("Cannot open the Spark listener")
        server.start()
        try:
            uvicorn.run(
                app,
                host="0.0.0.0",
                port=8443,
                ssl_certfile=settings.cert_file,
                ssl_keyfile=settings.key_file,
                proxy_headers=False,
                access_log=False,
                server_header=False,
                limit_concurrency=128,
                timeout_graceful_shutdown=15,
            )
        finally:
            server.stop(grace=15).wait()


def _reconcile(store, policies):
    stop = Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    controller = Controller(store, policies, KubernetesBackend())
    while not stop.is_set():
        try:
            if not controller.step():
                stop.wait(0.5)
        except Exception as error:
            # Leave the claim for reconciliation. Never retry a submission here.
            _LOG.warning("Controller reconciliation unavailable (%s)", type(error).__name__)
            stop.wait(2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=("migrate", "check", "serve", "controller"))
    parser.add_argument("--config", type=Path, required=True)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    try:
        settings = load_settings(args.config)
        dsn = Path(settings.database_file).read_text(encoding="utf-8").strip()
        if not dsn:
            raise ValueError("Missing connection settings")
        store = Store(dsn)
        try:
            if args.role == "migrate":
                store.migrate()
                return
            store.ping()
            if args.role == "serve":
                _serve(store, settings.policies(), settings)
            elif args.role == "controller":
                _reconcile(store, settings.policies())
        finally:
            store.close()
    except Exception as error:
        # Never echo credential files, TLS material, SQL or a connection string.
        parser.exit(
            1, f"Gateway {args.role} failed ({type(error).__name__}). Check configuration and dependencies.\n"
        )


if __name__ == "__main__":
    main()
