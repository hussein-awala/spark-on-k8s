"""Entrypoint for the SQL and management listeners and independent controller workers."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import grpc
import uvicorn
from starlette.responses import FileResponse, JSONResponse
from starlette.staticfiles import StaticFiles

from spark_on_k8s_gateway.api import make_app
from spark_on_k8s_gateway.config import Identities, load_settings
from spark_on_k8s_gateway.contracts import GatewayError
from spark_on_k8s_gateway.controller import Controller, KubernetesBackend
from spark_on_k8s_gateway.dispatch import Scheduler, work
from spark_on_k8s_gateway.proxy import add_proxy
from spark_on_k8s_gateway.store import Store

_LOG = logging.getLogger(__name__)
_MAX_MESSAGE = 128 * 1024 * 1024


def _app(store, policies, identities, *, scheduler=None):
    if scheduler:
        scheduler.check()
    app = make_app(store, policies, identities, scheduler=scheduler)
    app.state.draining = False
    static = Path(__file__).parent / "static"
    if (static / "index.html").is_file():
        app.mount("/static", StaticFiles(directory=static), name="static")

        @app.get("/")
        def index():
            return FileResponse(static / "index.html", headers={"Cache-Control": "no-store"})

    @app.middleware("http")
    async def headers(request, call_next):
        path = request.scope["path"].rstrip("/")
        admitting = request.method == "POST" and (
            path in {"/v1/leases", "/v1/named", "/v1/jobs", "/v1/jobs/series"}
            or (path.startswith("/v1/named/") and path.endswith("/attach"))
        )
        if app.state.draining and (path == "/readyz" or admitting):
            response = JSONResponse(
                {"detail": "Server draining."}, 503, headers={"Cache-Control": "no-store", "Retry-After": "1"}
            )
        else:
            response = await call_next(request)
        response.headers["Content-Security-Policy"] = (
            "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
        )
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        return response

    return app


class _ManagementServer(uvicorn.Server):
    def __init__(self, config, rpc):
        super().__init__(config)
        self.rpc = rpc

    async def shutdown(self, sockets=None):
        # Uvicorn may re-raise SIGTERM as soon as shutdown returns. Finish both
        # listeners here, within the chart's 45-second termination budget.
        self.config.app.state.draining = True
        stopped = self.rpc.stop(grace=30)
        # Keep health, renew and release available as endpoints propagate.
        await asyncio.sleep(5)
        await super().shutdown(sockets=sockets)
        await asyncio.to_thread(stopped.wait)


def _serve(store, policies, settings):
    identities = Identities(settings.identity_file, policies)
    scheduler = Scheduler(store, settings.scheduler) if settings.scheduler else None
    app = _app(store, policies, identities, scheduler=scheduler)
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
            config = uvicorn.Config(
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
            _ManagementServer(config, server).run()
        finally:
            # Also stop on bind failures before the HTTP shutdown hook runs.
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


def _wait_for_scheduler(store, settings):
    # The migration Job configures batch admission *after* the registry
    # becomes readable. Wait in init without creating or changing any policy.
    if settings.scheduler is None:
        raise ValueError("Missing scheduler configuration")
    queue = Scheduler(store, settings.scheduler)
    deadline = time.monotonic() + 45
    while True:
        try:
            store.ping()
            queue.check()
            return
        except GatewayError as error:
            remaining = deadline - time.monotonic()
            if error.code != "unavailable" or remaining <= 0:
                raise
            time.sleep(min(1.0, remaining))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "role", choices=("migrate", "check", "serve", "controller", "scheduler", "scheduler-configure")
    )
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--wait-scheduler", action="store_true", help="Wait for the configured batch policy")
    args = parser.parse_args()
    if args.wait_scheduler and args.role != "check":
        parser.error("--wait-scheduler requires check")
    logging.basicConfig(level=logging.INFO)
    try:
        settings = load_settings(args.config)
        dsn = Path(settings.database_file).read_text(encoding="utf-8").strip()
        if not dsn:
            raise ValueError("Missing connection settings")
        store = Store(dsn)
        try:
            if args.wait_scheduler:
                _wait_for_scheduler(store, settings)
                return
            if args.role == "migrate":
                store.migrate()
                return
            store.ping()
            if args.role in ("scheduler", "scheduler-configure"):
                if not settings.scheduler:
                    raise ValueError("Missing scheduler configuration")
                queue = Scheduler(store, settings.scheduler)
                if args.role == "scheduler-configure":
                    queue.configure()
                else:
                    queue.check()
                    identities = Identities(settings.identity_file, settings.policies())
                    work(queue, identities.grant_active)
            elif args.role == "serve":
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
