"""Exercise the installed stdio server and real Kubernetes SDK on loopback."""

from __future__ import annotations

import asyncio
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless
from urllib.parse import parse_qs, urlsplit

from mcp import Client, StdioServerParameters
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.utils.run import RunHandle

RUN = RunHandle(
    namespace="private-team", app_id="private-app", driver_pod="private-pod", driver_uid="private-uid"
)
ROOT = "/api/v1/namespaces/" + RUN.namespace
DRIVER = ROOT + "/pods/" + RUN.driver_pod


def kubeconfig(port):
    return {
        "apiVersion": "v1",
        "kind": "Config",
        "clusters": [{"name": "cluster", "cluster": {"server": f"http://127.0.0.1:{port}"}}],
        "users": [{"name": "observer", "user": {"token": "private-test-token"}}],
        "contexts": [
            {
                "name": "selected",
                "context": {"cluster": "cluster", "user": "observer", "namespace": RUN.namespace},
            }
        ],
        "current-context": "selected",
    }


@skipUnless(hasattr(SparkOnK8S, "inspect_run"), "Live inspection requires the checkout SDK")
class TestLiveStdio(TestCase):
    def test_only_approved_reads_and_replacement_never_followed(self):
        requests = []
        driver = {
            "metadata": {
                "namespace": RUN.namespace,
                "name": RUN.driver_pod,
                "uid": RUN.driver_uid,
                "labels": {"spark-role": "driver", "spark-app-id": RUN.app_id},
            },
            "status": {"phase": "Pending", "message": "private-untrusted-text"},
        }

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_GET(self):
                url = urlsplit(self.path)
                requests.append((url.path, parse_qs(url.query)))
                status = 200
                if url.path == DRIVER:
                    payload = driver
                elif url.path == ROOT + "/pods":
                    payload = {"items": []}
                elif url.path == ROOT + "/events":
                    status, payload = 403, {"message": "private-denial"}
                else:
                    status, payload = 404, {}
                body = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        async def exercise(config, receipt):
            server = StdioServerParameters(
                command=sys.executable,
                args=[
                    "-I",
                    "-m",
                    "spark_on_k8s_mcp",
                    "--live",
                    "--kubeconfig",
                    str(config),
                    "--context",
                    "selected",
                    "--namespace",
                    RUN.namespace,
                    "--receipt",
                    str(receipt),
                ],
            )
            async with Client(server, read_timeout_seconds=45) as connection:
                listing = await connection.call_tool("list_spark_runs", {})
                self.assertEqual(listing.structured_content, {"slots": ["run-1"]})
                for args in ({"slot": "run-2"}, {"slot": "run-1", "path": "private-other"}, {}):
                    refused = await connection.call_tool("inspect_spark_run", args)
                    self.assertTrue(refused.is_error)
                    self.assertNotIn("private-", str(refused))
                self.assertFalse(requests)
                receipt.unlink()
                config.unlink()
                first = await connection.call_tool("inspect_spark_run", {"slot": "run-1"})
                self.assertNotIn("private-", str(first))
                self.assertFalse(first.is_error)
                self.assertEqual(first.structured_content["driver_phase"], "Pending")
                self.assertEqual(first.structured_content["coverage"]["gaps"], ["events_denied"])
                self.assertEqual([path for path, _ in requests], [DRIVER, ROOT + "/pods", ROOT + "/events"])
                self.assertEqual(requests[2][1]["fieldSelector"], ["involvedObject.uid=private-uid"])
                driver["metadata"]["uid"] = "private-replacement"
                second = await connection.call_tool("explain_spark_failure", {"slot": "run-1"})
                self.assertNotIn("private-", str(second))
                self.assertEqual(
                    second.structured_content["evidence"]["error"], {"code": "identity_mismatch"}
                )
                self.assertEqual([path for path, _ in requests[3:]], [DRIVER])

        with TemporaryDirectory() as directory, HTTPServer(("127.0.0.1", 0), Handler) as api:
            thread = threading.Thread(target=api.serve_forever, daemon=True)
            thread.start()
            try:
                config = Path(directory) / "config"
                config.write_text(json.dumps(kubeconfig(api.server_port)))
                receipt = Path(directory) / "run.json"
                RUN.save_receipt(receipt)
                asyncio.run(exercise(config, receipt))
            finally:
                api.shutdown()
                thread.join(5)
