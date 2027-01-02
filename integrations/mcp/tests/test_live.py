"""Contract checks for the optional, receipt-bound live reader. No Kubernetes network calls."""

from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, skipUnless
from unittest.mock import AsyncMock, Mock, patch

from kubernetes.client import ApiException
from spark_on_k8s.client import SparkOnK8S
from spark_on_k8s.utils.run import RunHandle
from spark_on_k8s_mcp.live import OBSERVATION, Session, explain
from spark_on_k8s_mcp.worker import _configuration, observe, setup

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
RUN = RunHandle(
    namespace="private-team", app_id="private-app", driver_pod="private-pod", driver_uid="private-1"
)


def example(case):
    return json.loads((EXAMPLES / f"{case}.json").read_bytes())


class LiveStartup(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.config = self.root / "private-kubeconfig"
        self.path = self.root / "private-run"
        RUN.save_receipt(self.path)
        self.document = {
            "apiVersion": "v1",
            "kind": "Config",
            "clusters": [{"name": "selected", "cluster": {"server": "https://private.invalid"}}],
            "contexts": [{"name": "read", "context": {"cluster": "selected", "user": "observer"}}],
            "users": [{"name": "observer", "user": {"token": "private-token"}}],
            "current-context": "different",
        }
        self.config.write_text(json.dumps(self.document))

    def test_explicit_context_ignores_environment(self):
        with patch.dict(
            os.environ,
            HTTP_PROXY="http://private-proxy.invalid",
            NO_PROXY="private-other",
            KUBECONFIG="other",
        ):
            config = _configuration(self.config, "read", str(self.root))
        self.assertEqual(config.host, "https://private.invalid")
        self.assertTrue(config.verify_ssl)
        self.assertIsNone(config.proxy)
        self.assertIsNone(config.no_proxy)
        self.assertIsNone(config.proxy_headers)
        with self.assertRaises(ValueError):
            _configuration(self.config, "missing", str(self.root))

    def test_ambiguous_yaml_rejected_before_credentials_are_loaded(self):
        original = self.config.read_text()
        with patch("kubernetes.config.load_kube_config_from_dict") as load:
            for ambiguous in (
                original.replace('"server":', '"server": "https://private-other.invalid", "server":'),
                original.replace('"users":', '"users": [], "users":'),
                original.replace('"token":', '"token": "private-other", "token":'),
                "contexts: &one []\nclusters: *one",
            ):
                self.config.write_text(ambiguous)
                with self.assertRaises(ValueError):
                    _configuration(self.config, "read", str(self.root))
            load.assert_not_called()

    def test_transports_cannot_drop_selected_credentials(self):
        cluster = self.document["clusters"][0]["cluster"]
        self.document["users"][0]["user"] = {
            "client-certificate-data": "Z29vZA==",
            "client-key-data": "a2V5",
        }
        for server in ("HTTPS://127.0.0.1:8080", "http://127.0.0.1:8080", " https://private.invalid"):
            cluster["server"] = server
            self.config.write_text(json.dumps(self.document))
            with self.assertRaises(ValueError):
                _configuration(self.config, "read", str(self.root))
        cluster["server"] = "https://127.0.0.1:8080"
        self.config.write_text(json.dumps(self.document))
        config = _configuration(self.config, "read", str(self.root))
        self.assertEqual(Path(config.cert_file).read_bytes(), b"good")
        self.assertEqual(Path(config.key_file).read_bytes(), b"key")
        with patch("kubernetes.config.load_kube_config_from_dict"), self.assertRaises(ValueError):
            _configuration(self.config, "read", str(self.root))
        self.document["users"][0]["user"] = {"token": "private-token"}
        cluster.update(server="http://127.0.0.1:8080", **{"certificate-authority-data": "Z29vZA=="})
        self.config.write_text(json.dumps(self.document))
        with self.assertRaises(ValueError):
            _configuration(self.config, "read", str(self.root))

    def test_only_embedded_credentials_and_verified_endpoints(self):
        cluster = self.document["clusters"][0]["cluster"]
        user = self.document["users"][0]["user"]
        for target, change in [
            (user, {"exec": {"command": "private-plugin"}}),
            (user, {"auth-provider": {"name": "private-provider"}}),
            (user, {"tokenFile": "private-file"}),
            (cluster, {"certificate-authority": "private-file"}),
            (cluster, {"server": "http://private.invalid"}),
            (cluster, {"insecure-skip-tls-verify": True}),
            (cluster, {"server": "https://private@private.invalid"}),
            (cluster, {"proxy-url": "https://private-proxy.invalid"}),
        ]:
            with patch.dict(target, change):
                self.config.write_text(json.dumps(self.document))
                with self.assertRaises(ValueError):
                    _configuration(self.config, "read", str(self.root))

    def test_pin_receipts_once_and_reject_invalid_bindings(self):
        if not hasattr(SparkOnK8S, "inspect_run"):
            with self.assertRaises(ValueError):
                setup(str(self.root), self.config, "read", RUN.namespace, [self.path])
            return
        second = self.root / "other.json"
        replace(RUN, driver_uid="private-2").save_receipt(second)
        link = self.root / "link"
        link.symlink_to(self.path)
        bad = self.root / "bad"
        replace(RUN, driver_uid="invalid uid").save_receipt(bad)

        def start(paths, namespace=RUN.namespace):
            return setup(str(self.root), self.config, "read", namespace, paths)

        for paths in ([], [self.path] * 11, [self.path, self.path], [link], [bad]):
            with self.assertRaises(ValueError):
                start(paths)
        with self.assertRaises(ValueError):
            start([self.path], "private-other")
        with patch.dict(os.environ, SPARK_ON_K8S_IN_CLUSTER="true"):
            spark, runs = start([self.path, second])
        self.assertEqual(runs, [RUN, replace(RUN, driver_uid="private-2")])
        self.path.write_text("changed")
        self.config.write_text("changed")
        with spark.k8s_client_manager.client() as client:
            self.assertEqual(client.configuration.host, "https://private.invalid")
        self.assertEqual(runs[0], RUN)

    @skipUnless(hasattr(SparkOnK8S, "inspect_run"), "Requires the new inspection SDK")
    def test_client_enforces_read_scope_and_request_ceiling(self):
        spark, _ = setup(str(self.root), self.config, "read", RUN.namespace, [self.path])
        pods = "/api/v1/namespaces/{namespace}/pods"
        params = {"namespace": RUN.namespace}
        with (
            spark.k8s_client_manager.client() as client,
            patch("kubernetes.client.ApiClient.call_api") as call,
        ):
            for path, method, fields in [
                (pods, "POST", params),
                (pods, "GET", {"namespace": "private-other"}),
                (pods + "/{name}", "GET", {**params, "name": "another-driver"}),
                (pods + "/{name}/log", "GET", {**params, "name": RUN.driver_pod}),
            ]:
                with self.assertRaises(RuntimeError):
                    client.call_api(path, method, fields)
            call.assert_not_called()
            for _ in range(13):
                client.call_api(pods, "GET", params)
            with self.assertRaises(RuntimeError):
                client.call_api(pods, "GET", params)
            self.assertEqual(call.call_count, 13)

    def test_cli_fails_closed_without_echoing_rejected_input(self):
        flags = [
            "--kubeconfig",
            self.config,
            "--context",
            "read",
            "--namespace",
            "private-wrong",
            "--receipt",
            self.path,
        ]
        for args in (
            flags,
            ["--live", *flags],
            ["--live", *flags, "--preview"],
            ["--live", *flags, "--report", self.path],
            ["--live", "--private-unknown"],
        ):
            result = subprocess.run(
                [sys.executable, "-I", "-m", "spark_on_k8s_mcp", *args],
                capture_output=True,
                timeout=20,
                stdin=subprocess.DEVNULL,
            )
            self.assertEqual(result.returncode, 2)
            self.assertFalse(result.stdout)
            self.assertNotIn(b"private-", result.stderr)


class LiveEvidence(TestCase):
    @skipUnless(hasattr(SparkOnK8S, "inspect_run"), "Requires the new inspection SDK")
    def test_only_bounded_sdk_projection_and_generic_failures(self):
        from spark_on_k8s.utils.spark_app_status import DriverIdentityMismatch

        sdk = Mock(spec_set=["inspect_run"])
        sdk.inspect_run.return_value = example("C")
        self.assertEqual(observe(sdk, RUN).model_dump(), example("C"))
        sdk.inspect_run.assert_called_once_with(RUN, timeout=8, pod_limit=10, event_limit=20)
        sdk.inspect_run.return_value["message"] = "private-response"
        self.assertEqual(observe(sdk, RUN).error.code, "operation_error")
        for error, code in [
            (DriverIdentityMismatch("private-driver"), "identity_mismatch"),
            (ApiException(status=404, reason="private-missing"), "not_found"),
            (ApiException(status=403, reason="private-reason"), "api_error"),
            (TimeoutError("private-timeout"), "timeout"),
            (ValueError("private-value"), "operation_error"),
        ]:
            sdk.inspect_run.side_effect = error
            self.assertEqual(
                observe(sdk, RUN).model_dump(),
                {"schema_version": 1, "operation": "run_inspect", "error": {"code": code}},
            )

    def test_explanation_keeps_evidence_and_uncertainty(self):
        for case, decision, check in [
            ("A", "investigate_failed_driver", "verify_output_commit"),
            ("B", "observe_driver", "check_memory"),
            ("C", "observe_driver", "check_coverage"),
            ("D", "investigate_failed_driver", "confirm_retry_ownership"),
            ("E", "verify_output", "verify_output_commit"),
            ("F", "stop_identity_mismatch", "verify_receipt_binding"),
            ("G", "recover_retained_evidence", "check_retained_history"),
            ("H", "observation_unavailable", "request_new_observation"),
            ("I", "observe_driver", "check_driver_phase"),
        ]:
            result = explain(OBSERVATION.validate_python(example(case)))
            self.assertEqual(result.decision, decision)
            self.assertIn(check, result.checks)
            self.assertEqual(result.evidence.model_dump(), example(case))
            self.assertEqual(result.output_verification, "unknown")
            self.assertEqual(result.scheduler_state, "unknown")


class LiveLimits(TestCase):
    def setUp(self):
        self.process = Mock(returncode=None)
        self.process.stdin.drain = AsyncMock()
        self.process.stdout.readline = AsyncMock(return_value=json.dumps(example("A")).encode())
        self.session = Session(self.process, ("run-1", "run-2"))
        self.slot = {"slot": "run-2"}

    def test_slot_only_and_shared_budget(self):
        tools = self.session.tools()
        self.assertEqual(set(tools), {"inspect_spark_run", "explain_spark_failure", "list_spark_runs"})
        for tool in tools.values():
            self.assertFalse(tool.accepts({"slot": "run-1", "path": "private-path"}))
            self.assertFalse(tool.accepts({"slot": "run-3"}))
        self.session.remaining = 1
        self.assertEqual(asyncio.run(self.session.inspect(self.slot)).model_dump(), example("A"))
        with self.assertRaises(RuntimeError):
            asyncio.run(self.session.explain_failure(self.slot))
        self.process.stdin.write.assert_called_once_with(b"1\n")

    def test_concurrent_reads_refused_and_cancelled_worker_stopped(self):
        async def run():
            waiting = asyncio.Event()
            self.process.stdout.readline.side_effect = waiting.wait
            task = asyncio.create_task(self.session.inspect(self.slot))
            await asyncio.sleep(0)
            with self.assertRaises(RuntimeError):
                await self.session.inspect({"slot": "run-1"})
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            with self.assertRaises(RuntimeError):
                await self.session.inspect(self.slot)

        asyncio.run(run())
        self.process.kill.assert_called_once()
        self.process.stdin.write.assert_called_once_with(b"1\n")

    def test_hard_timeout_stops_worker(self):
        async def run():
            self.process.stdout.readline.side_effect = asyncio.Event().wait
            with patch("spark_on_k8s_mcp.live.HARD_TIMEOUT", 0):
                return await self.session.inspect(self.slot)

        self.assertEqual(asyncio.run(run()).error.code, "timeout")
        self.process.kill.assert_called_once()

    def test_unexpected_worker_reply_is_discarded(self):
        self.process.stdout.readline.return_value = b'{"detail":"private-value"}'
        result = asyncio.run(self.session.inspect(self.slot))
        self.assertEqual(result.error.code, "operation_error")
        self.assertNotIn("private-", result.model_dump_json())
        self.process.kill.assert_called_once()
