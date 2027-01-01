"""Exercise the standalone review skill through the installed spark-on-k8s CLI."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

SCRIPT = Path(__file__).resolve().parents[3] / "skills/spark-job-review/scripts/review.py"
BUDGET = ("--max-cpu", "3", "--max-memory-mib", "5120")


class JobSkillTests(TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.file = Path(directory.name) / "private input.yaml"
        self.job = {
            "apiVersion": "spark-on-k8s/v1",
            "kind": "SparkJob",
            "metadata": {"name": "private-job"},
            "spec": {
                "image": "private-image",
                "app_path": "local:///private-script.py",
                "executor_instances": {"initial": 2},
                "executor_resources": {"cpu": 1, "memory": 1024, "memory_overhead": 512},
            },
            "profiles": {"private-alt": {"spec": {"executor_resources": {"memory_overhead": 1024}}}},
        }

    def review(self, *args, status=0, content=None):
        self.file.write_text(content or json.dumps(self.job), encoding="utf-8")
        result = subprocess.run(
            [sys.executable, "-I", SCRIPT, *args, "--", self.file],
            cwd=self.file.parent,
            capture_output=True,
            text=True,
            timeout=70,
        )
        self.assertEqual(result.returncode, status, result.stderr)
        self.assertEqual(result.stderr, "")
        self.assertNotIn("private", result.stdout)
        return json.loads(result.stdout)

    def test_selected_profile_budget(self):
        base = self.review(*BUDGET)
        self.assertEqual(base["checks"], 2)
        self.assertEqual(base["failed_checks"], 0)
        self.assertEqual(base["peak_requests"], {"cpu_cores": 3, "memory_mib": 4608})
        self.assertTrue(base["budget_passed"])
        candidate = self.review(*BUDGET, "--profile", "private-alt")
        self.assertEqual(candidate["max_executors"], 2)
        self.assertEqual(candidate["executor_overhead_mib"], 1024)
        self.assertEqual(candidate["peak_requests"], {"cpu_cores": 3, "memory_mib": 5632})
        self.assertFalse(candidate["budget_passed"])

    def test_unbounded_peak(self):
        self.job["spec"]["executor_instances"] = {"min": 1}
        result = self.review(*BUDGET)
        self.assertIsNone(result["peak_requests"])
        self.assertIsNone(result["max_executors"])
        self.assertFalse(result["budget_passed"])
        self.assertIsNone(self.review()["budget_passed"])

    def test_failed_checks_stop_before_preview(self):
        self.job["profiles"]["private-alt"]["spec"] = {"private-field": "private-value"}
        self.assertEqual(self.review(*BUDGET), {"valid": False, "checks": 2, "failed_checks": 1})

    def test_unavailable_preview_hides_cli_error(self):
        self.assertEqual(
            self.review("--profile", "private-missing", status=2),
            {"error": "review_unavailable"},
        )

    def test_assessment_counts_unsupported_and_skipped(self):
        app = {
            "apiVersion": "sparkoperator.k8s.io/v1beta2",
            "kind": "SparkApplication",
            "metadata": {"name": "private-job"},
            "spec": {
                "type": "Python",
                "image": "private-image",
                "mainApplicationFile": "local:///private-script.py",
                "restartPolicy": {"type": "OnFailure"},
            },
        }
        stream = json.dumps(app) + "\n---\nkind: private-kind\n"
        result = self.review("--operator", content=stream)
        self.assertEqual(result["applications"], 1)
        self.assertEqual(result["skipped"], 1)
        self.assertFalse(result["migration_ready"])
        self.assertEqual(result["counts"]["unsupported"], 1)
        self.assertEqual(result["unsupported_lifecycle"], ["restartPolicy"])
        self.assertEqual(list(self.file.parent.iterdir()), [self.file])
