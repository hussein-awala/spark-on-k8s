"""Run the action's Python step against the installed release, without a cluster or a token."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import unittest
from pathlib import Path
from runpy import run_path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import yaml

ACTION = Path(__file__).resolve().parent


class ReviewTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.workspace = self.root / "untrusted checkout"
        self.workspace.mkdir()
        self.candidate = self.workspace / "private job.yaml"
        self.job = {
            "apiVersion": "spark-on-k8s/v1",
            "kind": "SparkJob",
            "metadata": {"name": "private-job"},
            "spec": {
                "image": "private-image",
                "app_path": "private.py",
                "executor_instances": {"initial": 2},
            },
        }

    def review(self, expected, code=0, **overrides):
        self.candidate.write_text(json.dumps(self.job) if isinstance(self.job, dict) else self.job)
        summary, output = self.root / "summary", self.root / "output"
        summary.write_text("")
        output.write_text("")
        result = subprocess.run(
            [sys.executable, "-I", ACTION / "review.py"],
            cwd=self.workspace,
            env={
                "PATH": os.environ["PATH"],
                "GITHUB_WORKSPACE": str(self.workspace),
                "GITHUB_STEP_SUMMARY": str(summary),
                "GITHUB_OUTPUT": str(output),
                "REVIEW_FILE": self.candidate.name,
                "REVIEW_BASELINE": "",
                "REVIEW_CPU": "",
                "REVIEW_MEMORY": "",
                "REVIEW_ENFORCE": "true",
                "SPARK_ON_K8S_DRIVER_CPU": "private-invalid-default",
                **overrides,
            },
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual((result.returncode, result.stdout, result.stderr), (code, "", ""))
        self.assertEqual(output.read_text(), f"status={expected}\n" if expected else "")
        message = summary.read_text()
        self.assertNotIn("private", message)
        self.assertNotIn("::", message)
        return message

    def test_composite_uses_environment_and_an_isolated_release(self):
        action = yaml.safe_load((ACTION / "action.yml").read_text())
        (step,) = action["runs"]["steps"]
        self.assertNotIn("${{", step["run"])
        self.assertIn(' -I "$GITHUB_ACTION_PATH/review.py"', step["run"])
        self.assertIn("spark-on-k8s==0.14.0", step["run"])
        self.assertEqual(action["inputs"]["enforce"]["default"], "true")

    def test_compare_every_profile_by_name_and_gate_candidate_only(self):
        marker = self.workspace / "executed"
        code = f"open({str(marker)!r},'w').close()"
        for filename in ("private.py", "spark_on_k8s.py", "sitecustomize.py"):
            (self.workspace / filename).write_text(code)
        name = "private | ::warning::\n<!-- untrusted -->"
        self.job["profiles"] = {name: {"spec": {"executor_resources": {"memory_overhead": 1024}}}}
        baseline = self.workspace / "before.yml"
        baseline.write_text(yaml.safe_dump(self.job))
        self.job["profiles"] = {
            name: {"spec": {"executor_resources": {"memory_overhead": 512}}},
            "added": {"spec": {"executor_instances": {"min": 1, "initial": 1, "max": 2}}},
        }
        report = self.review("passed", REVIEW_BASELINE=baseline.name, REVIEW_CPU="3", REVIEW_MEMORY="4608")
        self.assertIn("Base | 2 | 3 / 4608 | 3 / 4608 | +0 / +0 | pass", report)
        self.assertIn("Profile 1 | 2 | 2 / 3072 | 3 / 4608 | new | pass", report)
        self.assertIn("Profile 2 | 2 | 3 / 4608 | 3 / 4608 | +0 / -1024 | pass", report)
        self.assertFalse(marker.exists())
        self.job["profiles"].pop(name)
        self.assertIn("Removed profiles: 1", self.review("passed", REVIEW_BASELINE=baseline.name))

    def test_peak_budget_catches_named_profile_and_unknowns(self):
        self.job["profiles"] = {"private": {"spec": {"executor_instances": {"min": 1, "max": 5}}}}
        budget = {"REVIEW_CPU": "3", "REVIEW_MEMORY": "5120"}
        report = self.review("budget_failed", 1, **budget)
        self.assertIn("over CPU and memory", report)
        self.assertEqual(report, self.review("budget_failed", REVIEW_ENFORCE="false", **budget))
        self.job["spec"]["executor_instances"] = {"min": 1}
        self.assertIn("unknown peak", self.review("budget_failed", 1, REVIEW_MEMORY="1000000"))
        self.assertIn("Unknown peak", self.review("passed"))
        self.job["spec"]["executor_instances"] = {"min": 0, "max": 10**320}
        report = self.review("budget_failed", REVIEW_ENFORCE="false", REVIEW_CPU="3")
        self.assertIn("Base | unknown", report)
        self.assertIn("unknown peak", report)

    def test_reject_all_invalid_profiles_and_template_reads(self):
        self.job["profiles"] = {
            "a": {"spec": {"private-invalid": True}},
            "b": {"spec": {"driver_pod_template": "../private.yaml"}},
            "c": {"spec": {"executor_pod_template": "/private"}},
            "d": {"spec": {"driver_resources": {"cpu": -1}}},
        }
        report = self.review("invalid", 1)
        self.assertIn("Validation failed for Profile 1, Profile 4", report)
        self.assertIn("Unsupported templates in Profile 2, Profile 3", report)
        self.assertEqual(report, self.review("invalid", REVIEW_ENFORCE="false"))
        self.job = "kind: SparkJob\nkind: private\n"
        self.assertIn("duplicate", self.review("invalid", 1))

    def test_paths_and_baseline_are_checked(self):
        outside = self.root / "private.yaml"
        outside.write_text(json.dumps(self.job))
        (self.workspace / "symlink").symlink_to(self.root, target_is_directory=True)
        for value in ("../private.yaml", str(outside), "symlink/private.yaml", "private.py"):
            with self.subTest(value=value):
                self.assertIn("Candidate", self.review("invalid", 1, REVIEW_FILE=value))
        self.assertIn("Baseline", self.review("invalid", 1, REVIEW_BASELINE="symlink/private.yaml"))
        self.job["profiles"] = {str(n): {} for n in range(33)}
        self.assertIn("32 named profiles", self.review("invalid", 1))

    def test_invalid_baseline_does_not_block_a_repaired_candidate(self):
        baseline = self.workspace / "before.json"
        broken = json.loads(json.dumps(self.job))
        broken["spec"]["executor_instances"] = {"min": 5, "initial": 2, "max": 1}
        template = json.loads(json.dumps(self.job))
        template["spec"]["driver_pod_template"] = "../private.yaml"
        for content, reason in (
            (json.dumps(broken), "Validation failed for Base"),
            (json.dumps(template), "Unsupported templates in Base"),
            ("kind: SparkJob\nkind: private\n", "duplicate"),
        ):
            with self.subTest(reason=reason):
                baseline.write_text(content)
                report = self.review("passed", REVIEW_BASELINE=baseline.name)
                self.assertIn("Base | 2 | 3 / 4608 | 3 / 4608 | — | unset", report)
                self.assertIn("**Baseline** — Peak changes are unavailable", report)
                self.assertIn(reason, report)
                # The candidate still has to meet its own budget.
                self.review("budget_failed", 1, REVIEW_BASELINE=baseline.name, REVIEW_CPU="1")
        self.assertIn("Baseline", self.review("invalid", 1, REVIEW_BASELINE="missing.yaml"))

    def test_unreadable_baseline_still_fails(self):
        from spark_on_k8s.jobs import JobSpec

        baseline = self.workspace / "before.json"
        for path in (self.candidate, baseline):
            path.write_text(json.dumps(self.job))
        read = JobSpec._read_file

        def deny(path):
            if Path(path).name == baseline.name:
                raise PermissionError("private storage details")
            return read(path)

        env = {
            "GITHUB_WORKSPACE": str(self.workspace),
            "REVIEW_FILE": self.candidate.name,
            "REVIEW_BASELINE": baseline.name,
            "REVIEW_CPU": "",
            "REVIEW_MEMORY": "",
        }
        # Patch the reader because file modes do not restrict a runner with root access.
        with patch.object(JobSpec, "_read_file", deny):
            status, report = run_path(str(ACTION / "review.py"))["_review"](env)
        self.assertEqual(status, "invalid")
        self.assertIn("**Baseline** — Check that the job file is readable", report)
        self.assertNotIn("private", report)

    def test_bad_configuration_always_fails(self):
        for overrides in ({"REVIEW_CPU": "nan"}, {"REVIEW_MEMORY": "0"}, {"REVIEW_ENFORCE": "private"}):
            self.review(None, 2, **{"REVIEW_ENFORCE": "false", **overrides})


if __name__ == "__main__":
    unittest.main()
