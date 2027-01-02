"""Check skill discovery and exercise the examples shipped in the repository."""

from __future__ import annotations

import json
from importlib.util import find_spec
from pathlib import Path
from unittest import TestCase, skipUnless

import yaml
from click.testing import CliRunner
from spark_on_k8s.spark_operator_migration import assess_manifests

ROOT = Path(__file__).resolve().parents[3]
SKILLS = ROOT / "skills"
INVESTIGATIONS = (
    "spark-airflow-debugging",
    "spark-connect-workspace",
    "spark-cost-optimization",
    "spark-data-quality",
    "spark-incident-postmortem",
    "spark-operator-migration",
    "spark-performance-analysis",
    "spark-retrieval-pipeline",
    "spark-sql-analysis",
    "spark-upgrade",
)


def example(name):
    instructions = (SKILLS / name / "SKILL.md").read_text(encoding="utf-8")
    return json.loads(instructions.split("```json\n", 1)[1].split("\n```", 1)[0])


class SkillTests(TestCase):
    def test_discovery_and_invocation(self):
        titles = set()
        for folder in sorted(SKILLS.glob("spark-*")):
            with self.subTest(skill=folder.name):
                text = (folder / "SKILL.md").read_text(encoding="utf-8")
                prefix, header, body = text.split("---\n", 2)
                self.assertEqual(prefix, "")
                metadata = yaml.safe_load(header)
                self.assertEqual(metadata["name"], folder.name)
                self.assertTrue(metadata["description"].strip())
                self.assertTrue(body.strip())
                config = (folder / "agents/openai.yaml").read_text(encoding="utf-8")
                interface = yaml.safe_load(config)["interface"]
                self.assertIn(f"${folder.name}", interface["default_prompt"].split())
                self.assertTrue(interface["short_description"].strip())
                title = interface["display_name"].strip()
                self.assertTrue(title)
                self.assertNotIn(title, titles)
                titles.add(title)

    def test_guide_links_to_skills_with_parseable_examples(self):
        guide = (ROOT / "docs/user-guide/investigation-skills.md").read_text(encoding="utf-8")
        for name in INVESTIGATIONS:
            with self.subTest(skill=name):
                self.assertIn(f"/skills/{name})", guide)
                self.assertIsInstance(example(name), dict)

    def test_scheduled_application_requires_lifecycle_review(self):
        manifest = example("spark-operator-migration")
        report = assess_manifests(json.dumps(manifest))
        self.assertFalse(report["migration_ready"])
        (app,) = report["applications"]
        self.assertIsNotNone(app["draft"])
        self.assertEqual(
            {item["path"] for item in app["findings"] if item["status"] == "unsupported"},
            {
                "spec.schedule",
                "spec.concurrencyPolicy",
                "spec.template.restartPolicy",
                "spec.template.timeToLiveSeconds",
            },
        )

    @skipUnless(find_spec("spark_on_k8s.cli.workspace"), "Requires the workspace CLI")
    def test_workspace_example_is_an_offline_plan(self):
        from spark_on_k8s.cli.workspace import workspace_cli

        request = example("spark-connect-workspace")
        result = CliRunner().invoke(workspace_cli, ["plan"], input=json.dumps(request))
        self.assertEqual(result.exit_code, 0, result.output)
        plan = json.loads(result.stdout)
        self.assertEqual(plan["state"], "planned")
        self.assertEqual({key: plan[key] for key in request}, request)
        self.assertEqual(plan["input_rows"], 9)
        self.assertEqual(plan["max_requests"], {"cpu_cores": 2, "memory_mib": 3072})
        self.assertNotIn("duplicate_ids", plan)
