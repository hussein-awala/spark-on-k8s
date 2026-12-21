"""Check the copyable server settings against the API's actual namespace rules."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from spark_on_k8s.api import namespace_scope
from spark_on_k8s.api.configuration import APIConfiguration
from spark_on_k8s.api.submission_policy import SubmissionPolicy
from spark_on_k8s.history.settings import HistorySettings


@pytest.mark.parametrize("guide", ["run-history", "remote-submission"])
def test_server_example_serves_its_configured_namespaces(guide, monkeypatch):
    text = (Path(__file__).parents[2] / "docs/user-guide" / f"{guide}.md").read_text()
    block = next(
        block for block in re.findall(r"```bash\n(.*?)```", text, re.S) if "spark-on-k8s api start" in block
    )
    exports = dict(re.findall(r"^export (SPARK_ON_K8S_\w+)=(\S+)$", block, re.M))
    monkeypatch.setattr(namespace_scope, "current_namespace", lambda: "default")
    monkeypatch.setattr(
        APIConfiguration, "SPARK_ON_K8S_API_NAMESPACES", exports.get("SPARK_ON_K8S_API_NAMESPACES", "")
    )
    monkeypatch.setattr(APIConfiguration, "SPARK_ON_K8S_API_DEFAULT_NAMESPACE", "")
    scope = namespace_scope.namespace_scope()
    if guide == "run-history":
        for key, value in exports.items():
            monkeypatch.setenv(key, value)
        settings = HistorySettings.from_env()
        assert settings.enabled
        namespaces = settings.namespaces
    else:
        policy = json.loads(text.split("```json\n", 1)[1].split("```", 1)[0])
        namespaces = SubmissionPolicy.from_mapping(policy).namespaces
    scope.require_configured(namespaces, guide)
    assert set(scope.namespaces or ()) == set(namespaces)
