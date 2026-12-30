from __future__ import annotations

import os
import subprocess
import sys

import pytest

# A fresh interpreter: once any test imports spark_on_k8s.cli, the package exposes it as an attribute.
_LOAD = """
from importlib.metadata import distribution
scripts = [entry for entry in distribution("spark-on-k8s").entry_points if entry.group == "console_scripts"]
assert [entry.name for entry in scripts] == ["spark-on-k8s"], scripts
main = scripts[0].load()
from spark_on_k8s.cli import main as expected
assert main is expected, main
"""


def test_console_script_entry_point_loads_by_its_specification():
    # Launchers that resolve entry points with importlib (rather than pip's generated wrapper)
    # import the module part and then read attributes; the package does not import its CLI.
    result = subprocess.run([sys.executable, "-I", "-c", _LOAD], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_cli_runs_as_a_module():
    result = subprocess.run(
        [sys.executable, "-m", "spark_on_k8s.cli", "--help"], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert "app" in result.stdout


def test_cli_reports_its_version_and_accepts_short_help():
    from importlib.metadata import version

    from click.testing import CliRunner
    from spark_on_k8s.cli import cli

    assert CliRunner().invoke(cli, ["--version"]).output.strip().endswith(version("spark-on-k8s"))
    short = CliRunner().invoke(cli, ["-h"])
    assert short.exit_code == 0 and "without an operator" in short.output


@pytest.mark.parametrize(
    "variable,value,message",
    [
        ("SPARK_ON_K8S_DRIVER_CPU", "two", "SPARK_ON_K8S_DRIVER_CPU must be an integer; got 'two'"),
        # A CI variable that expands to an empty string.
        ("SPARK_ON_K8S_STARTUP_TIMEOUT", "", "SPARK_ON_K8S_STARTUP_TIMEOUT must be an integer; got ''"),
        # JSON variables can hold secrets, so their value is never echoed.
        ("SPARK_ON_K8S_SECRET_ENV_VAR", "token=abc", "SPARK_ON_K8S_SECRET_ENV_VAR must be a JSON object"),
        ("SPARK_ON_K8S_API_PORT", "", "SPARK_ON_K8S_API_PORT must be an integer; got ''"),
        ("SPARK_ON_K8S_CLIENT_CONFIG", "token=abc", "SPARK_ON_K8S_CLIENT_CONFIG must be a JSON object"),
        (
            "SPARK_ON_K8S_ASYNC_CLIENT_CONFIG",
            "token=abc",
            "SPARK_ON_K8S_ASYNC_CLIENT_CONFIG must be a JSON object",
        ),
    ],
)
def test_a_malformed_variable_is_one_error_line_even_for_help(variable, value, message):
    env = {**os.environ, variable: value}
    result = subprocess.run(
        [sys.executable, "-m", "spark_on_k8s.cli", "--help"], capture_output=True, text=True, env=env
    )
    assert result.returncode == 1
    assert result.stderr == f"Error: {message}\n"
    assert "abc" not in result.stderr


def test_main_turns_a_configuration_error_into_one_line(monkeypatch, capsys):
    from spark_on_k8s import cli
    from spark_on_k8s.utils.env import ConfigurationError

    def broken():
        raise ConfigurationError("SPARK_ON_K8S_DRIVER_CPU must be an integer; got 'two'")

    monkeypatch.setattr(cli, "_commands", broken)
    with pytest.raises(SystemExit) as raised:
        cli.main()
    assert raised.value.code == 1
    assert capsys.readouterr().err == "Error: SPARK_ON_K8S_DRIVER_CPU must be an integer; got 'two'\n"


# Assert the import boundary in a new interpreter. Timing thresholds would be
# sensitive to runner load, filesystem caches and coverage instrumentation.
_LIGHTWEIGHT_CLI = """
import sys
from spark_on_k8s.cli import main
try:
    main()
except SystemExit as error:
    assert error.code == 0, error.code
heavy = {"kubernetes", "kubernetes_asyncio", "spark_on_k8s.api", "spark_on_k8s.client"}
assert not heavy & sys.modules.keys(), heavy & sys.modules.keys()
"""


@pytest.mark.parametrize(
    "arguments,expected",
    [
        (["--help"], "Commands:"),
        (["--version"], "version"),
        (["connect", "server", "create", "--help"], "--server-jar"),
        (["app", "submit", "--help"], "--executor-template"),
        (["doctor", "--emit-rbac"], "kind: RoleBinding"),
    ],
)
def test_discovery_and_offline_rbac_skip_kubernetes_clients(arguments, expected):
    env = {key: value for key, value in os.environ.items() if not key.startswith("SPARK_ON_K8S_")}
    result = subprocess.run(
        [sys.executable, "-c", _LIGHTWEIGHT_CLI, *arguments], capture_output=True, text=True, env=env
    )
    assert result.returncode == 0, result.stderr
    assert expected in result.stdout


@pytest.mark.parametrize("module", ["httpx", "kubernetes_asyncio"])
def test_partial_api_installation_keeps_the_missing_extra_hint(monkeypatch, module):
    from spark_on_k8s.cli import _commands

    monkeypatch.setitem(sys.modules, module, None)
    api = next(command for command in _commands() if command.name == "api")
    assert "requires the 'api' extra" in api.help


def test_async_configuration_is_ignored_when_only_the_sync_client_is_installed(monkeypatch):
    import runpy

    from spark_on_k8s.utils import configuration

    monkeypatch.setitem(sys.modules, "kubernetes_asyncio", None)
    monkeypatch.setenv("SPARK_ON_K8S_ASYNC_CLIENT_CONFIG", '{"host":"https://async.example.org"}')
    monkeypatch.setenv("SPARK_ON_K8S_CLIENT_CONFIG", '{"host":"https://sync.example.org"}')
    settings = runpy.run_path(configuration.__file__)["Configuration"]
    assert settings.SPARK_ON_K8S_ASYNC_CLIENT_CONFIG is None
    assert settings.SPARK_ON_K8S_CLIENT_CONFIG.host == "https://sync.example.org"
