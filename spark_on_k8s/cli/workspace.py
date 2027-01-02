"""Experimental fixed-catalog Spark Connect checks."""

from __future__ import annotations

import sys
from pathlib import Path

import click

from spark_on_k8s.cli.automation import execution
from spark_on_k8s.workspace import _CATALOG, _COVERAGE, _read_json, plan_check, workspace


@click.group(name="workspace")
def workspace_cli():
    """Preview or run one approved check against synthetic Spark data."""


@workspace_cli.command()
def plan():
    """Read one request from stdin and preview it offline as JSON."""
    with execution("workspace_plan", "", "json") as result:
        result.update(plan_check(_read_json(sys.stdin.buffer, 512)))


@workspace_cli.command()
@click.option("--approved-check", required=True, type=click.Choice(tuple(_CATALOG)))
@click.option("--approved-snapshot", required=True, type=click.Choice(tuple(_COVERAGE)))
@click.option("--directory", required=True, type=click.Path(path_type=Path), help="New private attempt path.")
def execute(approved_check, approved_snapshot, directory):
    """Operator only. Match stdin to a separate approval, then create and remove a private server."""
    with execution("workspace_execute", "", "json") as result:
        request = _read_json(sys.stdin.buffer, 512)
        approved = {"check": approved_check, "dataset_ref": "support_docs", "snapshot_ref": approved_snapshot}
        with workspace(approved=approved, directory=directory) as session:
            session.run_check(request)
        result.update(session.result)
