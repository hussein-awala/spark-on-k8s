"""Read-only observation of the exact Spark driver in a saved receipt."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path

import click

from spark_on_k8s.cli.automation import execution, output_option, validate_timeout
from spark_on_k8s.cli.diagnostics import display_report
from spark_on_k8s.cli.receipts import read_receipt
from spark_on_k8s.client import SparkOnK8S


@click.group(name="run")
def run_cli():
    """Observe a saved run receipt using the selected Kubernetes cluster."""


receipt_argument = click.argument("receipt", type=click.Path(exists=True, dir_okay=False, path_type=Path))


def _timeout(default=10, *, maximum=None):
    return click.option(
        "--timeout",
        type=click.FloatRange(min=0, min_open=True, max=maximum),
        callback=validate_timeout,
        default=default,
        show_default=True,
        help="Observation budget in seconds. Expiry leaves the driver running.",
    )


@contextmanager
def _observe(operation, receipt, output, **fields):
    with execution(operation, "", output) as result:
        result.update(run=None, **fields)
        run = read_receipt(receipt)
        result.update(namespace=run.namespace, run=run.to_dict())
        yield run, result


@run_cli.command()
@receipt_argument
@output_option
@_timeout()
def status(receipt, timeout, output):
    """Report the recorded driver's current phase."""
    with _observe("run_status", receipt, output, status=None) as (run, result):
        result["status"] = SparkOnK8S().run_status(run, timeout=timeout)
        if output == "text":
            click.echo(result["status"].value)


@run_cli.command()
@receipt_argument
@output_option
@_timeout(300)
@click.option(
    "--poll-interval",
    type=click.FloatRange(min=0, min_open=True),
    callback=validate_timeout,
    default=2,
    show_default=True,
    help="Seconds between status reads.",
)
def wait(receipt, timeout, poll_interval, output):
    """Wait for a terminal phase, checking the driver UID at every poll."""
    with _observe("run_wait", receipt, output, status=None) as (run, result):
        result["status"] = SparkOnK8S().wait_run(run, timeout=timeout, poll_interval=poll_interval)
        if output == "text":
            click.echo(f"App {run.app_id} has terminated with status {result['status'].value}")


@run_cli.command()
@receipt_argument
@output_option
@_timeout()
@click.option("--tail-lines", type=click.IntRange(1, 1000), default=100, show_default=True)
def logs(receipt, timeout, tail_lines, output):
    """Read up to 1 MiB of driver logs. JSON mode sends the log text to stderr."""
    with _observe("run_logs", receipt, output, tail_lines=tail_lines) as (run, _):
        tail = SparkOnK8S().run_logs(run, tail_lines=tail_lines, timeout=timeout)
        click.echo(tail, nl=False, err=output == "json")


@run_cli.command()
@receipt_argument
@output_option
@_timeout(maximum=30)
@click.option("--pod-limit", type=click.IntRange(1, 50), default=20, show_default=True)
@click.option("--event-limit", type=click.IntRange(1, 200), default=100, show_default=True)
def diagnose(receipt, timeout, pod_limit, event_limit, output):
    """Collect diagnostic evidence for the recorded driver and its executors."""
    with _observe("run_diagnose", receipt, output, diagnosis=None) as (run, result):
        report = SparkOnK8S().diagnose_run(run, pod_limit=pod_limit, event_limit=event_limit, timeout=timeout)
        if output == "text":
            if report.incomplete:
                click.echo("Warning: diagnostic evidence is incomplete.", err=True)
            display_report(report, output)
        else:
            result["diagnosis"] = report.to_dict()
