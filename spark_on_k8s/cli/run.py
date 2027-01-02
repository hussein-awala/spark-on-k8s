"""Read-only observation of the exact Spark driver in a saved receipt."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path

import click

from spark_on_k8s.cli.automation import execution, output_option, validate_timeout
from spark_on_k8s.cli.diagnostics import diagnosis_output, diagnostic_stream, display_report
from spark_on_k8s.cli.receipts import read_receipt


@click.group(name="run")
def run_cli():
    """Observe a saved receipt or review captured evidence offline."""


receipt_argument = click.argument("receipt", type=click.Path(exists=True, dir_okay=False, path_type=Path))


def _timeout(default=10, *, maximum=None):
    return click.option(
        "--timeout",
        type=click.FloatRange(min=0, min_open=True, max=maximum),
        callback=validate_timeout,
        default=default,
        show_default=True,
        help="Observation budget in seconds. Expiry never requests cancellation.",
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
    from spark_on_k8s.client import SparkOnK8S

    with _observe("run_status", receipt, output, status=None) as (run, result):
        result["status"] = SparkOnK8S().run_status(run, timeout=timeout)
        if output == "text":
            click.echo(result["status"].value)


def _poll_interval(default):
    return click.option(
        "--poll-interval",
        type=click.FloatRange(min=0, min_open=True),
        callback=validate_timeout,
        default=default,
        show_default=True,
        help="Seconds between driver reads.",
    )


@run_cli.command()
@receipt_argument
@output_option
@_timeout(300)
@_poll_interval(2)
def wait(receipt, timeout, poll_interval, output):
    """Wait for a terminal phase, checking the driver UID at every poll."""
    from spark_on_k8s.client import SparkOnK8S

    with _observe("run_wait", receipt, output, status=None) as (run, result):
        result["status"] = SparkOnK8S().wait_run(run, timeout=timeout, poll_interval=poll_interval)
        if output == "text":
            click.echo(f"App {run.app_id} has terminated with status {result['status'].value}")


@run_cli.command()
@receipt_argument
@click.option("--history-url", required=True, help="Trusted Spark History Server base URL.")
@click.option("--stage", multiple=True, required=True, help="Exact ID:ATTEMPT pair. Repeat up to ten times.")
@click.option("--application-attempt-id", help="Select one Spark application attempt when multiple exist.")
@click.option("--output", type=click.Choice(["json"]), default="json", show_default=True)
@_timeout(maximum=30)
def stages(receipt, history_url, stage, application_attempt_id, output, timeout):
    """Analyze selected Spark stage attempts without reading task lists (experimental)."""
    from spark_on_k8s.stage_analysis import analyze_stages, parse_stage

    with execution("run_stages", "", output) as result:
        result.update(
            analyze_stages(
                read_receipt(receipt),
                history_url=history_url,
                stages=tuple(parse_stage(value) for value in stage),
                application_attempt_id=application_attempt_id,
                timeout=timeout,
            )
        )


@run_cli.command(name="wait-deleted")
@receipt_argument
@output_option
@_timeout(60)
@_poll_interval(1)
def wait_deleted(receipt, timeout, poll_interval, output):
    """Wait for the recorded driver Pod to disappear. Never requests deletion."""
    from spark_on_k8s.client import SparkOnK8S

    with _observe("run_wait_deleted", receipt, output, status=None) as (run, result):
        SparkOnK8S().wait_run_deleted(run, timeout=timeout, poll_interval=poll_interval)
        result["status"] = "absent"
        if output == "text":
            click.echo(f"Driver {run.namespace}/{run.driver_pod} is absent. Executor cleanup is unverified.")


@run_cli.command()
@receipt_argument
@output_option
@_timeout()
@click.option("--tail-lines", type=click.IntRange(1, 1000), default=100, show_default=True)
def logs(receipt, timeout, tail_lines, output):
    """Read up to 1 MiB of driver logs. JSON mode sends the log text to stderr."""
    from spark_on_k8s.client import SparkOnK8S

    with _observe("run_logs", receipt, output, tail_lines=tail_lines) as (run, _):
        tail = SparkOnK8S().run_logs(run, tail_lines=tail_lines, timeout=timeout)
        click.echo(tail, nl=False, err=output == "json")


@run_cli.command()
@receipt_argument
@diagnosis_output
@_timeout(maximum=30)
@click.option("--pod-limit", type=click.IntRange(1, 50), default=20, show_default=True)
@click.option("--event-limit", type=click.IntRange(1, 200), default=100, show_default=True)
def diagnose(receipt, timeout, pod_limit, event_limit, output):
    """Collect diagnostic evidence for the recorded driver and its executors."""
    from spark_on_k8s.client import SparkOnK8S

    with (
        diagnostic_stream(output),
        _observe("run_diagnose", receipt, output, diagnosis=None) as (run, result),
    ):
        report = SparkOnK8S().diagnose_run(run, pod_limit=pod_limit, event_limit=event_limit, timeout=timeout)
        if output == "json":
            result["diagnosis"] = report.to_dict()
            return
    if output == "text" and report.incomplete:
        click.echo("Warning: diagnostic evidence is incomplete.", err=True)
    display_report(report, output)


_json_output = click.option("--output", type=click.Choice(["json"]), default="json", show_default=True)
_evidence_input = click.Path(exists=True, dir_okay=False, path_type=Path)


@run_cli.command(name="inspect")
@receipt_argument
@_json_output
@click.option("--omit-time", is_flag=True, help="Omit the snapshot time when sharing the report.")
@_timeout(maximum=30)
@click.option("--pod-limit", type=click.IntRange(1, 50), default=20, show_default=True)
@click.option("--event-limit", type=click.IntRange(1, 200), default=100, show_default=True)
def inspect_run(receipt, timeout, pod_limit, event_limit, omit_time, output):
    """Export a compact incident report for the original driver (experimental)."""
    from spark_on_k8s.client import SparkOnK8S

    with execution("run_inspect", "", output) as result:
        run = read_receipt(receipt)
        result.update(
            SparkOnK8S().inspect_run(
                run, timeout=timeout, pod_limit=pod_limit, event_limit=event_limit, include_time=not omit_time
            )
        )


@run_cli.command()
@receipt_argument
@click.argument("destination", type=click.Path(dir_okay=False, path_type=Path))
@click.option("--output-check", type=_evidence_input, help="Optional owner assertion for this exact run.")
@_json_output
@_timeout(maximum=30)
@click.option("--pod-limit", type=click.IntRange(1, 50), default=20, show_default=True)
@click.option("--event-limit", type=click.IntRange(1, 200), default=100, show_default=True)
def capture(receipt, destination, output_check, timeout, pod_limit, event_limit, output):
    """Save a private driver observation to a NEW file before cleanup (experimental)."""
    from spark_on_k8s.evidence import _failure, capture_run

    with execution("run_capture", "", output) as result:
        with _failure("invalid_receipt"):
            run = read_receipt(receipt)
        bundle = capture_run(
            run,
            destination,
            output_check=output_check,
            timeout=timeout,
            pod_limit=pod_limit,
            event_limit=event_limit,
        )
        result["captured_at"] = bundle["incident"]["captured_at"]


@run_cli.command()
@click.argument("bundle", type=_evidence_input)
@_json_output
def review(bundle, output):
    """Review saved run evidence offline without the run identifiers (experimental)."""
    from spark_on_k8s.evidence import load_bundle, review_run

    with execution("run_review", "", output) as result:
        result.update(review_run(load_bundle(bundle)))


@run_cli.command()
@click.argument("before", type=_evidence_input)
@click.argument("after", type=_evidence_input)
@_json_output
def compare(before, after, output):
    """Compare two saved observations offline in the supplied order (experimental)."""
    from spark_on_k8s.evidence import compare_runs, load_bundle

    with execution("run_compare", "", output) as result:
        result.update(compare_runs(load_bundle(before), load_bundle(after)))


@run_cli.command()
@receipt_argument
@click.option(
    "--api-url",
    envvar="SPARK_ON_K8S_API_URL",
    required=True,
    help="HTTPS server URL, including any deployment prefix.",
)
@output_option
def link(receipt, api_url, output):
    """Print the console URL for a saved receipt offline."""
    with _observe("run_link", receipt, output, url=None) as (run, result):
        result["url"] = run.console_url(api_url)
        if output == "text":
            click.echo(result["url"])


@run_cli.command(name="reproduce")
@click.argument("evidence_file", type=click.Path(path_type=Path))
@click.option("--job", type=click.Path(path_type=Path), required=True, help="Trusted original SparkJob file.")
@click.option("--profile", help="Select the profile used for the recorded run.")
@click.option("--plan-only", is_flag=True, required=True, help="Required. No execution mode exists.")
def reproduce(evidence_file, job, profile, plan_only):
    """Compare a trusted job with private evidence offline. Never submit (experimental)."""
    from spark_on_k8s.evidence import load_bundle
    from spark_on_k8s.jobs import JobSpec
    from spark_on_k8s.reproduction import plan_reproduction

    with execution("run_reproduce", "", "json") as result:
        result.update(plan_reproduction(load_bundle(evidence_file), JobSpec.from_file(job, profile=profile)))


@run_cli.command(name="notification")
@click.argument("evidence_file", type=click.Path(path_type=Path))
@click.option(
    "--format", type=click.Choice(["webhook", "slack", "teams"]), default="webhook", show_default=True
)
def notification(evidence_file, format):
    """Render a bounded notification preview offline. Never send (experimental)."""
    from spark_on_k8s.evidence import load_bundle
    from spark_on_k8s.notifications import render_notification

    with execution("run_notification", "", "json") as result:
        event = load_bundle(evidence_file)["incident"]
        result.update(format=format, payload=render_notification(event, format=format))
