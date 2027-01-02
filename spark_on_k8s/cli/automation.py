from __future__ import annotations

import json
import math
import sys
from contextlib import contextmanager, nullcontext, redirect_stdout

import click

from spark_on_k8s.utils.run import WaitDeadline, is_transport_timeout
from spark_on_k8s.utils.spark_app_status import DriverIdentityMismatch, SparkAppDeletedError, SparkAppStatus

_INCIDENT_OPERATIONS = {
    "run_inspect",
    "run_capture",
    "run_review",
    "run_reproduce",
    "run_notification",
    "run_compare",
    "run_stages",
    "analyze_spark_resources",
    "workspace_plan",
    "workspace_execute",
}

output_option = click.option(
    "--output", type=click.Choice(["text", "json"]), default="text", show_default=True
)


def validate_timeout(ctx, param, value):
    if value is not None and not math.isfinite(value):
        raise click.BadParameter("Timeout must be a positive finite number of seconds")
    return value


@contextmanager
def text_command_errors():
    """End a text-only command with one `Error:` line and exit code 1 instead of a traceback."""
    from kubernetes.client import ApiException
    from kubernetes.config import ConfigException
    from urllib3.exceptions import HTTPError
    from yaml import YAMLError

    try:
        yield
    except ApiException as error:
        # Like `execution`, withhold the response body, which can carry cluster details.
        raise click.ClickException(
            f"Kubernetes API {error.status}: {error.reason or 'request failed'}"
        ) from None
    except BrokenPipeError:
        # Click handles a closed output pipe without writing an error to stderr.
        raise
    except YAMLError:
        # Parser diagnostics can include the source line from the kubeconfig.
        raise click.ClickException("Invalid YAML in Kubernetes configuration") from None
    except (OSError, ValueError, ConfigException, HTTPError) as error:
        raise click.ClickException(str(error)) from None


timeout_option = click.option(
    "--timeout",
    type=click.FloatRange(min=0, min_open=True),
    callback=validate_timeout,
    default=None,
    help="Maximum seconds to wait for the application (does not stop or delete it).",
)


def report_warnings(warnings: list[dict[str, str]], output: str) -> None:
    """Advisory warnings never change exit codes; JSON results carry them in ``warnings``."""
    if output == "text":
        for warning in warnings:
            click.echo(f"Warning: {warning['message']}", err=True)


def outcome_code(status: SparkAppStatus) -> int:
    if status == SparkAppStatus.Succeeded:
        return 0
    return 3 if status == SparkAppStatus.Failed else 6


@contextmanager
def execution(operation: str, namespace: str, output: str):
    """Keep JSON stdout to one versioned document, including runtime failures."""
    from urllib3.exceptions import MaxRetryError, TimeoutError as HTTPTimeoutError

    result = {"schema_version": 1, "operation": operation, "namespace": namespace, "error": None}
    code = 0
    try:
        with redirect_stdout(sys.stderr) if output == "json" else nullcontext():
            yield result
    except KeyboardInterrupt:
        code = 130
        if operation.startswith("connect_server_"):
            message = "Interrupted; inspect the reported resource identity and cleanup outcome."
        elif operation == "connect_check":
            message = "Interrupted; the Spark Connect server was not stopped."
        elif operation == "cancel":
            message = "Interrupted. Cancellation may already have been requested. Check the recorded driver."
        elif operation == "run_wait_deleted":
            message = "Interrupted. Driver absence was not confirmed."
        elif operation == "prune":
            message = "Interrupted; deletion may already have been requested for reported drivers."
        else:
            message = "Interrupted; the application was not stopped."
        result["error"] = {"code": "interrupted", "message": message}
    except (TimeoutError, HTTPTimeoutError, MaxRetryError) as error:
        timed_out = isinstance(error, TimeoutError) or is_transport_timeout(error)
        code = 5 if timed_out else 1
        message = str(error)
        if timed_out and operation == "cancel":
            message = "Cancellation timed out. The driver may already be terminating. Check the recorded run."
        result["error"] = {"code": "timeout" if timed_out else "operation_error", "message": message}
    except SparkAppDeletedError as error:
        # As when the driver is missing before the wait: exit 4, and the outcome is not reported.
        code = 4
        result["error"] = {"code": "not_found", "message": str(error)}
    except Exception as error:
        from kubernetes.client.exceptions import ApiException

        from spark_on_k8s.stage_analysis import StageAnalysisError

        if isinstance(error, BrokenPipeError) and output != "json":
            # The reader of text output left (`| head -1`); Click then ends the command quietly.
            raise
        if operation == "run_stages" and isinstance(error, StageAnalysisError):
            code = {"timeout": 5, "not_found": 4}.get(error.code, 1)
            result["error"] = {"code": error.code}
        elif operation == "analyze_spark_resources" and isinstance(
            error, (ValueError, OSError, RecursionError)
        ):
            code = 1
            result["error"] = {"code": "invalid_input"}
        elif isinstance(error, ApiException):
            code = 4 if error.status == 404 else 1
            result["error"] = {
                "code": "not_found" if code == 4 else "api_error",
                # Do not serialize Kubernetes response bodies, which can contain submitted secrets.
                "message": f"Kubernetes API {error.status}: {error.reason or 'request failed'}",
            }
        elif operation == "run_capture" and hasattr(error, "capture_code"):
            code = 1
            result["error"] = {"code": error.capture_code}
        else:
            code = 1
            mismatch = operation in _INCIDENT_OPERATIONS and isinstance(error, DriverIdentityMismatch)
            result["error"] = {
                "code": "identity_mismatch" if mismatch else "operation_error",
                "message": str(error),
            }
    else:
        if operation in {"wait", "submit", "run_wait"} and result.get("status") is not None:
            code = outcome_code(result["status"])
    if operation in _INCIDENT_OPERATIONS:
        # The report can leave the cluster. Never include a receipt, namespace,
        # exception message, or any partial result on an unsuccessful inspection.
        result.pop("namespace", None)
        if code:
            result = {"schema_version": 1, "operation": operation, "error": {"code": result["error"]["code"]}}
    if output == "json":
        click.echo(json.dumps(result, ensure_ascii=False))
    elif result["error"]:
        click.echo(f"Error: {result['error']['message']}", err=True)
    if code:
        raise click.exceptions.Exit(code)


def wait_for_status(manager, target: dict[str, str], deadline: WaitDeadline, **startup) -> SparkAppStatus:
    """Keep the waiter's final observation even if the driver or the budget expires immediately."""
    remaining = deadline.remaining()
    status = manager.wait_for_app(
        **target,
        **startup,
        should_print=True,
        **({"timeout": remaining} if remaining is not None else {}),
    )
    if isinstance(status, SparkAppStatus):
        return status
    # Custom managers implementing the previous wait_for_app contract may return None.
    remaining = deadline.remaining()
    return manager.app_status(**target, **({"request_timeout": remaining} if remaining is not None else {}))


def execute_submission(
    spark_client, kwargs: dict, output: str = "text", timeout: float | None = None, receipt_file=None
):
    """Submit and observe a run using the CLI v1 output and exit-code contract.

    kwargs accepts submit_app arguments, including app_waiter. The mapping is copied.
    A timeout limits observation after submission, never deletes the application.
    """
    from spark_on_k8s.cli.receipts import receipt_writer
    from spark_on_k8s.utils.configuration import Configuration

    options = dict(kwargs)
    waiter = options.pop("app_waiter", Configuration.SPARK_ON_K8S_APP_WAITER)
    namespace = options.get("namespace", Configuration.SPARK_ON_K8S_NAMESPACE)
    if timeout is not None and waiter not in {"wait", "log"}:
        raise click.UsageError("--timeout requires a wait or log waiter")
    try:
        WaitDeadline(timeout)
    except ValueError as error:
        raise click.BadParameter(str(error), param_hint="--timeout") from error
    options["app_waiter"] = "no_wait"
    options["should_print"] = True
    with execution("submit", namespace, output) as result:
        result["run"] = None
        result["status"] = None
        with receipt_writer(receipt_file) as save_receipt:
            try:
                spark_client.submit_app(**options)
            finally:
                submission_failed = sys.exc_info()[0] is not None
                run = spark_client.last_submitted_run
                phase = getattr(spark_client, "last_submission_phase", None)
                if isinstance(phase, str):
                    result["submission_phase"] = phase
                if run is not None:
                    result["run"] = run.to_dict()
                    if submission_failed and output == "text":
                        click.echo(
                            f"Driver created: {run.driver_pod} in {run.namespace} "
                            f"(application {run.app_id}); submission did not complete.",
                            err=True,
                        )
                    try:
                        # A partial submission with a confirmed driver is also recoverable evidence.
                        save_receipt(run)
                    except OSError as error:
                        result["receipt_error"] = {"code": "receipt_write_error", "message": str(error)}
                        if output == "text":
                            click.echo(
                                f"Could not save receipt for {run.driver_pod} in {run.namespace} "
                                f"(application {run.app_id}).",
                                err=True,
                            )
                        if not submission_failed:
                            raise
            if run is None:
                raise RuntimeError("Submission completed without a run identity")
        if output == "text" and run is not None:
            click.echo(f"Submitted {run.app_id} in {run.namespace} (driver {run.driver_pod})")
        if waiter in {"wait", "log"}:
            deadline = WaitDeadline(timeout)
            target = {"namespace": run.namespace, "pod_name": run.driver_pod}
            if run.driver_uid is not None:
                target["expected_driver_uid"] = run.driver_uid
            startup_timeout = options.get("startup_timeout", Configuration.SPARK_ON_K8S_STARTUP_TIMEOUT)
            startup = {"startup_timeout": startup_timeout} if startup_timeout else {}
            if waiter == "log":
                spark_client.app_manager.stream_logs(
                    **target,
                    **startup,
                    should_print=True,
                    **({"timeout": deadline.remaining()} if timeout is not None else {}),
                )
            result["status"] = wait_for_status(spark_client.app_manager, target, deadline, **startup)
            if output == "text":
                click.echo(f"App {run.app_id} has terminated with status {result['status'].value}")
