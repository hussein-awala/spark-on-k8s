from __future__ import annotations

from typing import TYPE_CHECKING

import click
from click.core import ParameterSource

from spark_on_k8s.utils.configuration import Configuration
from spark_on_k8s.utils.run import MAX_RUNTIME_LIMIT

if TYPE_CHECKING:
    from click.core import Context, Parameter

namespace_option = click.Option(
    ("-n", "--namespace"),
    type=str,
    default=Configuration.SPARK_ON_K8S_NAMESPACE,
    show_default=True,
    help="The namespace to operate on.",
)

app_id_option = click.Option(("--app-id",), type=str, required=True, help="The ID of the app to operate on.")

force_option = click.Option(
    ("-f", "--force"), is_flag=True, default=False, show_default=True, help="Force the operation."
)


# Submit options
def validate_dictionary_option(ctx: Context, param: Parameter, value: list[str]) -> dict[str, str]:
    dict_values = {}
    for conf in value:
        try:
            key, val = conf.split("=", 1)
            dict_values[key] = val
        except ValueError:
            raise click.BadParameter(f"{param.name} parameter must be in the form key=value.") from None
    return dict_values


def validate_list_option(ctx: Context, param: Parameter, value: str) -> list[str]:
    list_values = value.split(",") if value else []
    return list_values


def submission_waiter(*, wait: bool, logs: bool) -> str:
    """Explicit flags override the configured waiter. Explicit --logs also waits."""
    if not (wait or logs):
        # Both flags default to false for an unknown waiter, just as they do for no_wait.
        from spark_on_k8s.client import SparkAppWait

        if Configuration.SPARK_ON_K8S_APP_WAITER not in tuple(SparkAppWait):
            raise click.UsageError(f"SPARK_ON_K8S_APP_WAITER must be one of {', '.join(SparkAppWait)}")
    if wait and logs:
        # Click orders parameter sources from most explicit to least explicit.
        ctx = click.get_current_context()
        wait_source = ctx.get_parameter_source("wait") or ParameterSource.DEFAULT
        logs_source = ctx.get_parameter_source("logs") or ParameterSource.DEFAULT
        if wait_source < logs_source:
            return "wait"
    return "log" if logs else "wait" if wait else "no_wait"


def _default_or_required(value: str | None) -> dict:
    # Click treats an explicit default=None as a value, so a required option would accept no value.
    return {"required": True} if value is None else {"default": value}


docker_image_option = click.Option(
    ("--image",),
    type=str,
    show_default=True,
    help="The docker image to use for the app.",
    **_default_or_required(Configuration.SPARK_ON_K8S_DOCKER_IMAGE),
)
app_path_option = click.Option(
    ("--path",),
    type=str,
    show_default=True,
    help="The path to the app to submit.",
    **_default_or_required(Configuration.SPARK_ON_K8S_APP_PATH),
)
service_account_option = click.Option(
    ("--service-account",),
    type=str,
    default=Configuration.SPARK_ON_K8S_SERVICE_ACCOUNT,
    show_default=True,
    help="The service account to use for the app.",
)
app_name_option = click.Option(
    ("--name",),
    type=str,
    default=Configuration.SPARK_ON_K8S_APP_NAME,
    show_default=True,
    required=False,
    help="The name of the app.",
)
spark_conf_option = click.Option(
    ("--conf", "spark_conf"),
    type=str,
    multiple=True,
    callback=validate_dictionary_option,
    default=[f"{key}={value}" for key, value in Configuration.SPARK_ON_K8S_SPARK_CONF.items()],
    show_default=True,
    help="Spark configuration property in key=value format. Can be repeated.",
)
class_name_option = click.Option(
    ("--class", "class_name"),
    type=str,
    default=Configuration.SPARK_ON_K8S_CLASS_NAME,
    show_default=True,
    help="The main class for the app.",
)
wait_option = click.Option(
    ("--wait",),
    type=bool,
    is_flag=True,
    default=Configuration.SPARK_ON_K8S_APP_WAITER == "wait",
    show_default=True,
    help="Wait for the app to finish. Overrides configured log streaming unless --logs is also given.",
)
logs_option = click.Option(
    ("--logs",),
    type=bool,
    is_flag=True,
    default=Configuration.SPARK_ON_K8S_APP_WAITER == "log",
    show_default=True,
    help="Print the app logs.",
)
image_pull_policy_option = click.Option(
    ("--image-pull-policy",),
    type=click.Choice(["Always", "IfNotPresent", "Never"]),
    default=Configuration.SPARK_ON_K8S_IMAGE_PULL_POLICY,
    show_default=True,
    help="The image pull policy.",
)
ui_reverse_proxy_option = click.Option(
    ("--ui-reverse-proxy",),
    type=bool,
    is_flag=True,
    default=Configuration.SPARK_ON_K8S_UI_REVERSE_PROXY,
    show_default=True,
    help="Whether to enable UI reverse proxy.",
)
driver_cpu_option = click.Option(
    ("--driver-cpu",),
    type=int,
    default=Configuration.SPARK_ON_K8S_DRIVER_CPU,
    show_default=True,
    help="The driver CPU.",
)
driver_memory_option = click.Option(
    ("--driver-memory",),
    type=int,
    default=Configuration.SPARK_ON_K8S_DRIVER_MEMORY,
    show_default=True,
    help="The driver memory (in MB).",
)
driver_memory_overhead_option = click.Option(
    ("--driver-memory-overhead",),
    type=int,
    default=Configuration.SPARK_ON_K8S_DRIVER_MEMORY_OVERHEAD,
    show_default=True,
    help="The driver memory overhead (in MB).",
)
executor_cpu_option = click.Option(
    ("--executor-cpu",),
    type=int,
    default=Configuration.SPARK_ON_K8S_EXECUTOR_CPU,
    show_default=True,
    help="The executor CPU.",
)
executor_memory_option = click.Option(
    ("--executor-memory",),
    type=int,
    default=Configuration.SPARK_ON_K8S_EXECUTOR_MEMORY,
    show_default=True,
    help="The executor memory (in MB).",
)
executor_memory_overhead_option = click.Option(
    ("--executor-memory-overhead",),
    type=int,
    default=Configuration.SPARK_ON_K8S_EXECUTOR_MEMORY_OVERHEAD,
    show_default=True,
    help="The executor memory overhead (in MB).",
)
executor_min_instances_option = click.Option(
    ("--executor-min-instances",),
    type=int,
    default=Configuration.SPARK_ON_K8S_EXECUTOR_MIN_INSTANCES,
    show_default=True,
    help="The minimum number of executor instances. If provided, dynamic allocation is enabled.",
)
executor_max_instances_option = click.Option(
    ("--executor-max-instances",),
    type=int,
    default=Configuration.SPARK_ON_K8S_EXECUTOR_MAX_INSTANCES,
    show_default=True,
    help="The maximum number of executor instances. If provided, dynamic allocation is enabled.",
)
executor_initial_instances_option = click.Option(
    ("--executor-initial-instances",),
    type=int,
    default=Configuration.SPARK_ON_K8S_EXECUTOR_INITIAL_INSTANCES,
    show_default=True,
    help=(
        "The initial number of executor instances. If max and min are not provided, dynamic "
        "allocation will be disabled and the number of executors will be fixed to this or 2 if "
        "this is not provided. If max or min or both are provided, dynamic allocation will be "
        "enabled and the number of executors will be between min and max (inclusive), and this "
        "will be the initial number of executors with a default of 0."
    ),
)
executor_allocation_ratio_option = click.Option(
    ("--executor-allocation-ratio",),
    type=float,
    default=Configuration.SPARK_ON_K8S_EXECUTOR_ALLOCATION_RATIO,
    show_default=True,
    help=(
        "By default, the dynamic allocation will request enough executors to maximize the parallelism "
        "according to the number of tasks to process. While this minimizes the latency of the job, "
        "with small tasks this setting can waste a lot of resources due to executor allocation overhead, "
        "as some executor might not even do any work. This setting allows to set a ratio that will be "
        "used to reduce the number of executors w.r.t. full parallelism. Defaults to 1.0 to give "
        "maximum parallelism. 0.5 will divide the target number of executors by 2 The target number "
        "of executors computed by the dynamicAllocation can still be overridden by the "
        "spark.dynamicAllocation.minExecutors and spark.dynamicAllocation.maxExecutors settings."
    ),
)
scheduler_backlog_timeout_option = click.Option(
    ("--scheduler-backlog-timeout",),
    type=str,
    default=Configuration.SPARK_ON_K8S_SCHEDULER_BACKLOG_TIMEOUT,
    show_default=True,
    help=(
        "If dynamic allocation is enabled and there have been pending tasks backlogged for more than "
        "this duration, new executors will be requested."
    ),
)
sustained_scheduler_backlog_timeout_option = click.Option(
    ("--sustained-scheduler-backlog-timeout",),
    type=str,
    default=Configuration.SPARK_ON_K8S_SUSTAINED_SCHEDULER_BACKLOG_TIMEOUT,
    show_default=True,
    help=(
        "Same as spark.dynamicAllocation.schedulerBacklogTimeout, but used only for subsequent "
        "executor requests."
    ),
)
secret_env_var_option = click.Option(
    ("--secret-env-var",),
    type=str,
    multiple=True,
    callback=validate_dictionary_option,
    default=[f"{key}={value}" for key, value in Configuration.SPARK_ON_K8S_SECRET_ENV_VAR.items()],
    show_default=False,
    help="Secret environment variable in key=value format. Can be repeated.",
)
driver_env_vars_from_secrets_option = click.Option(
    ("--driver-env-vars-from-secrets",),
    type=str,
    callback=validate_list_option,
    default=",".join(Configuration.SPARK_ON_K8S_DRIVER_ENV_VARS_FROM_SECRET),
    show_default=True,
    help="Secrets to load environment variables from for the driver. Comma-separated list of secret names.",
)
driver_node_selector_option = click.Option(
    ("--driver-node-selector", "driver_node_selector"),
    type=str,
    multiple=True,
    callback=validate_dictionary_option,
    default=[
        f"{key}={value}" for key, value in Configuration.SPARK_ON_K8S_SPARK_DRIVER_NODE_SELECTOR.items()
    ],
    show_default=True,
    help="Node selector for the driver in key=value format. Can be repeated.",
)
executor_node_selector_option = click.Option(
    ("--executor-node-selector", "executor_node_selector"),
    type=str,
    multiple=True,
    callback=validate_dictionary_option,
    default=[
        f"{key}={value}" for key, value in Configuration.SPARK_ON_K8S_SPARK_EXECUTOR_NODE_SELECTOR.items()
    ],
    show_default=True,
    help="Node selector for the executor in key=value format. Can be repeated.",
)
driver_labels_option = click.Option(
    ("--driver-label", "driver_labels"),
    type=str,
    multiple=True,
    callback=validate_dictionary_option,
    default=[f"{key}={value}" for key, value in Configuration.SPARK_ON_K8S_SPARK_DRIVER_LABELS.items()],
    show_default=True,
    help="Labels for the driver in key=value format. Can be repeated.",
)
executor_labels_option = click.Option(
    ("--executor-label", "executor_labels"),
    type=str,
    multiple=True,
    callback=validate_dictionary_option,
    default=[f"{key}={value}" for key, value in Configuration.SPARK_ON_K8S_SPARK_EXECUTOR_LABELS.items()],
    show_default=True,
    help="Labels for the executor in key=value format. Can be repeated.",
)
driver_annotations_option = click.Option(
    ("--driver-annotation", "driver_annotations"),
    type=str,
    multiple=True,
    callback=validate_dictionary_option,
    default=[f"{key}={value}" for key, value in Configuration.SPARK_ON_K8S_SPARK_DRIVER_ANNOTATIONS.items()],
    show_default=True,
    help="Annotations for the driver in key=value format. Can be repeated.",
)
executor_annotations_option = click.Option(
    ("--executor-annotation", "executor_annotations"),
    type=str,
    multiple=True,
    callback=validate_dictionary_option,
    default=[
        f"{key}={value}" for key, value in Configuration.SPARK_ON_K8S_SPARK_EXECUTOR_ANNOTATIONS.items()
    ],
    show_default=True,
    help="Annotations for the executor in key=value format. Can be repeated.",
)
executor_pod_template_path_option = click.Option(
    ("--executor-pod-template-path", "executor_pod_template_path"),
    type=str,
    default=Configuration.SPARK_ON_K8S_EXECUTOR_POD_TEMPLATE_PATH,
    show_default=True,
    help="The path to the executor pod template file.",
)
executor_template_option = click.Option(
    ("--executor-template", "executor_pod_template"),
    type=str,
    default=Configuration.SPARK_ON_K8S_EXECUTOR_TEMPLATE,
    show_default=False,
    help="Executor pod template content as string or local file path.",
)


driver_pod_template_option = click.Option(
    ("--driver-pod-template",),
    type=str,
    help="Driver Pod YAML text or local template file path.",
)
driver_container_name_option = click.Option(
    ("--driver-container-name",),
    type=str,
    help="Driver container to select from the template; defaults to driver or the sole container.",
)
max_runtime_option = click.Option(
    ("--max-runtime",),
    type=click.IntRange(min=1, max=MAX_RUNTIME_LIMIT),
    default=None,
    help=(
        "Stop the driver this many seconds after its pod starts (Kubernetes activeDeadlineSeconds); "
        "the run then fails with reason DeadlineExceeded. Unlike --timeout, this ends the application."
    ),
)
