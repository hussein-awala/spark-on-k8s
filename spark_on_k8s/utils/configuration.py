from __future__ import annotations

from os import getenv

from spark_on_k8s.utils.env import env_client_config, env_float, env_int, env_json, env_optional_int


class Configuration:
    """Spark on Kubernetes configuration."""

    SPARK_ON_K8S_DOCKER_IMAGE = getenv("SPARK_ON_K8S_DOCKER_IMAGE")
    SPARK_ON_K8S_APP_PATH = getenv("SPARK_ON_K8S_APP_PATH")
    SPARK_ON_K8S_NAMESPACE = getenv("SPARK_ON_K8S_NAMESPACE", "default")
    SPARK_ON_K8S_SERVICE_ACCOUNT = getenv("SPARK_ON_K8S_SERVICE_ACCOUNT", "spark")
    SPARK_ON_K8S_APP_NAME = getenv("SPARK_ON_K8S_APP_NAME")
    SPARK_ON_K8S_SPARK_CONF = env_json("SPARK_ON_K8S_SPARK_CONF", {}, dict)
    SPARK_ON_K8S_CLASS_NAME = getenv("SPARK_ON_K8S_CLASS_NAME")
    SPARK_ON_K8S_PACKAGES = getenv("SPARK_ON_K8S_PACKAGES", "")
    SPARK_ON_K8S_APP_ARGUMENTS = env_json("SPARK_ON_K8S_APP_ARGUMENTS", [], list)
    SPARK_ON_K8S_APP_WAITER = getenv("SPARK_ON_K8S_APP_WAITER", "no_wait")
    SPARK_ON_K8S_IMAGE_PULL_POLICY = getenv("SPARK_ON_K8S_IMAGE_PULL_POLICY", "IfNotPresent")
    SPARK_ON_K8S_UI_REVERSE_PROXY = getenv("SPARK_ON_K8S_UI_REVERSE_PROXY", "false").lower() == "true"
    SPARK_ON_K8S_DRIVER_CPU = env_int("SPARK_ON_K8S_DRIVER_CPU", 1)
    SPARK_ON_K8S_DRIVER_MEMORY = env_int("SPARK_ON_K8S_DRIVER_MEMORY", 1024)
    SPARK_ON_K8S_DRIVER_MEMORY_OVERHEAD = env_int("SPARK_ON_K8S_DRIVER_MEMORY_OVERHEAD", 512)
    SPARK_ON_K8S_EXECUTOR_CPU = env_int("SPARK_ON_K8S_EXECUTOR_CPU", 1)
    SPARK_ON_K8S_EXECUTOR_MEMORY = env_int("SPARK_ON_K8S_EXECUTOR_MEMORY", 1024)
    SPARK_ON_K8S_EXECUTOR_MEMORY_OVERHEAD = env_int("SPARK_ON_K8S_EXECUTOR_MEMORY_OVERHEAD", 512)
    SPARK_ON_K8S_EXECUTOR_MIN_INSTANCES = env_optional_int("SPARK_ON_K8S_EXECUTOR_MIN_INSTANCES")
    SPARK_ON_K8S_EXECUTOR_MAX_INSTANCES = env_optional_int("SPARK_ON_K8S_EXECUTOR_MAX_INSTANCES")
    SPARK_ON_K8S_EXECUTOR_INITIAL_INSTANCES = env_optional_int("SPARK_ON_K8S_EXECUTOR_INITIAL_INSTANCES")
    SPARK_ON_K8S_EXECUTOR_ALLOCATION_RATIO = env_float("SPARK_ON_K8S_EXECUTOR_ALLOCATION_RATIO", 1.0)
    SPARK_ON_K8S_SCHEDULER_BACKLOG_TIMEOUT = getenv("SPARK_ON_K8S_SCHEDULER_BACKLOG_TIMEOUT", "1s")
    SPARK_ON_K8S_SUSTAINED_SCHEDULER_BACKLOG_TIMEOUT = getenv(
        "SPARK_ON_K8S_SUSTAINED_SCHEDULER_BACKLOG_TIMEOUT", SPARK_ON_K8S_SCHEDULER_BACKLOG_TIMEOUT
    )
    SPARK_ON_K8S_SECRET_ENV_VAR = env_json("SPARK_ON_K8S_SECRET_ENV_VAR", {}, dict)
    SPARK_ON_K8S_DRIVER_ENV_VARS_FROM_SECRET = (
        getenv("SPARK_ON_K8S_DRIVER_ENV_VARS_FROM_SECRET").split(",")
        if getenv("SPARK_ON_K8S_DRIVER_ENV_VARS_FROM_SECRET")
        else []
    )
    SPARK_ON_K8S_STARTUP_TIMEOUT = env_int("SPARK_ON_K8S_STARTUP_TIMEOUT", 0)

    # Kubernetes client configuration
    # K8S client configuration
    SPARK_ON_K8S_CONFIG_FILE = getenv("SPARK_ON_K8S_CONFIG_FILE", None)
    SPARK_ON_K8S_CONTEXT = getenv("SPARK_ON_K8S_CONTEXT", None)
    # CLI help and offline commands need these defaults without importing the
    # Kubernetes model libraries. Configured clients are still validated eagerly.
    SPARK_ON_K8S_CLIENT_CONFIG = None
    if getenv("SPARK_ON_K8S_CLIENT_CONFIG"):
        from kubernetes import client as k8s

        SPARK_ON_K8S_CLIENT_CONFIG = env_client_config("SPARK_ON_K8S_CLIENT_CONFIG", k8s.Configuration)
    SPARK_ON_K8S_IN_CLUSTER = getenv("SPARK_ON_K8S_IN_CLUSTER", "false").lower() == "true"
    SPARK_ON_K8S_SPARK_DRIVER_NODE_SELECTOR = env_json("SPARK_ON_K8S_SPARK_DRIVER_NODE_SELECTOR", {}, dict)
    SPARK_ON_K8S_SPARK_EXECUTOR_NODE_SELECTOR = env_json(
        "SPARK_ON_K8S_SPARK_EXECUTOR_NODE_SELECTOR", {}, dict
    )
    SPARK_ON_K8S_SPARK_DRIVER_LABELS = env_json("SPARK_ON_K8S_SPARK_DRIVER_LABELS", {}, dict)
    SPARK_ON_K8S_SPARK_EXECUTOR_LABELS = env_json("SPARK_ON_K8S_SPARK_EXECUTOR_LABELS", {}, dict)
    SPARK_ON_K8S_SPARK_DRIVER_ANNOTATIONS = env_json("SPARK_ON_K8S_SPARK_DRIVER_ANNOTATIONS", {}, dict)
    SPARK_ON_K8S_SPARK_EXECUTOR_ANNOTATIONS = env_json("SPARK_ON_K8S_SPARK_EXECUTOR_ANNOTATIONS", {}, dict)
    SPARK_ON_K8S_EXECUTOR_POD_TEMPLATE_PATH = getenv("SPARK_ON_K8S_EXECUTOR_POD_TEMPLATE_PATH", None)
    SPARK_ON_K8S_EXECUTOR_TEMPLATE = getenv("SPARK_ON_K8S_EXECUTOR_TEMPLATE", None)
    SPARK_ON_K8S_ASYNC_CLIENT_CONFIG = None
    if getenv("SPARK_ON_K8S_ASYNC_CLIENT_CONFIG"):
        try:
            from kubernetes_asyncio import client as async_k8s
        except ImportError:
            pass  # The asynchronous client is optional.
        else:
            SPARK_ON_K8S_ASYNC_CLIENT_CONFIG = env_client_config(
                "SPARK_ON_K8S_ASYNC_CLIENT_CONFIG", async_k8s.Configuration
            )
