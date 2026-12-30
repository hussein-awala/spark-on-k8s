from __future__ import annotations

import datetime
import importlib.util
import json
import re
from typing import TYPE_CHECKING
from unittest import mock

import pytest
from freezegun import freeze_time
from kubernetes import client as k8s
from mock.mock import MagicMock
from spark_on_k8s import client as client_module
from spark_on_k8s.client import ExecutorInstances, PodResources, SparkOnK8S, default_app_id_suffix
from spark_on_k8s.utils import configuration as configuration_module
from spark_on_k8s.utils.spark_app_status import SparkAppStartupTimeoutError
from spark_on_k8s.utils.warnings import LongAppNameWarning

if TYPE_CHECKING:
    from collections.abc import Callable

FAKE_TIME = datetime.datetime(2024, 1, 14, 12, 12, 31)


def empty_suffix() -> str:
    return ""


class TestSparkOnK8s:
    @pytest.mark.parametrize(
        "app_name, app_id_suffix, expected_app_name, expected_app_id",
        [
            pytest.param(
                "spark-app-name",
                empty_suffix,
                "spark-app-name",
                "spark-app-name",
                id="app_name_without_suffix",
            ),
            pytest.param(
                "spark-app-name",
                default_app_id_suffix,
                "spark-app-name",
                "spark-app-name-20240114121231",
                id="app_name_with_suffix",
            ),
            pytest.param(
                "some-very-long-name-which-is-not-allowed-by-k8s-which-is-why-we-need-to-truncate-it",
                empty_suffix,
                "some-very-long-name-which-is-not-allowed-by-k8s-which-is-why-we",
                "some-very-long-name-which-is-not-allowed-by-k8s-which-is-why-we",
                id="app_name_without_suffix_long",
            ),
            pytest.param(
                "some-very-long-name-which-is-not-allowed-by-k8s-which-is-why-we-need-to-truncate-it",
                default_app_id_suffix,
                "some-very-long-name-which-is-not-allowed-by-k8s",
                "some-very-long-name-which-is-not-allowed-by-k8s-20240114121231",
                id="app_name_with_suffix_long",
            ),
            pytest.param(
                "some-name-ends-with-invalid-character-",
                empty_suffix,
                "some-name-ends-with-invalid-character",
                "some-name-ends-with-invalid-character",
                id="app_name_without_suffix_invalid_character",
            ),
            pytest.param(
                "some-name-ends-with-invalid-character-",
                default_app_id_suffix,
                "some-name-ends-with-invalid-character",
                "some-name-ends-with-invalid-character-20240114121231",
                id="app_name_with_suffix_invalid_character",
            ),
            pytest.param(
                "some.invalid_characters-in/the-name",
                empty_suffix,
                "some-invalid-characters-in-the-name",
                "some-invalid-characters-in-the-name",
                id="app_name_without_suffix_invalid_characters",
            ),
            pytest.param(
                "some.invalid_characters-in/the-name",
                default_app_id_suffix,
                "some-invalid-characters-in-the-name",
                "some-invalid-characters-in-the-name-20240114121231",
                id="app_name_with_suffix_invalid_characters",
            ),
            pytest.param(
                "name.with_8.numerical-characters/12345678",
                empty_suffix,
                "name-with-8-numerical-characters-12345678",
                "name-with-8-numerical-characters-12345678",
                id="app_name_without_suffix_numerical_characters",
            ),
            pytest.param(
                "name.with_8.numerical-characters/12345678",
                default_app_id_suffix,
                "name-with-8-numerical-characters-12345678",
                "name-with-8-numerical-characters-12345678-20240114121231",
                id="app_name_with_suffix_numerical_characters",
            ),
            pytest.param(
                "./-_---name-with-trailing-and-leading-dashes-_-_-,;",
                empty_suffix,
                "name-with-trailing-and-leading-dashes",
                "name-with-trailing-and-leading-dashes",
                id="app_name_without_suffix_trailing_and_leading_dashes",
            ),
            pytest.param(
                "./-_---name-with-trailing-and-leading-dashes-_-_-,;",
                default_app_id_suffix,
                "name-with-trailing-and-leading-dashes",
                "name-with-trailing-and-leading-dashes-20240114121231",
                id="app_name_with_suffix_trailing_and_leading_dashes",
            ),
            pytest.param(
                "12345-name-starts-with-numbers",
                empty_suffix,
                "name-starts-with-numbers",
                "name-starts-with-numbers",
                id="app_name_without_suffix_starts_with_numbers",
            ),
            pytest.param(
                "12345-name-starts-with-numbers",
                default_app_id_suffix,
                "name-starts-with-numbers",
                "name-starts-with-numbers-20240114121231",
                id="app_name_with_suffix_starts_with_numbers",
            ),
            pytest.param(
                None,
                empty_suffix,
                "spark-app",
                "spark-app",
                id="none_app_name_without_suffix",
            ),
            pytest.param(
                None,
                default_app_id_suffix,
                "spark-app-20240114121231",
                "spark-app-20240114121231",
                id="none_app_name_with_suffix",
            ),
            pytest.param(
                "2024",
                empty_suffix,
                "spark-app",
                "spark-app",
                id="app_name_without_letters_without_suffix",
            ),
            pytest.param(
                "123_456-",
                default_app_id_suffix,
                "spark-app",
                "spark-app-20240114121231",
                id="app_name_without_letters_with_suffix",
            ),
            pytest.param(
                "9" * 70 + "-report",
                default_app_id_suffix,
                "spark-app",
                "spark-app-20240114121231",
                id="app_name_letters_removed_by_truncation",
            ),
            pytest.param(
                "custom-app-id-suffix",
                lambda: "-custom-app-id-suffix",
                "custom-app-id-suffix",
                "custom-app-id-suffix-custom-app-id-suffix",
                id="custom_app_id_suffix",
            ),
            pytest.param(
                "custom-dynamic-app-id-suffix",
                lambda: f"-{int(datetime.datetime.now().timestamp())}",
                "custom-dynamic-app-id-suffix",
                "custom-dynamic-app-id-suffix-1705234351",
                id="custom_dynamic_app_id_suffix",
            ),
        ],
    )
    @freeze_time(FAKE_TIME)
    def test_parse_app_name_and_id(
        self, app_name: str, app_id_suffix: Callable[[], str], expected_app_name: str, expected_app_id: str
    ):
        """
        Test the method _parse_app_name_and_id
        """
        assert len(expected_app_name) <= 63, "The expected app name is too long"
        assert len(expected_app_id) <= 63, "The expected app id is too long"
        spark_client = SparkOnK8S()
        actual_app_name, actual_app_id = spark_client._parse_app_name_and_id(
            app_name=app_name, app_id_suffix=app_id_suffix
        )
        assert actual_app_name == expected_app_name, "The app name is not as expected"
        assert actual_app_id == expected_app_id, "The app id is not as expected"
        # The ID names the Service, labels and driver Pod, so it must be a DNS-1035 label.
        assert re.fullmatch(r"[a-z](?:[a-z0-9-]*[a-z0-9])?", actual_app_id)

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @freeze_time(FAKE_TIME)
    def test_submit_app(self, mock_create_namespaced_service, mock_create_namespaced_pod, mock_create_client):
        """Test the method submit_app"""

        spark_client = SparkOnK8S()
        spark_client.submit_app(
            image="pyspark-job",
            app_path="local:///opt/spark/work-dir/job.py",
            namespace="spark",
            service_account="spark",
            app_name="pyspark-job-example",
            app_arguments=["100000"],
            app_waiter="no_wait",
            image_pull_policy="Never",
            ui_reverse_proxy=True,
            driver_resources=PodResources(cpu=1, memory=2048, memory_overhead=1024),
            executor_instances=ExecutorInstances(min=2, max=5, initial=5),
            driver_init_containers=[
                k8s.V1Container(
                    name="init-container",
                    image="init-container-image",
                    command=["init-command"],
                    args=["init-arg"],
                )
            ],
            driver_host_aliases=[
                k8s.V1HostAlias(
                    hostnames=["foo.local", "bar.local"],
                    ip="127.0.0.1",
                )
            ],
        )

        expected_app_name = "pyspark-job-example"
        expected_app_id = f"{expected_app_name}-20240114121231"

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        assert created_pod.metadata.name == f"{expected_app_id}-driver"
        assert created_pod.metadata.labels["spark-app-name"] == expected_app_name
        assert created_pod.metadata.labels["spark-app-id"] == expected_app_id
        assert created_pod.metadata.labels["spark-role"] == "driver"
        assert created_pod.spec.containers[0].image == "pyspark-job"
        assert created_pod.spec.service_account_name == "spark"
        assert len(created_pod.spec.init_containers) == 1
        assert created_pod.spec.init_containers[0].name == "init-container"
        assert created_pod.spec.init_containers[0].image == "init-container-image"
        assert created_pod.spec.init_containers[0].command == ["init-command"]
        assert created_pod.spec.init_containers[0].args == ["init-arg"]
        assert len(created_pod.spec.host_aliases) == 1
        assert created_pod.spec.host_aliases[0].hostnames == ["foo.local", "bar.local"]
        assert created_pod.spec.host_aliases[0].ip == "127.0.0.1"
        assert created_pod.spec.containers[0].args == [
            "driver",
            "--master",
            "k8s://https://kubernetes.default.svc.cluster.local:443",
            "--conf",
            f"spark.app.name={expected_app_name}",
            "--conf",
            f"spark.app.id={expected_app_id}",
            "--conf",
            "spark.kubernetes.namespace=spark",
            "--conf",
            "spark.kubernetes.authenticate.driver.serviceAccountName=spark",
            "--conf",
            "spark.kubernetes.container.image=pyspark-job",
            "--conf",
            f"spark.driver.host={expected_app_id}",
            "--conf",
            "spark.driver.port=7077",
            "--conf",
            f"spark.kubernetes.driver.pod.name={expected_app_id}-driver",
            "--conf",
            f"spark.kubernetes.executor.podNamePrefix={expected_app_id}",
            "--conf",
            "spark.kubernetes.container.image.pullPolicy=Never",
            "--conf",
            "spark.driver.memory=2048m",
            "--conf",
            "spark.executor.cores=1",
            "--conf",
            "spark.executor.memory=1024m",
            "--conf",
            "spark.executor.memoryOverhead=512m",
            "--conf",
            f"spark.ui.proxyBase=/webserver/ui/spark/{expected_app_id}",
            "--conf",
            "spark.ui.proxyRedirectUri=/",
            "--conf",
            "spark.dynamicAllocation.enabled=true",
            "--conf",
            "spark.dynamicAllocation.shuffleTracking.enabled=true",
            "--conf",
            "spark.dynamicAllocation.minExecutors=2",
            "--conf",
            "spark.dynamicAllocation.maxExecutors=5",
            "--conf",
            "spark.dynamicAllocation.initialExecutors=5",
            "--conf",
            "spark.dynamicAllocation.executorAllocationRatio=1.0",
            "--conf",
            "spark.dynamicAllocation.schedulerBacklogTimeout=1s",
            "--conf",
            "spark.dynamicAllocation.sustainedSchedulerBacklogTimeout=1s",
            "local:///opt/spark/work-dir/job.py",
            "100000",
        ]

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @freeze_time(FAKE_TIME)
    def test_submit_app_with_long_app_name(
        self, mock_create_namespaced_service, mock_create_namespaced_pod, mock_create_client
    ):
        """Test the method submit_app"""

        expected_app_name = "just-a-very-long-application-name-that-needs-to"
        expected_app_id = f"{expected_app_name}-20240114121231"
        # The pod name keeps a readable prefix and a hash of the full app ID to fit 63 characters
        # without dropping the timestamp that distinguishes reruns; a warning is still issued.
        expected_pod_name = "just-a-very-long-applic-dcabcb209f8f8721c637a892b008d664-driver"

        spark_client = SparkOnK8S()
        with pytest.warns(
            LongAppNameWarning,
            match="The used app name or app id suffix is too long,"
            " pod name will be shortened with a hash of the app id",
        ):
            spark_client.submit_app(
                image="pyspark-job",
                app_path="local:///opt/spark/work-dir/job.py",
                namespace="spark",
                service_account="spark",
                app_name="just-a-very-long-application-name-that-needs-to-be-truncated",
                app_arguments=["100000"],
                app_waiter="no_wait",
                image_pull_policy="Never",
                ui_reverse_proxy=True,
                driver_resources=PodResources(cpu=1, memory=2048, memory_overhead=1024),
                executor_instances=ExecutorInstances(min=2, max=5, initial=5),
            )

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        assert created_pod.metadata.name == expected_pod_name
        assert created_pod.metadata.labels["spark-app-name"] == expected_app_name
        assert created_pod.metadata.labels["spark-app-id"] == expected_app_id
        assert created_pod.metadata.labels["spark-role"] == "driver"
        assert created_pod.spec.containers[0].image == "pyspark-job"
        assert created_pod.spec.service_account_name == "spark"
        assert created_pod.spec.containers[0].args == [
            "driver",
            "--master",
            "k8s://https://kubernetes.default.svc.cluster.local:443",
            "--conf",
            f"spark.app.name={expected_app_name}",
            "--conf",
            f"spark.app.id={expected_app_id}",
            "--conf",
            "spark.kubernetes.namespace=spark",
            "--conf",
            "spark.kubernetes.authenticate.driver.serviceAccountName=spark",
            "--conf",
            "spark.kubernetes.container.image=pyspark-job",
            "--conf",
            f"spark.driver.host={expected_app_id}",
            "--conf",
            "spark.driver.port=7077",
            "--conf",
            f"spark.kubernetes.driver.pod.name={expected_pod_name}",
            "--conf",
            f"spark.kubernetes.executor.podNamePrefix={expected_app_id}",
            "--conf",
            "spark.kubernetes.container.image.pullPolicy=Never",
            "--conf",
            "spark.driver.memory=2048m",
            "--conf",
            "spark.executor.cores=1",
            "--conf",
            "spark.executor.memory=1024m",
            "--conf",
            "spark.executor.memoryOverhead=512m",
            "--conf",
            f"spark.ui.proxyBase=/webserver/ui/spark/{expected_app_id}",
            "--conf",
            "spark.ui.proxyRedirectUri=/",
            "--conf",
            "spark.dynamicAllocation.enabled=true",
            "--conf",
            "spark.dynamicAllocation.shuffleTracking.enabled=true",
            "--conf",
            "spark.dynamicAllocation.minExecutors=2",
            "--conf",
            "spark.dynamicAllocation.maxExecutors=5",
            "--conf",
            "spark.dynamicAllocation.initialExecutors=5",
            "--conf",
            "spark.dynamicAllocation.executorAllocationRatio=1.0",
            "--conf",
            "spark.dynamicAllocation.schedulerBacklogTimeout=1s",
            "--conf",
            "spark.dynamicAllocation.sustainedSchedulerBacklogTimeout=1s",
            "local:///opt/spark/work-dir/job.py",
            "100000",
        ]

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("spark_on_k8s.utils.app_manager.SparkAppManager.stream_logs")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @freeze_time(FAKE_TIME)
    def test_submit_app_with_env_configurations(
        self,
        mock_create_namespaced_service,
        mock_create_namespaced_pod,
        mock_stream_logs,
        mock_create_client,
        monkeypatch,
    ):
        """Test the method submit_app with env configurations"""
        environment = {
            "SPARK_ON_K8S_DOCKER_IMAGE": "test-spark-on-k8s-docker-image",
            "SPARK_ON_K8S_APP_PATH": "/path/to/app.py",
            "SPARK_ON_K8S_NAMESPACE": "test-namespace",
            "SPARK_ON_K8S_SERVICE_ACCOUNT": "test-service-account",
            "SPARK_ON_K8S_APP_NAME": "test-spark-app",
            "SPARK_ON_K8S_APP_ARGUMENTS": '["arg1","arg2"]',
            "SPARK_ON_K8S_APP_WAITER": "log",
            "SPARK_ON_K8S_IMAGE_PULL_POLICY": "Always",
            "SPARK_ON_K8S_UI_REVERSE_PROXY": "true",
            "SPARK_ON_K8S_DRIVER_CPU": "1",
            "SPARK_ON_K8S_DRIVER_MEMORY": "1024",
            "SPARK_ON_K8S_DRIVER_MEMORY_OVERHEAD": "512",
            "SPARK_ON_K8S_EXECUTOR_CPU": "1",
            "SPARK_ON_K8S_EXECUTOR_MEMORY": "718",
            "SPARK_ON_K8S_EXECUTOR_MEMORY_OVERHEAD": "512",
            "SPARK_ON_K8S_EXECUTOR_MIN_INSTANCES": "2",
            "SPARK_ON_K8S_EXECUTOR_MAX_INSTANCES": "5",
            "SPARK_ON_K8S_EXECUTOR_INITIAL_INSTANCES": "5",
            "SPARK_ON_K8S_EXECUTOR_ALLOCATION_RATIO": "0.5",
            "SPARK_ON_K8S_SCHEDULER_BACKLOG_TIMEOUT": "10s",
            "SPARK_ON_K8S_SUSTAINED_SCHEDULER_BACKLOG_TIMEOUT": "20s",
            "SPARK_ON_K8S_SPARK_CONF": json.dumps(
                {"spark.conf1.key": "spark.conf1.value", "spark.conf2.key": "spark.conf2.value"}
            ),
            "SPARK_ON_K8S_SECRET_ENV_VAR": json.dumps({"KEY1": "VALUE1", "KEY2": "VALUE2"}),
            "SPARK_ON_K8S_DRIVER_ENV_VARS_FROM_SECRET": "SECRET1,SECRET2",
        }
        for name, value in environment.items():
            monkeypatch.setenv(name, value)
        # Evaluate a private copy: reloading shared modules would leak this environment into
        # later tests and leave other importers holding a different Configuration class.
        spec = importlib.util.find_spec(configuration_module.__name__)
        configuration_copy = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(configuration_copy)
        monkeypatch.setattr(client_module, "Configuration", configuration_copy.Configuration)

        spark_client = SparkOnK8S()
        spark_client.submit_app()

        expected_app_name = "test-spark-app"
        expected_app_id = f"{expected_app_name}-20240114121231"

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        assert created_pod.spec.containers[0].image == "test-spark-on-k8s-docker-image"
        assert created_pod.spec.service_account_name == "test-service-account"
        assert created_pod.spec.containers[0].args == [
            "driver",
            "--master",
            "k8s://https://kubernetes.default.svc.cluster.local:443",
            "--conf",
            f"spark.app.name={expected_app_name}",
            "--conf",
            f"spark.app.id={expected_app_id}",
            "--conf",
            "spark.kubernetes.namespace=test-namespace",
            "--conf",
            "spark.kubernetes.authenticate.driver.serviceAccountName=test-service-account",
            "--conf",
            "spark.kubernetes.container.image=test-spark-on-k8s-docker-image",
            "--conf",
            f"spark.driver.host={expected_app_id}",
            "--conf",
            "spark.driver.port=7077",
            "--conf",
            f"spark.kubernetes.driver.pod.name={expected_app_id}-driver",
            "--conf",
            f"spark.kubernetes.executor.podNamePrefix={expected_app_id}",
            "--conf",
            "spark.kubernetes.container.image.pullPolicy=Always",
            "--conf",
            "spark.driver.memory=1024m",
            "--conf",
            "spark.executor.cores=1",
            "--conf",
            "spark.executor.memory=718m",
            "--conf",
            "spark.executor.memoryOverhead=512m",
            "--conf",
            f"spark.kubernetes.executor.secretKeyRef.KEY1={expected_app_id}:KEY1",
            "--conf",
            f"spark.kubernetes.executor.secretKeyRef.KEY2={expected_app_id}:KEY2",
            "--conf",
            f"spark.ui.proxyBase=/webserver/ui/test-namespace/{expected_app_id}",
            "--conf",
            "spark.ui.proxyRedirectUri=/",
            "--conf",
            "spark.dynamicAllocation.enabled=true",
            "--conf",
            "spark.dynamicAllocation.shuffleTracking.enabled=true",
            "--conf",
            "spark.dynamicAllocation.minExecutors=2",
            "--conf",
            "spark.dynamicAllocation.maxExecutors=5",
            "--conf",
            "spark.dynamicAllocation.initialExecutors=5",
            "--conf",
            "spark.dynamicAllocation.executorAllocationRatio=0.5",
            "--conf",
            "spark.dynamicAllocation.schedulerBacklogTimeout=10s",
            "--conf",
            "spark.dynamicAllocation.sustainedSchedulerBacklogTimeout=20s",
            "--conf",
            "spark.conf1.key=spark.conf1.value",
            "--conf",
            "spark.conf2.key=spark.conf2.value",
            "/path/to/app.py",
            "arg1",
            "arg2",
        ]
        assert created_pod.spec.containers[0].env_from[0].secret_ref.name == expected_app_id
        assert created_pod.spec.containers[0].env_from[1].secret_ref.name == "SECRET1"
        assert created_pod.spec.containers[0].env_from[2].secret_ref.name == "SECRET2"

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_secret")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @freeze_time(FAKE_TIME)
    def test_submit_app_with_secrets(
        self,
        mock_create_namespaced_service,
        mock_create_namespaced_pod,
        mock_create_namespaced_secret,
        mock_create_client,
    ):
        spark_client = SparkOnK8S()
        spark_client.submit_app(
            image="pyspark-job",
            app_path="local:///opt/spark/work-dir/job.py",
            namespace="spark",
            service_account="spark",
            app_name="pyspark-job-example",
            app_arguments=["100000"],
            app_waiter="no_wait",
            image_pull_policy="Never",
            ui_reverse_proxy=True,
            driver_resources=PodResources(cpu=1, memory=2048, memory_overhead=1024),
            executor_instances=ExecutorInstances(min=2, max=5, initial=5),
            secret_values={
                "KEY1": "VALUE1",
                "KEY2": "VALUE2",
            },
            driver_env_vars_from_secrets=["secret1", "secret2"],
        )

        expected_app_name = "pyspark-job-example"
        expected_app_id = f"{expected_app_name}-20240114121231"

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        created_secret = mock_create_namespaced_secret.call_args[1]["body"]

        assert created_pod.metadata.labels["spark-app-name"] == expected_app_name
        assert created_pod.metadata.labels["spark-app-id"] == expected_app_id

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        assert created_pod.spec.containers[0].env_from[0].secret_ref.name == expected_app_id
        assert created_pod.spec.containers[0].env_from[1].secret_ref.name == "secret1"
        assert created_pod.spec.containers[0].env_from[2].secret_ref.name == "secret2"
        # ensure that the provided secrets are added to the pod without trying to create them
        mock_create_namespaced_secret.assert_called_once()
        executors_secrets = [
            {
                "env_var": conf.split("=")[0].split(".")[-1],
                "secret_name": conf.split("=")[1].split(":")[0],
                "key": conf.split("=")[1].split(":")[-1],
            }
            for conf in created_pod.spec.containers[0].args
            if conf.startswith("spark.kubernetes.executor.secretKeyRef.")
        ]
        assert executors_secrets == [
            {
                "env_var": "KEY1",
                "secret_name": expected_app_id,
                "key": "KEY1",
            },
            {
                "env_var": "KEY2",
                "secret_name": expected_app_id,
                "key": "KEY2",
            },
        ]

        assert created_secret.metadata.name == expected_app_id
        assert created_secret.metadata.labels["spark-app-name"] == expected_app_name
        assert created_secret.metadata.labels["spark-app-id"] == expected_app_id
        assert created_secret.string_data["KEY1"] == "VALUE1"
        assert created_secret.string_data["KEY2"] == "VALUE2"

    def test_executor_configmap_volume_is_rejected(self):
        with pytest.raises(ValueError, match="Volume settings .* is not supported"):
            SparkOnK8S._executor_volumes_config(
                volumes=[
                    k8s.V1Volume(
                        name="settings",
                        config_map=k8s.V1ConfigMapVolumeSource(name="executor-settings"),
                    )
                ],
                volume_mounts=[k8s.V1VolumeMount(name="settings", mount_path="/etc/settings")],
            )

    def test__executor_volumes_config(self):
        spark_client = SparkOnK8S()
        executor_volumes_config = spark_client._executor_volumes_config(
            volumes=[
                k8s.V1Volume(
                    name="volume1",
                    host_path=k8s.V1HostPathVolumeSource(path="/mnt/volume1"),
                ),
                k8s.V1Volume(
                    name="volume2",
                    empty_dir=k8s.V1EmptyDirVolumeSource(medium="Memory", size_limit="1Gi"),
                ),
                k8s.V1Volume(
                    name="volume3",
                    secret=k8s.V1SecretVolumeSource(
                        secret_name="secret1", items=[k8s.V1KeyToPath(key="key1", path="path1")]
                    ),
                ),
                k8s.V1Volume(
                    name="volume4",
                    config_map=k8s.V1ConfigMapVolumeSource(
                        name="configmap1", items=[k8s.V1KeyToPath(key="key1", path="path1")]
                    ),
                ),
                k8s.V1Volume(
                    name="volume5",
                    projected=k8s.V1ProjectedVolumeSource(
                        sources=[
                            k8s.V1VolumeProjection(
                                secret=k8s.V1SecretProjection(
                                    items=[k8s.V1KeyToPath(key="key1", path="path1")]
                                )
                            ),
                            k8s.V1VolumeProjection(
                                config_map=k8s.V1ConfigMapProjection(
                                    items=[k8s.V1KeyToPath(key="key1", path="path1")]
                                )
                            ),
                        ]
                    ),
                ),
                k8s.V1Volume(
                    name="volume6",
                    nfs=k8s.V1NFSVolumeSource(server="nfs-server", path="/mnt/volume6", read_only=True),
                ),
                k8s.V1Volume(
                    name="volume7",
                    persistent_volume_claim=k8s.V1PersistentVolumeClaimVolumeSource(
                        claim_name="pvc1", read_only=True
                    ),
                ),
                k8s.V1Volume(
                    name="not-used-volume",
                    persistent_volume_claim=k8s.V1PersistentVolumeClaimVolumeSource(
                        claim_name="pvc2", read_only=True
                    ),
                ),
            ],
            volume_mounts=[
                k8s.V1VolumeMount(name="volume1", mount_path="/mnt/volume1"),
                k8s.V1VolumeMount(name="volume2", mount_path="/mnt/volume2", sub_path="sub-path"),
                k8s.V1VolumeMount(name="volume6", mount_path="/mnt/volume3"),
                k8s.V1VolumeMount(name="volume7", mount_path="/mnt/volume4", read_only=True),
            ],
        )
        assert executor_volumes_config == {
            # volumes config
            "spark.kubernetes.executor.volumes.hostPath.volume1.options.path": "/mnt/volume1",
            "spark.kubernetes.executor.volumes.emptyDir.volume2.options.medium": "Memory",
            "spark.kubernetes.executor.volumes.emptyDir.volume2.options.sizeLimit": "1Gi",
            "spark.kubernetes.executor.volumes.nfs.volume6.options.path": "/mnt/volume6",
            "spark.kubernetes.executor.volumes.nfs.volume6.options.server": "nfs-server",
            "spark.kubernetes.executor.volumes.persistentVolumeClaim.volume7.options.claimName": "pvc1",
            # volume mounts config
            "spark.kubernetes.executor.volumes.hostPath.volume1.mount.path": "/mnt/volume1",
            "spark.kubernetes.executor.volumes.emptyDir.volume2.mount.path": "/mnt/volume2",
            "spark.kubernetes.executor.volumes.emptyDir.volume2.mount.subPath": "sub-path",
            "spark.kubernetes.executor.volumes.nfs.volume6.mount.path": "/mnt/volume3",
            "spark.kubernetes.executor.volumes.nfs.volume6.mount.readOnly": True,
            "spark.kubernetes.executor.volumes.persistentVolumeClaim.volume7.mount.path": "/mnt/volume4",
            "spark.kubernetes.executor.volumes.persistentVolumeClaim.volume7.mount.readOnly": True,
        }

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @freeze_time(FAKE_TIME)
    def test_submit_app_with_volumes(
        self,
        mock_create_namespaced_service,
        mock_create_namespaced_pod,
        mock_create_client,
    ):
        volumes = [
            k8s.V1Volume(
                name="volume1",
                host_path=k8s.V1HostPathVolumeSource(path="/mnt/volume1"),
            ),
            k8s.V1Volume(
                name="volume2",
                empty_dir=k8s.V1EmptyDirVolumeSource(medium="Memory", size_limit="1Gi"),
            ),
            k8s.V1Volume(
                name="volume3",
                secret=k8s.V1SecretVolumeSource(
                    secret_name="secret1", items=[k8s.V1KeyToPath(key="key1", path="path1")]
                ),
            ),
            k8s.V1Volume(
                name="volume4",
                config_map=k8s.V1ConfigMapVolumeSource(
                    name="configmap1", items=[k8s.V1KeyToPath(key="key1", path="path1")]
                ),
            ),
            k8s.V1Volume(
                name="volume5",
                projected=k8s.V1ProjectedVolumeSource(
                    sources=[
                        k8s.V1VolumeProjection(
                            secret=k8s.V1SecretProjection(items=[k8s.V1KeyToPath(key="key1", path="path1")])
                        ),
                        k8s.V1VolumeProjection(
                            config_map=k8s.V1ConfigMapProjection(
                                items=[k8s.V1KeyToPath(key="key1", path="path1")]
                            )
                        ),
                    ]
                ),
            ),
            k8s.V1Volume(
                name="volume6",
                nfs=k8s.V1NFSVolumeSource(server="nfs-server", path="/mnt/volume6", read_only=True),
            ),
            k8s.V1Volume(
                name="volume7",
                persistent_volume_claim=k8s.V1PersistentVolumeClaimVolumeSource(
                    claim_name="pvc1", read_only=True
                ),
            ),
            k8s.V1Volume(
                name="not-used-volume",
                persistent_volume_claim=k8s.V1PersistentVolumeClaimVolumeSource(
                    claim_name="pvc2", read_only=True
                ),
            ),
        ]
        driver_volume_mounts = [
            k8s.V1VolumeMount(name="volume1", mount_path="/mnt/volume1"),
            k8s.V1VolumeMount(name="volume2", mount_path="/mnt/volume2", sub_path="sub-path"),
            k8s.V1VolumeMount(name="volume3", mount_path="/mnt/volume3"),
            k8s.V1VolumeMount(name="volume4", mount_path="/mnt/volume4"),
            k8s.V1VolumeMount(name="volume5", mount_path="/mnt/volume5"),
            k8s.V1VolumeMount(name="volume6", mount_path="/mnt/volume6"),
            k8s.V1VolumeMount(name="volume7", mount_path="/mnt/volume7", read_only=True),
        ]
        executor_volume_mounts = [
            k8s.V1VolumeMount(name="volume1", mount_path="/mnt/volume1"),
            k8s.V1VolumeMount(name="volume2", mount_path="/mnt/volume2", sub_path="sub-path"),
            k8s.V1VolumeMount(name="volume6", mount_path="/mnt/volume3"),
            k8s.V1VolumeMount(name="volume7", mount_path="/mnt/volume4", read_only=True),
        ]
        spark_client = SparkOnK8S()
        spark_client.submit_app(
            image="pyspark-job",
            app_path="local:///opt/spark/work-dir/job.py",
            namespace="spark",
            service_account="spark",
            app_name="pyspark-job-example",
            app_arguments=["100000"],
            app_waiter="no_wait",
            image_pull_policy="Never",
            ui_reverse_proxy=True,
            driver_resources=PodResources(cpu=1, memory=2048, memory_overhead=1024),
            executor_instances=ExecutorInstances(min=2, max=5, initial=5),
            volumes=volumes,
            driver_volume_mounts=driver_volume_mounts,
            executor_volume_mounts=executor_volume_mounts,
        )

        expected_app_name = "pyspark-job-example"
        expected_app_id = f"{expected_app_name}-20240114121231"

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]

        assert created_pod.metadata.labels["spark-app-name"] == expected_app_name
        assert created_pod.metadata.labels["spark-app-id"] == expected_app_id

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        assert created_pod.spec.volumes == volumes
        assert created_pod.spec.containers[0].volume_mounts == driver_volume_mounts

        arguments = created_pod.spec.containers[0].args
        volumes_args = {
            conf.split("=")[0]: conf.split("=")[1]
            for conf in arguments
            if conf.startswith("spark.kubernetes.executor.volumes.")
        }

        assert volumes_args == {
            "spark.kubernetes.executor.volumes.hostPath.volume1.options.path": "/mnt/volume1",
            "spark.kubernetes.executor.volumes.emptyDir.volume2.options.medium": "Memory",
            "spark.kubernetes.executor.volumes.emptyDir.volume2.options.sizeLimit": "1Gi",
            "spark.kubernetes.executor.volumes.nfs.volume6.options.path": "/mnt/volume6",
            "spark.kubernetes.executor.volumes.nfs.volume6.options.server": "nfs-server",
            "spark.kubernetes.executor.volumes.persistentVolumeClaim.volume7.options.claimName": "pvc1",
            "spark.kubernetes.executor.volumes.hostPath.volume1.mount.path": "/mnt/volume1",
            "spark.kubernetes.executor.volumes.emptyDir.volume2.mount.path": "/mnt/volume2",
            "spark.kubernetes.executor.volumes.emptyDir.volume2.mount.subPath": "sub-path",
            "spark.kubernetes.executor.volumes.nfs.volume6.mount.path": "/mnt/volume3",
            "spark.kubernetes.executor.volumes.nfs.volume6.mount.readOnly": "true",
            "spark.kubernetes.executor.volumes.persistentVolumeClaim.volume7.mount.path": "/mnt/volume4",
            "spark.kubernetes.executor.volumes.persistentVolumeClaim.volume7.mount.readOnly": "true",
        }

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @freeze_time(FAKE_TIME)
    def test_submit_app_with_node_selectors(
        self, mock_create_namespaced_service, mock_create_namespaced_pod, mock_create_client
    ):
        """Test the method submit_app"""

        spark_client = SparkOnK8S()
        spark_client.submit_app(
            image="pyspark-job",
            app_path="local:///opt/spark/work-dir/job.py",
            namespace="spark",
            service_account="spark",
            app_name="pyspark-job-example",
            app_arguments=["100000"],
            app_waiter="no_wait",
            image_pull_policy="Never",
            ui_reverse_proxy=True,
            driver_resources=PodResources(cpu=1, memory=2048, memory_overhead=1024),
            executor_instances=ExecutorInstances(min=2, max=5, initial=5),
            driver_node_selector={"component": "spark", "role": "driver"},
            executor_node_selector={"component": "spark", "role": "executor"},
        )

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        assert created_pod.spec.node_selector == {"component": "spark", "role": "driver"}
        arguments = created_pod.spec.containers[0].args
        node_selector_config = {
            conf.split("=")[0]: conf.split("=")[1]
            for conf in arguments
            if conf.startswith("spark.kubernetes.executor.node.selector.")
        }
        assert node_selector_config == {
            "spark.kubernetes.executor.node.selector.component": "spark",
            "spark.kubernetes.executor.node.selector.role": "executor",
        }

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @freeze_time(FAKE_TIME)
    def test_submit_app_with_labels_and_annotations(
        self, mock_create_namespaced_service, mock_create_namespaced_pod, mock_create_client
    ):
        """Test the method submit_app"""

        spark_client = SparkOnK8S()
        spark_client.submit_app(
            image="pyspark-job",
            app_path="local:///opt/spark/work-dir/job.py",
            namespace="spark",
            service_account="spark",
            app_name="pyspark-job-example",
            app_arguments=["100000"],
            app_waiter="no_wait",
            image_pull_policy="Never",
            ui_reverse_proxy=True,
            driver_resources=PodResources(cpu=1, memory=2048, memory_overhead=1024),
            executor_instances=ExecutorInstances(min=2, max=5, initial=5),
            driver_labels={"label1": "value1", "label2": "value2"},
            executor_labels={"label3": "value3", "label4": "value4"},
            driver_annotations={"annotation1": "value1", "annotation2": "value2"},
            executor_annotations={"annotation3": "value3", "annotation4": "value4"},
        )

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        assert created_pod.metadata.labels == {
            # default labels
            "spark-app-name": "pyspark-job-example",
            "spark-app-id": "pyspark-job-example-20240114121231",
            "spark-role": "driver",
            # ui reverse proxy label
            "spark-ui-proxy": "true",
            # custom labels
            "label1": "value1",
            "label2": "value2",
        }
        assert created_pod.metadata.annotations == {
            "annotation1": "value1",
            "annotation2": "value2",
        }
        arguments = created_pod.spec.containers[0].args
        labels_config = {
            conf.split("=")[0]: conf.split("=")[1]
            for conf in arguments
            if conf.startswith("spark.kubernetes.executor.label.")
        }
        annotations_config = {
            conf.split("=")[0]: conf.split("=")[1]
            for conf in arguments
            if conf.startswith("spark.kubernetes.executor.annotation.")
        }
        assert labels_config == {
            "spark.kubernetes.executor.label.label3": "value3",
            "spark.kubernetes.executor.label.label4": "value4",
        }
        assert annotations_config == {
            "spark.kubernetes.executor.annotation.annotation3": "value3",
            "spark.kubernetes.executor.annotation.annotation4": "value4",
        }

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @freeze_time(FAKE_TIME)
    def test_submit_app_with_tolerations(
        self, mock_create_namespaced_service, mock_create_namespaced_pod, mock_create_client
    ):
        """Test the method submit_app"""

        spark_client = SparkOnK8S()
        spark_client.submit_app(
            image="pyspark-job",
            app_path="local:///opt/spark/work-dir/job.py",
            namespace="spark",
            service_account="spark",
            app_name="pyspark-job-example",
            app_arguments=["100000"],
            app_waiter="no_wait",
            image_pull_policy="Never",
            ui_reverse_proxy=True,
            driver_resources=PodResources(cpu=1, memory=2048, memory_overhead=1024),
            executor_instances=ExecutorInstances(min=2, max=5, initial=5),
            driver_tolerations=[
                k8s.V1Toleration(
                    key="key1",
                    operator="Equal",
                    value="value1",
                    effect="NoSchedule",
                ),
                k8s.V1Toleration(
                    key="key2",
                    operator="Exists",
                    effect="NoExecute",
                ),
            ],
        )

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        assert created_pod.spec.tolerations == [
            k8s.V1Toleration(
                key="key1",
                operator="Equal",
                value="value1",
                effect="NoSchedule",
            ),
            k8s.V1Toleration(
                key="key2",
                operator="Exists",
                effect="NoExecute",
            ),
        ]

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @freeze_time(FAKE_TIME)
    def test_submit_app_with_executor_pod_template_path(
        self, mock_create_namespaced_service, mock_create_namespaced_pod, mock_create_client
    ):
        """Test the method submit_app"""

        spark_client = SparkOnK8S()
        spark_client.submit_app(
            image="pyspark-job",
            app_path="local:///opt/spark/work-dir/job.py",
            namespace="spark",
            service_account="spark",
            app_name="pyspark-job-example",
            app_arguments=["100000"],
            app_waiter="no_wait",
            image_pull_policy="Never",
            ui_reverse_proxy=True,
            driver_resources=PodResources(cpu=1, memory=2048, memory_overhead=1024),
            executor_instances=ExecutorInstances(min=2, max=5, initial=5),
            executor_pod_template_path="s3a://bucket/executor.yml",
        )

        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        arguments = created_pod.spec.containers[0].args
        executor_config = {
            conf.split("=")[0]: conf.split("=")[1]
            for conf in arguments
            if conf.startswith("spark.kubernetes.executor")
        }
        assert executor_config.get("spark.kubernetes.executor.podTemplateFile") == "s3a://bucket/executor.yml"

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_config_map")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.patch_namespaced_config_map")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @freeze_time(FAKE_TIME)
    def test_submit_app_with_executor_template_string(
        self,
        mock_create_namespaced_service,
        mock_patch_namespaced_config_map,
        mock_create_namespaced_config_map,
        mock_create_namespaced_pod,
        mock_create_client,
    ):
        """Test the method submit_app with executor template as string content"""

        template_content = """
apiVersion: v1
kind: Pod
spec:
  containers:
  - name: executor
    resources:
      requests:
        memory: "2Gi"
"""

        spark_client = SparkOnK8S()
        spark_client.submit_app(
            image="pyspark-job",
            app_path="local:///opt/spark/work-dir/job.py",
            namespace="spark",
            service_account="spark",
            app_name="pyspark-job-example",
            app_arguments=["100000"],
            app_waiter="no_wait",
            executor_pod_template=template_content,
        )

        # Check that ConfigMap was created
        assert mock_create_namespaced_config_map.called
        created_configmap = mock_create_namespaced_config_map.call_args[1]["body"]
        assert created_configmap.metadata.name == "pyspark-job-example-20240114121231-executor-template"
        assert "executor-template.yaml" in created_configmap.data
        assert template_content.strip() in created_configmap.data["executor-template.yaml"]

        # Check that pod was created with correct Spark configuration
        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        arguments = created_pod.spec.containers[0].args
        executor_config = {
            conf.split("=")[0]: conf.split("=")[1]
            for conf in arguments
            if conf.startswith("spark.kubernetes.executor")
        }
        assert (
            executor_config.get("spark.kubernetes.executor.podTemplateFile")
            == "/opt/spark/executor-template/executor-template.yaml"
        )

        # Check that volume and volume mount were created
        volumes = created_pod.spec.volumes
        volume_names = [v.name for v in volumes]
        assert "pyspark-job-example-20240114121231-executor-template" in volume_names

        driver_volume_mounts = created_pod.spec.containers[0].volume_mounts
        driver_mount_names = [vm.name for vm in driver_volume_mounts] if driver_volume_mounts else []
        assert "pyspark-job-example-20240114121231-executor-template" in driver_mount_names

    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_config_map")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.patch_namespaced_config_map")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    @mock.patch(
        "pathlib.Path.read_text",
        return_value="apiVersion: v1\nkind: Pod\nspec:\n  containers:\n  - name: executor",
    )
    @freeze_time(FAKE_TIME)
    def test_submit_app_with_executor_template_file_path(
        self,
        mock_read_text,
        mock_create_namespaced_service,
        mock_patch_namespaced_config_map,
        mock_create_namespaced_config_map,
        mock_create_namespaced_pod,
        mock_create_client,
    ):
        """Test the method submit_app with executor template as local file path"""

        spark_client = SparkOnK8S()
        spark_client.submit_app(
            image="pyspark-job",
            app_path="local:///opt/spark/work-dir/job.py",
            namespace="spark",
            service_account="spark",
            app_name="pyspark-job-example",
            app_arguments=["100000"],
            app_waiter="no_wait",
            executor_pod_template="./executor-template.yaml",
        )

        # Check that ConfigMap was created
        assert mock_create_namespaced_config_map.called
        created_configmap = mock_create_namespaced_config_map.call_args[1]["body"]
        assert created_configmap.metadata.name == "pyspark-job-example-20240114121231-executor-template"
        assert "executor-template.yaml" in created_configmap.data

        # Check that pod was created with correct Spark configuration
        created_pod = mock_create_namespaced_pod.call_args[1]["body"]
        arguments = created_pod.spec.containers[0].args
        executor_config = {
            conf.split("=")[0]: conf.split("=")[1]
            for conf in arguments
            if conf.startswith("spark.kubernetes.executor")
        }
        assert (
            executor_config.get("spark.kubernetes.executor.podTemplateFile")
            == "/opt/spark/executor-template/executor-template.yaml"
        )

    @pytest.mark.parametrize("app_name_length", [31, 41])
    @freeze_time(FAKE_TIME)
    def test_executor_template_names_are_valid_and_distinct(self, app_name_length):
        template_content = "apiVersion: v1\nkind: Pod\nspec:\n  containers:\n  - name: executor"
        generated_names = []

        def create_pod(*, namespace, body):
            body.metadata.uid = f"uid-{body.metadata.name}"
            return body

        with mock.patch("spark_on_k8s.client.k8s.CoreV1Api") as mock_api:
            api = mock_api.return_value
            api.create_namespaced_pod.side_effect = create_pod
            spark_client = SparkOnK8S(k8s_client_manager=MagicMock())
            for final_character in ("a", "b"):
                spark_client.submit_app(
                    image="pyspark-job",
                    app_path="local:///opt/spark/work-dir/job.py",
                    namespace="spark",
                    service_account="spark",
                    app_name="a" * (app_name_length - 1) + final_character,
                    app_waiter="no_wait",
                    executor_pod_template=template_content,
                )
                configmap = api.create_namespaced_config_map.call_args.kwargs["body"]
                pod = api.create_namespaced_pod.call_args.kwargs["body"]
                name = configmap.metadata.name
                assert len(name) <= 63
                assert re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?", name)
                assert len(pod.metadata.name) <= 63
                assert configmap.data == {"executor-template.yaml": template_content}
                assert pod.spec.volumes == [
                    k8s.V1Volume(name=name, config_map=k8s.V1ConfigMapVolumeSource(name=name))
                ]
                assert pod.spec.containers[0].volume_mounts == [
                    k8s.V1VolumeMount(name=name, mount_path="/opt/spark/executor-template")
                ]
                patch = api.patch_namespaced_config_map.call_args.kwargs
                assert (patch["namespace"], patch["name"]) == ("spark", name)
                assert configmap.metadata.owner_references is None
                assert patch["body"].metadata.owner_references == [
                    k8s.V1OwnerReference(
                        api_version="v1", kind="Pod", name=pod.metadata.name, uid=pod.metadata.uid
                    )
                ]
                generated_names.append(name)

        assert len(set(generated_names)) == 2

    def test_process_executor_template_valid_yaml_content(self):
        """Test _process_executor_template with valid YAML content"""
        spark_client = SparkOnK8S()
        yaml_content = "apiVersion: v1\nkind: Pod\nspec:\n  containers:\n  - name: executor"

        result = spark_client._process_executor_template(yaml_content)
        assert result == yaml_content

    def test_process_executor_template_invalid_yaml_content(self):
        """Test _process_executor_template with invalid YAML content"""
        spark_client = SparkOnK8S()
        invalid_yaml = "invalid: yaml: content: ["

        with pytest.raises(ValueError, match="Executor template contains invalid YAML"):
            spark_client._process_executor_template(invalid_yaml)

    @mock.patch(
        "pathlib.Path.read_text",
        return_value="apiVersion: v1\nkind: Pod\nspec:\n  containers:\n  - name: executor",
    )
    def test_process_executor_template_valid_file(self, mock_read_text):
        """Test _process_executor_template with valid file"""
        spark_client = SparkOnK8S()

        result = spark_client._process_executor_template("./template.yaml")
        assert "apiVersion: v1" in result
        mock_read_text.assert_called_once()

    @mock.patch("pathlib.Path.read_text", side_effect=OSError("File not found"))
    def test_process_executor_template_file_not_found_not_k8s_resource(self, mock_read_text):
        """Test _process_executor_template with non-existent file that's not a Kubernetes resource"""
        spark_client = SparkOnK8S()

        # "/nonexistent/file.yaml" is valid YAML (string) but not a Kubernetes Pod resource
        with pytest.raises(ValueError, match="Executor template must be a Kubernetes resource"):
            spark_client._process_executor_template("/nonexistent/file.yaml")

    def test_process_executor_template_not_pod_resource(self):
        """Test _process_executor_template with valid YAML but not a Pod resource"""
        spark_client = SparkOnK8S()

        # Valid YAML but wrong kind
        configmap_yaml = """apiVersion: v1
kind: ConfigMap
metadata:
  name: test"""

        with pytest.raises(ValueError, match="Executor template must be a Kubernetes Pod resource"):
            spark_client._process_executor_template(configmap_yaml)

    @pytest.mark.parametrize(
        "app_waiter",
        [
            pytest.param("log", id="log"),
            pytest.param("wait", id="wait"),
        ],
    )
    @mock.patch("spark_on_k8s.k8s.sync_client.KubernetesClientManager.create_client")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.read_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_pod")
    @mock.patch("kubernetes.client.api.core_v1_api.CoreV1Api.create_namespaced_service")
    def test_submit_app_with_startup_timeout(
        self,
        mock_create_namespaced_service,
        mock_create_namespaced_pod,
        mock_read_namespaced_pod,
        mock_create_client,
        app_waiter,
    ):
        """Test the method submit_app"""
        mock_create_namespaced_pod.return_value.metadata.uid = "pending-uid"
        mock_read_namespaced_pod.return_value = MagicMock(
            **{"status.phase": "Pending", "metadata.uid": "pending-uid"}
        )
        spark_client = SparkOnK8S()
        with pytest.raises(SparkAppStartupTimeoutError, match="App startup timeout"):
            spark_client.submit_app(
                image="pyspark-job",
                app_path="local:///opt/spark/work-dir/job.py",
                namespace="spark",
                service_account="spark",
                app_name="pyspark-job-example",
                app_arguments=["100000"],
                app_waiter=app_waiter,
                image_pull_policy="Never",
                ui_reverse_proxy=True,
                driver_resources=PodResources(cpu=1, memory=2048, memory_overhead=1024),
                executor_instances=ExecutorInstances(min=2, max=5, initial=5),
                executor_pod_template_path="s3a://bucket/executor.yml",
                startup_timeout=5,
            )


def test_default_app_id_suffix_uses_utc(monkeypatch):
    from datetime import UTC, datetime, timedelta, timezone

    from spark_on_k8s import client

    instant = datetime(2026, 10, 25, 1, 30, tzinfo=UTC)

    class Clock:
        @staticmethod
        def now(tz=None):
            # A local clock two hours ahead of UTC, as in Paris during summer time.
            local = instant.astimezone(timezone(timedelta(hours=2))).replace(tzinfo=None)
            return local if tz is None else instant.astimezone(tz)

    monkeypatch.setattr(client, "datetime", Clock)
    assert default_app_id_suffix() == "-20261025013000"


@pytest.mark.parametrize("dry_run", [False, True])
@pytest.mark.parametrize("waiter", ["logs", "Wait", "", None, []])
def test_invalid_app_waiter_is_rejected_before_submission(waiter, dry_run):
    clients = mock.MagicMock()
    spark = SparkOnK8S(k8s_client_manager=clients)

    with pytest.raises(ValueError, match="app_waiter must be one of"):
        spark.submit_app(
            image="spark:test",
            app_path="local:///app.py",
            app_waiter=waiter,
            dry_run=dry_run,
        )

    clients.client.assert_not_called()
    assert spark.last_submitted_run is None


def test_invalid_default_app_waiter_does_not_override_an_explicit_choice(monkeypatch):
    monkeypatch.setattr(client_module.Configuration, "SPARK_ON_K8S_APP_WAITER", "logs")
    clients = mock.MagicMock()
    spark = SparkOnK8S(k8s_client_manager=clients)
    options = {"image": "spark:test", "app_path": "local:///app.py"}

    with pytest.raises(ValueError, match="app_waiter must be one of"):
        spark.submit_run(**options)

    clients.client.assert_not_called()
    assert spark.plan_app(**options, app_waiter=client_module.SparkAppWait.NO_WAIT).driver_pod
