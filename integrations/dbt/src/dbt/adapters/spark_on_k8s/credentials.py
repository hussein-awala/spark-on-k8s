"""Spark dbt profiles for private compute or an explicit gateway reservation."""

from __future__ import annotations

from dataclasses import dataclass, field
from threading import TIMEOUT_MAX
from typing import Any, Literal

from dbt.adapters.spark.connections import SparkCredentials
from dbt_common.exceptions import DbtRuntimeError


@dataclass
class SparkOnK8SCredentials(SparkCredentials):
    method: Literal["thrift", "connect", "adbc"] = "thrift"
    host: str = "managed"
    port: int = 0
    user: str = "dbt"
    auth: str = "NONE"
    compute: dict[str, Any] = field(default_factory=dict)
    gateway: dict[str, Any] | None = None
    query_retries: int = 0

    @classmethod
    def __pre_deserialize__(cls, data):
        # dbt's generated deserializer applies int() and str() before
        # __post_init__. Do not silently truncate deadlines or retry counts.
        data = super().__pre_deserialize__(data)
        for key in ("query_timeout", "query_retries", "connect_retries", "connect_timeout", "poll_interval"):
            if key in data and isinstance(data[key], (bool, float)):
                raise DbtRuntimeError(f"{key} must be a whole number")
        parameters = data.get("server_side_parameters")
        if isinstance(parameters, dict) and any(
            type(value) not in (str, bool, int, float) for value in parameters.values()
        ):
            raise DbtRuntimeError("server_side_parameters values must be non-null scalars")
        return data

    def __post_init__(self) -> None:
        if self.method not in {"thrift", "connect", "adbc"}:
            raise DbtRuntimeError(
                "spark_on_k8s supports only method: thrift, method: connect or method: adbc"
            )
        if not isinstance(self.schema, str) or not self.schema.strip():
            raise DbtRuntimeError("Specify a non-empty schema in the spark_on_k8s profile")
        if self.gateway is not None:
            from spark_on_k8s_dbt.gateway import GatewayConfig

            if self.compute != {}:
                raise DbtRuntimeError("A gateway profile cannot also supply compute")
            GatewayConfig.parse(self.method, self.gateway)
        elif not isinstance(self.compute, dict) or not self.compute:
            raise DbtRuntimeError("Specify the managed server settings in the profile's compute mapping")
        if self.host != "managed" or self.port != 0:
            raise DbtRuntimeError("Do not set host or port: spark-on-k8s-dbt manages the endpoint")
        if (
            self.auth != "NONE"
            or self.use_ssl
            or any((self.password, self.token, self.kerberos_service_name, self.cluster, self.endpoint))
        ):
            raise DbtRuntimeError("Managed Spark currently supports private endpoints with auth: NONE only")
        if not isinstance(self.server_side_parameters, dict):
            raise DbtRuntimeError("server_side_parameters must be a mapping")
        static_sql = (
            "spark.sql.warehouse",
            "spark.sql.catalog",
            "spark.sql.defaultCatalog",
            "spark.sql.extensions",
            "spark.sql.globalTempDatabase",
            "spark.sql.hive.metastore",
            "spark.sql.hive.thriftServer",
        )
        for key in self.server_side_parameters:
            if (
                not isinstance(key, str)
                or not key.startswith("spark.sql.")
                or key == "spark.sql."
                or any(char.isspace() for char in key)
                or key.startswith(static_sql)
            ):
                raise DbtRuntimeError(
                    "server_side_parameters accepts Spark SQL runtime settings only; "
                    "put catalog, warehouse and server configuration in compute.spark_conf"
                )
        if self.method == "thrift":
            # A negative retry count skips every connection attempt. A negative
            # poll delay can fail only after an asynchronous write was submitted.
            for field_name in ("connect_retries", "connect_timeout", "query_timeout", "poll_interval"):
                value = getattr(self, field_name)
                if field_name == "query_timeout" and value is None:
                    continue
                if type(value) is not int or value < 0:
                    raise DbtRuntimeError(f"{field_name} must be a non-negative integer")
        if type(self.query_retries) is not int or self.query_retries != 0:
            raise DbtRuntimeError("query_retries must be 0: failed statements must not replay writes")
        if self.method != "thrift" and self.query_timeout is not None:
            if type(self.query_timeout) is not int or self.query_timeout <= 0:
                raise DbtRuntimeError("query_timeout must be a positive integer in seconds or omitted")
        if self.query_timeout is not None and self.query_timeout > TIMEOUT_MAX:
            raise DbtRuntimeError("query_timeout exceeds the system timer limit")
        super().__post_init__()

    @property
    def type(self) -> str:
        return "spark_on_k8s"

    def _connection_keys(self) -> tuple[str, ...]:
        # Compute configuration can contain external catalog credentials.
        return "method", "schema", "user"
