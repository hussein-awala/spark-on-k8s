"""Reuse Spark SQL behavior while keeping compute ownership invocation-scoped."""

from __future__ import annotations

from copy import deepcopy
from threading import Event

from dbt.adapters.contracts.connection import ConnectionState
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.spark.connections import SparkConnectionManager
from dbt.adapters.spark_on_k8s.adbc_cursor import AdbcConnectionWrapper
from dbt.adapters.spark_on_k8s.connect_cursor import ConnectConnectionWrapper, result_limit
from dbt.adapters.spark_on_k8s.thrift_connection import (
    ManagedPyhiveConnectionWrapper as ManagedPyhiveConnectionWrapper,
    open_thrift_connection,
)
from dbt_common.exceptions import DbtRuntimeError
from spark_on_k8s_dbt.lifecycle import get_invocation_owner

logger = AdapterLogger("Spark")


class SparkOnK8SConnectionManager(SparkConnectionManager):
    TYPE = "spark_on_k8s"

    def __init__(self, profile, mp_context):
        super().__init__(profile, mp_context)
        self.owner = get_invocation_owner()
        # One cancellation flag per open still in progress, guarded by self.lock.
        self._opening = set()
        if self.owner is None:
            raise DbtRuntimeError(
                "This experimental adapter requires invocation ownership. "
                "Run spark-on-k8s-dbt run -- <dbt command>, for example: "
                "spark-on-k8s-dbt run -- build"
            )

    def execute(self, sql, auto_begin=False, fetch=False, limit=None):
        if self.profile.credentials.method == "thrift":
            return super().execute(sql, auto_begin=auto_begin, fetch=fetch, limit=limit)
        # dbt only passes SQL and bindings to the cursor. Drain every batch for
        # late failures, but retain only rows that dbt will ask for (0 means all).
        token = result_limit.set((limit or None) if fetch else 0)
        try:
            return super().execute(sql, auto_begin=auto_begin, fetch=fetch, limit=limit)
        finally:
            result_limit.reset(token)

    def open(self, connection):
        if connection.state == ConnectionState.OPEN:
            return connection
        credentials = connection.credentials
        pending = Event()
        handle = None
        with self.lock:
            self._opening.add(pending)
        try:
            self._ensure_not_cancelled(pending)
            if credentials.gateway is not None:
                endpoint = self.owner.ensure_gateway(credentials.method, credentials.gateway)
            else:
                endpoint = self.owner.ensure_endpoint(credentials.method, credentials.compute)
            self._ensure_not_cancelled(pending)
            if credentials.method == "thrift":
                # dbt initially shares profile.credentials across worker threads.
                # Clone before writing the invocation's private endpoint.
                connection.credentials = deepcopy(credentials)
                connection.credentials.host = endpoint.host
                connection.credentials.port = endpoint.port
                handle = open_thrift_connection(connection.credentials)
            else:
                if endpoint.connect_profile is None:
                    raise DbtRuntimeError("The invocation did not provide a Spark Connect profile")
                if not endpoint.expected_app_id:
                    raise DbtRuntimeError("The invocation did not provide a Spark application ID")
                wrapper = AdbcConnectionWrapper if credentials.method == "adbc" else ConnectConnectionWrapper
                handle = wrapper(
                    endpoint.connect_profile,
                    credentials.server_side_parameters,
                    expected_app_id=endpoint.expected_app_id,
                    query_timeout=credentials.query_timeout,
                )
            # Publish atomically with cancel_open's scan: it either cancels this
            # OPEN handle, or this open observes the cancellation and discards it.
            with self.lock:
                self._ensure_not_cancelled(pending)
                connection.handle = handle
                connection.state = ConnectionState.OPEN
            return connection
        except BaseException:
            if handle is not None:
                try:
                    handle.close()
                except Exception as error:
                    logger.debug(f"Exception while closing an unpublished connection: {error}")
            # A failed LazyHandle must not resolve again when dbt closes it.
            connection.handle = None
            connection.state = ConnectionState.FAIL
            raise
        finally:
            with self.lock:
                self._opening.discard(pending)

    def _ensure_not_cancelled(self, pending):
        # dbt cancels open connections on --fail-fast and on interrupts. After
        # fail-fast it still opens a connection for on-run-end hooks, so stop only
        # opens already in progress; an interrupt stops every later open.
        if pending.is_set() or self.owner.cancelled:
            raise DbtRuntimeError("The managed dbt invocation was cancelled")

    @classmethod
    def process_results(cls, column_names, rows):
        # dbt builds a dict per row. Reserve every explicit alias before
        # suffixing duplicates so a generated name cannot overwrite a value.
        reserved = set(column_names)
        next_suffix = {}
        for index, name in enumerate(column_names):
            if name not in next_suffix:
                next_suffix[name] = 2
                continue
            suffix = next_suffix[name]
            while f"{name}_{suffix}" in reserved:
                suffix += 1
            column_names[index] = f"{name}_{suffix}"
            reserved.add(column_names[index])
            next_suffix[name] = suffix + 1
        return super().process_results(column_names, rows)

    def cancel_open(self):
        names = []
        this_connection = self.get_if_exists()
        with self.lock:
            for pending in self._opening:
                pending.set()
            for connection in self.thread_connections.values():
                if connection is this_connection:
                    continue
                # Reading an INIT connection's handle would resolve LazyHandle.
                if connection.state == ConnectionState.OPEN and connection.handle is not None:
                    try:
                        self.cancel(connection)
                    except Exception as error:
                        # As dbt-spark does, keep cancelling the others: dbt must still
                        # join its workers and clean up. Compute is deleted at exit.
                        logger.warning(f"Could not cancel connection {connection.name}: {error}")
                if connection.name is not None:
                    names.append(connection.name)
        return names
