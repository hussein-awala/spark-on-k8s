"""Spark macro and materialization inheritance with an explicit SQL-only scope."""

from __future__ import annotations

from dataclasses import replace

from dbt.adapters.spark import SparkAdapter
from dbt.adapters.spark_on_k8s.__version__ import version
from dbt.adapters.spark_on_k8s.connections import SparkOnK8SConnectionManager
from dbt_common.exceptions import DbtRuntimeError


class SparkOnK8SAdapter(SparkAdapter):
    ConnectionManager = SparkOnK8SConnectionManager

    @classmethod
    def get_adapter_run_info(cls, config):
        # dbt's default derives a module name from the class name, losing the
        # underscores in our registered type. This runs even with tracking off.
        parent = SparkAdapter.get_adapter_run_info(config)
        return replace(
            parent,
            adapter_name=cls.type(),
            adapter_version=version,
            model_adapter_details={**parent.model_adapter_details, "adapter_type": cls.type()},
        )

    def _get_one_catalog(self, information_schema, schemas, used_schemas):
        import agate
        from dbt_common.clients.agate_helper import build_type_tester
        from dbt_common.exceptions import CompilationError

        if len(schemas) != 1:
            raise CompilationError(f"Expected only one schema in spark _get_one_catalog, found {schemas}")
        schema = next(iter(schemas))
        columns = [
            column
            for relation in self.list_relations(information_schema.database, schema)
            for column in self._get_columns_for_catalog(relation)
        ]
        # Spark names such as 001 and null are literal identifiers. Keep dbt's
        # inference for statistics and column indices. Agate warns if we force
        # a field absent from every row, as with missing owners or empty schemas.
        identifiers = ("table_schema", "table_name", "table_owner", "column_name")
        present = [name for name in identifiers if any(name in column for column in columns)]
        types = build_type_tester(present, string_null_values=())
        return agate.Table.from_object(columns, column_types=types)

    def submit_python_job(self, parsed_model: dict, compiled_code: str):
        raise DbtRuntimeError(
            "The experimental spark_on_k8s adapter supports SQL models only; Python models are not supported"
        )

    @property
    def python_submission_helpers(self):
        return {}

    @property
    def default_python_submission_method(self) -> str:
        return "unsupported"
