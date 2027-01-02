"""Spark macro and materialization inheritance with an explicit SQL-only scope."""

from __future__ import annotations

from dataclasses import replace

from dbt.adapters.base import available
from dbt.adapters.contracts.relation import RelationType
from dbt.adapters.spark import SparkAdapter
from dbt.adapters.spark_on_k8s.__version__ import version
from dbt.adapters.spark_on_k8s.connections import SparkOnK8SConnectionManager
from dbt.adapters.spark_on_k8s.sql_retry import GatewayRead
from dbt_common.exceptions import DbtRuntimeError


def _relation_metadata(information: str | None) -> tuple[RelationType, str | None]:
    """Read the fields from SHOW TABLE EXTENDED or dbt-spark's DESCRIBE fallback."""
    provider = None
    table_seen = False
    for line in (information or "").splitlines():
        key, _, value = line.partition(": ")
        value = value.strip()
        if key == "Type" and not table_seen:
            if value == "VIEW":
                # The view SQL can itself contain a Provider line.
                return RelationType.View, None
            table_seen = value in {"MANAGED", "EXTERNAL"}
        elif key == "Provider":
            # DESCRIBE can list a column named Provider before the metadata.
            # Prefer the actual provider after Type when present.
            provider = value
            if table_seen:
                break
        elif key == "Comment" and table_seen:
            # Later lines can be part of a multiline table comment.
            break
    return RelationType.Table, provider


class SparkOnK8SAdapter(SparkAdapter):
    ConnectionManager = SparkOnK8SConnectionManager

    @available
    def gateway_read(self, kind: str) -> list[tuple]:
        """Run one fixed metadata command on the current dbt gateway connection."""
        if type(kind) is not str or kind.upper() not in GatewayRead.__members__:
            raise DbtRuntimeError("gateway_read expects catalogs, databases, tables or views")
        command = GatewayRead[kind.upper()]
        conn = self.connections.get_thread_connection()
        if conn.credentials.gateway is None or conn.credentials.method not in ("connect", "adbc"):
            raise DbtRuntimeError("gateway_read requires a Spark Connect or ADBC gateway profile")
        # Pass the enum directly so ordinary SQL and SQL comments cannot opt into resubmission.
        with self.connections.exception_handler(command.value):
            cursor = conn.handle.cursor()
            cursor.execute(command)
            return cursor.fetchall()

    def list_relations_without_caching(self, schema_relation):
        relations = []
        for relation in super().list_relations_without_caching(schema_relation):
            kind, provider = _relation_metadata(relation.information)
            relations.append(
                replace(
                    relation,
                    type=kind,
                    is_delta=provider == "delta",
                    is_hudi=provider == "hudi",
                    is_iceberg=provider == "iceberg",
                )
            )
        return relations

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

    def parse_columns_from_information(self, relation):
        # dbt-spark flattens DESCRIBE rows into "name: type" lines. A column
        # named Statistics then looks like table stats. Without a SHOW schema,
        # let _get_columns_for_catalog request the structured DESCRIBE rows.
        information = getattr(relation, "information", None)
        if not information or not self.INFORMATION_COLUMNS_REGEX.search(information):
            return []
        return super().parse_columns_from_information(relation)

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
