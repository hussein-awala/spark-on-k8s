"""Small Flight SQL wire subset, per https://arrow.apache.org/docs/format/FlightSql.html."""

from __future__ import annotations

import pyarrow as pa
import pyarrow.flight as flight
from google.protobuf import any_pb2, descriptor_pb2, descriptor_pool, message_factory
from google.protobuf.message import DecodeError

_NAMESPACE = "arrow.flight.protocol.sql"
_FIELD = descriptor_pb2.FieldDescriptorProto
_MAX_COMMAND = 1 << 20


def _messages():
    # PyArrow includes Flight but no Python FlightSql.proto bindings. Use a
    # private descriptor pool and preserve presence even for empty transaction IDs.
    file = descriptor_pb2.FileDescriptorProto(name="flight_subset.proto", package=_NAMESPACE, syntax="proto2")
    for name in ("CommandStatementQuery", "CommandStatementUpdate"):
        statement = file.message_type.add(name=name)
        statement.field.add(name="query", number=1, type=_FIELD.TYPE_STRING)
        statement.field.add(name="transaction_id", number=2, type=_FIELD.TYPE_BYTES)
    file.message_type.add(name="CommandGetCatalogs")
    schemas = file.message_type.add(name="CommandGetDbSchemas")
    tables = file.message_type.add(name="CommandGetTables")
    for request in (schemas, tables):
        request.field.add(name="catalog", number=1, type=_FIELD.TYPE_STRING)
        request.field.add(name="db_schema_filter_pattern", number=2, type=_FIELD.TYPE_STRING)
    tables.field.add(name="table_name_filter_pattern", number=3, type=_FIELD.TYPE_STRING)
    tables.field.add(name="table_types", number=4, type=_FIELD.TYPE_STRING, label=_FIELD.LABEL_REPEATED)
    tables.field.add(name="include_schema", number=5, type=_FIELD.TYPE_BOOL)
    file.message_type.add(name="CommandGetTableTypes")
    info = file.message_type.add(name="CommandGetSqlInfo")
    info.field.add(
        name="info", number=1, type=_FIELD.TYPE_UINT32, label=_FIELD.LABEL_REPEATED
    ).options.packed = True
    ticket = file.message_type.add(name="TicketStatementQuery")
    ticket.field.add(name="statement_handle", number=1, type=_FIELD.TYPE_BYTES)
    update = file.message_type.add(name="DoPutUpdateResult")
    update.field.add(name="record_count", number=1, type=_FIELD.TYPE_INT64)
    types = descriptor_pool.DescriptorPool().Add(file).message_types_by_name
    return {key: message_factory.GetMessageClass(value) for key, value in types.items()}


MESSAGES = _messages()
CATALOGS = pa.schema([pa.field("catalog_name", pa.string(), nullable=False)])
BROWSE = {
    "CommandGetCatalogs": CATALOGS,
    "CommandGetDbSchemas": pa.schema(
        [pa.field("catalog_name", pa.string()), pa.field("db_schema_name", pa.string(), nullable=False)]
    ),
    "CommandGetTables": pa.schema(
        [
            pa.field("catalog_name", pa.string()),
            pa.field("db_schema_name", pa.string()),
            pa.field("table_name", pa.string(), nullable=False),
            pa.field("table_type", pa.string(), nullable=False),
        ]
    ),
}
_TABLE_TYPES = pa.schema([pa.field("table_type", pa.string(), nullable=False)])


def parse(descriptor):
    if descriptor.descriptor_type != flight.DescriptorType.CMD or len(descriptor.command) > _MAX_COMMAND:
        raise pa.ArrowInvalid("Expected a Flight SQL command of at most 1 MiB.")
    try:
        envelope = any_pb2.Any.FromString(descriptor.command)
        name = envelope.TypeName().removeprefix(_NAMESPACE + ".")
        if not name.startswith("Command") or name not in MESSAGES:
            raise NotImplementedError("Unsupported Flight SQL command.")
        message = MESSAGES[name]()
        if not envelope.Unpack(message):
            raise pa.ArrowInvalid("Invalid command namespace.")
    except (DecodeError, UnicodeDecodeError):
        raise pa.ArrowInvalid("Malformed Flight SQL command.") from None
    if name.startswith("CommandStatement"):
        if message.HasField("transaction_id"):
            raise NotImplementedError("Only autocommit is supported.")
        if not isinstance(message.query, str) or not message.query.strip():
            raise pa.ArrowInvalid("Expected SQL text.")
    if name in ("CommandGetDbSchemas", "CommandGetTables"):
        filters = [message.catalog, message.db_schema_filter_pattern]
        if name == "CommandGetTables":
            if message.include_schema:
                raise NotImplementedError("Table column schemas are unsupported.")
            if len(message.table_types) > 16:
                raise pa.ArrowInvalid("Too many table types.")
            filters.extend([message.table_name_filter_pattern, *message.table_types])
        if any(not isinstance(value, str) or len(value) > 256 for value in filters):
            raise pa.ArrowInvalid("Invalid metadata filter.")
    return name, message


def pack(message):
    envelope = any_pb2.Any()
    envelope.Pack(message)
    return envelope.SerializeToString()


def _sql_info(requested):
    # Flight SQL server information IDs. Value tags follow the standard
    # dense union. 8 = transaction support, 0 = no transactions.
    values = {
        0: (0, "Spark on Kubernetes"),
        1: (0, "4.3.0"),
        2: (0, pa.__version__),
        3: (1, False),
        4: (1, True),
        5: (1, False),
        8: (3, 0),
        9: (1, False),
        10: (1, False),
    }
    names = [
        "string_value",
        "bool_value",
        "bigint_value",
        "int32_bitmask",
        "string_list",
        "int32_to_int32_list_map",
    ]
    types = [
        pa.string(),
        pa.bool_(),
        pa.int64(),
        pa.int32(),
        pa.list_(pa.string()),
        pa.map_(pa.int32(), pa.list_(pa.int32())),
    ]
    keys = sorted(values.keys() & set(requested)) if requested else list(values)
    children = [[] for _ in types]
    tags, offsets = [], []
    for key in keys:
        tag, value = values[key]
        tags.append(tag)
        offsets.append(len(children[tag]))
        children[tag].append(value)
    union = pa.UnionArray.from_dense(
        pa.array(tags, pa.int8()),
        pa.array(offsets, pa.int32()),
        [pa.array(items, kind) for items, kind in zip(children, types, strict=True)],
        field_names=names,
    )
    schema = pa.schema(
        [pa.field("info_name", pa.uint32(), nullable=False), pa.field("value", union.type, nullable=False)]
    )
    return pa.record_batch([pa.array(keys, pa.uint32()), union], schema=schema)


def static_metadata(name, command):
    if name == "CommandGetTableTypes":
        return pa.record_batch([pa.array(["TABLE", "VIEW"])], schema=_TABLE_TYPES)
    if name == "CommandGetSqlInfo":
        return _sql_info(command.info)
    return None
