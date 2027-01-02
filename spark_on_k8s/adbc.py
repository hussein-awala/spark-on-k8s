"""Optional Arrow streams over the native Spark Connect driver."""

from __future__ import annotations

import re
import time
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from typing import TYPE_CHECKING

from spark_on_k8s.connect import _transient_adbc

if TYPE_CHECKING:
    from spark_on_k8s.connect import ConnectProfile


@dataclass(frozen=True, slots=True)
class TableRead:
    """A projection of a trusted, side-effect-free relation. No expressions or SQL fragments."""

    table: str
    columns: tuple[str, ...] = ()
    limit: int | None = None

    def _sql(self) -> str:
        # Only generated statements are eligible for retry after dispatch. No SQL parser
        # can infer a view's purity or prevent a connector from having side effects.
        if type(self.table) is not str or type(self.columns) is not tuple:
            raise ValueError("Provide a table name and a tuple of column names")
        parts = self.table.split(".")
        for name in (*parts, *self.columns):
            if type(name) is not str or not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", name):
                raise ValueError("Table and column names must be simple identifiers")
        if self.limit is not None and (type(self.limit) is not int or not 0 <= self.limit < 2**31):
            raise ValueError("limit must be a non-negative 32-bit integer")
        select = ", ".join(f"`{name}`" for name in self.columns) or "*"
        table = ".".join(f"`{part}`" for part in parts)
        limit = "" if self.limit is None else f" LIMIT {self.limit}"
        return f"SELECT {select} FROM {table}{limit}"


def _validate(statement: TableRead | str, retries: int) -> str:
    if type(retries) is not int or not 0 <= retries <= 3:
        raise ValueError("retries must be an integer from 0 to 3")
    if type(statement) is TableRead:
        return statement._sql()
    if type(statement) is str and statement.strip():
        return statement
    raise ValueError("Expected a TableRead or nonempty SQL string")


@contextmanager
def stream(
    profile: ConnectProfile,
    statement: TableRead | str,
    *,
    retries: int = 0,
    expected_app_id: str | None = None,
):
    """Yield an Arrow RecordBatchReader on a new, independent connection.

    With retries enabled, transient failures before dispatch can be retried for any SQL.
    After dispatch only TableRead is eligible, and only before exposing the reader.
    Never retry a consumer error or a partially delivered stream.
    """
    sql = _validate(statement, retries)
    for attempt in range(retries + 1):
        dispatched = False
        with ExitStack() as resources:
            try:
                connection = resources.enter_context(profile.adbc(expected_app_id=expected_app_id))
                cursor = resources.enter_context(connection.cursor())
                dispatched = True
                cursor.execute(sql)
                reader = resources.enter_context(cursor.fetch_record_batch())
            except Exception as error:
                if (
                    attempt == retries
                    or (dispatched and type(statement) is not TableRead)
                    or not _transient_adbc(error)
                ):
                    raise
            else:
                yield reader
                return
        time.sleep(0.1 * 2**attempt)
