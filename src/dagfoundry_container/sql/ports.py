"""Provider-agnostic SQL client protocols."""

from collections.abc import Generator, Mapping
from typing import Protocol

from ..ports import Row


class SqlClient(Protocol):
    """Stream rows from parameterized read-only SQL queries or allowlisted tables."""

    def query(
        self,
        sql: str,
        params: Mapping[str, object] | None = None,
        *,
        batch_size: int = 1000,
    ) -> Generator[Row, None, None]: ...

    def query_table(
        self,
        table_name: str,
        *,
        batch_size: int = 1000,
    ) -> Generator[Row, None, None]: ...
