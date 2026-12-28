"""Several results in one dataset, so that they are published together or not at all.

Each result starts with a header row, which also records a result without rows.
"""

from collections.abc import Iterator

from ...errors import RuntimeFailure
from ...ports import Row

_KEYS = {"result", "columns", "values"}


def header_row(result: str, columns: list[str]) -> Row:
    return {"result": result, "columns": columns, "values": None}


def value_row(result: str, values: Row) -> Row:
    return {"result": result, "columns": None, "values": values}


def is_header(row: Row) -> bool:
    return row["columns"] is not None


def select_result(rows: Iterator[Row], result: str) -> Iterator[Row]:
    """Yield the rows of one result. Read to the end, so that the checksum is verified."""
    found = False
    for row in rows:
        if row.keys() != _KEYS:
            raise RuntimeFailure("invalid_dataset")
        if row["result"] != result:
            continue
        found = True
        if is_header(row):
            continue
        values = row["values"]
        if not isinstance(values, dict):
            raise RuntimeFailure("invalid_dataset")
        yield values
    if not found:
        raise RuntimeFailure("unknown_result")
