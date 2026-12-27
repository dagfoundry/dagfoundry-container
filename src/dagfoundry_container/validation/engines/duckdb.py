"""DuckDB validation engine (optional duckdb dependency, loaded lazily)."""

import importlib
import json
from collections.abc import Callable, Iterable, Sequence
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from ...errors import RuntimeFailure
from ...ports import Row
from ..contracts import (
    AcceptedValues,
    Check,
    ColumnTypeCheck,
    LengthCheck,
    NotNull,
    RangeCheck,
    RegexCheck,
    RowCountCheck,
    Unique,
)
from ..ports import ValidationSummary

DuckDBLoader = Callable[[], Any]

_INT_TYPES = frozenset(
    {"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "UBIGINT", "UINTEGER"}
)
_NUM_TYPES = _INT_TYPES | frozenset({"FLOAT", "DOUBLE", "DECIMAL"})


def _load_duckdb() -> Any:
    try:
        return importlib.import_module("duckdb")
    except ImportError as exc:
        raise RuntimeFailure("component_unavailable") from exc


def _quote(col: str) -> str:
    return '"' + col.replace('"', '""') + '"'


def _fail() -> None:
    raise RuntimeFailure("quality_check_failed")


def _stage_jsonl(path: Path, rows: Iterable[Row]) -> int:
    count = 0
    with path.open("wb") as handle:
        for row in rows:
            handle.write(
                (json.dumps(row, allow_nan=False, separators=(",", ":")) + "\n").encode("utf-8")
            )
            count += 1
    return count


def _count(conn: Any, sql: str, params: Sequence[object] = ()) -> int:
    row = conn.execute(sql, list(params)).fetchone()
    return int(row[0]) if row else 0


def _type_matches(duckdb_type: str, expected: str) -> bool:
    base = duckdb_type.upper().split("(")[0]
    if expected == "string":
        return base == "VARCHAR"
    if expected == "integer":
        return base in _INT_TYPES
    if expected == "number":
        return base in _NUM_TYPES
    if expected == "boolean":
        return base == "BOOLEAN"
    return False


def _run_check(conn: Any, col_types: dict[str, str], row_count: int, check: Check) -> None:
    if isinstance(check, RowCountCheck):
        if check.min is not None and row_count < check.min:
            _fail()
        if check.max is not None and row_count > check.max:
            _fail()
        return

    if isinstance(check, NotNull):
        if check.column not in col_types:
            _fail()
        if _count(conn, f"SELECT COUNT(*) FROM _dataset WHERE {_quote(check.column)} IS NULL") > 0:
            _fail()
        return

    if isinstance(check, Unique):
        if any(col not in col_types for col in check.columns):
            return
        quoted = ", ".join(_quote(c) for c in check.columns)
        not_null = " AND ".join(f"{_quote(c)} IS NOT NULL" for c in check.columns)
        sql = (
            f"SELECT COUNT(*) FROM ("
            f"SELECT 1 FROM _dataset WHERE {not_null} GROUP BY {quoted} HAVING COUNT(*) > 1"
            f")"
        )
        if _count(conn, sql) > 0:
            _fail()
        return

    col = check.column
    if col not in col_types:
        if not check.allow_null:
            _fail()
        return

    qcol = _quote(col)
    if (
        not check.allow_null
        and _count(conn, f"SELECT COUNT(*) FROM _dataset WHERE {qcol} IS NULL") > 0
    ):
        _fail()

    if isinstance(check, AcceptedValues):
        placeholders = ", ".join("?" for _ in check.values)
        sql = f"SELECT COUNT(*) FROM _dataset WHERE {qcol} IS NOT NULL AND {qcol} NOT IN ({placeholders})"
        if _count(conn, sql, check.values) > 0:
            _fail()
        return

    if isinstance(check, RangeCheck):
        if not _type_matches(col_types[col], "number"):
            if _count(conn, f"SELECT COUNT(*) FROM _dataset WHERE {qcol} IS NOT NULL") > 0:
                _fail()
            return
        if (
            check.min is not None
            and _count(conn, f"SELECT COUNT(*) FROM _dataset WHERE {qcol} < ?", [check.min]) > 0
        ):
            _fail()
        if (
            check.max is not None
            and _count(conn, f"SELECT COUNT(*) FROM _dataset WHERE {qcol} > ?", [check.max]) > 0
        ):
            _fail()
        return

    if isinstance(check, RegexCheck):
        if not _type_matches(col_types[col], "string"):
            if _count(conn, f"SELECT COUNT(*) FROM _dataset WHERE {qcol} IS NOT NULL") > 0:
                _fail()
            return
        sql = f"SELECT COUNT(*) FROM _dataset WHERE {qcol} IS NOT NULL AND NOT regexp_matches({qcol}, ?)"
        if _count(conn, sql, [check.pattern]) > 0:
            _fail()
        return

    if isinstance(check, LengthCheck):
        if not _type_matches(col_types[col], "string"):
            if _count(conn, f"SELECT COUNT(*) FROM _dataset WHERE {qcol} IS NOT NULL") > 0:
                _fail()
            return
        if (
            check.min is not None
            and _count(conn, f"SELECT COUNT(*) FROM _dataset WHERE length({qcol}) < ?", [check.min])
            > 0
        ):
            _fail()
        if (
            check.max is not None
            and _count(conn, f"SELECT COUNT(*) FROM _dataset WHERE length({qcol}) > ?", [check.max])
            > 0
        ):
            _fail()
        return

    if isinstance(check, ColumnTypeCheck):
        if (
            not _type_matches(col_types[col], check.expected)
            and _count(conn, f"SELECT COUNT(*) FROM _dataset WHERE {qcol} IS NOT NULL") > 0
        ):
            _fail()
        return

    raise RuntimeFailure("invalid_request")


@dataclass(frozen=True)
class DuckDBValidationEngine:
    loader: DuckDBLoader = _load_duckdb

    def validate(self, rows: Iterable[Row], checks: Sequence[Check]) -> ValidationSummary:
        duckdb = self.loader()
        with TemporaryDirectory(prefix="dagfoundry-validate-") as temp:
            staged = Path(temp) / "dataset.jsonl"
            row_count = _stage_jsonl(staged, rows)
            if row_count == 0:
                for check in checks:
                    if isinstance(check, RowCountCheck):
                        _run_check(None, {}, 0, check)
                return ValidationSummary(rows_checked=0, checks_run=len(checks))

            with closing(duckdb.connect(":memory:")) as conn:
                conn.execute(
                    "CREATE TEMP TABLE _dataset AS SELECT * FROM read_json_auto(?)",
                    [staged.as_posix()],
                )
                described = conn.execute("DESCRIBE _dataset").fetchall()
                col_types = {str(entry[0]): str(entry[1]) for entry in described}
                for check in checks:
                    _run_check(conn, col_types, row_count, check)
        return ValidationSummary(rows_checked=row_count, checks_run=len(checks))


def create() -> DuckDBValidationEngine:
    return DuckDBValidationEngine()
