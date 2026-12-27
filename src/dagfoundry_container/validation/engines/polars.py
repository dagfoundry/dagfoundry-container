"""Polars validation engine (optional polars dependency, loaded lazily)."""

import importlib
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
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

PolarsLoader = Callable[[], Any]


def _load_polars() -> Any:
    try:
        return importlib.import_module("polars")
    except ImportError as exc:
        raise RuntimeFailure("component_unavailable") from exc


def _fail() -> None:
    raise RuntimeFailure("quality_check_failed")


def _dtype_matches(pl: Any, dtype: Any, expected: str) -> bool:
    if expected == "string":
        return bool(dtype == pl.String)
    if expected == "integer":
        return bool(dtype.is_integer())
    if expected == "number":
        return bool(dtype.is_numeric())
    if expected == "boolean":
        return bool(dtype == pl.Boolean)
    return False


def _run_check(pl: Any, df: Any, row_count: int, check: Check) -> None:
    if isinstance(check, RowCountCheck):
        if check.min is not None and row_count < check.min:
            _fail()
        if check.max is not None and row_count > check.max:
            _fail()
        return

    columns = set(df.columns)
    if isinstance(check, NotNull):
        if check.column not in columns:
            _fail()
        if df.get_column(check.column).null_count() > 0:
            _fail()
        return

    if isinstance(check, Unique):
        if any(col not in columns for col in check.columns):
            return
        non_null = df.select(list(check.columns)).drop_nulls()
        if non_null.height > 0 and non_null.is_duplicated().any():
            _fail()
        return

    col = check.column
    if col not in columns:
        if not check.allow_null:
            _fail()
        return

    series = df.get_column(col)
    if not check.allow_null and series.null_count() > 0:
        _fail()

    non_null = series.drop_nulls()
    if non_null.len() == 0:
        return

    if isinstance(check, AcceptedValues):
        if not non_null.is_in(list(check.values)).all():
            _fail()
        return

    if isinstance(check, RangeCheck):
        if not non_null.dtype.is_numeric():
            _fail()
        if check.min is not None and (non_null < check.min).any():
            _fail()
        if check.max is not None and (non_null > check.max).any():
            _fail()
        return

    if isinstance(check, RegexCheck):
        if non_null.dtype != pl.String:
            _fail()
        if not non_null.str.contains(check.pattern).all():
            _fail()
        return

    if isinstance(check, LengthCheck):
        if non_null.dtype != pl.String:
            _fail()
        lengths = non_null.str.len_chars()
        if check.min is not None and (lengths < check.min).any():
            _fail()
        if check.max is not None and (lengths > check.max).any():
            _fail()
        return

    if isinstance(check, ColumnTypeCheck):
        if not _dtype_matches(pl, non_null.dtype, check.expected):
            _fail()
        return

    raise RuntimeFailure("invalid_request")


@dataclass(frozen=True)
class PolarsValidationEngine:
    loader: PolarsLoader = _load_polars

    def validate(self, rows: Iterable[Row], checks: Sequence[Check]) -> ValidationSummary:
        pl = self.loader()
        materialized = list(rows)
        row_count = len(materialized)
        if row_count == 0:
            for check in checks:
                if isinstance(check, RowCountCheck):
                    _run_check(pl, None, 0, check)
            return ValidationSummary(rows_checked=0, checks_run=len(checks))

        try:
            df = pl.DataFrame(materialized)
        except Exception as exc:
            raise RuntimeFailure("quality_check_failed") from exc

        for check in checks:
            _run_check(pl, df, row_count, check)
        return ValidationSummary(rows_checked=row_count, checks_run=len(checks))


def create() -> PolarsValidationEngine:
    return PolarsValidationEngine()
