"""Single-pass streaming validation engine with zero external dependencies."""

import json
import re
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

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


def _fail() -> None:
    raise RuntimeFailure("quality_check_failed")


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _typed_key(value: object) -> tuple[str, object]:
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        return ("num", value)
    if isinstance(value, str):
        return ("str", value)
    return ("json", json.dumps(value, sort_keys=True, separators=(",", ":")))


class StreamingCheck(Protocol):
    def check_row(self, row: Row) -> None: ...

    def finalize(self, row_count: int) -> None: ...


@dataclass(frozen=True)
class _NotNullChecker:
    column: str

    def check_row(self, row: Row) -> None:
        if row.get(self.column) is None:
            _fail()

    def finalize(self, row_count: int) -> None:
        _ = row_count


class _UniqueChecker:
    def __init__(self, columns: Sequence[str]) -> None:
        self._columns = tuple(columns)
        self._seen: set[tuple[tuple[str, object], ...]] = set()

    def check_row(self, row: Row) -> None:
        values = [row.get(col) for col in self._columns]
        if any(v is None for v in values):
            return
        key = tuple(_typed_key(v) for v in values)
        if key in self._seen:
            _fail()
        self._seen.add(key)

    def finalize(self, row_count: int) -> None:
        _ = row_count


@dataclass(frozen=True)
class _AcceptedValuesChecker:
    column: str
    allowed: frozenset[tuple[str, object]]
    allow_null: bool

    def check_row(self, row: Row) -> None:
        value = row.get(self.column)
        if value is None:
            if not self.allow_null:
                _fail()
            return
        if _typed_key(value) not in self.allowed:
            _fail()

    def finalize(self, row_count: int) -> None:
        _ = row_count


@dataclass(frozen=True)
class _RangeChecker:
    column: str
    min_value: int | float | None
    max_value: int | float | None
    allow_null: bool

    def check_row(self, row: Row) -> None:
        value = row.get(self.column)
        if value is None:
            if not self.allow_null:
                _fail()
            return
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            _fail()
        assert isinstance(value, (int, float))
        if self.min_value is not None and value < self.min_value:
            _fail()
        if self.max_value is not None and value > self.max_value:
            _fail()

    def finalize(self, row_count: int) -> None:
        _ = row_count


@dataclass(frozen=True)
class _RegexChecker:
    column: str
    pattern: re.Pattern[str]
    allow_null: bool

    def check_row(self, row: Row) -> None:
        value = row.get(self.column)
        if value is None:
            if not self.allow_null:
                _fail()
            return
        if not isinstance(value, str) or self.pattern.search(value) is None:
            _fail()

    def finalize(self, row_count: int) -> None:
        _ = row_count


@dataclass(frozen=True)
class _LengthChecker:
    column: str
    min_len: int | None
    max_len: int | None
    allow_null: bool

    def check_row(self, row: Row) -> None:
        value = row.get(self.column)
        if value is None:
            if not self.allow_null:
                _fail()
            return
        if not isinstance(value, str):
            _fail()
        assert isinstance(value, str)
        size = len(value)
        if self.min_len is not None and size < self.min_len:
            _fail()
        if self.max_len is not None and size > self.max_len:
            _fail()

    def finalize(self, row_count: int) -> None:
        _ = row_count


_TYPE_PREDICATES: dict[str, Callable[[object], bool]] = {
    "string": lambda v: isinstance(v, str),
    "integer": _is_int,
    "number": _is_number,
    "boolean": lambda v: isinstance(v, bool),
}


@dataclass(frozen=True)
class _ColumnTypeChecker:
    column: str
    predicate: Callable[[object], bool]
    allow_null: bool

    def check_row(self, row: Row) -> None:
        value = row.get(self.column)
        if value is None:
            if not self.allow_null:
                _fail()
            return
        if not self.predicate(value):
            _fail()

    def finalize(self, row_count: int) -> None:
        _ = row_count


@dataclass(frozen=True)
class _RowCountChecker:
    min_rows: int | None
    max_rows: int | None

    def check_row(self, row: Row) -> None:
        _ = row

    def finalize(self, row_count: int) -> None:
        if self.min_rows is not None and row_count < self.min_rows:
            _fail()
        if self.max_rows is not None and row_count > self.max_rows:
            _fail()


CheckBuilder = Callable[[Any], StreamingCheck]


def _default_builders() -> dict[type[Any], CheckBuilder]:
    return {
        NotNull: lambda c: _NotNullChecker(c.column),
        Unique: lambda c: _UniqueChecker(c.columns),
        AcceptedValues: lambda c: _AcceptedValuesChecker(
            c.column, frozenset(_typed_key(v) for v in c.values), c.allow_null
        ),
        RangeCheck: lambda c: _RangeChecker(c.column, c.min, c.max, c.allow_null),
        RegexCheck: lambda c: _RegexChecker(c.column, re.compile(c.pattern), c.allow_null),
        LengthCheck: lambda c: _LengthChecker(c.column, c.min, c.max, c.allow_null),
        ColumnTypeCheck: lambda c: _ColumnTypeChecker(
            c.column, _TYPE_PREDICATES[c.expected], c.allow_null
        ),
        RowCountCheck: lambda c: _RowCountChecker(c.min, c.max),
    }


@dataclass(frozen=True)
class PythonValidationEngine:
    builders: dict[type[Any], CheckBuilder] = field(default_factory=_default_builders)

    def validate(self, rows: Iterable[Row], checks: Sequence[Check]) -> ValidationSummary:
        active: list[StreamingCheck] = []
        for check in checks:
            builder = self.builders.get(type(check))
            if builder is None:
                raise RuntimeFailure("invalid_request")
            active.append(builder(check))

        count = 0
        for row in rows:
            for checker in active:
                checker.check_row(row)
            count += 1
        for checker in active:
            checker.finalize(count)
        return ValidationSummary(rows_checked=count, checks_run=len(active))


def create() -> PythonValidationEngine:
    return PythonValidationEngine()
