"""Strategy implementations for each declarative data normalization rule."""

import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any

from ..errors import RuntimeFailure
from ..ports import Row
from .contracts import (
    AddConstantRule,
    CaseRule,
    CastRule,
    CoalesceRule,
    ComputeRule,
    ConcatRule,
    EmptyToNullRule,
    FillNullRule,
    FlattenRule,
    NormalizeColumnsRule,
    RegexReplaceRule,
    RenameRule,
    TrimRule,
)
from .ports import RowNormalizer

_NON_ALNUM = re.compile(r"[^A-Za-z0-9]+")
_CAMEL_1 = re.compile(r"([A-Z]+)([A-Z][a-z])")
_CAMEL_2 = re.compile(r"([a-z0-9])([A-Z])")
_TRUE_STRINGS = frozenset({"true", "1", "yes", "y", "t"})
_FALSE_STRINGS = frozenset({"false", "0", "no", "n", "f"})


def _to_snake_case(name: str) -> str:
    cleaned = name.strip()
    cleaned = _CAMEL_1.sub(r"\1_\2", cleaned)
    cleaned = _CAMEL_2.sub(r"\1_\2", cleaned)
    cleaned = _NON_ALNUM.sub("_", cleaned)
    return cleaned.strip("_").lower()


def _transform_column_name(name: str, style: str) -> str:
    if style == "snake_case":
        return _to_snake_case(name)
    if style == "lower":
        return name.strip().lower()
    if style == "upper":
        return name.strip().upper()
    if style == "strip":
        return name.strip()
    raise RuntimeFailure("invalid_request")


@dataclass(frozen=True)
class _NormalizeColumns:
    style: str

    def apply(self, row: Row) -> Row:
        result: Row = {}
        for key, value in row.items():
            new_key = _transform_column_name(key, self.style)
            if not new_key or new_key in result:
                raise RuntimeFailure("normalization_failed")
            result[new_key] = value
        return result


@dataclass(frozen=True)
class _Rename:
    mapping: dict[str, str]

    def apply(self, row: Row) -> Row:
        result: Row = {}
        for key, value in row.items():
            new_key = self.mapping.get(key, key)
            if new_key in result:
                raise RuntimeFailure("normalization_failed")
            result[new_key] = value
        return result


@dataclass(frozen=True)
class _Flatten:
    separator: str
    max_depth: int

    def _walk(self, prefix: str, obj: dict[str, object], depth: int, out: Row) -> None:
        for key, value in obj.items():
            full_key = f"{prefix}{self.separator}{key}" if prefix else key
            if isinstance(value, dict) and depth < self.max_depth:
                self._walk(full_key, value, depth + 1, out)
            else:
                if full_key in out:
                    raise RuntimeFailure("normalization_failed")
                out[full_key] = value

    def apply(self, row: Row) -> Row:
        out: Row = {}
        self._walk("", row, 0, out)
        return out


@dataclass(frozen=True)
class _Trim:
    columns: frozenset[str] | None

    def apply(self, row: Row) -> Row:
        return {
            key: (
                value.strip()
                if isinstance(value, str) and (self.columns is None or key in self.columns)
                else value
            )
            for key, value in row.items()
        }


@dataclass(frozen=True)
class _EmptyToNull:
    columns: frozenset[str] | None
    null_values: frozenset[str]

    def apply(self, row: Row) -> Row:
        return {
            key: (
                None
                if isinstance(value, str)
                and (self.columns is None or key in self.columns)
                and value in self.null_values
                else value
            )
            for key, value in row.items()
        }


@dataclass(frozen=True)
class _Case:
    columns: frozenset[str]
    mode: str

    def apply(self, row: Row) -> Row:
        out: Row = {}
        for key, value in row.items():
            if key in self.columns and isinstance(value, str):
                if self.mode == "lower":
                    value = value.lower()
                elif self.mode == "upper":
                    value = value.upper()
                else:
                    value = value.title()
            out[key] = value
        return out


@dataclass(frozen=True)
class _RegexReplace:
    column: str
    pattern: re.Pattern[str]
    replacement: str

    def apply(self, row: Row) -> Row:
        if self.column not in row:
            return row
        value = row[self.column]
        if not isinstance(value, str):
            return row
        return {**row, self.column: self.pattern.sub(self.replacement, value)}


def _cast_value(value: object, target: str, formats: tuple[str, ...]) -> object:
    if target == "string":
        return str(value)
    if target == "integer":
        if isinstance(value, bool):
            raise ValueError("bool is not int")
        if isinstance(value, int):
            return value
        if isinstance(value, float):
            if not value.is_integer():
                raise ValueError("non-integral float")
            return int(value)
        if isinstance(value, str):
            return int(value.strip())
        raise ValueError("cannot cast to int")
    if target == "float":
        if isinstance(value, bool):
            raise ValueError("bool is not float")
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str):
            return float(value.strip())
        raise ValueError("cannot cast to float")
    if target == "boolean":
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in _TRUE_STRINGS:
                return True
            if lowered in _FALSE_STRINGS:
                return False
        raise ValueError("cannot cast to boolean")
    if target in ("date", "datetime"):
        if not isinstance(value, str):
            raise ValueError("temporal cast expects string")
        text = value.strip()
        for fmt in formats:
            try:
                parsed = datetime.strptime(text, fmt)
                return parsed.date().isoformat() if target == "date" else parsed.isoformat()
            except ValueError:
                continue
        if not formats:
            if target == "date":
                return date.fromisoformat(text).isoformat()
            return datetime.fromisoformat(text).isoformat()
        raise ValueError("no matching date/datetime format")
    raise ValueError("unsupported target")


@dataclass(frozen=True)
class _Cast:
    column: str
    target: str
    formats: tuple[str, ...]
    on_error: str

    def apply(self, row: Row) -> Row:
        if self.column not in row:
            return row
        value = row[self.column]
        if value is None:
            return row
        try:
            casted = _cast_value(value, self.target, self.formats)
        except ValueError as exc:
            if self.on_error == "null":
                casted = None
            else:
                raise RuntimeFailure("normalization_failed") from exc
        return {**row, self.column: casted}


@dataclass(frozen=True)
class _FillNull:
    column: str
    value: object

    def apply(self, row: Row) -> Row:
        if self.column not in row or row[self.column] is not None:
            return row
        return {**row, self.column: self.value}


def _assign(row: Row, column: str, value: object, overwrite: bool) -> Row:
    if not overwrite and column in row:
        raise RuntimeFailure("normalization_failed")
    return {**row, column: value}


@dataclass(frozen=True)
class _AddConstant:
    column: str
    value: object
    overwrite: bool

    def apply(self, row: Row) -> Row:
        return _assign(row, self.column, self.value, self.overwrite)


@dataclass(frozen=True)
class _Concat:
    column: str
    columns: tuple[str, ...]
    separator: str
    skip_nulls: bool
    overwrite: bool

    def apply(self, row: Row) -> Row:
        parts: list[str] = []
        for col in self.columns:
            value = row.get(col)
            if value is None:
                if not self.skip_nulls:
                    return _assign(row, self.column, None, self.overwrite)
                continue
            parts.append(str(value))
        return _assign(row, self.column, self.separator.join(parts), self.overwrite)


@dataclass(frozen=True)
class _Coalesce:
    column: str
    columns: tuple[str, ...]
    default: object
    overwrite: bool

    def apply(self, row: Row) -> Row:
        for col in self.columns:
            value = row.get(col)
            if value is not None:
                return _assign(row, self.column, value, self.overwrite)
        return _assign(row, self.column, self.default, self.overwrite)


def _as_number(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError("expected numeric operand")
    return float(value)


@dataclass(frozen=True)
class _Compute:
    column: str
    left: str
    op: str
    right_column: str | None
    right_value: int | float | None
    round_digits: int | None
    on_error: str
    overwrite: bool

    def apply(self, row: Row) -> Row:
        left_raw = row.get(self.left)
        right_raw: object = (
            row.get(self.right_column) if self.right_column is not None else self.right_value
        )
        if left_raw is None or right_raw is None:
            return _assign(row, self.column, None, self.overwrite)
        try:
            a = _as_number(left_raw)
            b = _as_number(right_raw)
            if self.op == "add":
                out = a + b
            elif self.op == "sub":
                out = a - b
            elif self.op == "mul":
                out = a * b
            elif self.op == "div":
                if b == 0:
                    raise ZeroDivisionError("division by zero")
                out = a / b
            else:
                raise ValueError("unsupported op")
            if self.round_digits is not None:
                out = round(out, self.round_digits)
            result: object = out
        except (TypeError, ValueError, ZeroDivisionError) as exc:
            if self.on_error == "null":
                result = None
            else:
                raise RuntimeFailure("normalization_failed") from exc
        return _assign(row, self.column, result, self.overwrite)


RuleBuilder = Callable[[Any], RowNormalizer]


def default_rule_builders() -> dict[type[Any], RuleBuilder]:
    return {
        NormalizeColumnsRule: lambda r: _NormalizeColumns(r.style),
        RenameRule: lambda r: _Rename(dict(r.mapping)),
        FlattenRule: lambda r: _Flatten(r.separator, r.max_depth),
        TrimRule: lambda r: _Trim(frozenset(r.columns) if r.columns is not None else None),
        EmptyToNullRule: lambda r: _EmptyToNull(
            frozenset(r.columns) if r.columns is not None else None,
            frozenset(r.null_values),
        ),
        CaseRule: lambda r: _Case(frozenset(r.columns), r.mode),
        RegexReplaceRule: lambda r: _RegexReplace(r.column, re.compile(r.pattern), r.replacement),
        CastRule: lambda r: _Cast(r.column, r.target, tuple(r.formats), r.on_error),
        FillNullRule: lambda r: _FillNull(r.column, r.value),
        AddConstantRule: lambda r: _AddConstant(r.column, r.value, r.overwrite),
        ConcatRule: lambda r: _Concat(
            r.column, tuple(r.columns), r.separator, r.skip_nulls, r.overwrite
        ),
        CoalesceRule: lambda r: _Coalesce(r.column, tuple(r.columns), r.default, r.overwrite),
        ComputeRule: lambda r: _Compute(
            r.column,
            r.left,
            r.op,
            r.right_column,
            r.right_value,
            r.round_digits,
            r.on_error,
            r.overwrite,
        ),
    }
