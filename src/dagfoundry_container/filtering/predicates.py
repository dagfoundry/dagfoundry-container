"""Strategy implementations for declarative filter conditions."""

import re
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass, field
from typing import Any

from ..errors import RuntimeFailure
from ..ports import Row
from .contracts import (
    CompareCondition,
    FilterCondition,
    FilterSpec,
    InCondition,
    NullCondition,
    TextCondition,
)
from .ports import RowPredicate


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _strict_eq(left: object, right: object) -> bool:
    if isinstance(left, bool) != isinstance(right, bool):
        return False
    return left == right


def _typed_key(value: object) -> tuple[str, object]:
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        return ("num", value)
    return ("str", value)


@dataclass(frozen=True)
class _ComparePredicate:
    column: str
    op: str
    target: object

    def matches(self, row: Row) -> bool:
        value = row.get(self.column)
        if value is None:
            return False
        if self.op == "eq":
            return _strict_eq(value, self.target)
        if self.op == "ne":
            return not _strict_eq(value, self.target)
        if _is_number(value) and _is_number(self.target):
            assert isinstance(value, (int, float)) and isinstance(self.target, (int, float))
            return _compare_ordered(value, self.target, self.op)
        if isinstance(value, str) and isinstance(self.target, str):
            return _compare_ordered(value, self.target, self.op)
        return False


def _compare_ordered(left: Any, right: Any, op: str) -> bool:
    if op == "gt":
        return bool(left > right)
    if op == "gte":
        return bool(left >= right)
    if op == "lt":
        return bool(left < right)
    if op == "lte":
        return bool(left <= right)
    raise RuntimeFailure("invalid_request")


@dataclass(frozen=True)
class _InPredicate:
    column: str
    allowed: frozenset[tuple[str, object]]
    negate: bool

    def matches(self, row: Row) -> bool:
        value = row.get(self.column)
        if value is None:
            return False
        found = _typed_key(value) in self.allowed
        return not found if self.negate else found


@dataclass(frozen=True)
class _NullPredicate:
    column: str
    negate: bool

    def matches(self, row: Row) -> bool:
        is_null = row.get(self.column) is None
        return not is_null if self.negate else is_null


@dataclass(frozen=True)
class _TextPredicate:
    column: str
    op: str
    value: str
    case_sensitive: bool
    compiled: re.Pattern[str] | None = None

    def matches(self, row: Row) -> bool:
        raw = row.get(self.column)
        if not isinstance(raw, str):
            return False
        if self.op == "regex":
            assert self.compiled is not None
            return self.compiled.search(raw) is not None
        haystack = raw if self.case_sensitive else raw.lower()
        needle = self.value if self.case_sensitive else self.value.lower()
        if self.op == "contains":
            return needle in haystack
        if self.op == "starts_with":
            return haystack.startswith(needle)
        if self.op == "ends_with":
            return haystack.endswith(needle)
        raise RuntimeFailure("invalid_request")


ConditionBuilder = Callable[[Any], RowPredicate]


def _build_text(cond: TextCondition) -> RowPredicate:
    flags = 0 if cond.case_sensitive else re.IGNORECASE
    compiled = re.compile(cond.value, flags) if cond.op == "regex" else None
    return _TextPredicate(cond.column, cond.op, cond.value, cond.case_sensitive, compiled)


def default_condition_builders() -> dict[type[Any], ConditionBuilder]:
    return {
        CompareCondition: lambda c: _ComparePredicate(c.column, c.op, c.value),
        InCondition: lambda c: _InPredicate(
            c.column, frozenset(_typed_key(v) for v in c.values), c.negate
        ),
        NullCondition: lambda c: _NullPredicate(c.column, c.negate),
        TextCondition: _build_text,
    }


@dataclass(frozen=True)
class FilterEngine:
    builders: dict[type[Any], ConditionBuilder] = field(default_factory=default_condition_builders)

    def _compile(self, conditions: list[FilterCondition]) -> tuple[RowPredicate, ...]:
        compiled: list[RowPredicate] = []
        for cond in conditions:
            builder = self.builders.get(type(cond))
            if builder is None:
                raise RuntimeFailure("invalid_request")
            compiled.append(builder(cond))
        return tuple(compiled)

    def apply(self, rows: Iterable[Row], spec: FilterSpec) -> Iterator[Row]:
        predicates = self._compile(spec.conditions)
        for row in rows:
            if spec.match == "all":
                matched = all(p.matches(row) for p in predicates)
            else:
                matched = any(p.matches(row) for p in predicates)
            if spec.negate:
                matched = not matched
            if matched:
                yield row
