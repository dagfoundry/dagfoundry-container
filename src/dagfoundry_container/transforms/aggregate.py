"""Memory-bounded streaming hash aggregation (GROUP BY + metrics)."""

import json
from collections.abc import Iterable, Iterator

from ..errors import RuntimeFailure
from ..ports import Row
from .contracts import AggregateMetric, AggregateSpec


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _typed_key(value: object) -> tuple[str, object]:
    if value is None:
        return ("null", None)
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        return ("num", value)
    if isinstance(value, str):
        return ("str", value)
    return ("json", json.dumps(value, sort_keys=True, separators=(",", ":")))


class _MetricState:
    def __init__(self, spec: AggregateMetric) -> None:
        self._spec = spec
        self._count = 0
        self._sum = 0.0
        self._min: float | str | None = None
        self._max: float | str | None = None
        self._distinct: set[tuple[str, object]] = set()

    def update(self, row: Row) -> None:
        op = self._spec.op
        if op == "count" and self._spec.column is None:
            self._count += 1
            return
        assert self._spec.column is not None
        value = row.get(self._spec.column)
        if value is None:
            return
        if op == "count":
            self._count += 1
            return
        if op == "count_distinct":
            self._distinct.add(_typed_key(value))
            return
        if op in ("sum", "avg"):
            if not _is_number(value):
                raise RuntimeFailure("invalid_dataset")
            assert isinstance(value, (int, float))
            self._sum += float(value)
            self._count += 1
            return
        if op in ("min", "max"):
            comparable: float | str
            if _is_number(value):
                assert isinstance(value, (int, float))
                comparable = float(value)
            elif isinstance(value, str):
                comparable = value
            else:
                raise RuntimeFailure("invalid_dataset")
            if self._min is None or self._max is None:
                self._min = comparable
                self._max = comparable
                return
            if (
                isinstance(comparable, float)
                and isinstance(self._min, float)
                and isinstance(self._max, float)
            ):
                self._min = min(self._min, comparable)
                self._max = max(self._max, comparable)
                return
            if (
                isinstance(comparable, str)
                and isinstance(self._min, str)
                and isinstance(self._max, str)
            ):
                self._min = min(self._min, comparable)
                self._max = max(self._max, comparable)
                return
            raise RuntimeFailure("invalid_dataset")

    def result(self) -> object:
        op = self._spec.op
        val: object
        if op == "count":
            return self._count
        if op == "count_distinct":
            return len(self._distinct)
        if op == "sum":
            val = self._sum if self._count > 0 else None
        elif op == "avg":
            val = (self._sum / self._count) if self._count > 0 else None
        elif op == "min":
            val = self._min
        elif op == "max":
            val = self._max
        else:
            raise RuntimeFailure("invalid_request")
        if isinstance(val, float) and self._spec.round_digits is not None:
            return round(val, self._spec.round_digits)
        return val


def aggregate_rows(rows: Iterable[Row], spec: AggregateSpec) -> Iterator[Row]:
    groups: dict[tuple[tuple[str, object], ...], tuple[Row, list[_MetricState]]] = {}
    for row in rows:
        key = tuple(_typed_key(row.get(col)) for col in spec.group_by)
        entry = groups.get(key)
        if entry is None:
            if len(groups) >= spec.max_groups:
                raise RuntimeFailure("memory_limit_exceeded")
            group_values: Row = {col: row.get(col) for col in spec.group_by}
            states = [_MetricState(m) for m in spec.metrics]
            entry = (group_values, states)
            groups[key] = entry
        for state in entry[1]:
            state.update(row)

    if not groups and not spec.group_by:
        states = [_MetricState(m) for m in spec.metrics]
        yield {m.name: s.result() for m, s in zip(spec.metrics, states, strict=True)}
        return

    for group_values, states in groups.values():
        out: Row = dict(group_values)
        for metric, state in zip(spec.metrics, states, strict=True):
            out[metric.name] = state.result()
        yield out
