"""Memory-bounded hash join across two immutable datasets."""

import json
from collections.abc import Iterable, Iterator

from ..errors import RuntimeFailure
from ..ports import Row
from .contracts import JoinSpec


def _typed_key(value: object) -> tuple[str, object]:
    if isinstance(value, bool):
        return ("bool", value)
    if isinstance(value, (int, float)):
        return ("num", value)
    if isinstance(value, str):
        return ("str", value)
    return ("json", json.dumps(value, sort_keys=True, separators=(",", ":")))


def _row_key(row: Row, columns: list[str]) -> tuple[tuple[str, object], ...] | None:
    parts: list[tuple[str, object]] = []
    for col in columns:
        val = row.get(col)
        if val is None:
            return None
        parts.append(_typed_key(val))
    return tuple(parts)


def join_rows(
    left_rows: Iterable[Row],
    right_rows: Iterable[Row],
    spec: JoinSpec,
) -> Iterator[Row]:
    left_list = list(left_rows)
    right_list: list[Row] = []
    for row in right_rows:
        if len(right_list) >= spec.max_right_rows:
            raise RuntimeFailure("memory_limit_exceeded")
        right_list.append(row)

    left_cols = sorted(left_list[0]) if left_list else []
    right_cols = sorted(right_list[0]) if right_list else []

    if left_list and any(col not in left_cols for col in spec.left_on):
        raise RuntimeFailure("missing_column")
    if right_list and any(col not in right_cols for col in spec.right_on):
        raise RuntimeFailure("missing_column")

    left_col_set = set(left_cols)
    right_key_set = set(spec.right_on)
    # Map each right column to its output column name (skip duplicate right key cols on inner/left).
    right_output_map: list[tuple[str, str]] = []
    for col in right_cols:
        if col in right_key_set and col in left_col_set and spec.how in ("inner", "left"):
            continue
        out_name = f"{spec.right_prefix}{col}" if col in left_col_set else col
        right_output_map.append((col, out_name))

    def build_row(left_row: Row | None, right_row: Row | None) -> Row:
        out: Row = {col: (left_row.get(col) if left_row is not None else None) for col in left_cols}
        for src, dst in right_output_map:
            out[dst] = right_row.get(src) if right_row is not None else None
        return out

    index: dict[tuple[tuple[str, object], ...], list[int]] = {}
    for r_idx, r_row in enumerate(right_list):
        key = _row_key(r_row, spec.right_on)
        if key is not None:
            index.setdefault(key, []).append(r_idx)

    matched_right: set[int] = set()
    for l_row in left_list:
        key = _row_key(l_row, spec.left_on)
        matches = index.get(key, []) if key is not None else []
        if matches:
            for r_idx in matches:
                matched_right.add(r_idx)
                yield build_row(l_row, right_list[r_idx])
        elif spec.how in ("left", "full"):
            yield build_row(l_row, None)

    if spec.how in ("right", "full"):
        for r_idx, r_row in enumerate(right_list):
            if r_idx not in matched_right:
                yield build_row(None, r_row)
