"""Map canonical dataset rows into a client-specified report layout with formatting and summaries."""

from collections.abc import Iterable
from datetime import date, datetime
from functools import partial

from ..errors import RuntimeFailure
from ..ports import Row
from .contracts import ColumnFormat, ReportColumn, ReportSpec, SortKey, SummarySpec
from .ports import MappedReport


def _is_number(value: object) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _format_temporal(value: object, date_format: str) -> str:
    if isinstance(value, (datetime, date)):
        return value.strftime(date_format)
    if isinstance(value, str):
        text = value.strip()
        try:
            return datetime.fromisoformat(text).strftime(date_format)
        except ValueError:
            try:
                return date.fromisoformat(text).strftime(date_format)
            except ValueError as exc:
                raise RuntimeFailure("report_format_failed") from exc
    raise RuntimeFailure("report_format_failed")


def format_cell(value: object, fmt: ColumnFormat) -> str:
    if value is None:
        text = fmt.null_label
    elif isinstance(value, bool):
        text = fmt.true_label if value else fmt.false_label
    elif fmt.date_format is not None:
        text = _format_temporal(value, fmt.date_format)
    elif _is_number(value):
        assert isinstance(value, (int, float))
        sep = "," if fmt.thousands_sep else ""
        if fmt.decimals is not None:
            text = f"{value:{sep}.{fmt.decimals}f}"
        elif sep:
            text = f"{value:{sep}}"
        else:
            text = str(value)
    else:
        text = str(value)

    if value is not None:
        text = f"{fmt.prefix}{text}{fmt.suffix}"

    if fmt.width is not None:
        if len(text) > fmt.width:
            text = text[: fmt.width]
        elif fmt.align == "right":
            text = text.rjust(fmt.width, fmt.pad_char)
        else:
            text = text.ljust(fmt.width, fmt.pad_char)
    return text


def _sort_key(row: Row, col: str) -> tuple[bool, str, float]:
    value = row.get(col)
    if value is None:
        return (True, "", 0.0)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return (False, "", float(value))
    return (False, str(value), 0.0)


def _sort_rows(rows: list[Row], sort_by: list[SortKey]) -> list[Row]:
    if not sort_by:
        return rows
    ordered = list(rows)
    for key in reversed(sort_by):
        ordered.sort(key=partial(_sort_key, col=key.column), reverse=key.descending)
    return ordered


def _compute_aggregate(values: list[object], op: str) -> object:
    non_null = [v for v in values if v is not None]
    if op == "count":
        return len(non_null)
    if not non_null:
        return None
    nums = [float(v) for v in non_null if _is_number(v)]  # type: ignore[arg-type]
    if len(nums) != len(non_null):
        raise RuntimeFailure("report_format_failed")
    if op == "sum":
        return sum(nums)
    if op == "avg":
        return sum(nums) / len(nums)
    if op == "min":
        return min(nums)
    if op == "max":
        return max(nums)
    raise RuntimeFailure("invalid_request")


def _build_summary_row(
    columns: tuple[ReportColumn, ...],
    raw_rows: list[dict[str, object]],
    summary: SummarySpec,
) -> tuple[str, ...]:
    agg_by_header = {agg.column: agg.op for agg in summary.aggregates}
    cells: list[str] = []
    for index, col in enumerate(columns):
        header = col.header
        if header in agg_by_header:
            val = _compute_aggregate([r.get(header) for r in raw_rows], agg_by_header[header])
            cells.append(format_cell(val, col.format))
        elif summary.label_column == header or (summary.label_column is None and index == 0):
            cells.append(summary.label)
        else:
            cells.append("")
    return tuple(cells)


def map_report(rows: Iterable[Row], spec: ReportSpec) -> MappedReport:
    columns = tuple(spec.columns)
    headers = tuple(col.header for col in columns)
    if len(set(headers)) != len(headers):
        raise RuntimeFailure("invalid_request")

    ordered = _sort_rows(list(rows), spec.sort_by)
    raw_rows: list[dict[str, object]] = []
    formatted_rows: list[tuple[str, ...]] = []

    for row in ordered:
        mapped_raw: dict[str, object] = {}
        formatted: list[str] = []
        for col in columns:
            if col.constant is not None:
                value: object = col.constant
            elif col.source is not None:
                value = row.get(col.source)
                if value is None and col.default is not None:
                    value = col.default
            else:
                value = col.default
            mapped_raw[col.header] = value
            formatted.append(format_cell(value, col.format))
        raw_rows.append(mapped_raw)
        formatted_rows.append(tuple(formatted))

    summary_row = (
        _build_summary_row(columns, raw_rows, spec.summary) if spec.summary is not None else None
    )
    return MappedReport(
        columns=columns,
        headers=headers,
        raw_rows=tuple(raw_rows),
        formatted_rows=tuple(formatted_rows),
        summary_row=summary_row,
    )
