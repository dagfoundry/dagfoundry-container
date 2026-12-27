"""Append multiple immutable datasets into one unified dataset."""

from collections.abc import Iterator

from ..contracts import AppendRequest, Outcome, Records, RecordsPort
from ..errors import RuntimeFailure
from ..ports import Row
from ..runtime import Services


def _with_source(
    rows: Iterator[Row],
    source_column: str | None,
    label: str,
) -> Iterator[Row]:
    if source_column is None:
        yield from rows
        return
    for row in rows:
        if source_column in row:
            raise RuntimeFailure("schema_mismatch")
        yield {**row, source_column: label}


def _stream_strict(request: AppendRequest, services: Services) -> Iterator[Row]:
    args = request.arguments
    labels = args.source_labels
    expected_columns: list[str] | None = None
    for index, ref in enumerate(request.inputs.datasets):
        label = labels[index] if labels is not None else str(index)
        for row in _with_source(services.store.read(ref.manifest), args.source_column, label):
            cols = sorted(row)
            if expected_columns is None:
                expected_columns = cols
            elif cols != expected_columns:
                raise RuntimeFailure("schema_mismatch")
            yield row


def _stream_union(request: AppendRequest, services: Services) -> Iterator[Row]:
    args = request.arguments
    labels = args.source_labels
    buffered: list[Row] = []
    all_columns: set[str] = set()
    for index, ref in enumerate(request.inputs.datasets):
        label = labels[index] if labels is not None else str(index)
        for row in _with_source(services.store.read(ref.manifest), args.source_column, label):
            all_columns.update(row)
            buffered.append(row)
    ordered = sorted(all_columns)
    for row in buffered:
        yield {col: row.get(col) for col in ordered}


def run(request: AppendRequest, services: Services) -> Outcome:
    args = request.arguments
    if args.source_labels is not None and len(args.source_labels) != len(request.inputs.datasets):
        raise RuntimeFailure("invalid_request")
    rows = (
        _stream_strict(request, services)
        if args.schema_mode == "strict"
        else _stream_union(request, services)
    )
    dataset = services.store.publish(services.commit, rows)
    return Outcome(
        outputs=RecordsPort(
            records=Records(store=request.bindings.store, manifest=dataset.manifest)
        ),
        metrics={
            "dataset_rows": dataset.rows,
            "datasets_appended": len(request.inputs.datasets),
            "rows_written": 0 if dataset.reused else dataset.rows,
        },
    )
