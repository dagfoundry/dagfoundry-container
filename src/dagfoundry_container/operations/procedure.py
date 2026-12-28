"""Publish every result of a procedure together, or pick one of them."""

from collections.abc import Iterator
from contextlib import closing

from ..contracts import (
    Outcome,
    ProcedureRequest,
    ProcedureResultRequest,
    Records,
    RecordsPort,
    ResultSets,
    ResultSetsPort,
)
from ..errors import RuntimeFailure
from ..ports import Row
from ..runtime import Services
from ..sql.procedures.results import is_header, select_result


def extract(request: ProcedureRequest, services: Services) -> Outcome:
    extractor = services.connectors.extractor
    if extractor is None:
        raise RuntimeFailure("unknown_binding")
    with closing(extractor.extract()) as rows:
        dataset = services.store.publish(services.commit, rows)
    results = sum(is_header(row) for row in services.store.read(dataset.manifest))
    count = dataset.rows - results
    return Outcome(
        outputs=ResultSetsPort(
            records=ResultSets(store=request.bindings.store, manifest=dataset.manifest)
        ),
        metrics={
            "results": results,
            "dataset_rows": count,
            "rows_written": 0 if dataset.reused else count,
        },
    )


def select(request: ProcedureResultRequest, services: Services) -> Outcome:
    def rows() -> Iterator[Row]:
        stored = services.store.read(request.inputs.records.manifest)
        yield from select_result(stored, request.arguments.result)

    dataset = services.store.publish(services.commit, rows())
    return Outcome(
        outputs=RecordsPort(
            records=Records(store=request.bindings.store, manifest=dataset.manifest)
        ),
        metrics={
            "dataset_rows": dataset.rows,
            "rows_written": 0 if dataset.reused else dataset.rows,
        },
    )
