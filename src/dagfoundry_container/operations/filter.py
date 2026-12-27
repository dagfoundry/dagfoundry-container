"""Filter rows matching declarative conditions into a new immutable dataset."""

from collections.abc import Iterator

from ..contracts import FilterRequest, Outcome, Records, RecordsPort
from ..filtering.predicates import FilterEngine
from ..ports import Row
from ..runtime import Services

_ENGINE = FilterEngine()


def run(
    request: FilterRequest,
    services: Services,
    *,
    engine: FilterEngine = _ENGINE,
) -> Outcome:
    rows_in = 0

    def counted() -> Iterator[Row]:
        nonlocal rows_in
        for row in services.store.read(request.inputs.records.manifest):
            rows_in += 1
            yield row

    filtered = engine.apply(counted(), request.arguments)
    dataset = services.store.publish(services.commit, filtered)
    return Outcome(
        outputs=RecordsPort(
            records=Records(store=request.bindings.store, manifest=dataset.manifest)
        ),
        metrics={
            "rows_in": rows_in,
            "rows_out": dataset.rows,
            "rows_written": 0 if dataset.reused else dataset.rows,
        },
    )
