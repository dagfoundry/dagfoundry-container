"""Group and aggregate an immutable dataset into a new immutable dataset."""

from ..contracts import AggregateRequest, Outcome, Records, RecordsPort
from ..runtime import Services
from ..transforms.aggregate import aggregate_rows


def run(request: AggregateRequest, services: Services) -> Outcome:
    rows = services.store.read(request.inputs.records.manifest)
    aggregated = aggregate_rows(rows, request.arguments)
    dataset = services.store.publish(services.commit, aggregated)
    return Outcome(
        outputs=RecordsPort(
            records=Records(store=request.bindings.store, manifest=dataset.manifest)
        ),
        metrics={
            "dataset_rows": dataset.rows,
            "rows_written": 0 if dataset.reused else dataset.rows,
        },
    )
