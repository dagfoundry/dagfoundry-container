"""Stream one snapshot to an immutable dataset."""

from contextlib import closing

from ..contracts import ExtractionRequest, Outcome, Records, RecordsPort
from ..errors import RuntimeFailure
from ..runtime import Services


def run(request: ExtractionRequest, services: Services) -> Outcome:
    extractor = services.connectors.extractor
    if extractor is None:
        raise RuntimeFailure("unknown_binding")
    with closing(extractor.extract()) as rows:
        dataset = services.store.publish(services.commit, rows)
    return Outcome(
        outputs=RecordsPort(
            records=Records(store=request.bindings.store, manifest=dataset.manifest)
        ),
        metrics={
            "dataset_rows": dataset.rows,
            "rows_written": 0 if dataset.reused else dataset.rows,
        },
    )
