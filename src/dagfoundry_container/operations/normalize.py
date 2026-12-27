"""Apply declarative data normalization rules to produce a new immutable dataset."""

from ..contracts import NormalizeRequest, Outcome, Records, RecordsPort
from ..normalization.pipeline import NormalizationPipeline
from ..runtime import Services

_PIPELINE = NormalizationPipeline()


def run(
    request: NormalizeRequest,
    services: Services,
    *,
    pipeline: NormalizationPipeline = _PIPELINE,
) -> Outcome:
    rows = services.store.read(request.inputs.records.manifest)
    normalized = pipeline.apply(rows, request.arguments.rules)
    dataset = services.store.publish(services.commit, normalized)
    return Outcome(
        outputs=RecordsPort(
            records=Records(store=request.bindings.store, manifest=dataset.manifest)
        ),
        metrics={
            "dataset_rows": dataset.rows,
            "rows_written": 0 if dataset.reused else dataset.rows,
        },
    )
