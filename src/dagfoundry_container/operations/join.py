"""Join two immutable datasets into one new immutable dataset."""

from ..contracts import JoinRequest, Outcome, Records, RecordsPort
from ..runtime import Services
from ..transforms.join import join_rows


def run(request: JoinRequest, services: Services) -> Outcome:
    left = services.store.read(request.inputs.left.manifest)
    right = services.store.read(request.inputs.right.manifest)
    joined = join_rows(left, right, request.arguments)
    dataset = services.store.publish(services.commit, joined)
    return Outcome(
        outputs=RecordsPort(
            records=Records(store=request.bindings.store, manifest=dataset.manifest)
        ),
        metrics={
            "dataset_rows": dataset.rows,
            "rows_written": 0 if dataset.reused else dataset.rows,
        },
    )
