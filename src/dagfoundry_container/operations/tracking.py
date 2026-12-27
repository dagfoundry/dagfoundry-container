"""Record a pipeline run or task attempt state transition in the tracking database."""

from ..contracts import Outcome, ReceiptPort, TrackingRequest, WriteReceipt
from ..errors import RuntimeFailure
from ..runtime import Services


def run(request: TrackingRequest, services: Services) -> Outcome:
    recorder = services.connectors.tracking_recorder
    if recorder is None:
        raise RuntimeFailure("unknown_binding")
    recorder.record(request.arguments)
    return Outcome(
        outputs=ReceiptPort(
            receipt=WriteReceipt(target=request.bindings.target, key=services.commit.key)
        ),
        metrics={"records_upserted": 1},
    )
