"""Deliver a verified report artifact to Cloud Storage, SFTP, or Email."""

from ..contracts import Outcome, ReceiptPort, ReportDeliverRequest, WriteReceipt
from ..errors import RuntimeFailure
from ..runtime import Services


def run(request: ReportDeliverRequest, services: Services) -> Outcome:
    deliverer = services.connectors.report_deliverer
    if deliverer is None or services.reports is None:
        raise RuntimeFailure("unknown_binding")
    artifact = services.reports.read_report(request.inputs.report.manifest)
    delivered = deliverer.deliver(artifact, request.arguments)
    return Outcome(
        outputs=ReceiptPort(
            receipt=WriteReceipt(target=request.bindings.target, key=services.commit.key)
        ),
        metrics={
            "report_rows": artifact.rows,
            "report_bytes": len(artifact.content),
            "delivered": 1 if delivered else 0,
        },
    )
