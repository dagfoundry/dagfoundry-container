"""Map a canonical dataset into a client-desired report artifact and publish it atomically."""

from ..contracts import Outcome, ReportPort, ReportRef, ReportRequest
from ..errors import RuntimeFailure
from ..reporting.generator import ReportGenerator
from ..runtime import Services

_GENERATOR = ReportGenerator()


def run(
    request: ReportRequest,
    services: Services,
    *,
    generator: ReportGenerator = _GENERATOR,
) -> Outcome:
    if services.reports is None:
        raise RuntimeFailure("unknown_binding")
    rows = services.store.read(request.inputs.records.manifest)
    artifact = generator.generate(rows, request.arguments)
    receipt = services.reports.publish_report(services.commit, artifact)
    return Outcome(
        outputs=ReportPort(
            report=ReportRef(
                store=request.bindings.store,
                manifest=f"reports/{receipt.key}/manifest.json",
            )
        ),
        metrics={
            "report_rows": artifact.rows,
            "report_bytes": len(artifact.content),
            "rows_written": 0 if receipt.reused else receipt.rows,
        },
    )
