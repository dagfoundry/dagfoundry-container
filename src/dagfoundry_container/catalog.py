"""The trusted image catalog. Reading it never imports a handler or driver."""

from dataclasses import dataclass

from .contracts import (
    AggregateRequest,
    AppendRequest,
    EmailRequest,
    FilterRequest,
    JoinRequest,
    LoadRequest,
    NormalizeRequest,
    ProcedureResultRequest,
    ProjectRequest,
    ReceiptPort,
    RecordsPort,
    ReportDeliverRequest,
    ReportPort,
    ReportRequest,
    Request,
    Result,
    TrackingRequest,
    ValidateRequest,
)
from .extractors.registry import EXTRACTORS


@dataclass(frozen=True)
class Operation:
    request: type[Request]
    outputs: type[RecordsPort] | type[ReceiptPort] | type[ReportPort]
    handler: str


OPERATIONS = {
    **{
        name: Operation(spec.request, spec.outputs, spec.handler)
        for name, spec in EXTRACTORS.items()
    },
    "procedure.result@1": Operation(
        ProcedureResultRequest, RecordsPort, "dagfoundry_container.operations.procedure:select"
    ),
    "quality.validate@1": Operation(
        ValidateRequest, RecordsPort, "dagfoundry_container.operations.validate:run"
    ),
    "transform.project@1": Operation(
        ProjectRequest, RecordsPort, "dagfoundry_container.operations.project:run"
    ),
    "transform.normalize@1": Operation(
        NormalizeRequest, RecordsPort, "dagfoundry_container.operations.normalize:run"
    ),
    "transform.filter@1": Operation(
        FilterRequest, RecordsPort, "dagfoundry_container.operations.filter:run"
    ),
    "transform.append@1": Operation(
        AppendRequest, RecordsPort, "dagfoundry_container.operations.append:run"
    ),
    "transform.join@1": Operation(
        JoinRequest, RecordsPort, "dagfoundry_container.operations.join:run"
    ),
    "transform.aggregate@1": Operation(
        AggregateRequest, RecordsPort, "dagfoundry_container.operations.aggregate:run"
    ),
    "warehouse.load@1": Operation(
        LoadRequest, ReceiptPort, "dagfoundry_container.operations.load:run"
    ),
    "notify.email@1": Operation(
        EmailRequest, ReceiptPort, "dagfoundry_container.operations.email:run"
    ),
    "report.generate@1": Operation(
        ReportRequest, ReportPort, "dagfoundry_container.operations.report:run"
    ),
    "report.deliver@1": Operation(
        ReportDeliverRequest, ReceiptPort, "dagfoundry_container.operations.deliver:run"
    ),
    "tracking.record@1": Operation(
        TrackingRequest, ReceiptPort, "dagfoundry_container.operations.tracking:run"
    ),
}


def catalog() -> dict[str, object]:
    """Return self-contained schemas suitable for offline checks."""
    return {
        "protocol": 1,
        "operations": {
            name: {
                "request": spec.request.model_json_schema(),
                "outputs": spec.outputs.model_json_schema(),
            }
            for name, spec in OPERATIONS.items()
        },
        "result": Result.model_json_schema(),
    }
